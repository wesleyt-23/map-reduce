#include "src/master/master.h"

#include "src/connection/connection.h"
#include "src/rpc/rpc.h"

#include <boost/filesystem/operations.hpp>
#include <boost/filesystem/exception.hpp>
#include <boost/system/system_error.hpp>
#include <nlohmann/json.hpp>

#include <algorithm>
#include <chrono>
#include <initializer_list>
#include <iostream>
#include <stdexcept>
#include <utility>
#include <cerrno>
#include <signal.h>

namespace net = boost::asio;
namespace bp = boost::process::v2;
namespace fs = boost::filesystem;
using map_reduce::Connection;
using net::ip::tcp;
using nlohmann::json;

namespace {

fs::path create_output_root(const fs::path& requested) {
    if (!requested.empty()) {
        const auto root = fs::absolute(requested);
        fs::create_directories(root);
        if (!fs::is_empty(root)) {
            throw std::invalid_argument("Output directory must be empty: " + root.string());
        }
        return root;
    }

    const auto base = fs::absolute(fs::temp_directory_path());
    fs::path root;
    do {
        root = base / fs::unique_path("map-reduce-%%%%-%%%%-%%%%-%%%%");
    } while (!fs::create_directory(root));
    return root;
}

std::uintmax_t count_input_splits(std::uintmax_t file_size, std::uintmax_t split_bytes) {
    if (split_bytes == 0) {
        throw std::invalid_argument("Map split size must be positive");
    }
    return file_size / split_bytes + (file_size % split_bytes != 0);
}

std::string make_attempt_id(const std::string& task_id, int attempt) {
    return task_id + ':' + std::to_string(attempt);
}

void wait_for_worker_exit(
    std::shared_ptr<bp::process> child,
    std::function<void(boost::system::error_code)> on_complete) {
    child->async_wait(
        [child, on_complete = std::move(on_complete)](
            boost::system::error_code ec, int /*exit_code*/) mutable {
            if (ec == boost::system::errc::interrupted) {
                wait_for_worker_exit(child, std::move(on_complete));
                return;
            }

            on_complete(ec);
        });
}

}  // namespace

Master::Master(net::io_context& io, const std::string& input_path,
               std::uintmax_t split_bytes, int num_partitions,
               boost::filesystem::path worker_binary, int worker_capacity,
               int num_workers, int max_concurrent, bool isExternalMode)
    : io_(io),
      acceptor_(io),
      worker_binary_(std::move(worker_binary)),
      split_bytes_(split_bytes),
      file_path(input_path),
      file_size_(boost::filesystem::file_size(file_path)),
      num_tasks_(count_input_splits(file_size_, split_bytes_)),
      num_partitions_(num_partitions),
      num_workers_(num_workers),
      MAX_CONCURRENT_WORKERS(max_concurrent),
      worker_capacity_(worker_capacity) {
    if (num_partitions_ <= 0) {
        throw std::invalid_argument("Partition count must be positive");
    }
    if (worker_capacity_ < 0) {
        throw std::invalid_argument("Worker capacity must be nonnegative");
    }
    if (isExternalMode) {
        mode_ = ExecutionMode::EXTERNAL;
    }
    create_tasks();
}

uint16_t Master::listening_port() const {
    return acceptor_.local_endpoint().port();
}

const fs::path& Master::output_root() const noexcept {
    return output_root_;
}

std::size_t Master::pending_task_count() const noexcept {
    return task_queue_.size();
}

std::size_t Master::failed_task_count() const noexcept {
    return failed_tasks_.size();
}

std::uintmax_t Master::completed_task_count() const noexcept {
    return num_completed_tasks_;
}

const Master::Task* Master::find_task(const std::string& task_id) const {
    const auto task = byTaskId_.find(task_id);
    return task == byTaskId_.end() ? nullptr : &task->second;
}

const Master::WorkerState* Master::find_worker_state(const std::string& worker_id) const {
    const auto state = byWorkerId_.find(worker_id);
    return state == byWorkerId_.end() ? nullptr : &state->second;
}

void Master::disconnect_workers() {
    acceptor_.close();
    const auto connections_snapshot = connections_;

    for (const auto& [c, id] : connections_snapshot) {
        if (!id.has_value()) {
            c->close();
        } else {
            c->send(job_complete().dump());
        }
    }
    if (connections_.empty()) {
        return;
    }

    shutdown_timer_.expires_after(std::chrono::seconds(10));
    shutdown_timer_.async_wait(
        [this](const boost::system::error_code& ec) {
            if (ec) {
                return;
            }

            const auto remaining = connections_;
            for (const auto& [c, _] : remaining) {
                c->close();
            }
        }
    );
}

void Master::handle_job_failure() {
    disconnect_workers();
    std::cout << "Job failed due to the following failed tasks: " << std::endl;
    for (const auto id : failed_tasks_) {
        std::cout << "- " << id << std::endl;
    }
}

void Master::complete() {
    disconnect_workers();
    std::cout << "Job succeeded. Output can be found in " << output_root_ << std::endl;
}

void Master::advance_state() {
    if (state_ == MasterState::COMPLETE) {
        return;
    }

    const auto expected = num_tasks_ + (state_ == MasterState::REDUCE ? num_partitions_ : 0);
    if (completed_tasks_.size() + failed_tasks_.size() != expected) {
        return;
    }
    if (state_ == MasterState::MAP && failed_tasks_.empty()) {
        state_ = MasterState::REDUCE;
        create_tasks();
        return;
    }

    state_ = MasterState::COMPLETE;
    task_queue_.clear();
    if (failed_tasks_.empty()) {
        complete();
    } else {
        handle_job_failure();
    }
}

bool Master::should_assign(const std::string& task_id) {
    if (completed_tasks_.count(task_id) || failed_tasks_.count(task_id)) {
        return false;
    }
    auto task = byTaskId_.find(task_id);
    if (task == byTaskId_.end()) {
        return false;
    }
    TaskState& state = task->second.state;
    return state.assigned + state.failures < MAX_CONCURRENT_WORKERS;
}

void Master::create_tasks() {
    if (state_ == MasterState::MAP) {
        for (std::uintmax_t i = 0; i < num_tasks_; ++i) {
            std::string task_id = "map_task_" + std::to_string(i);
            const auto offset = split_bytes_ * i;
            const auto end_offset = offset + std::min(split_bytes_, file_size_ - offset);
            TaskState state = {{}, 0, 0, 0};
            byTaskId_.emplace(task_id, Task{
                task_id, TaskType::Map, offset, end_offset, std::nullopt, std::nullopt, state
            });
            task_queue_.push_back(std::move(task_id));
        }
    } else {
        for (int i = 0; i < num_partitions_; i++) {
            std::string task_id = "reduce_task_" + std::to_string(i);
            TaskState state = {{}, 0, 0, 0};
            byTaskId_.emplace(task_id, Task{
                task_id, TaskType::Reduce, std::nullopt, std::nullopt, i,
                std::make_optional<std::vector<std::string>>(completed_tasks_.begin(), completed_tasks_.end())
            });
            task_queue_.push_back(std::move(task_id));
        }
    }
}

bool Master::register_worker(const std::string& worker_id, int capacity,
    std::shared_ptr<map_reduce::Connection> connection) {
    if (connection == nullptr) {
        throw std::invalid_argument("Connection must not be null");
    }
    if (capacity < 0) {
        throw std::invalid_argument("Worker capacity must be nonnegative");
    }
    auto curr_connection = connections_.find(connection);
    if (curr_connection == connections_.end() || curr_connection->second.has_value()) {
        return false;
    }

    auto [entry, registered] = byWorkerId_.try_emplace(
        worker_id, WorkerState{worker_id, connection, static_cast<std::size_t>(capacity), {}, {}, {}, {}}
    );
    if (!registered) {
        return false;
    }
    connections_[connection] = worker_id;
    nlohmann::json json = RegisterWorkerAck {
        worker_id,
        capacity
    };
    connection->send(json.dump());
    ready_workers_.insert(worker_id);
    dispatch_tasks();
    return true;
}

void Master::dispatch_tasks() {
    advance_state();
    if (state_ == MasterState::COMPLETE) {
        return;
    }
    for (auto it = ready_workers_.begin(); it != ready_workers_.end() && task_queue_.size() != 0; ) {
        const auto& worker = byWorkerId_.find(*it);
        if (worker != byWorkerId_.end()) {
            size_t max_iters = task_queue_.size();
            int current_work = worker->second.pending.size() + worker->second.current_work.size();
            for (size_t _ = 0; _ < max_iters && current_work < worker->second.capacity; _++) {
                if (!should_assign(task_queue_.front())) {
                    task_queue_.pop_front();
                    continue;
                }
                assign_task(worker->second);
                current_work = worker->second.pending.size() + worker->second.current_work.size();
                if (should_assign(task_queue_.front())) {
                    task_queue_.push_back(task_queue_.front());
                }
                task_queue_.pop_front();
            }
            if (current_work == worker->second.capacity) {
                it = ready_workers_.erase(it);
            } else {
                ++it;
            }
        }
    }
}
void Master::handle_task_timeout(const std::string& attempt_id, const std::string& task_id) {
    std::cout<<"Handling attempt timeout for " << attempt_id <<std::endl;

    auto entry = attempt_state_.find(attempt_id);
    if (entry == attempt_state_.end()) {
        std::cerr << "Handling attempt timeout failed because attempt doesn't exist" <<std::endl;
        return;
    }
    AttemptState& attempt = entry->second;
    if (state_ == MasterState::COMPLETE) {
        return;
    }

    const auto worker = byWorkerId_.find(attempt.worker_id);
    if (worker != byWorkerId_.end() && worker->second.connection == attempt.connection) {
        const auto assignment = worker->second.pending.find(task_id);
        if (assignment != worker->second.pending.end() && assignment->second == attempt.attempt) {
            if (attempt.retry < MAX_RETRIES_) {
                if (completed_tasks_.count(task_id)) {
                    auto timer = std::make_shared<boost::asio::steady_timer>(io_);
                    timer->expires_after(std::chrono::seconds(1));
                    timer->async_wait([this, task_id, attempt_id]
                        (const boost::system::error_code& ec) {
                        if (!ec) {
                            handle_task_timeout(attempt_id, task_id);
                        }
                    });
                    attempt.timer = std::move(timer);
                    attempt.retry++;
                    return;
                }
                assign_task(attempt, task_id);
                std::cout << "Retrying attempt " << attempt_id << std::endl;
            } else {
                attempt.connection->close();
            }
            return;
        }
    }

    std::cerr << "Handling attempt timeout failed because worker doesn't exist or task was not sent to worker."
        << " Deleting attempt state and requeueing task." << std::endl;
    attempt_state_.erase(entry);
    const auto task = byTaskId_.find(task_id);
    if (task != byTaskId_.end()) {
        bool was_in_queue = should_assign(task_id);
        --task->second.state.assigned;
        if (!was_in_queue && should_assign(task_id)) {
            task_queue_.push_back(task_id);
            dispatch_tasks();
        }
    }
}

void Master::async_terminate(std::shared_ptr<boost::process::v2::process> child,
    std::function<void(boost::system::error_code)> on_complete) {
        if (::kill(child->id(), SIGKILL) == -1) {
            const int signal_error = errno;
            if (signal_error != ESRCH) {
                on_complete(boost::system::error_code{
                    signal_error, boost::system::generic_category()
                });
                return;
            }
        }
        wait_for_worker_exit(std::move(child), on_complete);
    }

void Master::handle_disconnect(std::shared_ptr<map_reduce::Connection> connection) {
    auto entry = connections_.find(connection);
    if (entry == connections_.end()) {
        return;
    }
    std::optional<std::string> worker_id = entry->second;
    if (worker_id.has_value()) {
        std::string id = *(worker_id);
        std::cout<<"Disconnecting from worker " << *(worker_id) << std::endl;
        for (const auto& task_id : byWorkerId_[id].assigned_tasks) {
            auto task = byTaskId_.find(task_id);
            if (task == byTaskId_.end()) {
                std::cerr << "Task assigned to worker " << *(worker_id)
                    << " doesn't exist" << std::endl;
            } else {
                task->second.state.workers.erase(*(worker_id));
            }
        }
        for (const auto& [task_id, attempt_number] : byWorkerId_[id].current_work) {
            auto task = byTaskId_.find(task_id);
            if (task == byTaskId_.end()) {
                std::cerr << "Task assigned to worker " << *(worker_id)
                    << " doesn't exist" << std::endl;
            } else {
                bool task_was_queued = should_assign(task_id);
                --task->second.state.assigned;
                if (!task_was_queued && should_assign(task_id)) {
                    task_queue_.push_back(task_id);
                }
            }
        }
        for (const auto& [task_id, attempt_number] : byWorkerId_[id].pending) {
            const std::string attempt_id = make_attempt_id(task_id, attempt_number);
            auto attempt = attempt_state_.find(attempt_id);
            if (attempt != attempt_state_.end()) {
                if (attempt->second.timer != nullptr) {
                    attempt->second.timer->cancel();
                }
                attempt_state_.erase(attempt_id);
            } else {
                std::cerr<< "Attempt " << attempt_id << " assigned to worker " << *(worker_id)
                    << " does not exist" << std::endl;
            }
            auto task = byTaskId_.find(task_id);
            if (task == byTaskId_.end()) {
                std::cerr << "Task assigned to worker " << *(worker_id)
                    << " doesn't exist" << std::endl;
            } else {
                bool task_was_queued = should_assign(task_id);
                --task->second.state.assigned;
                if (!task_was_queued && should_assign(task_id)) {
                    task_queue_.push_back(task_id);
                }
            }
        }
        ready_workers_.erase(id);
    }
    connections_.erase(entry);
    if (state_ == MasterState::COMPLETE && connections_.empty()) {
        shutdown_timer_.cancel();
    }
    const auto process = worker_id ? processes_.find(*worker_id) : processes_.end();
    if (process != processes_.end()) {
        async_terminate(process->second, [this, worker_id](boost::system::error_code ec) {
            if (ec) {
                std::cerr << "Failed to clean up worker " << *worker_id
                      << " (" << ec.message() << ")\n";
            } else {
                try {
                    processes_.erase(*worker_id);
                    byWorkerId_.erase(*(worker_id));
                    if (state_ == MasterState::COMPLETE) {
                        return;
                    }
                    launch_worker(*worker_id, worker_binary_, worker_capacity_);
                } catch (const boost::system::system_error& error) {
                    std::cerr << "Failed to restart worker " << *worker_id << " from " << worker_binary_
                            << " (" << error.what() << ")\n";
                }
            }
        });
    } else if (worker_id) {
        byWorkerId_.erase(*(worker_id));
    }
    dispatch_tasks();
}

void Master::handle_assign_task_response(const std::shared_ptr<Connection>& connection,
                                         const json& message) {
    try {
        AssignTaskResponse response {};
        message.get_to(response);
        AssignTaskStatus status = response.status;
        const auto worker_id = response.worker_id;
        const auto task_id = response.identity.task_id;
        const int attempt = response.identity.attempt;
        const std::optional<int> acked_attempt = response.stored_attempt;
        const std::string attempt_id = make_attempt_id(task_id, attempt);
        std::cout << "Recieved assign task response for attempt " << attempt_id << std::endl;

        auto task = byTaskId_.find(task_id);
        if (task == byTaskId_.end()) {
            std::cerr << "Failed to handle assign task response because task " << task_id
                << " does not exist." << std::endl;
            return;
        }
        auto curr_attempt = attempt_state_.find(attempt_id);
        if (curr_attempt == attempt_state_.end()) {
            std::cerr << "Failed to handle assign task response for " << attempt_id
                << " because the attempt id does not exist" << std::endl;
            return;
        }
        AttemptState attempt_state = curr_attempt->second;

        if (attempt_state.worker_id != worker_id) {
            std::cerr << "Failed to handle assign task response for " << attempt_id
                << " because the worker ID was unexpected. Expected worker id: "
                << attempt_state.worker_id <<". Actual: " << worker_id << std::endl;
            return;
        }
        auto stored_worker = byWorkerId_.find(worker_id);
        if (stored_worker == byWorkerId_.end()) {
            std::cerr<< "Failed to parse assign task response because worker " << worker_id << " does not "
            << "exist"<<std::endl;
            return;
        }
        if (stored_worker->second.connection != connection || attempt_state.connection != connection) {
            std::cerr<< "Failed to parse assign task response because message was sent on wrong connection"
            <<std::endl;
            return;
        }
        auto stored_pending_task = stored_worker->second.pending.find(task_id);
        if (stored_pending_task == stored_worker->second.pending.end() || stored_pending_task->second != attempt) {
            std::cerr<< "Failed to parse assign task response because " << task_id << " was not "
            << "assigned to " <<worker_id <<std::endl;
            return;
        }
        if (status == AssignTaskStatus::ATTEMPT_CONFLICT) {
            std::cerr << "Worker " << worker_id << " rejected task " << task_id
                      << " attempt " << attempt << " (stored attempt "
                      << acked_attempt.value() << ")\n";
            connection->close();
            return;
        }
        if (status != AssignTaskStatus::SUCCESS && status != AssignTaskStatus::BUSY
            && status != AssignTaskStatus::UNKNOWN_FAILURE) {
            throw std::invalid_argument("Unrecognized assign task response status");
        }
        if (status == AssignTaskStatus::SUCCESS) {
            stored_worker->second.current_work.emplace(task_id, attempt);
        }
        attempt_state.timer->cancel();
        stored_worker->second.pending.erase(task_id);
        attempt_state_.erase(attempt_id);
        if (status == AssignTaskStatus::BUSY) {
            bool was_in_queue = should_assign(task_id);
            --task->second.state.assigned;
            task->second.state.workers.erase(worker_id);
            stored_worker->second.assigned_tasks.erase(task_id);
            if (!was_in_queue && should_assign(task_id)) {
                task_queue_.push_back(task_id);
            }
            dispatch_tasks();
        } else if (status == AssignTaskStatus::UNKNOWN_FAILURE) {
            std::cout<< "Assign task for " << task_id << " failed" << std::endl;
            const auto expected_path = output_root_ / task_id;
            ++task->second.state.failures;
            --task->second.state.assigned;
            if (fs::is_directory(expected_path)) {
                if (completed_tasks_.insert(task_id).second) {
                    broadcast_task_completion(task->second);
                    num_completed_tasks_++;
                    task->second.state.workers.clear();
                    failed_tasks_.erase(task_id);
                }
            } else if (!completed_tasks_.count(task_id) && task->second.state.failures == MAX_CONCURRENT_WORKERS) {
                failed_tasks_.insert(task_id);
            }
        }
        if (stored_worker->second.current_work.size() + stored_worker->second.pending.size() < stored_worker->second.capacity) {
            ready_workers_.insert(worker_id);
            dispatch_tasks();
        }
    } catch (const fs::filesystem_error&) {
        throw;
    } catch (...) {
        std::cerr << "Failed to parse assign task response: " << message.dump() << std::endl;
        throw;
    }
}

void Master::handle_task_update(const std::shared_ptr<map_reduce::Connection>& connection, const nlohmann::json& message) {
    TaskUpdate update;
    message.get_to(update);
    std::cout<< "Recieved task update from worker " << update.worker_id << " for task " << update.identity.task_id
        << " attempt " << update.identity.attempt << std::endl;
    auto task = byTaskId_.find(update.identity.task_id);
    if (task == byTaskId_.end()) {
        std::cerr << "Handle task update failed because task " << update.identity.task_id
            << " does not exist" << std::endl;
        connection->close();
        return;
    }
    auto worker_state = byWorkerId_.find(update.worker_id);
    if (worker_state == byWorkerId_.end()) {
        std::cerr << "Handle task update failed because worker " << update.worker_id << " doesn't exist" << std::endl;
        connection->close();
        return;
    }
    if (connection != worker_state->second.connection) {
        std::cerr << "Handle task update failed because worker " << update.worker_id << " has different connection" << std::endl;
        connection->close();
        return;
    }
    if (update.status == TaskStatus::SUCCESS || update.status == TaskStatus::ALREADY_COMMITTED) {
        if (!update.output_path.has_value()) {
            std::cerr << "Handle task update failed because successful update did not specify output path" << std::endl;
            return;
        }
        const auto expected_path = output_root_ / update.identity.task_id;
        if (expected_path != *update.output_path) {
            std::cerr << "Output path was " << *update.output_path << " but was expected to be "
                << expected_path << std::endl;
            handle_task_failure(task->second, worker_state->second);
            dispatch_tasks();
            return;
        }
        const boost::filesystem::path path(*update.output_path);
        if (!fs::is_directory(path)) {
            std::cerr << "Handle task update failed because output path does not exist" << std::endl;
            handle_task_failure(task->second, worker_state->second);
            dispatch_tasks();
            return;
        }
        if (completed_tasks_.insert(update.identity.task_id).second) {
            broadcast_task_completion(task->second);
            ++num_completed_tasks_;
            task->second.state.workers.clear();
            failed_tasks_.erase(update.identity.task_id);
        }
        auto stored_task_attempt = worker_state->second.current_work.find(update.identity.task_id);
        if (stored_task_attempt == worker_state->second.current_work.end()) {
            std::cout << "Warning: Task " << update.identity.task_id << " was not assigned to worker "
                << update.worker_id << std::endl;
        } else {
            if (stored_task_attempt->second != update.identity.attempt) {
                std::cout << "Warning: Attempt given to worker " << update.worker_id << " was " << stored_task_attempt->second
                << " but " << update.identity.attempt << " was recieved" << std::endl; 
            }
            worker_state->second.current_work.erase(stored_task_attempt);
            worker_state->second.assigned_tasks.erase(update.identity.task_id);
            worker_state->second.finished.push_back(update.identity.task_id);
            ready_workers_.insert(update.worker_id);
            task->second.state.assigned--;
        }
    } else {
        handle_task_failure(task->second, worker_state->second);
    }
    dispatch_tasks();
}

void Master::handle_task_failure(Task& task, WorkerState& worker) {
    std::cout<< "Handling attempt failure for " << task.task_id  << std::endl;
    if (worker.current_work.erase(task.task_id) == 0) {
        return;
    }
    ++task.state.failures;
    --task.state.assigned;
    const auto expected_path = output_root_ / task.task_id;
    if (fs::is_directory(expected_path)) {
        if (completed_tasks_.insert(task.task_id).second) {
            broadcast_task_completion(task);
            num_completed_tasks_++;
            task.state.workers.clear();
            failed_tasks_.erase(task.task_id);
        }
    } else if (!completed_tasks_.count(task.task_id) && task.state.failures == MAX_CONCURRENT_WORKERS) {
        failed_tasks_.insert(task.task_id);
    }
    ready_workers_.insert(worker.worker_id);
}

void Master::broadcast_task_completion(Task& task) {
    std::cout << "Broadcasting task " << task.task_id << " completion" << std::endl;
    json cancel_request = CancelTaskRequest {
            task.task_id
    };
    for (const auto& worker_id : task.state.workers) {
        auto worker = byWorkerId_.find(worker_id);
        if (worker == byWorkerId_.end()) {
            std::cout << "Worker " << worker_id <<" for completed task does not exist" << std::endl;
            continue;
        }
        if (worker->second.pending.count(task.task_id) || worker->second.current_work.count(task.task_id)) {
            worker->second.connection->send(cancel_request.dump());
        }
    }
}

void Master::parse_message(const std::shared_ptr<Connection>& connection, std::string_view data) {
    try {
        if (state_ == MasterState::COMPLETE) {
            return;
        }
        const json j = json::parse(data);
        const MessageType type = read_message_type(j);
        if (type == MessageType::RegisterWorker) {
            const auto registration = j.get<RegisterWorker>();
            std::cout << "RECEIVED WORKER REGISTER FROM " << registration.worker_id
                      << " WITH CAPACITY " << registration.capacity << std::endl;
            register_worker(registration.worker_id, registration.capacity, connection);
        } else if (type == MessageType::AssignTaskResponse) {
            handle_assign_task_response(connection, j);
        } else if (type == MessageType::TaskUpdate) {
            handle_task_update(connection, j);
        } else {
            throw std::invalid_argument("Unexpected message type received by master");
        }
    } catch (const json::parse_error& error) {
        std::cerr << "parse error at byte " << error.byte << '\n';
        throw;
    } catch (const fs::filesystem_error&) {
        throw;
    } catch (const std::exception& error) {
        std::cerr << "Runtime error: " << error.what() << '\n';
        throw;
    }
}

void Master::assign_task(AttemptState& attempt, const std::string& task_id) {
    const Task& task = byTaskId_.at(task_id);
    AssignTaskRequest request{{task.task_id, attempt.attempt}, {}};
    if (task.type == TaskType::Map) {
        request.assignment = MapAssignment{file_path, task.offset.value(), task.end_offset.value()};
    } else {
        request.assignment = ReduceAssignment{task.reduce_partition.value(), task.map_tasks.value()};
    }
    const auto attempt_id = make_attempt_id(task_id, attempt.attempt);

    auto timer = std::make_shared<boost::asio::steady_timer>(io_);
    timer->expires_after(std::chrono::seconds(1));
    timer->async_wait([this, task_id, attempt_id]
        (const boost::system::error_code& ec) {
        if (!ec) {
            handle_task_timeout(attempt_id, task_id);
        }
    });
    attempt.connection->send(json(request).dump());
    attempt.timer = std::move(timer);
    attempt.retry++;
}

void Master::assign_task(WorkerState& worker) {
    const auto& task_id = task_queue_.front();
    std::cout << "Assigning task " << task_id << " to worker " << worker.worker_id << std::endl;
    if (worker.pending.count(task_id) != 0) {
        std::cout << "Failed to assign task because worker " << worker.worker_id
            << " has already been assigned this task" << std::endl;
        return;
    }

    TaskState& task_state = byTaskId_.at(task_id).state;
    if (task_state.workers.count(worker.worker_id)) {
        std::cout << "Failed to assign task because worker " << worker.worker_id
            << " has already been assigned this task" << std::endl;
        return;
    }
    const int attempt = ++task_state.attempt;
    const auto attempt_id = make_attempt_id(task_id, attempt);
    auto [entry, inserted] = attempt_state_.try_emplace(
        attempt_id, AttemptState{nullptr, worker.connection, 0, attempt, worker.worker_id});
    if (!inserted) {
        throw std::logic_error("Attempt already exists: " + attempt_id);
    }

    try {
        worker.pending.emplace(task_id, attempt);
        task_state.workers.insert(worker.worker_id);
        worker.assigned_tasks.insert(task_id);
        assign_task(entry->second, task_id);
    } catch (...) {
        worker.pending.erase(task_id);
        attempt_state_.erase(entry);
        task_state.workers.erase(worker.worker_id);
        worker.assigned_tasks.erase(task_id);
        throw;
    }
    ++task_state.assigned;
}

void Master::launch_worker(const std::string& worker_id,
                           const boost::filesystem::path& worker_binary, int worker_capacity) {
    const auto port = acceptor_.local_endpoint().port();
    const std::string port_text = std::to_string(port);
    const std::string capacity_text = std::to_string(worker_capacity);
    const std::string partitions_text = std::to_string(num_partitions_);
    const std::string output_root_text = output_root_.string();
    std::initializer_list<bp::basic_string_view<char>> args = {
        "worker",
        "--master-host", "127.0.0.1",
        "--master-port", port_text,
        "--worker-id", worker_id,
        "--capacity", capacity_text,
        "--num-partitions", partitions_text,
        "--output-root", output_root_text,
    };

    auto process = std::make_shared<bp::process>(io_.get_executor(), worker_binary, args);
    processes_.emplace(worker_id, std::move(process));
}

void Master::begin_accepting() {
    auto pending_socket = std::make_shared<tcp::socket>(io_);
    acceptor_.async_accept(
        *pending_socket,
        [this, pending_socket](const boost::system::error_code& error) {
            if (state_ == MasterState::COMPLETE) {
                return;
            }
            if (error == net::error::operation_aborted) {
                return;
            }
            if (!error) {
                auto connection = std::make_shared<Connection>(
                    std::move(*pending_socket),
                    [this](std::shared_ptr<Connection> connection, std::string_view data) {
                        parse_message(connection, data);
                    },
                    [this](std::shared_ptr<Connection> connection) {
                        handle_disconnect(connection);
                    }
                );
                connections_[connection] = std::nullopt;
                connection->start();
            }
            begin_accepting();
        }
    );
}

void Master::execute(const fs::path& output_root, std::uint16_t listen_port) {
    if (acceptor_.is_open()) {
        throw std::logic_error("Master has already started");
    }

    tcp::acceptor listener(io_, tcp::endpoint(tcp::v4(), listen_port));
    output_root_ = create_output_root(output_root);
    acceptor_ = std::move(listener);
    begin_accepting();
    if (mode_ == ExecutionMode::LOCAL){
        for (int i = 0; i < num_workers_; i++) {
            launch_worker("worker-" + std::to_string(i), worker_binary_, worker_capacity_);
        }
    }
}
