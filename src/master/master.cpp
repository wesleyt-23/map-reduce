#include "src/master/master.h"

#include "src/connection/connection.h"
#include "src/rpc/rpc.h"

#include <boost/filesystem/operations.hpp>
#include <nlohmann/json.hpp>

#include <algorithm>
#include <chrono>
#include <initializer_list>
#include <iostream>
#include <stdexcept>
#include <utility>

namespace net = boost::asio;
namespace bp = boost::process::v2;
using map_reduce::Connection;
using net::ip::tcp;
using nlohmann::json;

namespace {

std::uintmax_t count_map_tasks(std::uintmax_t file_size, std::uintmax_t split_bytes) {
    if (split_bytes == 0) {
        throw std::invalid_argument("Map split size must be positive");
    }
    return file_size / split_bytes + (file_size % split_bytes != 0);
}

}  // namespace

Master::Master(net::io_context& io, const std::string& input_path,
               std::uintmax_t split_bytes, int num_partitions,
                int num_workers)
    : io_(io),
      acceptor_(io),
      map_size(split_bytes),
      file_path(input_path),
      file_size_(boost::filesystem::file_size(file_path)),
      num_map_tasks_(count_map_tasks(file_size_, map_size)),
      num_partitions_(num_partitions),
      num_workers_(num_workers) {
    if (num_partitions_ <= 0) {
        throw std::invalid_argument("Partition count must be positive");
    }
    create_tasks();
}

uint16_t Master::listening_port() const {
    return acceptor_.local_endpoint().port();
}

std::size_t Master::pending_map_task_count() const noexcept {
    return map_tasks_.size();
}

const Master::MapTask* Master::find_map_task(const std::string& task_id) const {
    const auto task = byTaskId_.find(task_id);
    return task == byTaskId_.end() ? nullptr : &task->second;
}

const Master::WorkerState* Master::find_worker_state(const std::string& worker_id) const {
    const auto state = byWorkerId_.find(worker_id);
    return state == byWorkerId_.end() ? nullptr : &state->second;
}

void Master::create_tasks() {
    for (std::uintmax_t i = 0; i < num_map_tasks_; ++i) {
        std::string task_id = "map_task_" + std::to_string(i);
        const auto offset = map_size * i;
        const auto end_offset = offset + std::min(map_size, file_size_ - offset);
        byTaskId_.emplace(task_id, MapTask{task_id, offset, end_offset});
        map_tasks_.push_back(std::move(task_id));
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
        worker_id, WorkerState{worker_id, connection, static_cast<std::size_t>(capacity), {}, {}, {}}
    );
    if (!registered) {
        return false;
    }
    connections_[connection] = worker_id;
    ready_workers_.insert(worker_id);
    dispatch_map_tasks();
    return true;
}

void Master::dispatch_map_tasks() {
    for (auto it = ready_workers_.begin(); it != ready_workers_.end() && map_tasks_.size() != 0; ) {
        const auto& worker = byWorkerId_.find(*it);
        if (worker != byWorkerId_.end()) {
            int current_work = worker->second.pending.size() + worker->second.current_work.size();
            for (int i = current_work; i < worker->second.capacity && map_tasks_.size() != 0; i++) {
                assign_task(worker->second);
            }
            int assigned_work = worker->second.pending.size() + worker->second.current_work.size();
            if (assigned_work == worker->second.capacity) {
                it = ready_workers_.erase(it);
            } else {
                ++it;
            }
        }
    }
}
void Master::handle_task_timeout(const std::string& task_id, const std::string& worker_id, int attempt,
    const std::shared_ptr<map_reduce::Connection>& connection) {
    const auto pending = pending_tasks_.find(task_id);
    if (pending == pending_tasks_.end()) {
        return;
    }
    const auto task_attempt = attempts_by_id_.find(task_id);
    if (task_attempt == attempts_by_id_.end() || attempt != task_attempt->second) {
        return;
    }

    const auto worker = byWorkerId_.find(worker_id);
    if (worker != byWorkerId_.end()) {
        const auto assignment = worker->second.pending.find(task_id);
        if (assignment != worker->second.pending.end() && assignment->second == attempt && task_retries_[task_id] < MAX_RETRIES_) {
            assign_task(task_id, worker->second, attempt);
            return;
        }
    }
    if (task_retries_[task_id] >= MAX_RETRIES_) {
        connection->close();
        return;
    }

    task_retries_.erase(task_id);
    map_tasks_.push_back(task_id);
    pending_tasks_.erase(pending);
    if (worker != byWorkerId_.end()) { 
        worker->second.pending.erase(task_id);
    }
}

void Master::handle_disconnect(std::shared_ptr<map_reduce::Connection> connection) {
    auto entry = connections_.find(connection);
    if (entry == connections_.end()) {
        return;
    }
    std::optional<std::string> worker_id = entry->second;
    if (worker_id.has_value()) {
        std::string id = *(worker_id);
        for (const std::string task_id : byWorkerId_[id].current_work) {
            map_tasks_.push_back(task_id);
        }
        for (const auto pair : byWorkerId_[id].pending) {
            auto task_attempt = attempts_by_id_.find(pair.first);
            if (task_attempt != attempts_by_id_.end() && task_attempt->second == pair.second) {
                pending_tasks_[pair.first]->cancel();
                pending_tasks_.erase(pair.first);
                map_tasks_.push_back(pair.first);
                task_retries_.erase(pair.first);
            }
        }
        byWorkerId_.erase(id);
        ready_workers_.erase(id);
    }
    connections_.erase(connection);
    dispatch_map_tasks();
}

void Master::handle_assign_task_response(const std::shared_ptr<Connection>& connection,
                                         const json& message) {
    try {
        AssignTaskStatus status = message.at("status");
        const auto worker_id = message.at("worker_id");
        const auto task_id = message.at("task_id");
        const int attempt = message.at("attempt");

        auto pending_task = pending_tasks_.find(task_id);
        if (pending_task == pending_tasks_.end()) {
            std::cerr << "Failed to parse assign task response because " << task_id << " was not "
            << "a pending task"<<std::endl;
            return;
        }
        auto stored_attempt = attempts_by_id_.find(task_id);
        if (stored_attempt == attempts_by_id_.end()) {
            std::cerr<< "Failed to parse assign task response because " << task_id << " does not "
            << "have an attempt number"<<std::endl;
            return;
        }
        if (stored_attempt->second != attempt) {
            std::cerr<< "Failed to parse assign task response because " << task_id << " has expected "
            << "attempt "<< stored_attempt->second <<" but request had " <<attempt <<std::endl;
            return;
        }
        auto stored_worker = byWorkerId_.find(worker_id);
        if (stored_worker == byWorkerId_.end()) {
            std::cerr<< "Failed to parse assign task response because worker " << worker_id << " does not "
            << "exist"<<std::endl;
            return;
        }
        if (stored_worker->second.connection != connection) {
            std::cerr<< "Failed to parse assign task response because message was sent on wrong connection"
            <<std::endl;
            return;
        }
        auto stored_pending_task = stored_worker->second.pending.find(task_id);
        if (stored_pending_task == stored_worker->second.pending.end()) {
            std::cerr<< "Failed to parse assign task response because " << task_id << " was not "
            << "assigned to " <<worker_id <<std::endl;
            return;
        }
        if (status == AssignTaskStatus::ATTEMPT_CONFLICT) {
            std::cerr << "Worker " << worker_id << " rejected task " << task_id
                      << " attempt " << attempt << " (stored attempt "
                      << message.value("stored_attempt", json(nullptr)) << ")\n";
            connection->close();
            return;
        }
        pending_task->second->cancel();
        stored_worker->second.pending.erase(task_id);
        pending_tasks_.erase(pending_task);
        task_retries_.erase(task_id);
        if (status == AssignTaskStatus::BUSY) {
            map_tasks_.push_back(task_id);
            dispatch_map_tasks();
        } else if (status == AssignTaskStatus::SUCCESS) {
            stored_worker->second.current_work.insert(task_id);
        } else if (status == AssignTaskStatus::UNKNOWN_FAILURE) {
            failed_map_tasks_.insert(task_id);
        }
        if (stored_worker->second.current_work.size() + stored_worker->second.pending.size() < stored_worker->second.capacity) {
            ready_workers_.insert(worker_id);
            dispatch_map_tasks();
        }
    } catch (...) {
        std::cerr<< "Failed to parse assign task response: " << message.dump() << std::endl;
    }
}

void Master::parse_message(const std::shared_ptr<Connection>& connection, std::string_view data) {
    try {
        const json j = json::parse(data);
        if (!j.contains("message_type")) {
            throw std::runtime_error("invalid message");
        }
        const MessageType type = j["message_type"];
        if (type == MessageType::RegisterWorker) {
            const auto& worker_id = j.at("worker_id").get_ref<const std::string&>();
            const int capacity = j.at("capacity").get<int>();
            std::cout << "RECEIVED WORKER REGISTER FROM " << j["worker_id"]
                      << " WITH CAPACITY " << capacity << std::endl;
            register_worker(worker_id, capacity, connection);
        } else if (type == MessageType::AssignTaskResponse) {
            handle_assign_task_response(connection, j);
        }
    } catch (const json::parse_error& error) {
        std::cerr << "parse error at byte " << error.byte << '\n';
    } catch (const std::exception& error) {
        std::cerr << "Runtime error: " << error.what() << '\n';
    }
}

void Master::assign_task(const std::string& task_id, WorkerState& worker, int attempt) {
    const MapTask& task = byTaskId_.at(task_id);
    const json request = {
        {"message_type", MessageType::AssignTaskRequest},
        {"task_type", TaskType::Map},
        {"attempt", attempt},
        {"location", file_path},
        {"offset", task.offset},
        {"end_offset", task.end_offset},
        {"task_id", task.task_id},
        {"partition_count", num_partitions_},
    };
    worker.connection->send(request.dump());

    auto timer = std::make_shared<boost::asio::steady_timer>(io_);
    timer->expires_after(std::chrono::seconds(1));
    timer->async_wait([this, task_id, worker_id = worker.worker_id, attempt, connection = worker.connection]
        (const boost::system::error_code& ec) {
        if (!ec) {
            handle_task_timeout(task_id, worker_id, attempt, connection);
        }
    });
    worker.pending[task_id] = attempt;
    pending_tasks_[task_id] = std::move(timer);
    task_retries_[task_id]++;
}

void Master::assign_task(WorkerState& worker) {
    const auto& task_id = map_tasks_.front();
    const int attempt = ++attempts_by_id_[task_id];
    assign_task(task_id, worker, attempt);
    map_tasks_.pop_front();
}

void Master::launch_worker(const std::string& worker_id,
                           const boost::filesystem::path& worker_binary, int worker_capacity) {
    const auto port = acceptor_.local_endpoint().port();
    const std::string port_text = std::to_string(port);
    const std::string capacity_text = std::to_string(worker_capacity);
    std::initializer_list<bp::basic_string_view<char>> args = {
        "--master-host", "127.0.0.1",
        "--master-port", port_text,
        "--worker-id", worker_id,
        "--capacity", capacity_text,
    };

    auto process = std::make_shared<bp::process>(io_.get_executor(), worker_binary, args);
    processes_.emplace(worker_id, std::move(process));
}

void Master::begin_accepting() {
    auto pending_socket = std::make_shared<tcp::socket>(io_);
    acceptor_.async_accept(
        *pending_socket,
        [this, pending_socket](const boost::system::error_code& error) {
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

void Master::execute(const boost::filesystem::path& worker_binary, int worker_capacity) {
    if (worker_capacity < 0) {
        throw std::invalid_argument("Worker capacity must be nonnegative");
    }
    if (acceptor_.is_open()) {
        throw std::logic_error("Master has already started");
    }

    acceptor_ = tcp::acceptor(io_, tcp::endpoint(tcp::v4(), 0));
    begin_accepting();
    for (int i = 0; i < num_workers_; i++) {
        launch_worker("worker-" + std::to_string(i), worker_binary, worker_capacity);
    }
}
