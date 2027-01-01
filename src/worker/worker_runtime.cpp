#include "src/worker/worker_runtime.h"

#include "src/connection/connection.h"
#include "src/rpc/rpc.h"

#include <boost/asio/connect.hpp>
#include <boost/asio/ip/tcp.hpp>
#include <boost/filesystem/operations.hpp>
#include <nlohmann/json.hpp>

#include <exception>
#include <iostream>
#include <optional>
#include <stdexcept>
#include <fstream>
#include <limits>
#include <utility>
#include <atomic>

namespace net = boost::asio;
using net::ip::tcp;
using nlohmann::json;

namespace {

Task make_queued_task(const AssignTaskRequest& request, int num_partitions) {
    const auto& [task_id, attempt] = request.identity;
    if (const auto* map = std::get_if<MapAssignment>(&request.assignment)) {
        return {
            task_id, attempt, TaskType::Map, map->location,
            std::nullopt, map->offset, map->end_offset, std::nullopt
        };
    }
    auto reduce = std::get<ReduceAssignment>(request.assignment);
    const int partition = reduce.partition;
    std::vector<std::string> map_tasks = std::move(reduce.map_tasks);
    if (partition >= num_partitions) {
        throw std::invalid_argument("Reduce partition is outside the configured range");
    }
    // Empty input produces no map tasks. Each reducer still publishes its empty partition.
    return {task_id, attempt, TaskType::Reduce, std::nullopt, partition, std::nullopt, std::nullopt, map_tasks};
}

}  // namespace


WorkerRuntime::WorkerRuntime(MapFunction map, ReduceFunction reduce, std::string master_host,
                             unsigned short master_port, std::string worker_id, int capacity,
                             int num_partitions, boost::filesystem::path output_root,
                             std::size_t buffer_threshold)
    : map_(std::move(map)),
      reduce_(std::move(reduce)),
      master_host_(std::move(master_host)),
      master_port_(master_port),
      worker_id_(std::move(worker_id)),
      capacity_(capacity),
      num_partitions_(num_partitions),
      output_root_(std::move(output_root)),
      queue_(capacity_),
      buffer_threshold_(buffer_threshold) {
    if (capacity_ < 0) {
        throw std::invalid_argument("Worker capacity must be nonnegative");
    }
    if (num_partitions_ <= 0) {
        throw std::invalid_argument("Partition count must be positive");
    }
    if (output_root_.empty()) {
        throw std::invalid_argument("Output root must not be empty");
    }
    timer_ = std::make_shared<boost::asio::steady_timer>(io_);
}

void WorkerRuntime::run() {
    tcp::resolver resolver(io_);
    tcp::socket socket(io_);
    constexpr int max_attempts = 5;
    auto delay = std::chrono::milliseconds(500);

    for (int attempt = 1; attempt <= max_attempts; ++attempt) {
        try {
            auto endpoints = resolver.resolve(
                master_host_,
                std::to_string(master_port_)
            );

            net::connect(socket, endpoints);
            break;

        } catch (const boost::system::system_error& error) {
            if (attempt == max_attempts) {
                throw;
            }

            std::cerr << "Connection failed: "
                    << error.what() << std::endl;

            std::this_thread::sleep_for(delay);
            delay *= 2;
        }
    }

    connection_ = std::make_shared<map_reduce::Connection>(
        std::move(socket),
        [this](std::shared_ptr<map_reduce::Connection> connection, std::string_view data) {
            parse_message(connection, data);
        },
        [this](std::shared_ptr<map_reduce::Connection> connection) {
            timer_->cancel();
            queue_.shutdown();
        }
    );
    socket_thread_ = std::thread(&WorkerRuntime::monitor_socket, this);

    for (int i = 0; i < 2; i++) {
        workers_.emplace_back(&WorkerRuntime::worker_thread, this);
    }

    socket_thread_.join();
    for (auto& worker : workers_) {
        worker.join();
    }
}

bool WorkerRuntime::worker_failed() {
    return failed_;
}

void WorkerRuntime::monitor_socket() {
    connection_->start();
    register_worker();
    io_.run();
}
void WorkerRuntime::register_worker() {
    const json registration = RegisterWorker{worker_id_, capacity_};
    timer_->expires_after(std::chrono::seconds(5));
    timer_->async_wait([this](const boost::system::error_code& ec) {
        if (!ec) {
            if (!is_connected_) {
                connection_->close();
            }
        }
    });
    connection_->send(registration.dump());
}

void WorkerRuntime::worker_thread() {
    while (true) {
        try {
            auto nextTask = queue_.poll();
            if (nextTask == nullptr) {
                return;
            }
            TaskUpdate update = {
                {nextTask->task_id, nextTask->attempt},
                TaskStatus::FAILURE,
                worker_id_,
                std::nullopt,
                std::nullopt
            };
            try {
                std::pair<bool, std::string> res =
                    nextTask->type == TaskType::Map ?
                    execute_map_task(*nextTask) : execute_reduce_task(*nextTask);
                if (res.first) {
                    update.status = TaskStatus::SUCCESS;
                } else {
                    update.status = TaskStatus::ALREADY_COMMITTED;
                }
                update.output_path = res.second;
            } catch (std::exception& error) {
                update.error_message = error.what();
            } catch (...) {
                update.error_message = "Unknown error";
            }

            auto message = json(update).dump(
                -1, ' ', false, json::error_handler_t::replace
            );
            if (message.size() > map_reduce::Connection::max_message_size && update.error_message) {
                update.error_message.reset();
                message = json(update).dump();
            }
            net::post(io_, [connection = connection_, message = std::move(message)]() mutable {
                try {
                    connection->send(std::move(message));
                } catch (std::exception& error) {
                    std::cerr << error.what() << std::endl;
                    connection->close();
                }
            });
        } catch (std::exception& error) {
            std::cerr << error.what() << std::endl;
        }
    }
}

std::pair<bool, std::string> WorkerRuntime::execute_map_task(Task& task) {
    if (task.task_id.empty() || task.task_id == "." || task.task_id == ".." ||
        task.task_id.find_first_of("/\\") != std::string::npos ||
        task.task_id.find('\0') != std::string::npos) {
        throw std::invalid_argument("Map task ID must be a single directory name");
    }
    if (!task.location.has_value()) {
        throw std::runtime_error("Task " + task.task_id + " failed to execute because no location was specified");
    }
    if (!task.offset.has_value()) {
        throw std::runtime_error("Task " + task.task_id + " failed to execute because no offset was specified");
    }
    if (!task.end_offset.has_value()) {
        throw std::runtime_error("Task " + task.task_id + " failed to execute because no end offset was specified");
    }
    if (*task.offset > *task.end_offset) {
        throw std::runtime_error("Task " + task.task_id + " failed to execute because end offset is less than offset");
    }

    if (task.is_cancelled->load()) {
        return {false,  (output_root_ / task.task_id).string()};
    }

    std::ifstream input(*(task.location), std::ios::binary);

    if (!input.is_open()) {
        throw std::runtime_error(
            "Failed to open input file " + *task.location
        );
    }
    if (*task.end_offset > boost::filesystem::file_size(*task.location)) {
        throw std::runtime_error("Task " + task.task_id + " does not fit in the file size constraints");
    }
    if (*task.offset > 0) {
        input.seekg(*(task.offset) - 1, std::ios::beg);
        input.ignore(std::numeric_limits<std::streamsize>::max(), '\n');
    }
    if (input.bad() ||(input.fail() &&!input.eof())) {
        throw std::runtime_error("Error reading input file");
    }
    const auto attempt_name = task.task_id + ":" + std::to_string(task.attempt);
    std::string attempt_dir = (output_root_ / attempt_name).string();
    MapTaskWriter writer(num_partitions_, buffer_threshold_, task, attempt_dir);
    const Emit emit = [&writer] (std::string_view key, std::string_view value) {
        writer.emit(key, value);
    };

    std::string record;
    std::streampos pos;
    try {
        while (input.good() && (pos = input.tellg()) != -1
            && static_cast<std::uintmax_t>(pos) < *task.end_offset
            && !task.is_cancelled->load()) {
            if (!std::getline(input, record)) {
                if (input.bad() || !input.eof()) {
                    throw std::runtime_error("Failed to read input file");
                }
                break;
            }
            map_(*(task.location), record, emit);
        }
        if (pos == -1) {
            throw std:: runtime_error("Failed to read input file");
        }
    } catch (...) {
        writer.cancel();
        throw;
    }

    if (task.is_cancelled->load()) {
        writer.cancel();
        return {false,  (output_root_ / task.task_id).string()};
    }
    
    return {writer.publish(), (output_root_ / task.task_id).string()};
}

std::pair<bool, std::string> WorkerRuntime::execute_reduce_task(Task& task) {
    if (task.task_id.empty() || task.task_id == "." || task.task_id == ".." ||
        task.task_id.find_first_of("/\\") != std::string::npos ||
        task.task_id.find('\0') != std::string::npos) {
        throw std::invalid_argument("Reduce task ID must be a single directory name");
    }

    if (!task.reduce_partition.has_value()) {
        throw std::invalid_argument("Missing reduce partition");
    }

    if (task.is_cancelled->load()) {
        return {false,  (output_root_ / task.task_id).string()};
    }

    ReduceIterator it(*task.reduce_partition, num_partitions_, output_root_, task);

    const auto attempt_name = task.task_id + ":" + std::to_string(task.attempt);
    std::string attempt_dir = (output_root_ / attempt_name).string();
    ReduceTaskWriter writer(*task.reduce_partition, buffer_threshold_, attempt_dir, task);

    try {
        std::optional<std::string> key;

        Next next = [&it, &key] (std::string_view& value) {
            return it.next(*key, value);
        };
        ReduceEmit emit = [&writer, &key] (std::string_view value) {
            writer.emit(*key, value);
        };

        while ((key = it.next_key()) && !task.is_cancelled->load()) {
            reduce_(*key, next, emit);
            std::string_view ignored;
            while (!task.is_cancelled->load() && next(ignored)) {}
        }

    } catch (...) {
        writer.cancel();
        throw;
    }

    if (task.is_cancelled->load()) {
        writer.cancel();
        return {false,  (output_root_ / task.task_id).string()};
    }

    if (it.next_key() != std::nullopt) {
        writer.cancel();
        throw std::runtime_error("Reduce task failed as not all intermediate keys were processed");
    }

    return {writer.publish(), (output_root_ / task.task_id).string()};
}

void WorkerRuntime::parse_message(const std::shared_ptr<map_reduce::Connection>& connection,
                                  std::string_view data) {
    try {
        const json message = json::parse(data);
        MessageType type = read_message_type(message);

        if (!is_connected_ && type != MessageType::RegisterWorkerAck) {
            connection->close();
            return;
        }

        if (type == MessageType::RegisterWorkerAck) {
            handle_registration_ack(connection, message);
        } else if (type == MessageType::AssignTaskRequest) {
            handle_assign_task(connection, message);
        } else if (type == MessageType::CancelTaskRequest) {
            handle_cancel_task(connection, message);
        } else if (type == MessageType::JobComplete) {
            handle_job_complete(connection, message);
        } else {
            throw std::invalid_argument("Unexpected message type received by worker");
        }
    } catch (const json::parse_error& error) {
        std::cerr << "Worker " << worker_id_ << " could not parse JSON at byte " << error.byte << '\n';
        throw;
    } catch (const std::exception& error) {
        std::cerr << "Worker " << worker_id_ << " could not handle message (" << error.what() << ")\n";
        throw;
    }
}

void WorkerRuntime::handle_assign_task(const std::shared_ptr<map_reduce::Connection>& connection,
                                       const json& message) {
    try {
        const auto request = message.get<AssignTaskRequest>();
        std::cout << "WORKER " << worker_id_ << " RECEIVED TASK " << request.identity.task_id
                  << " ATTEMPT " << request.identity.attempt << std::endl;
        std::shared_ptr<Task> task = std::make_shared<Task>(make_queued_task(request, num_partitions_));
        EnqueueResult result;
        try {
            result = queue_.enqueue(task);
        } catch (const std::exception& error) {
            std::cerr << "Worker " << worker_id_ << " rejected task " << request.identity.task_id
                      << " attempt " << request.identity.attempt << " (" << error.what() << ")\n";
            result = {AssignTaskStatus::UNKNOWN_FAILURE, std::nullopt};
        }

        const json response = AssignTaskResponse {
            request.identity,
            worker_id_,
            result.status,
            result.attempt
        };
        connection->send(response.dump());
    } catch (...) {
        throw;
    }
}

void WorkerRuntime::handle_cancel_task(const std::shared_ptr<map_reduce::Connection>& connection,
                                        const json& message) {
    const auto request = message.get<CancelTaskRequest>();
    queue_.cancel_task(request.task_id);
}

void WorkerRuntime::handle_registration_ack(const std::shared_ptr<map_reduce::Connection>& connection,
                                        const json& message) {
    const auto ack = message.get<RegisterWorkerAck>();
    if (ack.worker_id == worker_id_ && ack.capacity == capacity_) {
        timer_->cancel();
        is_connected_ = true;
    }
}

void WorkerRuntime::handle_job_complete(const std::shared_ptr<map_reduce::Connection>& connection,
                                        const json& message) {
    failed_ = false;
    connection_->close();
}