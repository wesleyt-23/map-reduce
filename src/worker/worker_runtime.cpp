#include "src/worker/worker_runtime.h"

#include "src/connection/connection.h"
#include "src/rpc/rpc.h"

#include <boost/asio/connect.hpp>
#include <boost/asio/ip/tcp.hpp>
#include <nlohmann/json.hpp>

#include <cstdint>
#include <exception>
#include <iostream>
#include <limits>
#include <optional>
#include <stdexcept>
#include <utility>

namespace net = boost::asio;
using net::ip::tcp;
using nlohmann::json;

namespace {

const std::string& read_required_string(const json& message, const char* key) {
    const auto* value = message.at(key).get_ptr<const std::string*>();
    if (value == nullptr || value->empty()) {
        throw std::invalid_argument(std::string(key) + " must be a nonempty string");
    }
    return *value;
}

template <typename Integer>
Integer read_integer(const json& message, const char* key, std::uintmax_t minimum = 0) {
    const auto& value = message.at(key);
    if (!value.is_number_integer() ||
        (!value.is_number_unsigned() && value.get<json::number_integer_t>() < 0)) {
        throw std::invalid_argument(std::string(key) + " must be a nonnegative integer");
    }

    const auto number = value.get<std::uintmax_t>();
    if (number < minimum || number > static_cast<std::uintmax_t>(std::numeric_limits<Integer>::max())) {
        throw std::invalid_argument(std::string(key) + " is outside its valid range");
    }
    return static_cast<Integer>(number);
}

}  // namespace

WorkerRuntime::WorkerRuntime(MapFunction map, ReduceFunction reduce, std::string master_host,
                             unsigned short master_port, std::string worker_id, int capacity)
    : map_(std::move(map)),
      reduce_(std::move(reduce)),
      master_host_(std::move(master_host)),
      master_port_(master_port),
      worker_id_(std::move(worker_id)),
      capacity_(capacity),
      queue_(capacity_) {
    if (capacity_ < 0) {
        throw std::invalid_argument("Worker capacity must be nonnegative");
    }
}

void WorkerRuntime::run() {
    tcp::resolver resolver(io_);
    tcp::socket socket(io_);
    net::connect(socket, resolver.resolve(master_host_, std::to_string(master_port_)));

    connection_ = std::make_shared<map_reduce::Connection>(
        std::move(socket),
        [this](std::shared_ptr<map_reduce::Connection> connection, std::string_view data) {
            parse_message(connection, data);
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
void WorkerRuntime::monitor_socket() {
    connection_->start();
    register_worker();
    io_.run();
}
void WorkerRuntime::register_worker() {
    json json_message = {
        {"message_type", MessageType::RegisterWorker},
        {"worker_id", worker_id_},
        {"capacity", capacity_}
    };
    std::string message = json_message.dump();
    connection_->send(message);
}

void WorkerRuntime::worker_thread() {
    while (true) {
        try {
            Task nextTask = queue_.poll();
        } catch (std::exception& error) {
            std::cerr << error.what() << std::endl;
        }
    }
}
void WorkerRuntime::parse_message(const std::shared_ptr<map_reduce::Connection>& connection,
                                  std::string_view data) {
    try {
        const json message = json::parse(data);
        const int type = read_integer<int>(message, "message_type");
        if (type == static_cast<int>(MessageType::AssignTaskRequest)) {
            handle_assign_task(connection, message);
        }
    } catch (const json::parse_error& error) {
        std::cerr << "Worker " << worker_id_ << " could not parse JSON at byte " << error.byte << '\n';
    } catch (const std::exception& error) {
        std::cerr << "Worker " << worker_id_ << " could not handle message (" << error.what() << ")\n";
    }
}

void WorkerRuntime::handle_assign_task(const std::shared_ptr<map_reduce::Connection>& connection,
                                       const json& request) {
    const auto& task_id = read_required_string(request, "task_id");
    const int attempt = read_integer<int>(request, "attempt", 1);
    std::cout << "WORKER " << worker_id_ << " RECEIVED TASK " << task_id
              << " ATTEMPT " << attempt << std::endl;
    
    EnqueueResult result;
    try {
        const int type = read_integer<int>(request, "task_type");
        if (type == static_cast<int>(TaskType::Map)) {
            Task task {
                task_id,
                attempt,
                TaskType::Map,
                read_required_string(request, "location"),
                read_integer<int>(request, "partition_count"),
                std::nullopt,
                read_integer<std::uintmax_t>(request, "offset"),
                read_integer<std::uintmax_t>(request, "end_offset"),
            };
            result = queue_.enqueue(task);
        } else if (type == static_cast<int>(TaskType::Reduce)) {
                Task task{
                task_id,
                attempt,
                TaskType::Reduce,
                std::nullopt,
                read_integer<int>(request, "partition_count", 1),
                read_integer<int>(request, "partition"),
                std::nullopt,
                std::nullopt
            };
            result = queue_.enqueue(task);
        } else {
            throw std::runtime_error("Tasktype " + std::to_string(type) + " is invalid");
        }
    } catch (const std::exception& error) {
        std::cerr << "Worker " << worker_id_ << " rejected task " << task_id
                  << " attempt " << attempt << " (" << error.what() << ")\n";
        result = {EnqueueStatus::UNKNOWN_FAILURE, std::nullopt};
    }

    const json response = {
        {"message_type", MessageType::AssignTaskResponse},
        {"worker_id", worker_id_},
        {"task_id", task_id},
        {"attempt", attempt},
        {"status", result.status},
        {"stored_attempt", result.attempt ? json(*result.attempt) : json(nullptr)}
    };
    connection->send(response.dump());
}
