#include "src/worker/worker_runtime.h"

#include "src/connection/connection.h"
#include "src/rpc/rpc.h"

#include <boost/asio/connect.hpp>
#include <boost/asio/ip/tcp.hpp>
#include <nlohmann/json.hpp>

#include <exception>
#include <iostream>
#include <optional>
#include <stdexcept>
#include <utility>

namespace net = boost::asio;
using net::ip::tcp;
using nlohmann::json;

namespace {

Task make_queued_task(const AssignTaskRequest& request, int num_partitions) {
    const auto& [task_id, attempt] = request.identity;
    if (const auto* map = std::get_if<MapAssignment>(&request.assignment)) {
        return {
            task_id, attempt, TaskType::Map, map->location,
            std::nullopt, map->offset, map->end_offset,
        };
    }
    const int partition = std::get<ReduceAssignment>(request.assignment).partition;
    if (partition >= num_partitions) {
        throw std::invalid_argument("Reduce partition is outside the configured range");
    }
    return {task_id, attempt, TaskType::Reduce, std::nullopt, partition, std::nullopt, std::nullopt};
}

}  // namespace


WorkerRuntime::WorkerRuntime(MapFunction map, ReduceFunction reduce, std::string master_host,
                             unsigned short master_port, std::string worker_id, int capacity,
                             int num_partitions, std::size_t buffer_threshold)
    : map_(std::move(map)),
      reduce_(std::move(reduce)),
      master_host_(std::move(master_host)),
      master_port_(master_port),
      worker_id_(std::move(worker_id)),
      capacity_(capacity),
      num_partitions_(num_partitions),
      queue_(capacity_),
      buffer_threshold_(buffer_threshold) {
    if (capacity_ < 0) {
        throw std::invalid_argument("Worker capacity must be nonnegative");
    }
    if (num_partitions_ <= 0) {
        throw std::invalid_argument("Partition count must be positive");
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
    const json registration = RegisterWorker{worker_id_, capacity_};
    connection_->send(registration.dump());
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
        if (read_message_type(message) == MessageType::AssignTaskRequest) {
            handle_assign_task(connection, message);
        }
    } catch (const json::parse_error& error) {
        std::cerr << "Worker " << worker_id_ << " could not parse JSON at byte " << error.byte << '\n';
    } catch (const std::exception& error) {
        std::cerr << "Worker " << worker_id_ << " could not handle message (" << error.what() << ")\n";
    }
}

void WorkerRuntime::handle_assign_task(const std::shared_ptr<map_reduce::Connection>& connection,
                                       const json& message) {
    AssignTaskRequest request{};
    EnqueueResult result;
    try {
        message.get_to(request);
        std::cout << "WORKER " << worker_id_ << " RECEIVED TASK " << request.identity.task_id
                  << " ATTEMPT " << request.identity.attempt << std::endl;
        Task task = make_queued_task(request, num_partitions_);
        result = queue_.enqueue(task);
    } catch (const std::exception& error) {
        // A rejection can only be matched to a request with a valid task ID and attempt.
        request.identity = message.get<AssignTaskIdentity>();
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
}
