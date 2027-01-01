#include "worker_stub.h"

#include <boost/asio/connect.hpp>
#include <iostream>
#include <random>
#include <stdexcept>

WorkerStub::WorkerStub(std::string& master_host, unsigned short master_port, std::string& worker_id,
                        int capacity, double success_rate, boost::asio::io_context& io,
                        Mode mode)
    : master_host_(master_host), master_port_(master_port), worker_id_(worker_id),
      capacity_(capacity), assign_success_rate_(success_rate), io_(io),
      gen_(std::random_device{}()),
      mode_(mode) {
    boost::asio::ip::tcp::resolver resolver(io_);
    boost::asio::ip::tcp::socket socket(io_);
    boost::asio::connect(socket, resolver.resolve(master_host_, std::to_string(master_port_)));

    connection_ = std::make_shared<map_reduce::Connection>(
        std::move(socket),
        [this](std::shared_ptr<map_reduce::Connection> connection, std::string_view data) {
            parse_message(connection, data);
        }
    );
    connection_->start();
    register_worker();
}

void WorkerStub::register_worker() {
    const json registration = RegisterWorker{worker_id_, capacity_};
    connection_->send(registration.dump());
}

void WorkerStub::disconnect() {
    connection_->close();
}

void WorkerStub::parse_message(std::shared_ptr<map_reduce::Connection>& connection, std::string_view& data) {
    try {
        const json j = json::parse(data);
        const MessageType type = read_message_type(j);
        if (type == MessageType::RegisterWorkerAck) {
            const auto ack = j.get<RegisterWorkerAck>();
            if (ack.worker_id != worker_id_ || ack.capacity != capacity_) {
                throw std::invalid_argument("Registration ACK does not match worker " + worker_id_);
            }
            registration_acknowledged_ = true;
        } else if (!registration_acknowledged_) {
            throw std::invalid_argument("Worker " + worker_id_ + " received a request before registration ACK");
        } else if (type == MessageType::AssignTaskRequest) {
            handle_assign_task(connection, j);
        } else if (type == MessageType::CancelTaskRequest) {
            finished_tasks_.insert(j.get<CancelTaskRequest>().task_id);
        } else if (type == MessageType::JobComplete) {
            received_job_complete_ = true;
            connection->close();
        } else {
            throw std::invalid_argument("Unexpected message type received by worker stub");
        }
    } catch (const json::parse_error& error) {
        std::cerr << "parse error at byte " << error.byte << '\n';
        throw;
    } catch (const std::exception& error) {
        std::cerr << "Runtime error: " << error.what() << '\n';
        throw;
    }
}

void WorkerStub::handle_assign_task(std::shared_ptr<map_reduce::Connection>& connection, json j) {
    AssignTaskRequest request = {};
    j.get_to(request);
    ++assignment_request_count_;
    const bool accepted = dist_(gen_) < assign_success_rate_;
    if (accepted) {
        const auto finished = finished_attempts_.find(request.identity.task_id);
        if (finished == finished_attempts_.end() || finished->second != request.identity.attempt) {
            recieved_assignments_.emplace(request.identity.task_id, request.identity.attempt);
        }
        if (mode_ == Mode::RESPONDING) {
            const json response = AssignTaskResponse {
                request.identity,
                worker_id_,
                AssignTaskStatus::SUCCESS,
                std::nullopt
            };
            connection->send(response.dump());
        }
    } else {
        if (mode_ == Mode::RESPONDING) {
            const json response = AssignTaskResponse {
                request.identity,
                worker_id_,
                AssignTaskStatus::UNKNOWN_FAILURE,
                std::nullopt
            };
            connection->send(response.dump());
        }
    }
}

const std::unordered_map<std::string, int> WorkerStub::recieved_assignments() const {
    return recieved_assignments_;
}

std::size_t WorkerStub::assignment_request_count() const {
    return assignment_request_count_;
}

const std::unordered_set<std::string>& WorkerStub::finished_tasks() const {
    return finished_tasks_;
}

void WorkerStub::complete_task(const std::string& task_id, const boost::filesystem::path& output_path) {
    const auto status = finished_tasks_.count(task_id) ? TaskStatus::ALREADY_COMMITTED : TaskStatus::SUCCESS;
    report_task_update(task_id, status, output_path.string());
    finished_tasks_.insert(task_id);
}

void WorkerStub::fail_task(const std::string& task_id) {
    report_task_update(task_id, TaskStatus::FAILURE, std::nullopt);
}

void WorkerStub::report_task_update(const std::string& task_id, TaskStatus status,
                                    std::optional<std::string> output_path) {
    // Keep the attempt identity for repeated reports. Use a valid attempt for unassigned tasks.
    int attempt = 1;
    const auto assigned = recieved_assignments_.find(task_id);
    if (assigned != recieved_assignments_.end()) {
        attempt = assigned->second;
    } else if (const auto finished = finished_attempts_.find(task_id); finished != finished_attempts_.end()) {
        attempt = finished->second;
    }

    const json update = TaskUpdate{
        {task_id, attempt},
        status,
        worker_id_,
        std::nullopt,
        output_path
    };
    connection_->send(update.dump());
    if (assigned != recieved_assignments_.end()) {
        finished_attempts_.insert_or_assign(task_id, attempt);
        recieved_assignments_.erase(assigned);
    }
}

const std::string WorkerStub::get_worker_id() const {
    return worker_id_;
}

std::size_t WorkerStub::capacity() const {
    return capacity_;
}
