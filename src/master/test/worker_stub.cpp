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
        if (read_message_type(j) != MessageType::AssignTaskRequest) {
            throw std::invalid_argument("Unexpected message type received by worker stub");
        }
        handle_assign_task(connection, j);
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
    const bool accepted = dist_(gen_) < assign_success_rate_;
    if (accepted) {
        recieved_assignments_.emplace(request.identity.task_id, request.identity.attempt);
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

const std::string WorkerStub::get_worker_id() const {
    return worker_id_;
}

std::size_t WorkerStub::capacity() const {
    return capacity_;
}
