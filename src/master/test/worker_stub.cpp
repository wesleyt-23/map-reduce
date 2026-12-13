#include "worker_stub.h"

#include <boost/asio/connect.hpp>
#include <iostream>

WorkerStub::WorkerStub(std::string& master_host, unsigned short master_port, std::string& worker_id,
                       int capacity, boost::asio::io_context& io)
    : master_host_(master_host), master_port_(master_port), worker_id_(worker_id),
      capacity_(capacity), io_(io) {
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
    json j = {
        {"message_type", MessageType::RegisterWorker},
        {"worker_id", worker_id_},
        {"capacity", capacity_}
    };
    std::string message = j.dump();
    connection_->send(message);
}

void WorkerStub::parse_message(std::shared_ptr<map_reduce::Connection>& connection, std::string_view& data) {
    std::string string_data(data);
    try {
        json j = json::parse(string_data);
        if (j.contains("message_type")) {
            MessageType type = j["message_type"];
            if (type == MessageType::AssignTaskRequest) {
                handle_assign_task(connection, j);
            }
        } else {
            throw std::runtime_error("invalid message");
        }
    } catch (json::parse_error& ex) {
        std::cerr << "parse error at byte " << ex.byte << std::endl;
    } catch (const std::runtime_error& e) {
        std::cerr << "Runtime error: " << e.what() << '\n';
    }
}

void WorkerStub::handle_assign_task(std::shared_ptr<map_reduce::Connection>& connection, json j) {
    recieved_assignments_.push_back(j);
}

const std::vector<json> WorkerStub::recieved_assignments() const {
    return recieved_assignments_;
}

const std::string WorkerStub::get_worker_id() const {
    return worker_id_;
}

std::size_t WorkerStub::capacity() const {
    return capacity_;
}
