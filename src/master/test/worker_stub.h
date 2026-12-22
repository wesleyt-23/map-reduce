#include <nlohmann/json.hpp>

#include "src/rpc/rpc.h"
#include "src/connection/connection.h"
#include "src/worker/worker_queue.h"
#include <boost/asio/io_context.hpp>
#include <boost/asio/ip/tcp.hpp>
#include <random>
#include <unordered_map>

using nlohmann::json;

class WorkerStub {
public:
    enum class Mode {
        RESPONDING,
        SILENT,
    };
    WorkerStub(std::string& master_host, unsigned short master_port, std::string& worker_id, int capacity,
        double success_rate, boost::asio::io_context& io, Mode mode);
    const std::unordered_map<std::string, int> recieved_assignments() const;
    const std::string get_worker_id() const;
    std::size_t capacity() const;
    void disconnect();
private:
    const std::string master_host_;
    const unsigned short master_port_;
    const std::string worker_id_;
    const int capacity_;
    const double assign_success_rate_;
    boost::asio::io_context& io_;
    std::shared_ptr<map_reduce::Connection> connection_;
    std::unordered_map<std::string, int> recieved_assignments_;
    std::mt19937 gen_;
    std::uniform_real_distribution<double> dist_{0.0, 1.0};
    Mode mode_;

    void register_worker();
    void parse_message(std::shared_ptr<map_reduce::Connection>& connection, std::string_view& data);
    void handle_assign_task(std::shared_ptr<map_reduce::Connection>& connection, json j);
};
