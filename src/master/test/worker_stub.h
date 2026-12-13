#include <nlohmann/json.hpp>

#include "src/rpc/rpc.h"
#include "src/connection/connection.h"
#include "src/worker/worker_queue.h"
#include <boost/asio/io_context.hpp>
#include <boost/asio/ip/tcp.hpp>

using nlohmann::json;

class WorkerStub {
public:
    WorkerStub(std::string& master_host, unsigned short master_port, std::string& worker_id, int capacity,
        boost::asio::io_context& io);
    const std::vector<json> recieved_assignments() const;
    const std::string get_worker_id() const;
    std::size_t capacity() const;
private:
    const std::string master_host_;
    const unsigned short master_port_;
    const std::string worker_id_;
    const int capacity_;
    boost::asio::io_context& io_;
    std::shared_ptr<map_reduce::Connection> connection_;
    WorkerQueue queue_;
    std::vector<json> recieved_assignments_;

    void register_worker();
    void parse_message(std::shared_ptr<map_reduce::Connection>& connection, std::string_view& data);
    void handle_assign_task(std::shared_ptr<map_reduce::Connection>& connection, json j);
};
