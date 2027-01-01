#include <nlohmann/json.hpp>

#include "src/rpc/rpc.h"
#include "src/connection/connection.h"
#include "src/worker/worker_queue.h"
#include <boost/asio/io_context.hpp>
#include <boost/asio/ip/tcp.hpp>
#include <boost/filesystem/path.hpp>
#include <optional>
#include <random>
#include <unordered_map>
#include <unordered_set>

using nlohmann::json;

class WorkerStub {
public:
    enum class Mode {
        RESPONDING,
        SILENT,
    };
    WorkerStub(std::string& master_host, unsigned short master_port, std::string& worker_id, int capacity,
        double success_rate, boost::asio::io_context& io, Mode mode);
    bool registration_acknowledged() const { return registration_acknowledged_; }
    bool received_job_complete() const { return received_job_complete_; }
    const std::unordered_map<std::string, int> recieved_assignments() const;
    std::size_t assignment_request_count() const;
    const std::unordered_set<std::string>& finished_tasks() const;
    void complete_task(const std::string& task_id, const boost::filesystem::path& output_path);
    void fail_task(const std::string& task_id);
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
    bool registration_acknowledged_ = false;
    bool received_job_complete_ = false;
    std::unordered_map<std::string, int> recieved_assignments_;
    std::size_t assignment_request_count_ = 0;
    std::unordered_set<std::string> finished_tasks_;
    std::unordered_map<std::string, int> finished_attempts_;
    std::mt19937 gen_;
    std::uniform_real_distribution<double> dist_{0.0, 1.0};
    Mode mode_;

    void register_worker();
    void report_task_update(const std::string& task_id, TaskStatus status,
                            std::optional<std::string> output_path);
    void parse_message(std::shared_ptr<map_reduce::Connection>& connection, std::string_view& data);
    void handle_assign_task(std::shared_ptr<map_reduce::Connection>& connection, json j);
};
