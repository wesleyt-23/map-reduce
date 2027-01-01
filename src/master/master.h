#pragma once

#include "src/rpc/rpc.h"

#include <boost/asio/io_context.hpp>
#include <boost/asio/ip/tcp.hpp>
#include <boost/filesystem/path.hpp>
#include <boost/process/v2/process.hpp>
#include <boost/asio/steady_timer.hpp>
#include <nlohmann/json_fwd.hpp>

#include <cstddef>
#include <cstdint>
#include <deque>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <unordered_map>
#include <unordered_set>
#include <vector>

namespace map_reduce {
class Connection;
}

class Master {
public:
    enum class ExecutionMode {
        LOCAL = 1,
        EXTERNAL = 2
    };

    enum class MasterState {
        MAP = 1,
        REDUCE = 2,
        COMPLETE = 3
    };
    struct TaskState {
        std::unordered_set<std::string> workers;
        int failures;
        int attempt;
        int assigned;
    };

    struct Task {
        std::string task_id;
        TaskType type;
        std::optional<std::uintmax_t> offset;
        std::optional<std::uintmax_t> end_offset;
        std::optional<int> reduce_partition;
        std::optional<std::vector<std::string>> map_tasks;
        TaskState state;
    };

    struct WorkerState {
        const std::string worker_id;
        std::shared_ptr<map_reduce::Connection> connection;
        std::size_t capacity;
        std::unordered_map<std::string, int> pending;
        std::unordered_map<std::string, int> current_work;
        std::vector<std::string> finished;
        std::unordered_set<std::string> assigned_tasks;
    };

    struct AttemptState {
        std::shared_ptr<boost::asio::steady_timer> timer;
        std::shared_ptr<map_reduce::Connection> connection;
        int retry;
        int attempt;
        std::string worker_id;
    };

    Master(boost::asio::io_context& io, const std::string& input_path,
           std::uintmax_t split_bytes, int num_partitions,
           boost::filesystem::path worker_binary, int worker_capacity,
           int num_workers = 2, int max_concurrent = 2,
           bool isExternalMode = false);

    std::size_t pending_task_count() const noexcept;
    std::size_t failed_task_count() const noexcept;
    std::uintmax_t completed_task_count() const noexcept;
    const Task* find_task(const std::string& task_id) const;
    const WorkerState* find_worker_state(const std::string& worker_id) const;
    std::uint16_t listening_port() const;
    const boost::filesystem::path& output_root() const noexcept;

    // Dispatches ready tasks immediately through the registered connection.
    bool register_worker(const std::string& worker_id, int capacity,
        std::shared_ptr<map_reduce::Connection> connection);

    // Starts the listener and workers. Keep the master alive while running the event loop.
    // An empty path selects a unique temporary directory. A supplied directory must be new or empty.
    void execute(const boost::filesystem::path& output_root = {}, std::uint16_t listen_port = 0);

private:
    void create_tasks();
    void parse_message(const std::shared_ptr<map_reduce::Connection>& connection,
                       std::string_view data);
    void assign_task(WorkerState& worker);
    void assign_task(AttemptState& attempt, const std::string& task_id);
    void launch_worker(const std::string& worker_id,
                       const boost::filesystem::path& worker_binary, int worker_capacity);
    void begin_accepting();
    void handle_task_timeout(const std::string& attempt_id, const std::string& task_id);
    void handle_disconnect(std::shared_ptr<map_reduce::Connection> connection);
    void handle_assign_task_response(const std::shared_ptr<map_reduce::Connection>& connection,
                                     const nlohmann::json& message);
    void handle_task_update(const std::shared_ptr<map_reduce::Connection>& connection,
                            const nlohmann::json& message);
    void handle_task_failure(Task& task, WorkerState& worker);
    void dispatch_tasks();
    void broadcast_task_completion(Task& task);
    bool should_assign(const std::string& task_id);
    void async_terminate(std::shared_ptr<boost::process::v2::process> child,
        std::function<void(boost::system::error_code)> on_complete);
    void advance_state();
    void handle_job_failure();
    void complete();
    void disconnect_workers();

    boost::asio::io_context& io_;
    boost::asio::steady_timer shutdown_timer_{io_};
    boost::asio::ip::tcp::acceptor acceptor_;
    boost::filesystem::path worker_binary_;
    boost::filesystem::path output_root_;
    std::uintmax_t split_bytes_;
    std::string file_path;
    const std::uintmax_t file_size_;
    const std::uintmax_t num_tasks_;
    int num_partitions_;
    int num_workers_;
    const int MAX_RETRIES_ = 5;
    const int MAX_CONCURRENT_WORKERS;
    int worker_capacity_;
    MasterState state_ = MasterState::MAP;
    ExecutionMode mode_ = ExecutionMode::LOCAL;

    std::unordered_map<std::shared_ptr<map_reduce::Connection>, std::optional<std::string>> connections_;
    std::unordered_map<std::string, std::shared_ptr<boost::process::v2::process>> processes_;
    std::unordered_map<std::string, WorkerState> byWorkerId_;
    std::unordered_map<std::string, Task> byTaskId_;
    std::deque<std::string> task_queue_;
    std::uintmax_t num_completed_tasks_ = 0;
    std::unordered_set<std::string> ready_workers_;
    std::unordered_set<std::string> failed_tasks_;
    std::unordered_map<std::string, AttemptState> attempt_state_;
    std::unordered_set<std::string> completed_tasks_;
};
