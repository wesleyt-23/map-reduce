#pragma once

#include "src/worker/functions.h"
#include "src/worker/worker_queue.h"
#include "src/worker/map_task_writer.h"
#include "src/worker/reduce_task_writer.h"
#include "src/worker/reduce_iterator.h"

#include <boost/asio/io_context.hpp>
#include <nlohmann/json_fwd.hpp>
#include <boost/filesystem/fstream.hpp>
#include <boost/filesystem/path.hpp>
#include <boost/asio/steady_timer.hpp>


#include <memory>
#include <string>
#include <string_view>
#include <thread>
#include <vector>

namespace map_reduce {
class Connection;
}

class WorkerRuntime {
    friend class WorkerRuntimeTest;
    friend class MapTaskExecutionTest;
    friend class ReduceTaskExecutionTest;
public:
    WorkerRuntime(MapFunction map, ReduceFunction reduce, std::string master_host,
                  unsigned short master_port, std::string worker_id, int capacity,
                  int num_partitions, boost::filesystem::path output_root,
                  std::size_t buffer_threshold = 10000u);
    void run();
    bool worker_failed();

private:
    MapFunction map_;
    ReduceFunction reduce_;
    const std::string master_host_;
    const unsigned short master_port_;
    const std::string worker_id_;
    const int capacity_;
    const int num_partitions_;
    const boost::filesystem::path output_root_;
    boost::asio::io_context io_;
    std::shared_ptr<map_reduce::Connection> connection_;
    std::shared_ptr<boost::asio::steady_timer> timer_;
    std::vector<std::thread> workers_;
    std::thread socket_thread_;
    WorkerQueue queue_;
    std::size_t buffer_threshold_;
    bool is_connected_ = false;
    bool failed_ = true;

    void register_worker();
    void monitor_socket();
    void worker_thread();
    void parse_message(const std::shared_ptr<map_reduce::Connection>& connection, std::string_view data);
    void handle_assign_task(const std::shared_ptr<map_reduce::Connection>& connection,
                            const nlohmann::json& message);
    void handle_cancel_task(const std::shared_ptr<map_reduce::Connection>& connection,
                            const nlohmann::json& message);
    void handle_registration_ack(const std::shared_ptr<map_reduce::Connection>& connection,
                            const nlohmann::json& message);
    void handle_job_complete(const std::shared_ptr<map_reduce::Connection>& connection,
                            const nlohmann::json& message);
    std::pair<bool, std::string> execute_map_task(Task& task);
    std::pair<bool, std::string> execute_reduce_task(Task& task);
};
