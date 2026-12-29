#pragma once

#include <condition_variable>
#include <cstdint>
#include <deque>
#include <mutex>
#include <optional>
#include <string>
#include <unordered_map>
#include <atomic>
#include <memory>

#include "src/rpc/rpc.h"

struct Task {
    std::string task_id;
    int attempt;
    TaskType type;
    std::optional<std::string> location;
    std::optional<int> reduce_partition;
    std::optional<std::uintmax_t> offset = 0;
    std::optional<std::uintmax_t> end_offset = 0;
    std::optional<std::vector<std::string>> map_tasks;
    std::shared_ptr<std::atomic_bool> is_cancelled 
        = std::make_shared<std::atomic_bool>(false);
};

struct EnqueueResult {
    AssignTaskStatus status;
    std::optional<int> attempt;
};

class WorkerQueue {
public:
    // Retries of an accepted attempt succeed without queueing the task again.
    WorkerQueue(int capacity = 10);
    EnqueueResult enqueue(std::shared_ptr<Task> task);
    void cancel_task(const std::string& task_id);
    std::shared_ptr<Task> poll();
    void shutdown();

private:
    std::mutex mutex_;
    std::condition_variable queue_ready_;
    std::deque<std::string> queue_;
    std::unordered_map<std::string, std::shared_ptr<Task>> byTaskId_;
    int capacity_;
    bool is_shutdown = false;
};
