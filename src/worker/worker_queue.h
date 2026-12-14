#pragma once

#include <condition_variable>
#include <cstdint>
#include <deque>
#include <mutex>
#include <optional>
#include <string>
#include <unordered_map>

#include "src/rpc/rpc.h"

struct Task {
    std::string task_id;
    int attempt;
    TaskType type;
    std::optional<std::string> location;
    int reduce_partition_count;
    std::optional<int> reduce_partition;
    std::optional<std::uintmax_t> offset = 0;
    std::optional<std::uintmax_t> end_offset = 0;
};

enum class EnqueueStatus {
    SUCCESS = 1,
    BUSY = 2,
    ATTEMPT_CONFLICT = 3,
    UNKNOWN_FAILURE = 4
};

struct EnqueueResult {
    EnqueueStatus status;
    std::optional<int> attempt;
};

class WorkerQueue {
public:
    // Retries of an accepted attempt succeed without queueing the task again.
    WorkerQueue(int capacity = 10);
    EnqueueResult enqueue(Task& task);
    Task poll();

private:
    std::mutex mutex_;
    std::condition_variable queue_ready_;
    std::deque<std::string> queue_;
    std::unordered_map<std::string, Task> byTaskId_;
    int capacity_;
};
