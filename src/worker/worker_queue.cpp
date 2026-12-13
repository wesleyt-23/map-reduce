#include "src/worker/worker_queue.h"

#include <iostream>

WorkerQueue::WorkerQueue (int capacity) : capacity_(capacity) {}
bool WorkerQueue::enqueue(Task& task) {
    std::lock_guard lock(mutex_);

    auto stored_task = byTaskId_.find(task.task_id);
    if (stored_task == byTaskId_.end() && queue_.size() >= capacity_) {
        return false;
    }

    auto [entry, inserted] = byTaskId_.try_emplace(task.task_id, task);
    if (!inserted) {
        if (entry->second.attempt == task.attempt) {
            return true;
        }
        std::cerr << "Worker queue rejected task " << task.task_id
                  << " attempt " << task.attempt
                  << " (accepted attempt " << entry->second.attempt << ")\n";
        return false;
    }

    try {
        queue_.push_back(task.task_id);
    } catch (...) {
        byTaskId_.erase(entry);
        throw;
    }
    queue_ready_.notify_one();
    return true;
}

Task WorkerQueue::poll() {
    std::unique_lock lock(mutex_);

    for (;;) {
        queue_ready_.wait(lock, [this] { return !queue_.empty(); });

        auto entry = byTaskId_.find(queue_.front());
        if (entry == byTaskId_.end()) {
            std::cerr << "Worker queue discarded task " << queue_.front()
                      << " because its task record was missing\n";
            queue_.pop_front();
            continue;
        }

        Task task = entry->second;
        queue_.pop_front();
        return task;
    }
}
