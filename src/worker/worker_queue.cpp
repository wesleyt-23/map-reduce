#include "src/worker/worker_queue.h"

#include <iostream>

WorkerQueue::WorkerQueue (int capacity) : capacity_(capacity) {}
EnqueueResult WorkerQueue::enqueue(std::shared_ptr<Task> task) {
    std::lock_guard lock(mutex_);

    if (is_shutdown) {
        return {AssignTaskStatus::UNKNOWN_FAILURE, std::nullopt};
    }

    auto stored_task = byTaskId_.find(task->task_id);
    if (stored_task == byTaskId_.end() && queue_.size() >= capacity_) {
        return {AssignTaskStatus::BUSY, std::nullopt};
    }

    auto [entry, inserted] = byTaskId_.try_emplace(task->task_id, task);
    if (!inserted) {
        if (entry->second->attempt == task->attempt) {
            return {AssignTaskStatus::SUCCESS, std::nullopt};
        }
        std::cerr << "Worker queue rejected task " << task->task_id
                  << " attempt " << task->attempt
                  << " (accepted attempt " << entry->second->attempt << ")\n";
        return {AssignTaskStatus::ATTEMPT_CONFLICT, entry->second->attempt};
    }

    try {
        queue_.push_back(task->task_id);
    } catch (...) {
        byTaskId_.erase(entry);
        throw;
    }
    queue_ready_.notify_one();
    return {AssignTaskStatus::SUCCESS, std::nullopt};
}

void WorkerQueue::cancel_task(const std::string& task_id) {
    std::unique_lock lock(mutex_);
    auto task = byTaskId_.find(task_id);
    if (task == byTaskId_.end()) {
        return;
    }
    task->second->is_cancelled->store(true);
}

std::shared_ptr<Task> WorkerQueue::poll() {
    std::unique_lock lock(mutex_);

    for (;;) {
        queue_ready_.wait(lock, [this] { return !queue_.empty() || is_shutdown; });
        if (is_shutdown) {
            return nullptr;
        }

        auto entry = byTaskId_.find(queue_.front());
        if (entry == byTaskId_.end()) {
            std::cerr << "Worker queue discarded task " << queue_.front()
                      << " because its task record was missing\n";
            queue_.pop_front();
            continue;
        }

        auto task = entry->second;
        queue_.pop_front();
        return task;
    }
}

void WorkerQueue::shutdown() {
    std::unique_lock lock(mutex_);

    for (const auto& [id, task] : byTaskId_) {
        task->is_cancelled->store(true);
    }
    is_shutdown = true;

    queue_.clear();
    queue_ready_.notify_all();
}