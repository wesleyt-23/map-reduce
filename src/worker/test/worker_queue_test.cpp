#include "src/worker/worker_queue.h"
#include "src/rpc/rpc.h"

#include <gtest/gtest.h>

#include <chrono>
#include <future>
#include <memory>
#include <optional>
#include <string>
#include <thread>
#include <utility>

namespace {

using namespace std::chrono_literals;

std::shared_ptr<Task> make_task(const std::string& id, int attempt = 1) {
    auto task = std::make_shared<Task>();
    task->task_id = id;
    task->attempt = attempt;
    task->type = TaskType::Map;
    return task;
}

// A missed wakeup should fail the test within its deadline. The polling thread
// owns the queue so it stays valid even if the test times out.
std::future<std::shared_ptr<Task>> start_poll(std::shared_ptr<WorkerQueue> queue) {
    std::promise<void> started;
    auto ready = started.get_future();
    std::packaged_task<std::shared_ptr<Task>()> poll([queue, started = std::move(started)]() mutable {
        started.set_value();
        return queue->poll();
    });
    auto result = poll.get_future();
    std::thread(std::move(poll)).detach();
    ready.wait();
    return result;
}

TEST(WorkerQueueTest, PollReturnsTasksInOrderAndReleasesQueueCapacity) {
    WorkerQueue queue(2);
    auto first = make_task("first");
    auto second = make_task("second");
    auto third = make_task("third");
    ASSERT_EQ(queue.enqueue(first).status, AssignTaskStatus::SUCCESS);
    ASSERT_EQ(queue.enqueue(second).status, AssignTaskStatus::SUCCESS);
    const auto full = queue.enqueue(third);
    EXPECT_EQ(full.status, AssignTaskStatus::BUSY);
    EXPECT_EQ(full.attempt, std::nullopt);

    ASSERT_EQ(queue.poll(), first);
    ASSERT_EQ(queue.enqueue(third).status, AssignTaskStatus::SUCCESS);
    EXPECT_EQ(queue.poll(), second);
    EXPECT_EQ(queue.poll(), third);
}

TEST(WorkerQueueTest, ZeroCapacityRejectsNewTasks) {
    WorkerQueue queue(0);
    EXPECT_EQ(queue.enqueue(make_task("first")).status, AssignTaskStatus::BUSY);
}

TEST(WorkerQueueTest, RetryOfAcceptedAttemptNeverQueuesAnotherCopy) {
    WorkerQueue queue(1);
    auto original = make_task("first");
    ASSERT_EQ(queue.enqueue(original).status, AssignTaskStatus::SUCCESS);
    const auto retry = queue.enqueue(make_task("first"));
    EXPECT_EQ(retry.status, AssignTaskStatus::SUCCESS);
    EXPECT_EQ(retry.attempt, std::nullopt);
    ASSERT_EQ(queue.poll(), original);

    EXPECT_EQ(queue.enqueue(make_task("first")).status, AssignTaskStatus::SUCCESS);
    auto second = make_task("second");
    ASSERT_EQ(queue.enqueue(second).status, AssignTaskStatus::SUCCESS);
    EXPECT_EQ(queue.poll(), second);
}

TEST(WorkerQueueTest, ConflictingAttemptsReportTheOriginalAttemptEvenWhenFull) {
    WorkerQueue queue(1);
    auto original = make_task("first", 2);
    ASSERT_EQ(queue.enqueue(original).status, AssignTaskStatus::SUCCESS);
    const auto newer = queue.enqueue(make_task("first", 3));
    EXPECT_EQ(newer.status, AssignTaskStatus::ATTEMPT_CONFLICT);
    EXPECT_EQ(newer.attempt, 2);
    ASSERT_EQ(queue.poll(), original);

    const auto older = queue.enqueue(make_task("first", 1));
    EXPECT_EQ(older.status, AssignTaskStatus::ATTEMPT_CONFLICT);
    EXPECT_EQ(older.attempt, 2);
}

TEST(WorkerQueueTest, CancellationMarksQueuedAndRunningTasksById) {
    WorkerQueue queue;
    auto running = make_task("running");
    auto pending = make_task("pending");
    ASSERT_EQ(queue.enqueue(running).status, AssignTaskStatus::SUCCESS);
    ASSERT_EQ(queue.enqueue(pending).status, AssignTaskStatus::SUCCESS);
    ASSERT_EQ(queue.poll(), running);

    queue.cancel_task("unknown");
    EXPECT_FALSE(running->is_cancelled->load());
    EXPECT_FALSE(pending->is_cancelled->load());
    queue.cancel_task("running");
    EXPECT_TRUE(running->is_cancelled->load());
    EXPECT_FALSE(pending->is_cancelled->load());
    queue.cancel_task("pending");
    ASSERT_EQ(queue.poll(), pending);
    EXPECT_TRUE(pending->is_cancelled->load());
}

TEST(WorkerQueueTest, EnqueueWakesAnIdleConsumer) {
    auto queue = std::make_shared<WorkerQueue>();
    auto result = start_poll(queue);
    EXPECT_EQ(result.wait_for(20ms), std::future_status::timeout);
    auto task = make_task("first");
    ASSERT_EQ(queue->enqueue(task).status, AssignTaskStatus::SUCCESS);
    ASSERT_EQ(result.wait_for(1s), std::future_status::ready);
    EXPECT_EQ(result.get(), task);
}

TEST(WorkerQueueTest, ShutdownWakesAllIdleConsumers) {
    auto queue = std::make_shared<WorkerQueue>();
    auto first = start_poll(queue);
    auto second = start_poll(queue);
    EXPECT_EQ(first.wait_for(20ms), std::future_status::timeout);
    EXPECT_EQ(second.wait_for(20ms), std::future_status::timeout);

    queue->shutdown();
    ASSERT_EQ(first.wait_for(1s), std::future_status::ready);
    ASSERT_EQ(second.wait_for(1s), std::future_status::ready);
    EXPECT_EQ(first.get(), nullptr);
    EXPECT_EQ(second.get(), nullptr);
}

TEST(WorkerQueueTest, ShutdownCancelsRunningTasksAndDiscardsQueuedWork) {
    auto queue = std::make_shared<WorkerQueue>();
    auto running = make_task("running");
    auto pending = make_task("pending");
    ASSERT_EQ(queue->enqueue(running).status, AssignTaskStatus::SUCCESS);
    ASSERT_EQ(queue->enqueue(pending).status, AssignTaskStatus::SUCCESS);
    ASSERT_EQ(queue->poll(), running);

    queue->shutdown();
    EXPECT_TRUE(running->is_cancelled->load());
    EXPECT_TRUE(pending->is_cancelled->load());
    auto result = start_poll(queue);
    ASSERT_EQ(result.wait_for(1s), std::future_status::ready);
    EXPECT_EQ(result.get(), nullptr);
}

TEST(WorkerQueueTest, ShutdownRejectsNewTasksRetriesAndConflicts) {
    WorkerQueue queue(1);
    ASSERT_EQ(queue.enqueue(make_task("first")).status, AssignTaskStatus::SUCCESS);
    queue.shutdown();
    for (auto task : {make_task("second"), make_task("first"), make_task("first", 2)}) {
        const auto result = queue.enqueue(task);
        EXPECT_EQ(result.status, AssignTaskStatus::UNKNOWN_FAILURE);
        EXPECT_EQ(result.attempt, std::nullopt);
    }
}

TEST(WorkerQueueTest, RepeatedShutdownAndLatePollsReturnImmediately) {
    auto queue = std::make_shared<WorkerQueue>();
    queue->shutdown();
    queue->shutdown();
    for (int i = 0; i < 2; ++i) {
        auto result = start_poll(queue);
        ASSERT_EQ(result.wait_for(1s), std::future_status::ready);
        EXPECT_EQ(result.get(), nullptr);
    }
}

}  // namespace
