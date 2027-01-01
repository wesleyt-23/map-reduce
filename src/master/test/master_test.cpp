#include <gtest/gtest.h>
#include "src/master/master.h"
#include <nlohmann/json.hpp>
#include "src/rpc/rpc.h"
#include "worker_stub.h"

#include <boost/asio/ip/address_v4.hpp>
#include <boost/asio/ip/tcp.hpp>
#include <boost/filesystem/operations.hpp>

#include <chrono>
#include <cstddef>
#include <memory>
#include <string>
#include <unordered_map>
#include <unordered_set>
#include <vector>
#include <sstream>
#include <algorithm>

const std::string TEST_FILE_1 = "data/test-input-1.txt"; //1159 bytes
const std::uintmax_t TEST_FILE_1_SIZE = boost::filesystem::file_size(TEST_FILE_1);

using nlohmann::json;

class MasterStartupTest : public ::testing::Test {
protected:
    void TearDown() override {
        if (master_ && !master_->output_root().empty()) {
            boost::system::error_code ec;
            boost::filesystem::remove_all(master_->output_root(), ec);
            EXPECT_FALSE(ec) << ec.message();
        }
    }

    void start_master(const std::string& file_path, std::uintmax_t task_size, int num_partitions) {
        constexpr int num_worker_processes = 0;
        constexpr int max_workers_per_task = 1;
        master_ = std::make_unique<Master>(io_, file_path, task_size, num_partitions,
                                           boost::filesystem::path{}, 0, num_worker_processes,
                                           max_workers_per_task);
        master_->execute();
    }
    void start_master(const std::string& file_path, std::uintmax_t task_size, int num_partitions,
        int workers_per_task) {
        const int num_worker_processes = 0;
        master_ = std::make_unique<Master>(io_, file_path, task_size, num_partitions,
                                            boost::filesystem::path{}, 0, num_worker_processes,
                                            workers_per_task);
        master_->execute();
    }
    const Master& master() {
        return *master_;
    }
    WorkerStub& add_worker(std::string& id, int capacity) {
        std::string master_host = boost::asio::ip::address_v4::loopback().to_string();
        std::unique_ptr<WorkerStub> stub = std::make_unique<WorkerStub>(
            master_host, master_->listening_port(), id, capacity, /*success_rate=*/1.0, io_,
            WorkerStub::Mode::RESPONDING
        );
        workers_[id] = std::move(stub);
        return *(workers_[id]);
    }
    WorkerStub& add_worker(std::string& id, int capacity, double success_rate) {
        std::string master_host = boost::asio::ip::address_v4::loopback().to_string();
        std::unique_ptr<WorkerStub> stub = std::make_unique<WorkerStub>(
            master_host, master_->listening_port(), id, capacity, success_rate, io_,
            WorkerStub::Mode::RESPONDING
        );
        workers_[id] = std::move(stub);
        return *(workers_[id]);
    }
    WorkerStub& add_worker(std::string& id, int capacity, WorkerStub::Mode mode) {
        std::string master_host = boost::asio::ip::address_v4::loopback().to_string();
        std::unique_ptr<WorkerStub> stub = std::make_unique<WorkerStub>(
            master_host, master_->listening_port(), id, capacity, /*success_rate=*/1.0, io_, mode
        );
        workers_[id] = std::move(stub);
        return *(workers_[id]);
    }
    void disconnect_worker(std::string& id) {
        auto worker = workers_.find(id);
        if (worker == workers_.end()) {
            return;
        }
        worker->second->disconnect();
        workers_.erase(id);
    }
    void expect_shutdown() {
        io_.run_for(std::chrono::seconds(1));
        EXPECT_TRUE(io_.stopped()) << "The master still has outstanding I/O after shutdown";
        for (const auto& [id, worker] : workers_) {
            EXPECT_TRUE(worker->received_job_complete()) << id;
            EXPECT_EQ(master().find_worker_state(id), nullptr) << id;
        }
        EXPECT_EQ(master().pending_task_count(), 0u);
    }

    void commit_task(WorkerStub& worker, const std::string& task_id) {
        const auto output = master().output_root() / task_id;
        ASSERT_TRUE(boost::filesystem::create_directory(output));
        worker.complete_task(task_id, output);
    }

    ::testing::AssertionResult assert_worker_disconnected(
        const std::string& id, std::chrono::seconds timeout = std::chrono::seconds(1)) {
        const auto deadline = std::chrono::steady_clock::now() + timeout;
        while (master_->find_worker_state(id) != nullptr
            && io_.run_one_until(deadline) != 0) {}
        if (master_->find_worker_state(id) == nullptr) {
            return ::testing::AssertionSuccess();
        }
        return ::testing::AssertionFailure() << "Worker " << id << " was not "
            << "disconnected" << std::endl;
    }
    ::testing::AssertionResult wait_for_acknowledgment(const std::string& worker_id,
                                                       const std::string& task_id) {
        const auto acknowledged = [&] {
            const auto* state = master_->find_worker_state(worker_id);
            return state != nullptr && state->current_work.count(task_id) != 0;
        };
        const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(1);
        while (!acknowledged() && io_.run_one_until(deadline) != 0) {}
        if (acknowledged()) {
            return ::testing::AssertionSuccess();
        }
        return ::testing::AssertionFailure() << "Worker " << worker_id
            << " did not acknowledge " << task_id;
    }
    ::testing::AssertionResult assert_workers_registered() {
        const auto deadline = std::chrono::steady_clock::now()
                 + std::chrono::seconds(1);
        while (!all_workers_registered() && io_.run_one_until(deadline) != 0) {}
        if (!all_workers_registered()) {
            return ::testing::AssertionFailure() << " Not all workers registered";
        }
        return ::testing::AssertionSuccess();
    }
    ::testing::AssertionResult wait_for_receipts(std::size_t expected) {
        if (!all_workers_registered()) {
            return ::testing::AssertionFailure()
                << "Not all workers are registered" << std::endl;
        }
        const auto deadline = std::chrono::steady_clock::now()
                    + std::chrono::seconds(1);
        while (recieved_count() < expected && io_.run_one_until(deadline) != 0) {}
        const auto pending_deadline = std::chrono::steady_clock::now()
                    + std::chrono::seconds(1);
        while (all_workers_registered() && pending_count() != 0
               && io_.run_one_until(pending_deadline) != 0) {}
        if (!all_workers_registered()) {
            return ::testing::AssertionFailure()
                << "A worker disconnected while waiting for assignment responses";
        }
        const auto actual = recieved_count();
        if (actual != expected) {
            return ::testing::AssertionFailure()
               << "Expected " << expected << " assignment receipts, got " << actual;
        }
        if (pending_count() != 0) {
            return ::testing::AssertionFailure()
                << "Some workers still have pending tasks" << std::endl;
        }
        return ::testing::AssertionSuccess();
    }
    void check_startup_with_rejections(std::size_t expected, std::size_t num_tasks) {
        ASSERT_TRUE(assert_workers_registered());
        const auto deadline = std::chrono::steady_clock::now()
                    + std::chrono::seconds(1);
        while (recieved_count() < expected && io_.run_one_until(deadline) != 0) {}
        const auto pending_deadline = std::chrono::steady_clock::now()
                    + std::chrono::seconds(1);
        while (all_workers_registered() && pending_count() != 0
               && io_.run_one_until(pending_deadline) != 0) {}
        // With low acceptance rates every assignment can fail, triggering job shutdown.
        if (master().failed_task_count() == num_tasks) {
            expect_shutdown();
            EXPECT_EQ(recieved_count(), 0u);
            return;
        }
        ASSERT_TRUE(all_workers_registered());
        ASSERT_EQ(pending_count(), 0u);
        if (master().pending_task_count() != 0) {
            ASSERT_EQ(recieved_count(), expected);
        }
        ASSERT_TRUE(assert_no_more_receipts());
        ASSERT_TRUE(assert_assignment_equality(1));
        if (master().pending_task_count() == 0) {
            ASSERT_TRUE(assert_under_assignment_capacity());
        } else {
            ASSERT_TRUE(assert_all_workers_full_capacity());
        }
        ASSERT_TRUE(assert_pending_task_count(num_tasks));
    }
    ::testing::AssertionResult assert_no_more_receipts() {
        const auto deadline = std::chrono::steady_clock::now()
                    + std::chrono::seconds(1);
        std::size_t assignments = recieved_count();
        while (io_.run_one_until(deadline) != 0) {}
        if (assignments == recieved_count()) {
            return ::testing::AssertionSuccess();
        }
        return ::testing::AssertionFailure() << " expected no messages but recieved one";
    }
    ::testing::AssertionResult assert_task_finished_on_workers(
        const std::string& task_id, std::unordered_set<std::string> expected_workers) {
        const auto finished_count = [&] {
            std::size_t count = 0;
            for (const auto& [id, worker] : workers_) {
                count += worker->finished_tasks().count(task_id);
            }
            return count;
        };
        const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(1);
        // With no expected recipients, wait for either an unexpected receipt or the deadline.
        const auto target_count = std::max<std::size_t>(1, expected_workers.size());
        while (finished_count() < target_count && io_.run_one_until(deadline) != 0) {}
        while (std::chrono::steady_clock::now() < deadline && io_.poll_one() != 0) {}

        std::ostringstream errors;
        for (const auto& worker_id : expected_workers) {
            if (!workers_.count(worker_id)) {
                errors << "Expected worker " << worker_id << " is missing" << std::endl;
            }
        }
        for (const auto& [id, worker] : workers_) {
            const bool expected = expected_workers.count(id) != 0;
            const bool finished = worker->finished_tasks().count(task_id) != 0;
            if (expected && !finished) {
                errors << "Worker " << id << " has not marked task " << task_id
                       << " as finished" << std::endl;
            } else if (!expected && finished) {
                errors << "Unexpected worker " << id << " marked task " << task_id
                       << " as finished" << std::endl;
            }
        }
        const auto details = errors.str();
        if (details.empty()) {
            return ::testing::AssertionSuccess();
        }
        return ::testing::AssertionFailure() << details;
    }
    ::testing::AssertionResult wait_for_task_state(
        const std::string& task_id, int assigned, int failures,
        std::uintmax_t completed, std::size_t failed) {
        const auto matches = [&] {
            const auto* task = master_->find_task(task_id);
            return task && task->state.assigned == assigned && task->state.failures == failures
                && master_->completed_task_count() == completed
                && master_->failed_task_count() == failed;
        };
        const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(1);
        while (!matches() && io_.run_one_until(deadline) != 0) {}
        if (matches()) {
            return ::testing::AssertionSuccess();
        }
        const auto* task = master_->find_task(task_id);
        if (!task) {
            return ::testing::AssertionFailure() << "Missing task " << task_id;
        }
        return ::testing::AssertionFailure()
            << "Task " << task_id << ": assigned=" << task->state.assigned << " (expected " << assigned
            << "), failures=" << task->state.failures << " (expected " << failures
            << "), completed tasks=" << master_->completed_task_count() << " (expected " << completed
            << "), failed tasks=" << master_->failed_task_count() << " (expected " << failed << ")";
    }
    ::testing::AssertionResult assert_assignment_equality(int workers_per_task) {
        std::ostringstream errors;
        std::unordered_map<std::string, std::unordered_set<int>> all_worker_attempts;
        for (const auto& [id, worker] : workers_) {
            const auto* state = master_->find_worker_state(id);
            if (state == nullptr) {
                errors << "Missing worker " << id << std::endl;
                continue;
            }

            const auto worker_tasks = worker->recieved_assignments();
            const auto& assigned = state->current_work;
            for (const auto& [task_id, attempt] : worker_tasks) {
                auto& attempts = all_worker_attempts[task_id];
                if (!attempts.insert(attempt).second) {
                    errors << "Task " << task_id << " has duplicate attempt " << attempt << std::endl;
                }
                if (attempts.size() > static_cast<std::size_t>(workers_per_task)) {
                    errors << "Task " << task_id << " has too many workers" << std::endl;
                }
                const auto* task = master_->find_task(task_id);
                if (task == nullptr) {
                    errors << "Nonexistent task" << task_id << std::endl;
                    continue;
                }
                if (!task->state.workers.count(id)) {
                    errors << "Task " << task_id <<"'s task state does not contain "
                        << id << std::endl;
                }
            }
            if (worker_tasks != assigned) {
                errors << "Task or attempt mismatch for worker " << id << std::endl;
            }
        }
        std::string details = errors.str();
        if (details.empty()) {
            return ::testing::AssertionSuccess();
        }
        return ::testing::AssertionFailure() << details;
    }
    void assert_reassigned_attempts(const std::unordered_map<std::string, int>& original,
                                    const std::unordered_map<std::string, int>& replacement) {
        ASSERT_EQ(original.size(), replacement.size());
        for (const auto& [task_id, attempt] : original) {
            SCOPED_TRACE(task_id);
            const auto reassigned = replacement.find(task_id);
            ASSERT_NE(reassigned, replacement.end());
            EXPECT_GT(reassigned->second, attempt);
        }
    }
    ::testing::AssertionResult assert_under_assignment_capacity() {
        std::ostringstream errors;
        for (const auto& [id, worker] : workers_) {
            if (worker->capacity() < worker->recieved_assignments().size()) {
                errors << "Worker " << id << " assigned over capacity" << std::endl;
            }
        }
        std::string details = errors.str();
        if (details.empty()) {
            return ::testing::AssertionSuccess();
        }
        return ::testing::AssertionFailure() << details;
    }
    ::testing::AssertionResult assert_all_workers_full_capacity() {
        std::ostringstream errors;
        for (const auto& [id, worker] : workers_) {
            if (worker->capacity() != worker->recieved_assignments().size()) {
                errors << "Worker " << id << " had capacity "
                    << worker->capacity() << " but was assigned "
                    << worker->recieved_assignments().size() << std::endl;
            }
        }
        std::string details = errors.str();
        if (details.empty()) {
            return ::testing::AssertionSuccess();
        }
        return ::testing::AssertionFailure() << details;
    }
    ::testing::AssertionResult assert_pending_task_count(size_t num_tasks) {
        if (!all_workers_registered()) {
            return ::testing::AssertionFailure()
                << "Not all workers are registered" << std::endl;
        }
        size_t non_accepted_tasks = master_->failed_task_count() + master_->pending_task_count();
        if (num_tasks - accepted_count() != non_accepted_tasks) {
            return ::testing::AssertionFailure() << "Master tracks " << non_accepted_tasks
                << " non accepted tasks but the workers track " << num_tasks - accepted_count() << std::endl;
        }
        return ::testing::AssertionSuccess();
    }
    ::testing::AssertionResult assert_pending_task_update(size_t expected) {
        const auto deadline = std::chrono::steady_clock::now()
                    + std::chrono::seconds(1);
        while (master_->pending_task_count() != expected
            && io_.run_one_until(deadline) != 0) {}
        if (master_->pending_task_count() != expected) {
            return ::testing::AssertionFailure() << "Expected pending task count to be " << expected
                << " but was " << master_->pending_task_count() << std::endl;
        }
        return ::testing::AssertionSuccess();
    }
private:
    boost::asio::io_context io_;
    std::unique_ptr<Master> master_;
    std::unordered_map<std::string, std::unique_ptr<WorkerStub>> workers_;

    std::size_t recieved_count() const {
        std::size_t count = 0;
        for (const auto& [id, worker] : workers_) {
            count += worker->recieved_assignments().size();
        }
        return count;
    };
    std::size_t pending_count() const {
        std::size_t count = 0;
        for (const auto& [id, worker] : workers_) {
            const auto state = master_->find_worker_state(worker->get_worker_id());
            count += state->pending.size();
        }
        return count;
    }
    std::size_t accepted_count() const {
        std::size_t count = 0;
        for (const auto& [id, worker] : workers_) {
            const auto state = master_->find_worker_state(worker->get_worker_id());
            count += state->current_work.size();
        }
        return count;
    }
    bool all_workers_registered() const {
        for (const auto& [id, worker] : workers_) {
            const auto& state = master_->find_worker_state(worker->get_worker_id());
            if (state == nullptr || !worker->registration_acknowledged()) return false;
        }
        return true;
    }
};

// MASTER STARTUP TESTS
TEST_F(MasterStartupTest, AcknowledgesRegistrationWithoutAssigningWork) {
    start_master(TEST_FILE_1, TEST_FILE_1_SIZE, 1);
    std::string id = "idle-worker";
    auto& worker = add_worker(id, 0);
    ASSERT_TRUE(assert_workers_registered());
    EXPECT_EQ(worker.assignment_request_count(), 0u);
    EXPECT_EQ(master().pending_task_count(), 1u);
}

TEST_F(MasterStartupTest, EachJobCreatesItsOwnOutputDirectory) {
    start_master(TEST_FILE_1, 40, 5);
    const auto& first_root = master().output_root();
    EXPECT_TRUE(first_root.is_absolute());
    EXPECT_TRUE(boost::filesystem::is_directory(first_root));

    boost::asio::io_context io;
    Master second(io, TEST_FILE_1, 40, 5, {}, 0, 0);
    second.execute();
    EXPECT_NE(first_root, second.output_root());
    EXPECT_TRUE(boost::filesystem::is_directory(second.output_root()));
    EXPECT_TRUE(boost::filesystem::remove(second.output_root()));
}

TEST_F(MasterStartupTest, CreatesRequestedOutputDirectoryAndRejectsStaleResults) {
    start_master(TEST_FILE_1, 40, 5);
    const auto root = master().output_root() / "nested" / "job";
    boost::asio::io_context io;
    Master job(io, TEST_FILE_1, 40, 5, {}, 0, 0);
    job.execute(root);
    EXPECT_EQ(job.output_root(), root);
    ASSERT_TRUE(boost::filesystem::create_directory(root / "map_task_0"));

    Master retry(io, TEST_FILE_1, 40, 5, {}, 0, 0);
    EXPECT_THROW(retry.execute(root), std::invalid_argument);
    EXPECT_TRUE(boost::filesystem::is_directory(root / "map_task_0"));
}

TEST_F(MasterStartupTest, BasicStartup1) {
    std::uintmax_t task_size = 40;
    start_master(TEST_FILE_1, task_size, 5);

    size_t num_tasks = (TEST_FILE_1_SIZE / task_size) + (TEST_FILE_1_SIZE % task_size != 0);
    EXPECT_EQ(num_tasks, master().pending_task_count());

    constexpr int worker_capacity = 2;
    const int num_workers = 3;
    for (int i = 0; i < num_workers; i++) {
        std::string worker_id = "worker-" + std::to_string(i);
        add_worker(worker_id, worker_capacity);
    }
    const std::size_t expected_receipts = num_workers * worker_capacity;
    ASSERT_TRUE(assert_workers_registered());
    ASSERT_TRUE(wait_for_receipts(expected_receipts));
    ASSERT_TRUE(assert_no_more_receipts());
    ASSERT_TRUE(assert_assignment_equality(1));
    ASSERT_TRUE(assert_under_assignment_capacity());
    ASSERT_EQ(master().pending_task_count(), num_tasks - expected_receipts) << "Expected " << (num_tasks -expected_receipts)
        << "pending tasks but recieved " << master().pending_task_count();
}

TEST_F(MasterStartupTest, BasicStartupScarceWork) {
    std::uintmax_t task_size = 400;
    start_master(TEST_FILE_1, task_size, 5);

    size_t num_tasks = (TEST_FILE_1_SIZE / task_size) + (TEST_FILE_1_SIZE % task_size != 0);
    EXPECT_EQ(num_tasks, master().pending_task_count());

    constexpr size_t worker_capacity = 2;
    const size_t num_workers = 3;
    for (int i = 0; i < num_workers; i++) {
        std::string worker_id = "worker-" + std::to_string(i);
        add_worker(worker_id, worker_capacity);
    }
    const std::size_t expected_receipts = std::min(num_workers * worker_capacity, num_tasks);
    ASSERT_TRUE(assert_workers_registered());
    ASSERT_TRUE(wait_for_receipts(expected_receipts));
    ASSERT_TRUE(assert_no_more_receipts());
    ASSERT_TRUE(assert_assignment_equality(1));
    ASSERT_TRUE(assert_under_assignment_capacity());
    ASSERT_EQ(master().pending_task_count(), num_tasks - expected_receipts) << "Expected " << (num_tasks -expected_receipts)
        << "pending tasks but recieved " << master().pending_task_count();
}

TEST_F(MasterStartupTest, BasicStartup50SuccessRate) {
    std::uintmax_t task_size = 40;
    start_master(TEST_FILE_1, task_size, 5);

    size_t num_tasks = (TEST_FILE_1_SIZE / task_size) + (TEST_FILE_1_SIZE % task_size != 0);
    EXPECT_EQ(num_tasks, master().pending_task_count());
    const size_t worker_capacity = 5;
    const size_t num_workers = 3;
    for (int i = 0; i < num_workers; i++) {
        std::string worker_id = "worker-" + std::to_string(i);
        add_worker(worker_id, worker_capacity, 0.5);
    }
    const std::size_t expected_receipts = std::min(num_workers * worker_capacity, num_tasks);
    check_startup_with_rejections(expected_receipts, num_tasks);
}

TEST_F(MasterStartupTest, BasicStartup10SuccessRate) {
    std::uintmax_t task_size = 40;
    start_master(TEST_FILE_1, task_size, 5);

    size_t num_tasks = (TEST_FILE_1_SIZE / task_size) + (TEST_FILE_1_SIZE % task_size != 0);
    EXPECT_EQ(num_tasks, master().pending_task_count());
    const size_t worker_capacity = 5;
    const size_t num_workers = 3;
    for (int i = 0; i < num_workers; i++) {
        std::string worker_id = "worker-" + std::to_string(i);
        add_worker(worker_id, worker_capacity, 0.1);
    }
    const std::size_t expected_receipts = std::min(num_workers * worker_capacity, num_tasks);
    check_startup_with_rejections(expected_receipts, num_tasks);
}

TEST_F(MasterStartupTest, BasicStartup0SuccessRate) {
    std::uintmax_t task_size = 600;
    start_master(TEST_FILE_1, task_size, 5);
    ASSERT_EQ(master().pending_task_count(), 2u);
    std::string id = "worker";
    const auto& worker = add_worker(id, 1, 0.0);

    ASSERT_TRUE(assert_workers_registered());
    expect_shutdown();
    EXPECT_EQ(worker.assignment_request_count(), 2u);
    EXPECT_EQ(master().find_task("reduce_task_0"), nullptr);
    EXPECT_TRUE(worker.recieved_assignments().empty());
    EXPECT_EQ(master().failed_task_count(), 2u);
}

TEST_F(MasterStartupTest, MultipleWorkerPerTask1) {
    std::uintmax_t task_size = 100;
    const int workers_per_task = 3;
    start_master(TEST_FILE_1, task_size, 5, workers_per_task);
    size_t num_tasks = (TEST_FILE_1_SIZE / task_size) + (TEST_FILE_1_SIZE % task_size != 0);
    EXPECT_EQ(num_tasks, master().pending_task_count());
    const size_t worker_capacity = 5;
    const size_t num_workers = 5;
    for (int i = 0; i < num_workers; i++) {
        std::string worker_id = "worker-" + std::to_string(i);
        add_worker(worker_id, worker_capacity);
    }
    const std::size_t expected_receipts = worker_capacity * num_workers;
    ASSERT_TRUE(assert_workers_registered());
    ASSERT_TRUE(wait_for_receipts(expected_receipts));
    ASSERT_TRUE(assert_no_more_receipts());
    ASSERT_TRUE(assert_assignment_equality(workers_per_task));
    ASSERT_TRUE(assert_all_workers_full_capacity());
    ASSERT_EQ(master().pending_task_count(), 11u);
}

TEST_F(MasterStartupTest, MultipleWorkerPerTask2) {
    std::uintmax_t task_size = 100;
    const int workers_per_task = 3;
    start_master(TEST_FILE_1, task_size, 5, workers_per_task);
    size_t num_tasks = (TEST_FILE_1_SIZE / task_size) + (TEST_FILE_1_SIZE % task_size != 0);
    EXPECT_EQ(num_tasks, master().pending_task_count());
    const size_t worker_capacity = 10;
    const size_t num_workers = 5;
    for (int i = 0; i < num_workers; i++) {
        std::string worker_id = "worker-" + std::to_string(i);
        add_worker(worker_id, worker_capacity);
    }
    const std::size_t expected_receipts = workers_per_task * num_tasks;
    ASSERT_TRUE(assert_workers_registered());
    ASSERT_TRUE(wait_for_receipts(expected_receipts));
    ASSERT_TRUE(assert_no_more_receipts());
    ASSERT_TRUE(assert_assignment_equality(workers_per_task));
    ASSERT_TRUE(assert_under_assignment_capacity());
    ASSERT_EQ(master().pending_task_count(), 0u);
}

TEST_F(MasterStartupTest, MultipleWorkerPerTask3) {
    std::uintmax_t task_size = 1500;
    const int workers_per_task = 3;
    start_master(TEST_FILE_1, task_size, 5, workers_per_task);
    size_t num_tasks = (TEST_FILE_1_SIZE / task_size) + (TEST_FILE_1_SIZE % task_size != 0);
    EXPECT_EQ(num_tasks, master().pending_task_count());
    const size_t worker_capacity = 10;
    const size_t num_workers = 5;
    for (int i = 0; i < num_workers; i++) {
        std::string worker_id = "worker-" + std::to_string(i);
        add_worker(worker_id, worker_capacity);
    }
    const std::size_t expected_receipts = workers_per_task * num_tasks;
    ASSERT_TRUE(assert_workers_registered());
    ASSERT_TRUE(wait_for_receipts(expected_receipts));
    ASSERT_TRUE(assert_no_more_receipts());
    ASSERT_TRUE(assert_assignment_equality(workers_per_task));
    ASSERT_TRUE(assert_under_assignment_capacity());
    ASSERT_EQ(master().pending_task_count(), 0u);
}

TEST_F(MasterStartupTest, DisconectingWorker1) {
    std::uintmax_t task_size = 1500;
    start_master(TEST_FILE_1, task_size, 5);

    size_t worker_capacity = 1;
    std::string worker_id = "worker";

    add_worker(worker_id, worker_capacity);
    ASSERT_TRUE(assert_workers_registered());
    ASSERT_TRUE(wait_for_receipts(1));
    ASSERT_TRUE(assert_no_more_receipts());
    ASSERT_TRUE(assert_assignment_equality(1));
    ASSERT_EQ(master().pending_task_count(), 0u);

    const auto* original_worker = master().find_worker_state(worker_id);
    ASSERT_NE(original_worker, nullptr);
    const auto original_attempts = original_worker->current_work;
    EXPECT_EQ(original_attempts.at("map_task_0"), 1);
    disconnect_worker(worker_id);
    ASSERT_TRUE(assert_worker_disconnected(worker_id));
    ASSERT_TRUE(assert_pending_task_update(1u));

    add_worker(worker_id, worker_capacity);
    ASSERT_TRUE(assert_workers_registered());
    ASSERT_TRUE(wait_for_receipts(1));
    ASSERT_TRUE(assert_no_more_receipts());
    ASSERT_TRUE(assert_assignment_equality(1));
    ASSERT_EQ(master().pending_task_count(), 0u);
    const auto* replacement_worker = master().find_worker_state(worker_id);
    ASSERT_NE(replacement_worker, nullptr);
    assert_reassigned_attempts(original_attempts, replacement_worker->current_work);
    EXPECT_EQ(replacement_worker->current_work.at("map_task_0"), 2);
    EXPECT_EQ(master().failed_task_count(), 0u);
}

TEST_F(MasterStartupTest, DisconectingWorker2) {
    std::uintmax_t task_size = 1200;
    start_master(TEST_FILE_1, task_size, 5, 2);
    ASSERT_EQ(master().pending_task_count(), 1u);

    size_t worker_capacity = 1;
    const std::string task_id = "map_task_0";
    std::string a = "worker_a";
    std::string b = "worker_b";
    std::string c = "worker_c";
    auto& worker_a = add_worker(a, worker_capacity);
    add_worker(b, worker_capacity);

    ASSERT_TRUE(assert_workers_registered());
    ASSERT_TRUE(wait_for_receipts(2));
    ASSERT_TRUE(assert_assignment_equality(2));

    auto& worker_c = add_worker(c, worker_capacity);
    ASSERT_TRUE(assert_workers_registered());
    const auto* standby_worker = master().find_worker_state(c);
    ASSERT_NE(standby_worker, nullptr);
    ASSERT_TRUE(standby_worker->pending.empty());
    ASSERT_TRUE(standby_worker->current_work.empty());
    ASSERT_EQ(master().pending_task_count(), 0u);

    const auto worker_a_assignments = worker_a.recieved_assignments();
    disconnect_worker(a);
    ASSERT_TRUE(assert_worker_disconnected(a));
    const auto* surviving_worker = master().find_worker_state(b);
    ASSERT_NE(surviving_worker, nullptr);
    EXPECT_EQ(surviving_worker->current_work.count(task_id), 1u);

    ASSERT_TRUE(wait_for_receipts(2));
    ASSERT_TRUE(assert_no_more_receipts());
    ASSERT_TRUE(assert_assignment_equality(2));
    ASSERT_EQ(master().pending_task_count(), 0u);
    assert_reassigned_attempts(worker_a_assignments, worker_c.recieved_assignments());
    const auto* task = master().find_task(task_id);
    ASSERT_NE(task, nullptr);
    EXPECT_EQ(task->state.workers, (std::unordered_set<std::string>{b, c}));
    EXPECT_EQ(task->state.assigned, 2);
    EXPECT_EQ(master().failed_task_count(), 0u);
}

TEST_F(MasterStartupTest, NotRespondingWorker) {
    std::uintmax_t task_size = 600;
    start_master(TEST_FILE_1, task_size, 5);

    size_t worker_capacity = 1;
    std::string a = "worker_a";
    std::string b = "worker_b";
    std::string c = "worker_c";
    auto& worker_a = add_worker(a, worker_capacity, WorkerStub::Mode::SILENT);
    add_worker(b, worker_capacity);

    ASSERT_TRUE(assert_workers_registered());
    const auto* silent_worker_state = master().find_worker_state(a);
    ASSERT_NE(silent_worker_state, nullptr);
    ASSERT_EQ(silent_worker_state->pending.size(), 1u);
    ASSERT_TRUE(assert_worker_disconnected(a, std::chrono::seconds(10)));
    const auto worker_a_assignments = worker_a.recieved_assignments();
    disconnect_worker(a);
    ASSERT_TRUE(assert_assignment_equality(1));
    ASSERT_EQ(master().pending_task_count(), 1u);

    auto& worker_c = add_worker(c, worker_capacity);
    ASSERT_TRUE(assert_workers_registered());
    ASSERT_TRUE(wait_for_receipts(2));
    ASSERT_TRUE(assert_no_more_receipts());
    ASSERT_TRUE(assert_assignment_equality(1));
    ASSERT_EQ(master().pending_task_count(), 0u);
    assert_reassigned_attempts(worker_a_assignments, worker_c.recieved_assignments());
    EXPECT_EQ(master().failed_task_count(), 0u);
}

TEST_F(MasterStartupTest, NotRespondingWorker2) {
    std::uintmax_t task_size = 1200;
    start_master(TEST_FILE_1, task_size, 5, 2);
    ASSERT_EQ(master().pending_task_count(), 1u);

    size_t worker_capacity = 1;
    const std::string task_id = "map_task_0";
    std::string a = "worker_a";
    std::string b = "worker_b";
    std::string c = "worker_c";
    auto& worker_a = add_worker(a, worker_capacity, WorkerStub::Mode::SILENT);
    add_worker(b, worker_capacity);

    ASSERT_TRUE(assert_workers_registered());
    ASSERT_TRUE(wait_for_acknowledgment(b, task_id));

    auto& worker_c = add_worker(c, worker_capacity);
    ASSERT_TRUE(assert_workers_registered());
    const auto* silent_worker_state = master().find_worker_state(a);
    const auto* standby_worker = master().find_worker_state(c);
    ASSERT_NE(silent_worker_state, nullptr);
    ASSERT_EQ(silent_worker_state->pending.count(task_id), 1u);
    ASSERT_NE(standby_worker, nullptr);
    ASSERT_TRUE(standby_worker->pending.empty());
    ASSERT_TRUE(standby_worker->current_work.empty());

    ASSERT_TRUE(assert_worker_disconnected(a, std::chrono::seconds(10)));
    const auto* surviving_worker = master().find_worker_state(b);
    ASSERT_NE(surviving_worker, nullptr);
    EXPECT_EQ(surviving_worker->current_work.count(task_id), 1u);
    const auto worker_a_assignments = worker_a.recieved_assignments();
    disconnect_worker(a);

    ASSERT_TRUE(wait_for_receipts(2));
    ASSERT_TRUE(assert_no_more_receipts());
    ASSERT_TRUE(assert_assignment_equality(2));
    ASSERT_EQ(master().pending_task_count(), 0u);
    assert_reassigned_attempts(worker_a_assignments, worker_c.recieved_assignments());
    const auto* task = master().find_task(task_id);
    ASSERT_NE(task, nullptr);
    EXPECT_EQ(task->state.workers, (std::unordered_set<std::string>{b, c}));
    EXPECT_EQ(task->state.assigned, 2);
    EXPECT_EQ(master().failed_task_count(), 0u);
}

// PHASE TRANSITION AND SHUTDOWN TESTS
TEST_F(MasterStartupTest, ReducesWaitForAllMapsAndShutdownWaitsForAllPartitions) {
    start_master(TEST_FILE_1, (TEST_FILE_1_SIZE + 1) / 2, 2);
    // Connect before the worker so the master also has an unregistered socket to close.
    boost::asio::io_context peer_io;
    boost::asio::ip::tcp::socket idle(peer_io);
    idle.connect({boost::asio::ip::address_v4::loopback(), master().listening_port()});

    std::string id = "worker";
    auto& worker = add_worker(id, 2);
    ASSERT_TRUE(assert_workers_registered());
    ASSERT_TRUE(wait_for_receipts(2));
    ASSERT_EQ(master().find_task("reduce_task_0"), nullptr);

    ASSERT_NO_FATAL_FAILURE(commit_task(worker, "map_task_1"));
    ASSERT_TRUE(wait_for_task_state("map_task_1", 0, 0, 1, 0));
    ASSERT_EQ(master().find_task("reduce_task_0"), nullptr);
    ASSERT_TRUE(wait_for_acknowledgment(id, "map_task_0"));

    ASSERT_NO_FATAL_FAILURE(commit_task(worker, "map_task_0"));
    ASSERT_TRUE(wait_for_acknowledgment(id, "reduce_task_0"));
    ASSERT_TRUE(wait_for_acknowledgment(id, "reduce_task_1"));
    for (int partition = 0; partition < 2; ++partition) {
        const auto* task = master().find_task("reduce_task_" + std::to_string(partition));
        ASSERT_NE(task, nullptr);
        EXPECT_EQ(task->type, TaskType::Reduce);
        EXPECT_EQ(task->reduce_partition, partition);
        ASSERT_TRUE(task->map_tasks.has_value());
        auto inputs = *task->map_tasks;
        std::sort(inputs.begin(), inputs.end());
        EXPECT_EQ(inputs, (std::vector<std::string>{"map_task_0", "map_task_1"}));
    }
    EXPECT_EQ(master().find_task("reduce_task_2"), nullptr);

    ASSERT_NO_FATAL_FAILURE(commit_task(worker, "reduce_task_1"));
    ASSERT_TRUE(wait_for_task_state("reduce_task_1", 0, 0, 3, 0));
    ASSERT_TRUE(wait_for_acknowledgment(id, "reduce_task_0"));
    ASSERT_NO_FATAL_FAILURE(commit_task(worker, "reduce_task_0"));
    expect_shutdown();
    EXPECT_EQ(master().completed_task_count(), 4u);
    EXPECT_EQ(master().failed_task_count(), 0u);
    EXPECT_EQ(worker.assignment_request_count(), 4u);

    idle.non_blocking(true);
    char byte;
    boost::system::error_code ec;
    idle.read_some(boost::asio::buffer(&byte, 1), ec);
    EXPECT_EQ(ec, boost::asio::error::eof);
}

TEST_F(MasterStartupTest, FailedReduceWaitsForRemainingPartitionBeforeShutdown) {
    start_master(TEST_FILE_1, TEST_FILE_1_SIZE, 2);
    std::string id = "worker";
    auto& worker = add_worker(id, 2);
    ASSERT_TRUE(wait_for_acknowledgment(id, "map_task_0"));
    ASSERT_NO_FATAL_FAILURE(commit_task(worker, "map_task_0"));
    ASSERT_TRUE(wait_for_acknowledgment(id, "reduce_task_0"));
    ASSERT_TRUE(wait_for_acknowledgment(id, "reduce_task_1"));

    worker.fail_task("reduce_task_0");
    ASSERT_TRUE(wait_for_task_state("reduce_task_0", 0, 1, 1, 1));
    ASSERT_TRUE(wait_for_acknowledgment(id, "reduce_task_1"));
    ASSERT_NO_FATAL_FAILURE(commit_task(worker, "reduce_task_1"));
    expect_shutdown();
    EXPECT_EQ(master().completed_task_count(), 2u);
    EXPECT_EQ(master().failed_task_count(), 1u);
    EXPECT_EQ(worker.assignment_request_count(), 3u);
}

TEST_F(MasterStartupTest, ShutdownClearsQueuedDuplicateOfCompletedReduce) {
    start_master(TEST_FILE_1, TEST_FILE_1_SIZE, 1, 2);
    std::string winner_id = "winner";
    auto& winner = add_worker(winner_id, 1);
    ASSERT_TRUE(wait_for_acknowledgment(winner_id, "map_task_0"));
    ASSERT_NO_FATAL_FAILURE(commit_task(winner, "map_task_0"));
    const std::string reduce_id = "reduce_task_0";
    ASSERT_TRUE(wait_for_acknowledgment(winner_id, reduce_id));

    // The only worker is busy, so a second attempt stays queued until the job ends.
    ASSERT_EQ(master().pending_task_count(), 1u);
    ASSERT_NO_FATAL_FAILURE(commit_task(winner, reduce_id));
    expect_shutdown();
    EXPECT_EQ(master().completed_task_count(), 2u);
    EXPECT_EQ(master().failed_task_count(), 0u);
    EXPECT_EQ(winner.assignment_request_count(), 2u);
}

TEST_F(MasterStartupTest, FinalReduceDisconnectsPendingAndActiveDuplicates) {
    start_master(TEST_FILE_1, TEST_FILE_1_SIZE, 1, 3);
    std::string winner_id = "winner";
    auto& winner = add_worker(winner_id, 1);
    ASSERT_TRUE(wait_for_acknowledgment(winner_id, "map_task_0"));
    ASSERT_NO_FATAL_FAILURE(commit_task(winner, "map_task_0"));
    const std::string reduce_id = "reduce_task_0";
    ASSERT_TRUE(wait_for_acknowledgment(winner_id, reduce_id));

    std::string active_id = "active";
    std::string silent_id = "silent";
    add_worker(active_id, 1);
    auto& silent = add_worker(silent_id, 1, WorkerStub::Mode::SILENT);
    ASSERT_TRUE(assert_workers_registered());
    ASSERT_TRUE(wait_for_acknowledgment(active_id, reduce_id));
    ASSERT_TRUE(wait_for_task_state(reduce_id, 3, 0, 1, 0));
    const auto* silent_state = master().find_worker_state(silent_id);
    ASSERT_NE(silent_state, nullptr);
    ASSERT_EQ(silent_state->pending.count(reduce_id), 1u);

    ASSERT_NO_FATAL_FAILURE(commit_task(winner, reduce_id));
    expect_shutdown();
    EXPECT_TRUE(wait_for_task_state(reduce_id, 0, 0, 2, 0));
    EXPECT_EQ(silent.assignment_request_count(), 1u);
}

// TASK COMPLETION TESTS
TEST_F(MasterStartupTest, CompletedTaskTimesOutSilentPendingAttemptWithoutReassignment) {
    start_master(TEST_FILE_1, TEST_FILE_1_SIZE, 1, 2);
    const std::string task_id = "map_task_0";
    std::string silent_id = "silent";
    std::string winner_id = "winner";
    auto& silent = add_worker(silent_id, 1, WorkerStub::Mode::SILENT);
    auto& winner = add_worker(winner_id, 1);

    ASSERT_TRUE(assert_workers_registered());
    ASSERT_TRUE(wait_for_acknowledgment(winner_id, task_id));
    ASSERT_TRUE(wait_for_task_state(task_id, 2, 0, 0, 0));
    const auto* pending_worker = master().find_worker_state(silent_id);
    ASSERT_NE(pending_worker, nullptr);
    ASSERT_EQ(pending_worker->pending.count(task_id), 1u);

    const auto output_path = master().output_root() / task_id;
    ASSERT_TRUE(boost::filesystem::create_directory(output_path));
    winner.complete_task(task_id, output_path);

    ASSERT_TRUE(wait_for_task_state(task_id, 1, 0, 1, 0));
    ASSERT_TRUE(assert_task_finished_on_workers(task_id, {silent_id, winner_id}));
    // The silent worker receives cancellation but never acknowledges the assignment.
    ASSERT_TRUE(wait_for_acknowledgment(winner_id, "reduce_task_0"));
    pending_worker = master().find_worker_state(silent_id);
    ASSERT_NE(pending_worker, nullptr);
    EXPECT_EQ(pending_worker->pending.count(task_id), 1u);

    ASSERT_TRUE(assert_worker_disconnected(silent_id, std::chrono::seconds(10)));
    EXPECT_EQ(silent.assignment_request_count(), 1u);
    EXPECT_TRUE(wait_for_task_state(task_id, 0, 0, 1, 0));
    EXPECT_EQ(master().pending_task_count(), 1u);  // A second reduce attempt is still eligible.
    EXPECT_TRUE(boost::filesystem::is_directory(output_path));
    const auto* winner_state = master().find_worker_state(winner_id);
    ASSERT_NE(winner_state, nullptr);
    EXPECT_TRUE(winner_state->pending.empty());
    EXPECT_EQ(winner_state->current_work.count("reduce_task_0"), 1u);
    EXPECT_EQ(winner_state->finished, std::vector<std::string>{task_id});
}

TEST_F(MasterStartupTest, SuccessfulTaskCompletionReleasesWorkerCapacity) {
    start_master(TEST_FILE_1, 600, 5);
    const std::string task_id = "map_task_0";
    const std::string next_task_id = "map_task_1";
    std::string worker_id = "worker";
    auto& worker = add_worker(worker_id, 1);
    ASSERT_TRUE(wait_for_acknowledgment(worker_id, task_id));
    ASSERT_TRUE(wait_for_task_state(task_id, 1, 0, 0, 0));
    ASSERT_EQ(master().pending_task_count(), 1u);

    const auto output_path = master().output_root() / task_id;
    ASSERT_TRUE(boost::filesystem::create_directory(output_path));
    worker.complete_task(task_id, output_path);

    ASSERT_TRUE(wait_for_task_state(task_id, 0, 0, 1, 0));
    EXPECT_EQ(master().find_task("reduce_task_0"), nullptr);
    ASSERT_TRUE(wait_for_acknowledgment(worker_id, next_task_id));
    ASSERT_TRUE(assert_task_finished_on_workers(task_id, {worker_id}));
    const auto* state = master().find_worker_state(worker_id);
    ASSERT_NE(state, nullptr);
    EXPECT_TRUE(state->pending.empty());
    EXPECT_EQ(state->current_work.size(), 1u);
    EXPECT_EQ(state->current_work.count(next_task_id), 1u);
    EXPECT_EQ(state->finished, std::vector<std::string>{task_id});
    EXPECT_EQ(state->assigned_tasks, std::unordered_set<std::string>{next_task_id});
    EXPECT_EQ(worker.recieved_assignments(), state->current_work);
    EXPECT_TRUE(master().find_task(task_id)->state.workers.empty());
    EXPECT_EQ(master().pending_task_count(), 0u);
}

TEST_F(MasterStartupTest, SuccessOnMissingOutputDirectoryCountsAsFailure) {
    start_master(TEST_FILE_1, TEST_FILE_1_SIZE, 5);
    const std::string task_id = "map_task_0";
    std::string a = "worker_a";
    std::string b = "worker_b";
    auto& worker_a = add_worker(a, 1);
    ASSERT_TRUE(wait_for_acknowledgment(a, task_id));
    auto& worker_b = add_worker(b, 1);
    ASSERT_TRUE(assert_workers_registered());
    ASSERT_TRUE(worker_b.recieved_assignments().empty());

    const auto output_path = master().output_root() / task_id;
    ASSERT_FALSE(boost::filesystem::exists(output_path));
    worker_a.complete_task(task_id, output_path);

    ASSERT_TRUE(wait_for_task_state(task_id, 0, 1, 0, 1));
    expect_shutdown();
    EXPECT_EQ(master().find_task("reduce_task_0"), nullptr);
    ASSERT_TRUE(assert_task_finished_on_workers(task_id, {a}));
    EXPECT_TRUE(worker_a.recieved_assignments().empty());
    EXPECT_FALSE(boost::filesystem::exists(output_path));
}

TEST_F(MasterStartupTest, FailedAttemptsCountTaskAsFailedWhenLimitIsReached) {
    start_master(TEST_FILE_1, TEST_FILE_1_SIZE, 5, 2);
    const std::string task_id = "map_task_0";
    std::string a = "worker_a";
    std::string b = "worker_b";
    std::string c = "worker_c";
    auto& worker_a = add_worker(a, 1);
    auto& worker_b = add_worker(b, 1);
    ASSERT_TRUE(assert_workers_registered());
    ASSERT_TRUE(wait_for_receipts(2));
    auto& worker_c = add_worker(c, 1);
    ASSERT_TRUE(assert_workers_registered());
    ASSERT_TRUE(worker_c.recieved_assignments().empty());
    ASSERT_TRUE(wait_for_task_state(task_id, 2, 0, 0, 0));

    worker_a.fail_task(task_id);
    ASSERT_TRUE(wait_for_task_state(task_id, 1, 1, 0, 0));
    EXPECT_TRUE(master().find_worker_state(a)->current_work.empty());
    EXPECT_EQ(master().find_worker_state(b)->current_work.count(task_id), 1u);

    worker_b.fail_task(task_id);
    ASSERT_TRUE(wait_for_task_state(task_id, 0, 2, 0, 1));
    expect_shutdown();
    EXPECT_EQ(master().find_task("reduce_task_0"), nullptr);
    ASSERT_TRUE(assert_task_finished_on_workers(task_id, {}));
    EXPECT_TRUE(worker_a.recieved_assignments().empty());
    EXPECT_TRUE(worker_b.recieved_assignments().empty());
    EXPECT_TRUE(worker_c.recieved_assignments().empty());
}

TEST_F(MasterStartupTest, UnassignedSuccessWithCommittedOutputCancelsAssignedWorkers) {
    start_master(TEST_FILE_1, TEST_FILE_1_SIZE, 1, 2);
    const std::string task_id = "map_task_0";
    std::string a = "worker_a";
    std::string b = "worker_b";
    std::string reporter_id = "reporter";
    std::string standby_id = "standby";
    auto& worker_a = add_worker(a, 1);
    auto& worker_b = add_worker(b, 1);
    ASSERT_TRUE(assert_workers_registered());
    ASSERT_TRUE(wait_for_receipts(2));
    auto& reporter = add_worker(reporter_id, 1);
    add_worker(standby_id, 1);
    ASSERT_TRUE(assert_workers_registered());
    ASSERT_TRUE(reporter.recieved_assignments().empty());
    ASSERT_TRUE(wait_for_task_state(task_id, 2, 0, 0, 0));

    const auto output_path = master().output_root() / task_id;
    ASSERT_TRUE(boost::filesystem::create_directory(output_path));
    reporter.complete_task(task_id, output_path);

    ASSERT_TRUE(wait_for_task_state(task_id, 2, 0, 1, 0));
    ASSERT_TRUE(assert_task_finished_on_workers(task_id, {a, b, reporter_id}));
    EXPECT_TRUE(master().find_task(task_id)->state.workers.empty());
    const auto* reported_worker = master().find_worker_state(reporter_id);
    ASSERT_NE(reported_worker, nullptr);
    EXPECT_EQ(reported_worker->current_work.count(task_id), 0u);
    EXPECT_TRUE(reported_worker->finished.empty());
    EXPECT_EQ(worker_a.recieved_assignments().count(task_id), 1u);
    EXPECT_EQ(worker_b.recieved_assignments().count(task_id), 1u);
    EXPECT_EQ(master().find_worker_state(a)->current_work.count(task_id), 1u);
    EXPECT_EQ(master().find_worker_state(b)->current_work.count(task_id), 1u);

    worker_a.complete_task(task_id, output_path);
    worker_b.complete_task(task_id, output_path);
    ASSERT_TRUE(wait_for_task_state(task_id, 0, 0, 1, 0));
    ASSERT_TRUE(wait_for_receipts(2));
    ASSERT_TRUE(wait_for_task_state("reduce_task_0", 2, 0, 1, 0));
    ASSERT_TRUE(assert_task_finished_on_workers(task_id, {a, b, reporter_id}));
    EXPECT_EQ(master().find_worker_state(a)->finished, std::vector<std::string>{task_id});
    EXPECT_EQ(master().find_worker_state(b)->finished, std::vector<std::string>{task_id});
    EXPECT_EQ(master().pending_task_count(), 0u);
}

TEST_F(MasterStartupTest, UnassignedSuccessWithoutOutputLeavesTaskActive) {
    start_master(TEST_FILE_1, TEST_FILE_1_SIZE, 5);
    const std::string task_id = "map_task_0";
    std::string assigned_id = "assigned";
    std::string reporter_id = "reporter";
    auto& assigned = add_worker(assigned_id, 1);
    ASSERT_TRUE(wait_for_acknowledgment(assigned_id, task_id));
    auto& reporter = add_worker(reporter_id, 1);
    ASSERT_TRUE(assert_workers_registered());
    ASSERT_TRUE(reporter.recieved_assignments().empty());

    const auto output_path = master().output_root() / task_id;
    ASSERT_FALSE(boost::filesystem::exists(output_path));
    reporter.complete_task(task_id, output_path);

    // The expected master state is unchanged, so give the report time to be processed.
    ASSERT_TRUE(assert_no_more_receipts());
    ASSERT_TRUE(wait_for_task_state(task_id, 1, 0, 0, 0));
    ASSERT_TRUE(assert_task_finished_on_workers(task_id, {reporter_id}));
    EXPECT_EQ(master().find_task(task_id)->state.workers,
              std::unordered_set<std::string>{assigned_id});
    EXPECT_EQ(master().find_worker_state(assigned_id)->current_work, assigned.recieved_assignments());
    EXPECT_EQ(assigned.recieved_assignments().count(task_id), 1u);
    EXPECT_TRUE(master().find_worker_state(reporter_id)->current_work.empty());
    EXPECT_TRUE(master().find_worker_state(reporter_id)->finished.empty());
    EXPECT_FALSE(boost::filesystem::exists(output_path));
}

TEST_F(MasterStartupTest, MultipleSuccessfulAttemptsCompleteTaskOnlyOnce) {
    start_master(TEST_FILE_1, TEST_FILE_1_SIZE, 1, 3);
    const std::string task_id = "map_task_0";
    std::string a = "worker_a";
    std::string b = "worker_b";
    std::string c = "worker_c";
    std::string standby_id = "standby";
    auto& worker_a = add_worker(a, 1);
    auto& worker_b = add_worker(b, 1);
    auto& worker_c = add_worker(c, 1);
    ASSERT_TRUE(assert_workers_registered());
    ASSERT_TRUE(wait_for_receipts(3));
    add_worker(standby_id, 1);
    ASSERT_TRUE(assert_workers_registered());
    ASSERT_TRUE(wait_for_task_state(task_id, 3, 0, 0, 0));
    const auto expected_workers = master().find_task(task_id)->state.workers;
    ASSERT_EQ(expected_workers, (std::unordered_set<std::string>{a, b, c}));

    const auto output_path = master().output_root() / task_id;
    ASSERT_TRUE(boost::filesystem::create_directory(output_path));
    // Both workers send SUCCESS before either receives a cancellation.
    worker_a.complete_task(task_id, output_path);
    worker_b.complete_task(task_id, output_path);

    ASSERT_TRUE(wait_for_task_state(task_id, 1, 0, 1, 0));
    ASSERT_TRUE(assert_task_finished_on_workers(task_id, expected_workers));
    EXPECT_TRUE(master().find_task(task_id)->state.workers.empty());
    EXPECT_EQ(master().find_worker_state(c)->current_work.count(task_id), 1u);
    EXPECT_EQ(worker_c.recieved_assignments().count(task_id), 1u);

    // The cancelled worker reports ALREADY_COMMITTED and the other workers repeat their updates.
    worker_c.complete_task(task_id, output_path);
    worker_a.complete_task(task_id, output_path);
    worker_b.complete_task(task_id, output_path);
    ASSERT_TRUE(wait_for_task_state(task_id, 0, 0, 1, 0));
    ASSERT_TRUE(wait_for_receipts(3));
    ASSERT_TRUE(wait_for_task_state("reduce_task_0", 3, 0, 1, 0));
    ASSERT_TRUE(assert_task_finished_on_workers(task_id, expected_workers));
    EXPECT_EQ(master().completed_task_count(), 1u);
    EXPECT_EQ(master().failed_task_count(), 0u);
    for (const auto& worker_id : expected_workers) {
        SCOPED_TRACE(worker_id);
        const auto* worker = master().find_worker_state(worker_id);
        ASSERT_NE(worker, nullptr);
        EXPECT_TRUE(worker->pending.empty());
        EXPECT_EQ(worker->current_work.count(task_id), 0u);
        EXPECT_EQ(worker->assigned_tasks.count(task_id), 0u);
        EXPECT_EQ(worker->finished, std::vector<std::string>{task_id});
    }
    EXPECT_EQ(master().pending_task_count(), 0u);
}

TEST_F(MasterStartupTest, SuccessAfterFailuresNotifiesOnlyRemainingAttempts) {
    start_master(TEST_FILE_1, TEST_FILE_1_SIZE, 1, 4);
    const std::string task_id = "map_task_0";
    std::string rejected_id = "rejected";
    std::string failed_id = "failed";
    std::string winner_id = "winner";
    std::string remaining_id = "remaining";
    std::string standby_id = "standby";
    auto& rejected = add_worker(rejected_id, 1, 0.0);
    ASSERT_TRUE(wait_for_task_state(task_id, 0, 1, 0, 0));
    ASSERT_TRUE(rejected.recieved_assignments().empty());

    auto& failed = add_worker(failed_id, 1);
    auto& winner = add_worker(winner_id, 1);
    auto& remaining = add_worker(remaining_id, 1);
    ASSERT_TRUE(assert_workers_registered());
    ASSERT_TRUE(wait_for_receipts(3));
    add_worker(standby_id, 1);
    ASSERT_TRUE(assert_workers_registered());
    ASSERT_TRUE(wait_for_task_state(task_id, 3, 1, 0, 0));

    failed.fail_task(task_id);
    ASSERT_TRUE(wait_for_task_state(task_id, 2, 2, 0, 0));
    ASSERT_TRUE(assert_task_finished_on_workers(task_id, {}));
    EXPECT_EQ(master().find_task(task_id)->state.workers,
              (std::unordered_set<std::string>{rejected_id, failed_id, winner_id, remaining_id}));

    const auto output_path = master().output_root() / task_id;
    ASSERT_TRUE(boost::filesystem::create_directory(output_path));
    winner.complete_task(task_id, output_path);

    ASSERT_TRUE(wait_for_task_state(task_id, 1, 2, 1, 0));
    ASSERT_TRUE(assert_task_finished_on_workers(task_id, {winner_id, remaining_id}));
    EXPECT_TRUE(master().find_task(task_id)->state.workers.empty());
    EXPECT_EQ(master().find_worker_state(remaining_id)->current_work.count(task_id), 1u);
    remaining.complete_task(task_id, output_path);
    ASSERT_TRUE(wait_for_task_state(task_id, 0, 2, 1, 0));
    ASSERT_TRUE(wait_for_receipts(3));
    ASSERT_TRUE(wait_for_task_state("reduce_task_0", 3, 1, 1, 0));
    ASSERT_TRUE(assert_task_finished_on_workers(task_id, {winner_id, remaining_id}));
    EXPECT_TRUE(master().find_worker_state(rejected_id)->finished.empty());
    EXPECT_TRUE(master().find_worker_state(failed_id)->finished.empty());
    EXPECT_EQ(master().pending_task_count(), 0u);
}

TEST_F(MasterStartupTest, FailureWithCommittedOutputCancelsRemainingAttempts) {
    start_master(TEST_FILE_1, TEST_FILE_1_SIZE, 1, 2);
    const std::string task_id = "map_task_0";
    std::string a = "worker_a";
    std::string b = "worker_b";
    std::string standby_id = "standby";
    auto& worker_a = add_worker(a, 1);
    auto& worker_b = add_worker(b, 1);
    ASSERT_TRUE(assert_workers_registered());
    ASSERT_TRUE(wait_for_receipts(2));
    add_worker(standby_id, 1);
    ASSERT_TRUE(assert_workers_registered());
    const auto output_path = master().output_root() / task_id;
    ASSERT_TRUE(boost::filesystem::create_directory(output_path));

    worker_a.fail_task(task_id);

    ASSERT_TRUE(wait_for_task_state(task_id, 1, 1, 1, 0));
    ASSERT_TRUE(assert_task_finished_on_workers(task_id, {b}));
    EXPECT_EQ(master().find_worker_state(a)->current_work.count(task_id), 0u);
    EXPECT_TRUE(master().find_worker_state(a)->finished.empty());
    EXPECT_EQ(master().find_worker_state(b)->current_work.count(task_id), 1u);
    EXPECT_TRUE(master().find_task(task_id)->state.workers.empty());

    worker_b.complete_task(task_id, output_path);
    ASSERT_TRUE(wait_for_task_state(task_id, 0, 1, 1, 0));
    ASSERT_TRUE(wait_for_receipts(2));
    ASSERT_TRUE(wait_for_task_state("reduce_task_0", 2, 0, 1, 0));
    ASSERT_TRUE(assert_task_finished_on_workers(task_id, {b}));
}

TEST_F(MasterStartupTest, AssignmentFailureWithCommittedOutputCancelsRemainingAttempts) {
    start_master(TEST_FILE_1, TEST_FILE_1_SIZE, 1, 2);
    const std::string task_id = "map_task_0";
    std::string a = "worker_a";
    std::string rejected_id = "rejected";
    std::string standby_id = "standby";
    auto& worker_a = add_worker(a, 1);
    ASSERT_TRUE(wait_for_acknowledgment(a, task_id));
    add_worker(standby_id, 0);
    ASSERT_TRUE(assert_workers_registered());
    const auto output_path = master().output_root() / task_id;
    ASSERT_TRUE(boost::filesystem::create_directory(output_path));

    auto& rejected = add_worker(rejected_id, 1, 0.0);
    ASSERT_TRUE(assert_workers_registered());
    ASSERT_TRUE(wait_for_task_state(task_id, 1, 1, 1, 0));
    ASSERT_TRUE(assert_task_finished_on_workers(task_id, {a}));
    EXPECT_TRUE(rejected.recieved_assignments().empty());
    EXPECT_EQ(master().find_worker_state(rejected_id)->pending.count(task_id), 0u);
    EXPECT_TRUE(master().find_worker_state(rejected_id)->current_work.empty());
    EXPECT_EQ(master().find_worker_state(a)->current_work.count(task_id), 1u);
    EXPECT_TRUE(master().find_task(task_id)->state.workers.empty());

    worker_a.complete_task(task_id, output_path);
    ASSERT_TRUE(wait_for_task_state(task_id, 0, 1, 1, 0));
    ASSERT_TRUE(wait_for_receipts(1));
    ASSERT_TRUE(wait_for_task_state("reduce_task_0", 1, 1, 1, 0));
    ASSERT_TRUE(assert_task_finished_on_workers(task_id, {a}));
}
