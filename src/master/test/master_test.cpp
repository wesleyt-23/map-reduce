#include <gtest/gtest.h>
#include "src/master/master.h"
#include <nlohmann/json.hpp>
#include "src/rpc/rpc.h"
#include "worker_stub.h"

#include <boost/asio/ip/address_v4.hpp>
#include <boost/filesystem/operations.hpp>

#include <chrono>
#include <cstddef>
#include <memory>
#include <string>
#include <unordered_set>
#include <vector>
#include <sstream>
#include <algorithm>

const std::string TEST_FILE_1 = "data/test-input-1.txt";
const std::uintmax_t TEST_FILE_1_SIZE = boost::filesystem::file_size(TEST_FILE_1);

using nlohmann::json;

class MasterStartupTest : public ::testing::Test {
protected:
    void start_master(const std::string& file_path, std::uintmax_t task_size, int num_partitions) {
        constexpr int num_worker_processes = 0;
        constexpr int max_workers_per_task = 1;
        master_ = std::make_unique<Master>(io_, file_path, task_size, num_partitions,
                                           boost::filesystem::path{}, 0, num_worker_processes,
                                           max_workers_per_task);
        master_->execute();
    }
    const Master& master() {
        return *master_;
    }
    const WorkerStub& add_worker(std::string& id, int capacity) {
        std::string master_host = boost::asio::ip::address_v4::loopback().to_string();
        workers_.push_back(std::make_unique<WorkerStub>(
            master_host, master_->listening_port(), id, capacity, io_
        ));
        return *(workers_.back());
    }
    ::testing::AssertionResult wait_for_receipts(std::size_t expected) {
        const auto deadline = std::chrono::steady_clock::now()
                    + std::chrono::seconds(1);
        while (recieved_count() < expected && io_.run_one_until(deadline) != 0) {}
        const auto actual = recieved_count();
        if (actual != expected) {
            return ::testing::AssertionFailure()
               << "Expected " << expected << " assignment receipts, got " << actual;
        }
        return ::testing::AssertionSuccess();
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
    ::testing::AssertionResult assert_assignment_equality() {
        std::ostringstream errors;
        std::unordered_set<std::string> all_worker_tasks;
        for (const auto& worker : workers_) {
            const std::string id = worker->get_worker_id();
            const auto* state = master_->find_worker_state(id);
            if (state == nullptr) {
                errors << "Missing worker " << id << std::endl;
                continue;
            }

            const std::vector<json> worker_tasks = worker->recieved_assignments();
            const auto& assigned_list = state->current_work;
            const std::unordered_set<std::string> assigned(assigned_list.begin(), assigned_list.end());
            if (assigned.size() != assigned_list.size()) {
                errors << "Master assigned duplicate work to worker " << id << std::endl;
            }
            std::unordered_set<std::string> received;
            for (const auto& task : worker_tasks) {
                const auto& task_id = task.at("task_id").get_ref<const std::string&>();
                if (!received.insert(task_id).second) {
                    errors << "Duplicate task " << task_id << " on worker " << id << std::endl;
                }
                if (!all_worker_tasks.insert(task_id).second) {
                    errors << "Task " << task_id << " already exists" << std::endl;
                }
            }
            if (received != assigned) {
                errors << "Assignment mismatch for worker " << id << std::endl;
            }
        }
        std::string details = errors.str();
        if (details.empty()) {
            return ::testing::AssertionSuccess();
        }
        return ::testing::AssertionFailure() << details;
    }
    ::testing::AssertionResult assert_under_assignment_capacity() {
        std::ostringstream errors;
        for (const auto& worker : workers_) {
            if (worker->capacity() < worker->recieved_assignments().size()) {
                errors << "Worker " << worker->get_worker_id() << " assigned over capacity" << std::endl;
            }
        }
        std::string details = errors.str();
        if (details.empty()) {
            return ::testing::AssertionSuccess();
        }
        return ::testing::AssertionFailure() << details;
    }
private:
    boost::asio::io_context io_;
    std::unique_ptr<Master> master_;
    std::vector<std::unique_ptr<WorkerStub>> workers_;

    std::size_t recieved_count() const {
        std::size_t count = 0;
        for (const auto& worker : workers_) {
            count += worker->recieved_assignments().size();
        }
        return count;
    };
};

// MASTER STARTUP TESTS
TEST_F(MasterStartupTest, BasicStartup1) {
    std::uintmax_t task_size = 40;
    start_master(TEST_FILE_1, task_size, 5);

    size_t num_tasks = (TEST_FILE_1_SIZE / task_size) + (TEST_FILE_1_SIZE % task_size != 0);
    EXPECT_EQ(num_tasks, master().pending_map_task_count());

    constexpr int worker_capacity = 2;
    const int num_workers = 3;
    for (int i = 0; i < num_workers; i++) {
        std::string worker_id = "worker-" + std::to_string(i);
        add_worker(worker_id, worker_capacity);
    }
    const std::size_t expected_receipts = num_workers * worker_capacity;
    ASSERT_TRUE(wait_for_receipts(expected_receipts));
    ASSERT_TRUE(assert_no_more_receipts());
    ASSERT_TRUE(assert_assignment_equality());
    ASSERT_TRUE(assert_under_assignment_capacity());
    ASSERT_EQ(master().pending_map_task_count(), num_tasks - expected_receipts) << "Expected " << (num_tasks -expected_receipts)
        << "pending tasks but recieved " << master().pending_map_task_count();
}

TEST_F(MasterStartupTest, BasicStartupScarceWork) {
    std::uintmax_t task_size = 400;
    start_master(TEST_FILE_1, task_size, 5);

    size_t num_tasks = (TEST_FILE_1_SIZE / task_size) + (TEST_FILE_1_SIZE % task_size != 0);
    EXPECT_EQ(num_tasks, master().pending_map_task_count());

    constexpr size_t worker_capacity = 2;
    const size_t num_workers = 3;
    for (int i = 0; i < num_workers; i++) {
        std::string worker_id = "worker-" + std::to_string(i);
        add_worker(worker_id, worker_capacity);
    }
    const std::size_t expected_receipts = std::min(num_workers * worker_capacity, num_tasks);
    ASSERT_TRUE(wait_for_receipts(expected_receipts));
    ASSERT_TRUE(assert_no_more_receipts());
    ASSERT_TRUE(assert_assignment_equality());
    ASSERT_TRUE(assert_under_assignment_capacity());
    ASSERT_EQ(master().pending_map_task_count(), num_tasks - expected_receipts) << "Expected " << (num_tasks -expected_receipts)
        << "pending tasks but recieved " << master().pending_map_task_count();
}
