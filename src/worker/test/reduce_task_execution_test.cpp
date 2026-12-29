#include "src/worker/map_task_writer.h"
#include "src/worker/task_writer.h"
#include "src/worker/worker_queue.h"
#include "src/worker/worker_runtime.h"
#include "src/rpc/rpc.h"

#include <boost/filesystem.hpp>
#include <boost/filesystem/fstream.hpp>
#include <gtest/gtest.h>

#include <cstdlib>
#include <initializer_list>
#include <iterator>
#include <memory>
#include <optional>
#include <stdexcept>
#include <string>
#include <string_view>
#include <thread>
#include <utility>
#include <vector>

namespace fs = boost::filesystem;

class ReduceTaskExecutionTest : public ::testing::Test {
protected:
    void SetUp() override {
        const char* test_tmpdir = std::getenv("TEST_TMPDIR");
        const fs::path base = test_tmpdir ? fs::path(test_tmpdir) : fs::temp_directory_path();
        const fs::path directory = base / fs::unique_path("reduce-task-execution-%%%%-%%%%-%%%%");
        ASSERT_TRUE(fs::create_directory(directory));
        root_ = directory;
    }

    void TearDown() override {
        if (!root_.empty()) {
            boost::system::error_code ec;
            fs::remove_all(root_, ec);
            EXPECT_FALSE(ec) << ec.message();
        }
    }

    WorkerRuntime make_runtime(ReduceFunction reduce, std::size_t buffer_threshold = 10000,
                               int partitions = 2) {
        return WorkerRuntime({}, std::move(reduce), "", 0, "worker", 1,
                             partitions, root_, buffer_threshold);
    }

    std::pair<bool, std::string> execute(WorkerRuntime& runtime, Task& task) {
        return runtime.execute_reduce_task(task);
    }

    bool publish_map_task(const std::string& location, int partitions,
                          std::initializer_list<std::pair<std::string_view, std::string_view>> records) {
        Task task{location, 1, TaskType::Map, std::string("input.txt"),
                  std::nullopt, 0, 100, std::nullopt};
        auto attempt = (root_ / (location + ":1")).string();
        MapTaskWriter writer(partitions, 1, task, attempt);
        for (auto [key, value] : records) {
            writer.emit(key, value);
        }
        return writer.publish();
    }

    bool publish_inputs() {
        // FNV-1a modulo 2 places b and d in partition 1 and a in partition 0.
        return publish_map_task("map_task_0", 2, {{"d", "3"}, {"b", "1"}, {"a", "9"}}) &&
               publish_map_task("map_task_1", 2, {{"b", "2"}, {"b", "4"}});
    }

    fs::path attempt_directory(const Task& task) const {
        return root_ / (task.task_id + ":" + std::to_string(task.attempt));
    }

    fs::path published_directory(const Task& task) const {
        return root_ / task.task_id;
    }

    fs::path output_file(const Task& task) const {
        return published_directory(task) / task.task_id;
    }

    static void write_file(const fs::path& path, std::string_view contents) {
        fs::ofstream file;
        file.exceptions(std::ios::failbit | std::ios::badbit);
        file.open(path, std::ios::binary);
        file << contents;
        file.close();
    }

    static std::string read_file(const fs::path& path) {
        fs::ifstream file;
        file.exceptions(std::ios::failbit | std::ios::badbit);
        file.open(path, std::ios::binary);
        return {std::istreambuf_iterator<char>(file), std::istreambuf_iterator<char>()};
    }

    template <typename Error>
    void expect_rejected_before_reducing(Task& task) {
        auto runtime = make_runtime([](std::string, const Next&, const ReduceEmit&) {
            ADD_FAILURE() << "Rejected task reached the reducer";
        });
        EXPECT_THROW(execute(runtime, task), Error);
    }

    void expect_no_output(const Task& task) const {
        EXPECT_FALSE(fs::exists(attempt_directory(task)));
        EXPECT_FALSE(fs::exists(published_directory(task)));
    }

    fs::path root_;
    Task task_{"reduce_task_1", 1, TaskType::Reduce, std::nullopt, 1,
               std::nullopt, std::nullopt,
               std::vector<std::string>{"map_task_0", "map_task_1"}};
};

TEST_F(ReduceTaskExecutionTest, ReducesAssignedPartitionAcrossMapTasks) {
    ASSERT_TRUE(publish_inputs());
    std::vector<std::string> keys;

    auto runtime = make_runtime([&](std::string key, const Next& next, const ReduceEmit& emit) {
        keys.push_back(key);
        std::string_view value;
        int sum = 0;
        while (next(value)) {
            sum += std::stoi(std::string(value));
        }
        emit(std::to_string(sum));
    });

    const auto [published, output_path] = execute(runtime, task_);
    ASSERT_TRUE(published);
    EXPECT_EQ(output_path, published_directory(task_).string());
    EXPECT_EQ(keys, (std::vector<std::string>{"b", "d"}));
    EXPECT_EQ(read_file(output_file(task_)), "1:b\n1:7\n1:d\n1:3\n");
    EXPECT_FALSE(fs::exists(attempt_directory(task_)));
}

TEST_F(ReduceTaskExecutionTest, DrainsUnconsumedValuesAndSupportsMultipleOrZeroOutputs) {
    ASSERT_TRUE(publish_map_task("map_task_0", 2, {{"b", "1"}, {"d", "3"}, {"f", "5"}}));
    ASSERT_TRUE(publish_map_task("map_task_1", 2, {{"b", "2"}, {"d", "4"}}));
    std::vector<std::string> keys;

    auto runtime = make_runtime([&](std::string key, const Next& next, const ReduceEmit& emit) {
        if (!keys.empty() && keys.back() == key) {
            throw std::runtime_error("Reducer invoked repeatedly for the same key");
        }
        keys.push_back(key);
        if (key == "b") {
            std::string_view value;
            ASSERT_TRUE(next(value));
            emit("first");
            emit("second");
        } else if (key == "f") {
            emit("last");
        }
    }, 1);

    ASSERT_TRUE(execute(runtime, task_).first);
    EXPECT_EQ(keys, (std::vector<std::string>{"b", "d", "f"}));
    EXPECT_EQ(read_file(output_file(task_)), "1:b\n5:first\n1:b\n6:second\n1:f\n4:last\n");
    EXPECT_FALSE(fs::exists(attempt_directory(task_)));
}

TEST_F(ReduceTaskExecutionTest, EmptyPartitionPublishesWithoutInvokingReducer) {
    ASSERT_TRUE(publish_map_task("map_task_0", 2, {{"a", "other partition"}}));
    ASSERT_TRUE(publish_map_task("map_task_1", 2, {}));

    auto runtime = make_runtime([](std::string, const Next&, const ReduceEmit&) {
        ADD_FAILURE() << "Empty partition reached the reducer";
    });

    const auto [published, output_path] = execute(runtime, task_);
    ASSERT_TRUE(published);
    EXPECT_EQ(output_path, published_directory(task_).string());
    ASSERT_TRUE(fs::is_regular_file(output_file(task_)));
    EXPECT_EQ(fs::file_size(output_file(task_)), 0u);
    EXPECT_FALSE(fs::exists(attempt_directory(task_)));
}

TEST_F(ReduceTaskExecutionTest, PreservesEmptyKeysAndBinaryValues) {
    const std::string key("a\0:\n", 4);
    const std::string value("x\0:\n", 4);
    ASSERT_TRUE(publish_map_task("map_task_0", 1, {{key, value}, {"", ""}}));
    task_.reduce_partition = 0;
    task_.map_tasks = std::vector<std::string>{"map_task_0"};

    auto runtime = make_runtime([](std::string, const Next& next, const ReduceEmit& emit) {
        std::string_view value;
        while (next(value)) {
            emit(value);
        }
    }, 1, 1);

    ASSERT_TRUE(execute(runtime, task_).first);
    EXPECT_EQ(read_file(output_file(task_)), task_writer::encode("", "") + task_writer::encode(key, value));
}

TEST_F(ReduceTaskExecutionTest, MultipleAttemptsPreserveFirstPublishedOutput) {
    ASSERT_TRUE(publish_inputs());
    Task second = task_;
    ++second.attempt;
    std::string result = "winner";
    auto runtime = make_runtime([&](std::string, const Next&, const ReduceEmit& emit) {
        emit(result);
    });

    const auto [first_published, first_path] = execute(runtime, task_);
    ASSERT_TRUE(first_published);
    result = "loser";
    const auto [second_published, second_path] = execute(runtime, second);

    EXPECT_FALSE(second_published);
    EXPECT_EQ(first_path, published_directory(task_).string());
    EXPECT_EQ(second_path, first_path);
    EXPECT_EQ(read_file(output_file(task_)), "1:b\n6:winner\n1:d\n6:winner\n");
    EXPECT_FALSE(fs::exists(attempt_directory(task_)));
    EXPECT_FALSE(fs::exists(attempt_directory(second)));
}

TEST_F(ReduceTaskExecutionTest, CancelledBeforeExecutionSkipsMissingInput) {
    auto task = std::make_shared<Task>(task_);
    task->map_tasks = std::vector<std::string>{"missing_map_task"};
    ASSERT_TRUE(fs::create_directory(published_directory(*task)));
    write_file(output_file(*task), "committed output");

    WorkerQueue queue(1);
    ASSERT_EQ(queue.enqueue(task).status, AssignTaskStatus::SUCCESS);
    queue.cancel_task(task->task_id);
    auto cancelled = queue.poll();
    ASSERT_EQ(cancelled, task);
    ASSERT_TRUE(cancelled->is_cancelled->load());

    auto runtime = make_runtime([](std::string, const Next&, const ReduceEmit&) {
        ADD_FAILURE() << "Cancelled task reached the reducer";
    });
    const auto [published, output_path] = execute(runtime, *cancelled);

    EXPECT_FALSE(published);
    EXPECT_EQ(output_path, published_directory(*task).string());
    EXPECT_FALSE(fs::exists(attempt_directory(*task)));
    EXPECT_EQ(read_file(output_file(*task)), "committed output");
}

TEST_F(ReduceTaskExecutionTest, CancellationDuringExecutionRemovesFlushedOutput) {
    ASSERT_TRUE(publish_inputs());
    auto task = std::make_shared<Task>(task_);
    WorkerQueue queue(1);
    ASSERT_EQ(queue.enqueue(task).status, AssignTaskStatus::SUCCESS);
    auto running = queue.poll();
    ASSERT_EQ(running, task);
    std::vector<std::string> keys;

    auto runtime = make_runtime([&](std::string key, const Next&, const ReduceEmit& emit) {
        keys.push_back(key);
        emit("partial");
        EXPECT_GT(fs::file_size(attempt_directory(*task) / task->task_id), 0u);
        std::thread canceller([&] { queue.cancel_task(task->task_id); });
        canceller.join();
    }, 1);

    const auto [published, output_path] = execute(runtime, *running);
    EXPECT_FALSE(published);
    EXPECT_EQ(output_path, published_directory(*task).string());
    EXPECT_EQ(keys, std::vector<std::string>{"b"});
    EXPECT_TRUE(task->is_cancelled->load());
    expect_no_output(*task);
}

TEST_F(ReduceTaskExecutionTest, CancellationDuringExecutionPreservesCommittedOutput) {
    ASSERT_TRUE(publish_inputs());
    auto task = std::make_shared<Task>(task_);
    WorkerQueue queue(1);
    ASSERT_EQ(queue.enqueue(task).status, AssignTaskStatus::SUCCESS);
    auto running = queue.poll();
    ASSERT_EQ(running, task);

    auto runtime = make_runtime([&](std::string, const Next&, const ReduceEmit& emit) {
        emit("partial");
        EXPECT_GT(fs::file_size(attempt_directory(*task) / task->task_id), 0u);
        ASSERT_TRUE(fs::create_directory(published_directory(*task)));
        write_file(output_file(*task), "committed output");
        queue.cancel_task(task->task_id);
    }, 1);

    const auto [published, output_path] = execute(runtime, *running);
    EXPECT_FALSE(published);
    EXPECT_EQ(output_path, published_directory(*task).string());
    EXPECT_FALSE(fs::exists(attempt_directory(*task)));
    EXPECT_EQ(read_file(output_file(*task)), "committed output");
}

TEST_F(ReduceTaskExecutionTest, CleansUpFlushedOutputAndRethrowsReducerException) {
    struct ReducerError : std::runtime_error {
        using std::runtime_error::runtime_error;
    };
    ASSERT_TRUE(publish_inputs());

    auto runtime = make_runtime([&](std::string, const Next&, const ReduceEmit& emit) {
        emit("partial");
        EXPECT_GT(fs::file_size(attempt_directory(task_) / task_.task_id), 0u);
        throw ReducerError("Reducer failed after emitting a record");
    }, 1);

    EXPECT_THROW(execute(runtime, task_), ReducerError);
    expect_no_output(task_);
}

TEST_F(ReduceTaskExecutionTest, CleansUpWhenEmissionOrPublicationFlushFails) {
    ASSERT_TRUE(publish_map_task("map_task_0", 2, {{"b", "1"}}));
    ASSERT_TRUE(publish_map_task("map_task_1", 2, {}));

    for (std::size_t threshold : {1u, 10000u}) {
        SCOPED_TRACE(threshold);
        auto runtime = make_runtime([&](std::string, const Next&, const ReduceEmit& emit) {
            const auto path = attempt_directory(task_) / task_.task_id;
            ASSERT_TRUE(fs::remove(path));
            ASSERT_TRUE(fs::create_directory(path));
            emit("value");
        }, threshold);

        EXPECT_THROW(execute(runtime, task_), std::ios_base::failure);
        expect_no_output(task_);
    }
}

TEST_F(ReduceTaskExecutionTest, RejectsMissingOrInvalidPartition) {
    for (const auto& partition : {std::optional<int>{}, std::optional<int>{-1}, std::optional<int>{2}}) {
        task_.reduce_partition = partition;
        expect_rejected_before_reducing<std::invalid_argument>(task_);
        expect_no_output(task_);
    }
}

TEST_F(ReduceTaskExecutionTest, RejectsMissingMapTaskLocations) {
    task_.map_tasks.reset();
    expect_rejected_before_reducing<std::invalid_argument>(task_);
    expect_no_output(task_);
}

TEST_F(ReduceTaskExecutionTest, RejectsMissingIntermediateFile) {
    ASSERT_TRUE(publish_map_task("map_task_0", 2, {{"b", "1"}}));
    expect_rejected_before_reducing<std::runtime_error>(task_);
    expect_no_output(task_);
}

TEST_F(ReduceTaskExecutionTest, RejectsTruncatedIntermediateFile) {
    ASSERT_TRUE(publish_map_task("map_task_0", 2, {{"b", "1"}}));
    ASSERT_TRUE(publish_map_task("map_task_1", 2, {}));
    write_file(root_ / "map_task_1" / "part-1", "1:b\n2:x");

    expect_rejected_before_reducing<std::runtime_error>(task_);
    expect_no_output(task_);
}

TEST_F(ReduceTaskExecutionTest, RejectsDuplicateAttemptWithoutModifyingOutput) {
    ASSERT_TRUE(publish_inputs());
    const auto attempt = attempt_directory(task_);
    ASSERT_TRUE(fs::create_directory(attempt));
    const auto file = attempt / task_.task_id;
    write_file(file, "original data");

    expect_rejected_before_reducing<std::runtime_error>(task_);
    EXPECT_EQ(read_file(file), "original data");
    EXPECT_FALSE(fs::exists(published_directory(task_)));
}

TEST_F(ReduceTaskExecutionTest, RejectsInvalidTaskIdentifiers) {
    for (const auto& id : {std::string(), std::string("."), std::string(".."),
                           std::string("bad/id"), std::string("bad\\id"), std::string("a\0b", 3)}) {
        task_.task_id = id;
        expect_rejected_before_reducing<std::invalid_argument>(task_);
        EXPECT_TRUE(fs::is_empty(root_));
    }
}
