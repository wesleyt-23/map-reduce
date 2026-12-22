#include "src/worker/worker_runtime.h"
#include "src/worker/worker_queue.h"
#include "src/rpc/rpc.h"

#include <boost/filesystem.hpp>
#include <boost/filesystem/fstream.hpp>
#include <gtest/gtest.h>

#include <cstdint>
#include <cstdlib>
#include <iterator>
#include <memory>
#include <optional>
#include <stdexcept>
#include <string>
#include <thread>
#include <utility>
#include <vector>

namespace fs = boost::filesystem;

const int ATTEMPT = 0;
const std::string TEST_FILE = "data/test-input-2.txt";

class MapTaskExecutionTest : public ::testing::Test {
protected:
    void SetUp() override {
        const char* test_tempdir = std::getenv("TEST_TMPDIR");
        const fs::path base = test_tempdir ? fs::path(test_tempdir) : fs::temp_directory_path();
        const fs::path directory = base / fs::unique_path("job-%%%%-%%%%-%%%%");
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

    std::pair<bool, std::string> execute(WorkerRuntime& runtime, Task& task) {
        return runtime.execute_map_task(task);
    }

    void expect_rejected_before_mapping(Task& task) {
        auto map = [](std::string, std::string, const Emit&) {
            ADD_FAILURE() << "Rejected task reached the mapper";
        };
        WorkerRuntime runtime(map, {}, "", 0, "worker", 1, 2, root_);
        EXPECT_THROW(execute(runtime, task), std::runtime_error);
        EXPECT_FALSE(fs::exists(root_ / task.task_id));
    }

    void expect_invalid_offsets(std::optional<std::uintmax_t> offset,
                                std::optional<std::uintmax_t> end_offset) {
        Task task{"task-1", ATTEMPT, TaskType::Map, TEST_FILE, std::nullopt, offset, end_offset};
        expect_rejected_before_mapping(task);
        EXPECT_TRUE(fs::is_empty(root_));
    }

    const fs::path get_root() {
        return root_;
    }

    std::string read_file(const fs::path& path) {
        fs::ifstream file;
        file.exceptions(std::ios::failbit | std::ios::badbit);
        file.open(path, std::ios::binary);
        return {std::istreambuf_iterator<char>(file), std::istreambuf_iterator<char>()};
    }

    fs::path root_;
};

TEST_F(MapTaskExecutionTest, TasksEvenSplit) {
    std::vector<std::string> records;
    Task first {
        "task-1",
        ATTEMPT,
        TaskType::Map,
        TEST_FILE,
        std::nullopt,
        0,
        3
    };
    Task second {
        "task-2",
        ATTEMPT,
        TaskType::Map,
        TEST_FILE,
        std::nullopt,
        4,
        7
    };
    Task third {
        "task-3",
        ATTEMPT,
        TaskType::Map,
        TEST_FILE,
        std::nullopt,
        8,
        12
    };
    auto map = [&](std::string document, std::string contents, const Emit& emit) {
        emit(contents, "1");
        records.push_back(contents);
    };
    WorkerRuntime runtime(map, {}, "", 0, "worker", 1, 1, get_root(), 10);
    ASSERT_TRUE(execute(runtime, first).first);
    ASSERT_EQ(records, std::vector<std::string>{"one"});
    records.clear();
    ASSERT_TRUE(execute(runtime, second).first);
    ASSERT_EQ(records, std::vector<std::string>{"two"});
    records.clear();
    ASSERT_TRUE(execute(runtime, third).first);
    ASSERT_EQ(records, std::vector<std::string>{"three"});
    records.clear();
}

TEST_F(MapTaskExecutionTest, OneBigTask) {
    std::vector<std::string> records;
    Task first {
        "task-1",
        ATTEMPT,
        TaskType::Map,
        TEST_FILE,
        std::nullopt,
        0,
        12
    };
    auto map = [&](std::string document, std::string contents, const Emit& emit) {
        emit(contents, "1");
        records.push_back(contents);
    };
    WorkerRuntime runtime(map, {}, "", 0, "worker", 1, 1, get_root(), 10);
    const auto [published, output_path] = execute(runtime, first);
    ASSERT_TRUE(published);
    EXPECT_EQ(output_path, (root_ / first.task_id).string());
    ASSERT_TRUE(fs::is_directory(output_path));
    EXPECT_FALSE(fs::exists(root_ / (first.task_id + ":" + std::to_string(first.attempt))));
    EXPECT_EQ(read_file(fs::path(output_path) / "part-0"), "3:one\n1:1\n3:two\n1:1\n5:three\n1:1\n");
    ASSERT_EQ(records, (std::vector<std::string>{"one", "two", "three"}));
    records.clear();
}

TEST_F(MapTaskExecutionTest, SplitTasks1) {
    std::vector<std::string> records;
    Task first {
        "task-1",
        ATTEMPT,
        TaskType::Map,
        TEST_FILE,
        std::nullopt,
        0,
        5
    };
    Task second {
        "task-2",
        ATTEMPT,
        TaskType::Map,
        TEST_FILE,
        std::nullopt,
        6,
        12
    };
    auto map = [&](std::string document, std::string contents, const Emit& emit) {
        emit(contents, "1");
        records.push_back(contents);
    };
    WorkerRuntime runtime(map, {}, "", 0, "worker", 1, 1, get_root(), 10);
    ASSERT_TRUE(execute(runtime, first).first);
    ASSERT_EQ(records, (std::vector<std::string>{"one", "two"}));
    records.clear();
    ASSERT_TRUE(execute(runtime, second).first);
    ASSERT_EQ(records, std::vector<std::string>{"three"});
}

TEST_F(MapTaskExecutionTest, SplitTasks2) {
    std::vector<std::string> records;
    Task first {
        "task-1",
        ATTEMPT,
        TaskType::Map,
        TEST_FILE,
        std::nullopt,
        0,
        5
    };
    Task second {
        "task-2",
        ATTEMPT,
        TaskType::Map,
        TEST_FILE,
        std::nullopt,
        6,
        7
    };
    Task third {
        "task-3",
        ATTEMPT,
        TaskType::Map,
        TEST_FILE,
        std::nullopt,
        8,
        12
    };
    auto map = [&](std::string document, std::string contents, const Emit& emit) {
        emit(contents, "1");
        records.push_back(contents);
    };
    WorkerRuntime runtime(map, {}, "", 0, "worker", 1, 1, get_root(), 10);
    ASSERT_TRUE(execute(runtime, first).first);
    ASSERT_EQ(records, (std::vector<std::string>{"one", "two"}));
    records.clear();
    const auto [published, output_path] = execute(runtime, second);
    ASSERT_TRUE(published);
    EXPECT_EQ(output_path, (root_ / second.task_id).string());
    ASSERT_TRUE(fs::is_directory(output_path));
    EXPECT_TRUE(read_file(fs::path(output_path) / "part-0").empty());
    ASSERT_EQ(records, std::vector<std::string>());
    ASSERT_TRUE(execute(runtime, third).first);
    ASSERT_EQ(records, std::vector<std::string>{"three"});
}

TEST_F(MapTaskExecutionTest, MultipleAttempts) {
    std::vector<std::string> records;
    Task first {
        "task-1",
        ATTEMPT,
        TaskType::Map,
        TEST_FILE,
        std::nullopt,
        0,
        6
    };
    Task second {
        "task-1",
        1,
        TaskType::Map,
        TEST_FILE,
        std::nullopt,
        0,
        12
    };
    auto map = [&](std::string document, std::string contents, const Emit& emit) {
        emit(contents, "1");
        records.push_back(contents);
    };
    WorkerRuntime runtime(map, {}, "", 0, "worker", 1, 1, get_root(), 10);
    std::string task_dir = (get_root() / first.task_id).string();
    const auto [first_published, first_output_path] = execute(runtime, first);
    ASSERT_TRUE(first_published);
    EXPECT_EQ(first_output_path, task_dir);
    ASSERT_TRUE(fs::is_directory(first_output_path));
    ASSERT_EQ(records, (std::vector<std::string>{"one", "two"}));
    records.clear();
    const auto [second_published, second_output_path] = execute(runtime, second);
    ASSERT_FALSE(second_published);
    EXPECT_EQ(second_output_path, task_dir);
    EXPECT_EQ(second_output_path, first_output_path);
    ASSERT_TRUE(fs::is_directory(second_output_path));
    ASSERT_EQ(records, (std::vector<std::string>{"one", "two", "three"}));
    EXPECT_FALSE(fs::exists(root_ / (first.task_id + ":" + std::to_string(first.attempt))));
    EXPECT_FALSE(fs::exists(root_ / (second.task_id + ":" + std::to_string(second.attempt))));

    const fs::path output_file = fs::path(second_output_path) / "part-0";
    ASSERT_TRUE(fs::exists(output_file));

    EXPECT_EQ(read_file(output_file), "3:one\n1:1\n3:two\n1:1\n");
}

TEST_F(MapTaskExecutionTest, CancelledBeforeExecutionSkipsMapping) {
    auto task = std::make_shared<Task>(Task{
        "task-1", 1, TaskType::Map, (root_ / "missing-input.txt").string(),
        std::nullopt, 0, 12
    });
    const auto committed = root_ / task->task_id;
    ASSERT_TRUE(fs::create_directory(committed));
    fs::ofstream file(committed / "part-0", std::ios::binary);
    file << "committed output";
    file.close();
    ASSERT_TRUE(file);

    WorkerQueue queue(1);
    ASSERT_EQ(queue.enqueue(task).status, AssignTaskStatus::SUCCESS);
    queue.cancel_task(task->task_id);
    auto cancelled = queue.poll();
    ASSERT_EQ(cancelled, task);
    ASSERT_TRUE(cancelled->is_cancelled->load());

    auto map = [](std::string, std::string, const Emit&) {
        ADD_FAILURE() << "Cancelled task reached the mapper";
    };
    WorkerRuntime runtime(map, {}, "", 0, "worker", 1, 1, root_);
    const auto [published, output_path] = execute(runtime, *cancelled);

    EXPECT_FALSE(published);
    EXPECT_EQ(output_path, committed.string());
    EXPECT_FALSE(fs::exists(root_ / "task-1:1"));
    EXPECT_EQ(read_file(committed / "part-0"), "committed output");
}

TEST_F(MapTaskExecutionTest, CancellationDuringExecutionRemovesFlushedOutput) {
    auto task = std::make_shared<Task>(Task{
        "task-1", 1, TaskType::Map, TEST_FILE, std::nullopt, 0, 12
    });
    const auto attempt = root_ / "task-1:1";
    WorkerQueue queue(1);
    ASSERT_EQ(queue.enqueue(task).status, AssignTaskStatus::SUCCESS);
    auto running = queue.poll();
    ASSERT_EQ(running, task);
    ASSERT_FALSE(running->is_cancelled->load());

    std::vector<std::string> records;
    auto map = [&](std::string, std::string contents, const Emit& emit) {
        records.push_back(contents);
        emit(contents, "1");
        EXPECT_GT(fs::file_size(attempt / "part-0"), 0u);
        std::thread canceller([&] {
            queue.cancel_task(task->task_id);
        });
        canceller.join();
    };
    WorkerRuntime runtime(map, {}, "", 0, "worker", 1, 1, root_, /*buffer_threshold=*/1);
    const auto [published, output_path] = execute(runtime, *running);

    EXPECT_FALSE(published);
    EXPECT_EQ(output_path, (root_ / task->task_id).string());
    EXPECT_EQ(records, std::vector<std::string>{"one"});
    EXPECT_TRUE(running->is_cancelled->load());
    EXPECT_TRUE(fs::is_empty(root_));
}

TEST_F(MapTaskExecutionTest, CancellationDuringExecutionPreservesCommittedOutput) {
    auto task = std::make_shared<Task>(Task{
        "task-1", 1, TaskType::Map, TEST_FILE, std::nullopt, 0, 12
    });
    const auto attempt = root_ / "task-1:1";
    const auto committed = root_ / task->task_id;
    WorkerQueue queue(1);
    ASSERT_EQ(queue.enqueue(task).status, AssignTaskStatus::SUCCESS);
    auto running = queue.poll();

    std::vector<std::string> records;
    auto map = [&](std::string, std::string contents, const Emit& emit) {
        records.push_back(contents);
        emit(contents, "1");
        EXPECT_GT(fs::file_size(attempt / "part-0"), 0u);

        ASSERT_TRUE(fs::create_directory(committed));
        fs::ofstream file(committed / "part-0", std::ios::binary);
        file << "committed output";
        file.close();
        ASSERT_TRUE(file);
        queue.cancel_task(task->task_id);
    };
    WorkerRuntime runtime(map, {}, "", 0, "worker", 1, 1, root_, /*buffer_threshold=*/1);
    const auto [published, output_path] = execute(runtime, *running);

    EXPECT_FALSE(published);
    EXPECT_EQ(output_path, committed.string());
    EXPECT_EQ(records, std::vector<std::string>{"one"});
    EXPECT_FALSE(fs::exists(attempt));
    EXPECT_EQ(read_file(committed / "part-0"), "committed output");
}

TEST_F(MapTaskExecutionTest, RejectsMissingStartOffset) {
    expect_invalid_offsets(std::nullopt, 4);
}

TEST_F(MapTaskExecutionTest, RejectsMissingEndOffset) {
    expect_invalid_offsets(0, std::nullopt);
}

TEST_F(MapTaskExecutionTest, RejectsEndBeforeStart) {
    expect_invalid_offsets(8, 4);
}

TEST_F(MapTaskExecutionTest, RejectsEndPastFileSize) {
    expect_invalid_offsets(0, fs::file_size(TEST_FILE) + 1);
}

TEST_F(MapTaskExecutionTest, RejectsEmptyRangeBeyondEndOfFile) {
    const auto past_end = fs::file_size(TEST_FILE) + 1;
    expect_invalid_offsets(past_end, past_end);
}

TEST_F(MapTaskExecutionTest, RejectsExistingEmptyAttemptDirectory) {
    Task task{"task-1", 1, TaskType::Map, TEST_FILE, std::nullopt, 0, 4};
    const auto attempt = root_ / "task-1:1";
    ASSERT_TRUE(fs::create_directory(attempt));

    expect_rejected_before_mapping(task);

    ASSERT_TRUE(fs::is_directory(attempt));
    EXPECT_TRUE(fs::is_empty(attempt));
}

TEST_F(MapTaskExecutionTest, RejectsDuplicateAttemptWithoutModifyingPartitions) {
    Task task{"task-1", 2, TaskType::Map, TEST_FILE, std::nullopt, 0, 4};
    const auto attempt = root_ / "task-1:2";
    ASSERT_TRUE(fs::create_directory(attempt));
    const auto partition = attempt / "part-0";
    fs::ofstream file(partition, std::ios::binary);
    file << "original data";
    file.close();
    ASSERT_TRUE(file);

    expect_rejected_before_mapping(task);

    ASSERT_TRUE(fs::is_regular_file(partition));
    EXPECT_EQ(read_file(partition), "original data");
    EXPECT_FALSE(fs::exists(attempt / "part-1"));
}

TEST_F(MapTaskExecutionTest, CleansUpFlushedOutputAndRethrowsMapperException) {
    struct MapperError : std::runtime_error {
        using std::runtime_error::runtime_error;
    };
    Task task{"task-1", 1, TaskType::Map, TEST_FILE, std::nullopt, 0, 4};
    auto map = [&](std::string, std::string contents, const Emit& emit) {
        emit(contents, "1");
        EXPECT_GT(fs::file_size(root_ / "task-1:1" / "part-0"), 0u);
        throw MapperError("Mapper failed after emitting a record");
    };
    WorkerRuntime runtime(map, {}, "", 0, "worker", 1, 1, root_, /*buffer_threshold=*/1);

    EXPECT_THROW(execute(runtime, task), MapperError);
    EXPECT_TRUE(fs::is_empty(root_));
}
