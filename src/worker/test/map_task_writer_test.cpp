#include "src/worker/map_task_writer.h"

#include <boost/filesystem.hpp>
#include <boost/filesystem/fstream.hpp>
#include <gtest/gtest.h>

#include <cstdlib>
#include <future>
#include <iterator>
#include <optional>
#include <stdexcept>
#include <string>
#include <string_view>

namespace {

namespace fs = boost::filesystem;

class MapTaskWriterTest : public ::testing::Test {
protected:
    void SetUp() override {
        const char* test_tmpdir = std::getenv("TEST_TMPDIR");
        const fs::path base = test_tmpdir ? fs::path(test_tmpdir) : fs::temp_directory_path();
        const fs::path directory = base / fs::unique_path("map-task-writer-%%%%-%%%%-%%%%");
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

    std::string attempt_directory(const Task& task) const {
        return (root_ / (task.task_id + ".attempt-" + std::to_string(task.attempt))).string();
    }

    fs::path published_directory() const {
        return root_ / task_.task_id;
    }

    static fs::path partition_path(const fs::path& directory, int partition) {
        return directory / ("part-" + std::to_string(partition));
    }

    static std::string read_file(const fs::path& path) {
        fs::ifstream file;
        file.exceptions(std::ios::failbit | std::ios::badbit);
        file.open(path, std::ios::binary);
        return {std::istreambuf_iterator<char>(file), std::istreambuf_iterator<char>()};
    }

    static void emit(MapTaskWriter& writer, std::string_view key, std::string_view value) {
        writer.emit(key, value);
    }

    fs::path root_;
    Task task_{"map_task_0", 1, TaskType::Map, std::string("input.txt"), std::nullopt, 0, 100};
};

TEST_F(MapTaskWriterTest, CreatesAnEmptyFileForEveryPartition) {
    auto attempt = attempt_directory(task_);
    MapTaskWriter writer(3, 100, task_, attempt);

    ASSERT_TRUE(fs::is_directory(attempt));
    EXPECT_EQ(std::distance(fs::directory_iterator(attempt), fs::directory_iterator()), 3);
    for (int partition = 0; partition < 3; ++partition) {
        const auto path = partition_path(attempt, partition);
        ASSERT_TRUE(fs::is_regular_file(path));
        EXPECT_EQ(fs::file_size(path), 0);
    }
}

TEST_F(MapTaskWriterTest, RejectsNonpositivePartitionCount) {
    auto attempt = attempt_directory(task_);

    EXPECT_THROW(MapTaskWriter(0, 100, task_, attempt), std::invalid_argument);
    EXPECT_THROW(MapTaskWriter(-1, 100, task_, attempt), std::invalid_argument);
    EXPECT_FALSE(fs::exists(attempt));
}

TEST_F(MapTaskWriterTest, RejectsExistingAttemptWithoutTruncatingFiles) {
    auto attempt = attempt_directory(task_);
    MapTaskWriter writer(1, 1, task_, attempt);
    emit(writer, "key", "original");
    const auto path = partition_path(attempt, 0);

    EXPECT_THROW(MapTaskWriter(1, 1, task_, attempt), std::runtime_error);
    EXPECT_EQ(read_file(path), "3:key\n8:original\n");
}

TEST_F(MapTaskWriterTest, FlushesAtThresholdAndAppendsSubsequentBatches) {
    auto attempt = attempt_directory(task_);
    MapTaskWriter writer(1, 10, task_, attempt);
    const auto path = partition_path(attempt, 0);
    const std::string first_batch = "1:k\n1:a\n1:k\n1:b\n";

    emit(writer, "k", "a");
    EXPECT_TRUE(read_file(path).empty());
    emit(writer, "k", "b");
    EXPECT_EQ(read_file(path), first_batch);

    emit(writer, "k", "c");
    EXPECT_EQ(read_file(path), first_batch);
    emit(writer, "k", "d");
    EXPECT_EQ(read_file(path), first_batch + "1:k\n1:c\n1:k\n1:d\n");
}

TEST_F(MapTaskWriterTest, BufferThresholdAppliesToEachPartitionIndependently) {
    auto attempt = attempt_directory(task_);
    MapTaskWriter writer(4, 10, task_, attempt);
    const auto first_partition = partition_path(attempt, 0);
    const auto second_partition = partition_path(attempt, 1);

    // FNV-1a modulo 4 places a and b into partitions 0 and 1, respectively.
    emit(writer, "a", "1");
    emit(writer, "b", "2");
    EXPECT_TRUE(read_file(first_partition).empty());
    EXPECT_TRUE(read_file(second_partition).empty());

    emit(writer, "a", "3");
    EXPECT_EQ(read_file(first_partition), "1:a\n1:1\n1:a\n1:3\n");
    EXPECT_TRUE(read_file(second_partition).empty());
}

TEST_F(MapTaskWriterTest, PublishFlushesAllPartitionsAndRoutesKeysByHash) {
    auto attempt = attempt_directory(task_);
    MapTaskWriter writer(3, 100, task_, attempt);

    // FNV-1a modulo 3 places apple in partition 0 and banana and cherry in partition 2.
    emit(writer, "apple", "1");
    emit(writer, "banana", "2");
    emit(writer, "cherry", "3");
    emit(writer, "banana", "4");
    for (int partition = 0; partition < 3; ++partition) {
        EXPECT_EQ(fs::file_size(partition_path(attempt, partition)), 0);
    }

    ASSERT_TRUE(writer.publish());
    EXPECT_FALSE(fs::exists(attempt));
    EXPECT_EQ(read_file(partition_path(published_directory(), 0)), "5:apple\n1:1\n");
    EXPECT_TRUE(read_file(partition_path(published_directory(), 1)).empty());
    EXPECT_EQ(read_file(partition_path(published_directory(), 2)),
              "6:banana\n1:2\n6:cherry\n1:3\n6:banana\n1:4\n");
}

TEST_F(MapTaskWriterTest, EmitCopiesKeysAndValuesUntilFlush) {
    auto attempt = attempt_directory(task_);
    MapTaskWriter writer(1, 100, task_, attempt);
    std::string key = "key";
    std::string value = "value";

    emit(writer, key, value);
    key[0] = 'X';
    value[0] = 'Y';

    ASSERT_TRUE(writer.publish());
    EXPECT_EQ(read_file(partition_path(published_directory(), 0)), "3:key\n5:value\n");
}

TEST_F(MapTaskWriterTest, LengthPrefixesPreserveDelimitersAndNullBytes) {
    auto attempt = attempt_directory(task_);
    MapTaskWriter writer(1, 100, task_, attempt);
    const std::string key = "0123456789:\t\n";
    const std::string value("x\0:y\n", 5);

    emit(writer, key, value);
    emit(writer, "", "");

    ASSERT_TRUE(writer.publish());
    const std::string expected = "13:" + key + "\n5:" + value + "\n0:\n0:\n";
    const auto path = partition_path(published_directory(), 0);
    EXPECT_EQ(read_file(path), expected);

    fs::ifstream input(path, std::ios::binary);
    input.exceptions(std::ios::failbit | std::ios::badbit);

    const auto first = task_writer::decode(input);
    ASSERT_TRUE(first.has_value());
    EXPECT_EQ(first->first, key);
    EXPECT_EQ(first->second, value);

    const auto second = task_writer::decode(input);
    ASSERT_TRUE(second.has_value());
    EXPECT_TRUE(second->first.empty());
    EXPECT_TRUE(second->second.empty());

    EXPECT_FALSE(task_writer::decode(input).has_value());
    EXPECT_FALSE(task_writer::decode(input).has_value());
}

TEST_F(MapTaskWriterTest, DecodeRejectsTruncatedPartitionRecord) {
    const auto path = root_ / "truncated";
    {
        fs::ofstream file(path, std::ios::binary);
        file << "1:k\n";
        ASSERT_TRUE(file.good());
    }

    fs::ifstream input(path, std::ios::binary);
    ASSERT_TRUE(input.is_open());
    EXPECT_THROW(task_writer::decode(input), std::runtime_error);
}

TEST_F(MapTaskWriterTest, EmptyPairsTriggerAFlush) {
    auto attempt = attempt_directory(task_);
    MapTaskWriter writer(1, 4, task_, attempt);

    emit(writer, "", "");

    EXPECT_EQ(read_file(partition_path(attempt, 0)), "0:\n0:\n");
}

TEST_F(MapTaskWriterTest, LaterAttemptCannotReplacePublishedOutput) {
    Task second_task = task_;
    second_task.attempt = 2;
    auto first_attempt = attempt_directory(task_);
    auto second_attempt = attempt_directory(second_task);
    MapTaskWriter first(1, 100, task_, first_attempt);
    MapTaskWriter second(1, 100, second_task, second_attempt);

    emit(first, "key", "winner");
    emit(second, "key", "loser");

    ASSERT_TRUE(first.publish());
    EXPECT_FALSE(second.publish());
    EXPECT_FALSE(fs::exists(first_attempt));
    EXPECT_FALSE(fs::exists(second_attempt));
    EXPECT_EQ(read_file(partition_path(published_directory(), 0)), "3:key\n6:winner\n");
}

TEST_F(MapTaskWriterTest, ConcurrentAttemptsPublishExactlyOneWinner) {
    Task second_task = task_;
    second_task.attempt = 2;
    auto first_attempt = attempt_directory(task_);
    auto second_attempt = attempt_directory(second_task);
    MapTaskWriter first(1, 100, task_, first_attempt);
    MapTaskWriter second(1, 100, second_task, second_attempt);

    emit(first, "key", "first");
    emit(second, "key", "second");

    auto first_result = std::async(std::launch::async, [&first] { return first.publish(); });
    const bool second_won = second.publish();
    const bool first_won = first_result.get();

    ASSERT_NE(first_won, second_won);
    EXPECT_FALSE(fs::exists(first_attempt));
    EXPECT_FALSE(fs::exists(second_attempt));
    EXPECT_EQ(read_file(partition_path(published_directory(), 0)),
              first_won ? "3:key\n5:first\n" : "3:key\n6:second\n");
}

TEST_F(MapTaskWriterTest, EmptyMapOutputStillWinsPublicationRace) {
    Task second_task = task_;
    second_task.attempt = 2;
    auto first_attempt = attempt_directory(task_);
    auto second_attempt = attempt_directory(second_task);
    MapTaskWriter first(2, 100, task_, first_attempt);
    MapTaskWriter second(2, 100, second_task, second_attempt);

    emit(second, "key", "loser");
    ASSERT_TRUE(first.publish());
    EXPECT_FALSE(second.publish());
    EXPECT_FALSE(fs::exists(second_attempt));
    EXPECT_EQ(fs::file_size(partition_path(published_directory(), 0)), 0);
    EXPECT_EQ(fs::file_size(partition_path(published_directory(), 1)), 0);
}

TEST_F(MapTaskWriterTest, CancelRemovesOnlyItsAttempt) {
    Task second_task = task_;
    second_task.attempt = 2;
    auto first_attempt = attempt_directory(task_);
    auto second_attempt = attempt_directory(second_task);
    MapTaskWriter first(2, 100, task_, first_attempt);
    MapTaskWriter second(2, 100, second_task, second_attempt);

    first.cancel();

    EXPECT_FALSE(fs::exists(first_attempt));
    EXPECT_TRUE(fs::is_directory(second_attempt));
    EXPECT_TRUE(fs::is_regular_file(partition_path(second_attempt, 0)));
    EXPECT_TRUE(fs::is_regular_file(partition_path(second_attempt, 1)));
    EXPECT_FALSE(fs::exists(published_directory()));
}

TEST_F(MapTaskWriterTest, FailedFlushCannotPublishPartialOutput) {
    auto attempt = attempt_directory(task_);
    MapTaskWriter writer(1, 100, task_, attempt);
    emit(writer, "key", "value");

    const auto path = partition_path(attempt, 0);
    ASSERT_TRUE(fs::remove(path));
    ASSERT_TRUE(fs::create_directory(path));

    EXPECT_THROW(writer.publish(), std::ios_base::failure);
    EXPECT_FALSE(fs::exists(published_directory()));
    EXPECT_FALSE(fs::exists(attempt));
}

TEST_F(MapTaskWriterTest, PublishReportsUnexpectedRenameFailure) {
    auto attempt = attempt_directory(task_);
    MapTaskWriter writer(1, 100, task_, attempt);
    const auto final_path = published_directory();
    {
        fs::ofstream file(final_path);
        file << "existing file";
        ASSERT_TRUE(file.good());
    }

    EXPECT_THROW(writer.publish(), fs::filesystem_error);
    EXPECT_EQ(read_file(final_path), "existing file");
    EXPECT_FALSE(fs::exists(attempt));
}

}  // namespace
