#include "src/worker/map_task_writer.h"
#include "src/worker/reduce_iterator.h"
#include "src/worker/worker_queue.h"

#include <boost/filesystem.hpp>
#include <boost/filesystem/fstream.hpp>
#include <gtest/gtest.h>

#include <algorithm>
#include <cstdlib>
#include <initializer_list>
#include <optional>
#include <stdexcept>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

namespace {

namespace fs = boost::filesystem;

class ReduceIteratorTest : public ::testing::Test {
protected:
    void SetUp() override {
        const char* test_tmpdir = std::getenv("TEST_TMPDIR");
        const fs::path base = test_tmpdir ? fs::path(test_tmpdir) : fs::temp_directory_path();
        const fs::path directory = base / fs::unique_path("reduce-iterator-%%%%-%%%%-%%%%");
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

    bool publish_map_task(const std::string& location, int partitions,
                          std::initializer_list<std::pair<std::string_view, std::string_view>> records) {
        Task task{location, 1, TaskType::Map, std::string("input.txt"), std::nullopt, 0, 100, std::nullopt};
        auto attempt = (root_ / (location + ".attempt-1")).string();
        MapTaskWriter writer(partitions, 1, task, attempt);
        for (auto [key, value] : records) {
            writer.emit(key, value);
        }
        return writer.publish();
    }

    fs::path partition_path(const std::string& location, int partition) const {
        return root_ / location / ("part-" + std::to_string(partition));
    }

    fs::path root_;
    Task task_{"reduce_task_1", 1, TaskType::Reduce, std::nullopt, 1, std::nullopt, std::nullopt,
               std::vector<std::string>{"map_task_0", "map_task_1"}};
};

TEST_F(ReduceIteratorTest, ReadsAssignedPartitionAndGroupsRecordsAcrossMapTasks) {
    // FNV-1a modulo 2 places b and d in partition 1 and a in partition 0.
    ASSERT_TRUE(publish_map_task("map_task_0", 2, {{"d", "third"}, {"b", "first"}, {"a", "other partition"}}));
    ASSERT_TRUE(publish_map_task("map_task_1", 2, {{"b", "second"}, {"b", "first"}}));

    ReduceIterator iterator(1, 2, root_, task_);
    const auto key = iterator.next_key();
    ASSERT_TRUE(key.has_value());
    EXPECT_EQ(*key, "b");
    EXPECT_EQ(iterator.next_key(), key);

    std::string_view value;
    EXPECT_FALSE(iterator.next("d", value));
    ASSERT_TRUE(iterator.next(*key, value));
    std::vector<std::string_view> values{value};
    EXPECT_EQ(iterator.next_key(), key);

    while (iterator.next(*key, value)) {
        values.push_back(value);
    }
    std::sort(values.begin(), values.end());
    EXPECT_EQ(values, (std::vector<std::string_view>{"first", "first", "second"}));

    const auto next_key = iterator.next_key();
    ASSERT_TRUE(next_key.has_value());
    EXPECT_EQ(*next_key, "d");
    ASSERT_TRUE(iterator.next(*next_key, value));
    EXPECT_EQ(value, "third");
    EXPECT_FALSE(iterator.next(*next_key, value));
    EXPECT_FALSE(iterator.next_key().has_value());
    EXPECT_FALSE(iterator.next_key().has_value());

    // Previously returned views remain valid as the iterator advances.
    EXPECT_EQ(values, (std::vector<std::string_view>{"first", "first", "second"}));
}

TEST_F(ReduceIteratorTest, PreservesEmptyKeysAndBinaryValues) {
    const std::string binary_key("a\0:\n", 4);
    const std::string binary_value("x\0:\n", 4);
    ASSERT_TRUE(publish_map_task("map_task_0", 1, {{binary_key, binary_value}, {"", ""}}));
    task_.map_tasks = std::vector<std::string>{"map_task_0"};
    task_.reduce_partition = 0;

    ReduceIterator iterator(0, 1, root_, task_);
    const auto empty_key = iterator.next_key();
    ASSERT_TRUE(empty_key.has_value());
    EXPECT_TRUE(empty_key->empty());

    std::string_view value;
    ASSERT_TRUE(iterator.next(*empty_key, value));
    EXPECT_TRUE(value.empty());
    EXPECT_FALSE(iterator.next(*empty_key, value));

    const auto key = iterator.next_key();
    ASSERT_TRUE(key.has_value());
    EXPECT_EQ(*key, binary_key);
    ASSERT_TRUE(iterator.next(*key, value));
    EXPECT_EQ(value, std::string_view(binary_value));
    EXPECT_FALSE(iterator.next(*key, value));
    EXPECT_FALSE(iterator.next_key().has_value());
}

TEST_F(ReduceIteratorTest, EmptyPartitionReturnsNoRecords) {
    ASSERT_TRUE(publish_map_task("map_task_0", 2, {{"a", "other partition"}}));
    ASSERT_TRUE(publish_map_task("map_task_1", 2, {}));

    ReduceIterator iterator(1, 2, root_, task_);
    std::string_view value;
    EXPECT_FALSE(iterator.next_key().has_value());
    EXPECT_FALSE(iterator.next("a", value));
}

TEST_F(ReduceIteratorTest, RejectsInvalidPartitionNumbers) {
    EXPECT_THROW(ReduceIterator(-1, 2, root_, task_), std::invalid_argument);
    EXPECT_THROW(ReduceIterator(2, 2, root_, task_), std::invalid_argument);
    EXPECT_THROW(ReduceIterator(0, 0, root_, task_), std::invalid_argument);
}

TEST_F(ReduceIteratorTest, RejectsMissingMapTaskLocations) {
    task_.map_tasks.reset();
    EXPECT_THROW(ReduceIterator(1, 2, root_, task_), std::invalid_argument);
}

TEST_F(ReduceIteratorTest, RejectsMissingPartitionFile) {
    ASSERT_TRUE(publish_map_task("map_task_0", 2, {}));
    ASSERT_TRUE(publish_map_task("map_task_1", 2, {}));
    ASSERT_TRUE(fs::remove(partition_path("map_task_1", 1)));

    EXPECT_THROW(ReduceIterator(1, 2, root_, task_), std::runtime_error);
}

TEST_F(ReduceIteratorTest, RejectsDirectoryAtPartitionPath) {
    ASSERT_TRUE(publish_map_task("map_task_0", 2, {}));
    ASSERT_TRUE(publish_map_task("map_task_1", 2, {}));
    const auto path = partition_path("map_task_1", 1);
    ASSERT_TRUE(fs::remove(path));
    ASSERT_TRUE(fs::create_directory(path));

    EXPECT_THROW(ReduceIterator(1, 2, root_, task_), std::runtime_error);
}

TEST_F(ReduceIteratorTest, RejectsTruncatedPartitionRecord) {
    ASSERT_TRUE(publish_map_task("map_task_0", 2, {{"b", "valid"}}));
    ASSERT_TRUE(publish_map_task("map_task_1", 2, {{"b", "valid"}}));
    {
        fs::ofstream file;
        file.exceptions(std::ios::failbit | std::ios::badbit);
        file.open(partition_path("map_task_1", 1), std::ios::binary | std::ios::app);
        file << "1:b\n2:x";
        file.close();
    }

    EXPECT_THROW(ReduceIterator(1, 2, root_, task_), std::runtime_error);
}

}  // namespace
