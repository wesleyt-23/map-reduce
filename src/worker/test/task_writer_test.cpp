#include "src/worker/task_writer.h"

#include <boost/filesystem.hpp>
#include <gtest/gtest.h>

#include <cstdlib>
#include <limits>
#include <stdexcept>

namespace {

namespace fs = boost::filesystem;

class TaskWriterEncodingTest : public ::testing::Test {
protected:
    void SetUp() override {
        const char* test_tmpdir = std::getenv("TEST_TMPDIR");
        const fs::path base = test_tmpdir ? fs::path(test_tmpdir) : fs::temp_directory_path();
        path_ = base / fs::unique_path("task-writer-%%%%-%%%%-%%%%");
    }

    void TearDown() override {
        boost::system::error_code ec;
        fs::remove(path_, ec);
        EXPECT_FALSE(ec) << ec.message();
    }

    fs::ifstream open_record(std::string_view encoded) {
        fs::ofstream output;
        output.exceptions(std::ios::failbit | std::ios::badbit);
        output.open(path_, std::ios::binary);
        output << encoded;
        output.close();

        fs::ifstream input(path_, std::ios::binary);
        if (!input.is_open()) {
            throw std::runtime_error("Failed to open task record");
        }
        return input;
    }

    fs::path path_;
};

TEST_F(TaskWriterEncodingTest, RoundTripsLengthPrefixedRecords) {
    EXPECT_EQ(task_writer::encode("apple", "1"), "5:apple\n1:1\n");
    EXPECT_EQ(task_writer::encode("", ""), "0:\n0:\n");

    const std::string key("a\0:b\n", 5);
    const std::string value = std::string(5000, 'x') + "\n:value";
    auto input = open_record(task_writer::encode(key, value) + task_writer::encode("", ""));

    const auto first = task_writer::decode(input);
    ASSERT_TRUE(first.has_value());
    EXPECT_EQ(*first, std::make_pair(key, value));

    const auto second = task_writer::decode(input);
    ASSERT_TRUE(second.has_value());
    EXPECT_EQ(*second, std::make_pair(std::string(), std::string()));
    EXPECT_FALSE(task_writer::decode(input).has_value());
}

TEST_F(TaskWriterEncodingTest, RejectsMalformedOrIncompleteRecords) {
    for (const auto* encoded : {"-1:k\n1:v\n", "1k\n1:v\n", "1:k\n2:v", "1:k\n1:v"}) {
        auto input = open_record(encoded);
        EXPECT_THROW(task_writer::decode(input), std::runtime_error) << encoded;
    }

    const auto maximum_length = std::to_string(std::numeric_limits<std::size_t>::max());
    for (const auto& encoded : {maximum_length + "0:", maximum_length + ":x"}) {
        auto input = open_record(encoded);
        EXPECT_THROW(task_writer::decode(input), std::runtime_error);
    }

    auto input = open_record("1:k\n1:v\nextra");
    EXPECT_TRUE(task_writer::decode(input).has_value());
    EXPECT_THROW(task_writer::decode(input), std::runtime_error);
}

TEST_F(TaskWriterEncodingTest, EmptyFileReturnsNoRecord) {
    auto input = open_record("");
    EXPECT_FALSE(task_writer::decode(input).has_value());
}

}  // namespace
