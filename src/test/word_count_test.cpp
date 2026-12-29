#include "src/worker/task_writer.h"

#include <boost/asio/io_context.hpp>
#include <boost/filesystem/fstream.hpp>
#include <boost/filesystem/operations.hpp>
#include <boost/process/v2/process.hpp>
#include <gtest/gtest.h>

#include <cstddef>
#include <map>
#include <string>
#include <string_view>
#include <vector>

namespace {

namespace fs = boost::filesystem;
namespace bp = boost::process::v2;

constexpr std::string_view words =
    "apple pear apple\n"
    "\n"
    "Pear\tapple banana pear\n"
    "banana apple, pear";  // No final newline.

class WordCountTest : public ::testing::Test {
protected:
    void SetUp() override {
        root_ = fs::path(::testing::TempDir()) / fs::unique_path("word-count-%%%%-%%%%-%%%%");
        ASSERT_TRUE(fs::create_directory(root_));
    }

    void TearDown() override {
        fs::remove_all(root_);
    }

    void check_counts(std::string_view contents, int split_bytes, int workers, int partitions) {
        const auto input_path = root_ / "input.txt";
        const auto output_root = root_ / "job output";
        {
            fs::ofstream file(input_path, std::ios::binary);
            file << contents;
            file.close();
            ASSERT_TRUE(file.good());
        }

        std::map<std::string, std::size_t> expected;
        fs::ifstream input(input_path);
        ASSERT_TRUE(input.is_open());
        for (std::string word; input >> word;) {
            ++expected[word];
        }
        ASSERT_TRUE(input.eof());

        boost::asio::io_context io;
        const std::vector<std::string> args = {
            "--file-path", input_path.string(),
            "--output-root", output_root.string(),
            "--map-size", std::to_string(split_bytes),
            "--num-workers", std::to_string(workers),
            "--num-partitions", std::to_string(partitions),
        };
        bp::process job(io.get_executor(), fs::absolute("src/word_count"), args);
        ASSERT_EQ(job.wait(), 0);

        std::map<std::string, std::string> actual;
        for (int i = 0; i < partitions; ++i) {
            const auto id = "reduce_task_" + std::to_string(i);
            const auto path = output_root / id / id;
            fs::ifstream output(path, std::ios::binary);
            ASSERT_TRUE(output.is_open()) << path;
            while (auto record = task_writer::decode(output)) {
                ASSERT_TRUE(actual.insert(*record).second)
                    << "Duplicate key " << record->first << " in " << path;
            }
        }

        EXPECT_EQ(actual.size(), expected.size());
        for (const auto& [word, count] : expected) {
            ASSERT_TRUE(actual.count(word)) << "Missing key " << word;
            EXPECT_EQ(actual.at(word), std::to_string(count)) << word;
        }
    }

private:
    fs::path root_;
};

TEST_F(WordCountTest, SingleSplitAndWorker) {
    check_counts(words, 1024, 1, 1);
}

TEST_F(WordCountTest, SplitsInsideLinesWithMultipleWorkersAndPartitions) {
    check_counts(words, 7, 2, 3);
}

TEST_F(WordCountTest, EmptyFileProducesEmptyPartitions) {
    check_counts("", 7, 2, 3);
}

}  // namespace
