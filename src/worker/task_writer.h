#pragma once

#include "src/worker/worker_queue.h"

#include <boost/filesystem/fstream.hpp>
#include <boost/filesystem/path.hpp>

#include <optional>
#include <string>
#include <string_view>
#include <utility>

struct EmitPair {
    std::string key;
    std::string value;
};

namespace task_writer {

std::string encode(std::string_view key, std::string_view value);

// Reads one record, returning std::nullopt at EOF between records.
std::optional<std::pair<std::string, std::string>> decode(boost::filesystem::ifstream& input);

}  // namespace task_writer

class TaskWriter {
public:
    virtual ~TaskWriter() = default;

    bool publish();
    void cancel();

protected:
    TaskWriter(const Task& task, const boost::filesystem::path& dir_path);
    virtual void flush() = 0;

    const boost::filesystem::path dir_path_;

private:
    const Task& task_;
};
