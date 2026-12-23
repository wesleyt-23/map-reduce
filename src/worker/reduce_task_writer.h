#pragma once

#include <string_view>
#include <boost/filesystem.hpp>
#include <boost/filesystem/fstream.hpp>
#include <vector>

#include "src/worker/worker_queue.h"
#include "src/worker/task_writer.h"

class ReduceTaskWriter : public TaskWriter {
public:
    ReduceTaskWriter(int partition, std::size_t buffer_capacity, std::string& path, Task& task);
    void emit(std::string_view& key, std::string_view& value);
private:
    const int partition_;
    const std::size_t buffer_capacity_;
    std::vector<EmitPair> buffer_;
    std::size_t buffer_size_ = 0;
    boost::filesystem::path path_;

    void flush() override;
};
