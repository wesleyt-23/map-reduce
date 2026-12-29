#pragma once

#include "src/worker/task_writer.h"
#include "src/worker/worker_queue.h"


#include <boost/filesystem/path.hpp>
#include <boost/filesystem/operations.hpp>

#include <iostream>
#include <vector>
#include <algorithm>
#include <optional>

class ReduceIterator {
public:
    ReduceIterator(int partition, int num_partitions,
            const boost::filesystem::path& dir, Task& task);
    std::optional<std::string> next_key();
    bool next(const std::string& key, std::string_view& value);
private:
    std::size_t ind_ = 0;
    int partition_;
    int num_partitions_;
    boost::filesystem::path dir_;
    std::vector<EmitPair> data_;
    const Task& task_;

    void parse_map_tasks();
};