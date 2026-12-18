#pragma once 

#include <string_view>
#include <boost/filesystem.hpp>
#include <boost/filesystem/fstream.hpp>
#include <vector>

#include "src/worker/worker_queue.h"

struct EmitPair {
    std::string key;
    std::string value;
};

class MapTaskWriter {
public:
    MapTaskWriter(int partitions, std::size_t buffer_threshold, Task& task, std::string& dir_path);
    void emit(std::string_view& key, std::string_view& value);
    bool publish();
    void cancel();
private:
    struct MapPartition {
        std::size_t size;
        std::vector<EmitPair> entries;
    };

    int num_partitions_;
    std::size_t buffer_threshold_;
    const Task& task_;
    std::vector<MapPartition> buffers_;
    const boost::filesystem::path dir_path_;

    uint64_t hash_key(const std::string& key);
    void add_to_partition(int partition, EmitPair& pair);
    void flush_partition(int partition);
    boost::filesystem::path partition_path(int partition) const;
    void make_files(int partition);
    void flush();
};
