#include "src/worker/map_task_writer.h"

MapTaskWriter::MapTaskWriter(int partitions, std::size_t buffer_threshold,
                             Task& task, std::string& dir_path)
    : TaskWriter(task, dir_path),
      num_partitions_(partitions),
      buffer_threshold_(buffer_threshold) {
    if (num_partitions_ <= 0) {
        throw std::invalid_argument("Number of partitions must be positive");
    }
    buffers_.resize(num_partitions_);
    if (!boost::filesystem::create_directories(dir_path_)) {
        throw std::runtime_error("Attempt directory already exists");
    }
    try {
        for (int i = 0; i < num_partitions_; i++) {
            make_files(i);
        }
    } catch (...) {
        cancel();
        throw;
    }
}

void MapTaskWriter::make_files(int partition) {
    boost::filesystem::ofstream file;
    file.exceptions(std::ios::failbit | std::ios::badbit);
    file.open(partition_path(partition));
    file.close();;
}

uint64_t MapTaskWriter::hash_key(const std::string& key) {
    constexpr std::uint64_t prime = 1099511628211ULL;
    std::uint64_t hash = 14695981039346656037ULL;

    for (char byte : key) {
        hash ^= static_cast<unsigned char>(byte);
        hash *= prime;
    }

    return hash;
}

boost::filesystem::path MapTaskWriter::partition_path(int partition) const {
    return dir_path_ / ("part-" + std::to_string(partition));
}

void MapTaskWriter::emit(std::string_view& key, std::string_view& value) {
    const std::string string_key{key};
    uint64_t hash = hash_key(string_key);
    int partition = (int) (hash % num_partitions_);
    EmitPair pair = {std::string(key), std::string(value)};
    add_to_partition(partition, pair);
}

void MapTaskWriter::add_to_partition(int partition, EmitPair& pair) {
    MapPartition& curr_partition = buffers_[partition];
    curr_partition.entries.push_back(pair);
    curr_partition.size += pair.key.size() + pair.value.size() + 4;
    if (curr_partition.size >= buffer_threshold_) {
        flush_partition(partition);
    } 
}

void MapTaskWriter::flush_partition(int partition) {
    MapPartition& to_flush = buffers_[partition];

    auto& buffer = to_flush.entries;
    if (buffer.size() == 0) {
        return;
    }

    boost::filesystem::ofstream file;
    file.exceptions(std::ios::failbit | std::ios::badbit);
    file.open(partition_path(partition), std::ios::app);

    for (const auto& entry : buffer) {
        file << entry.key.size() <<":" <<entry.key
            << "\n" << entry.value.size()
            << ":" << entry.value << "\n";
    }
    file.close();
    buffer.clear();
    to_flush.size = 0;
}

void MapTaskWriter::flush() {
    for (int i = 0; i < num_partitions_; i++) {
        flush_partition(i);
    }
}
