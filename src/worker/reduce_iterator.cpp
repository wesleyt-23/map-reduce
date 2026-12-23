#include "src/worker/reduce_iterator.h"

ReduceIterator::ReduceIterator(int partition, int num_partitions,
    const boost::filesystem::path& dir, Task& task)
    :   partition_(partition),
        num_partitions_(num_partitions),
        dir_(dir),
        task_(task){
    if (partition_ < 0) {
        throw std::invalid_argument("Partition must not be negative");
    }
    if (partition_ >= num_partitions_) {
        throw std::invalid_argument("Partition must be less than the number of partitions");
    }
    parse_map_tasks();
}

void ReduceIterator::parse_map_tasks() {
    if (!task_.map_tasks.has_value()) {
        throw std::invalid_argument("No map task files were given as input");
    }
    for (const std::string& location : *task_.map_tasks) {
        auto path = dir_ / location / ("part-" + std::to_string(partition_));
        if (!boost::filesystem::is_regular_file(path)) {
            throw std::runtime_error("Invalid partition file: " + path.string());
        }
        boost::filesystem::ifstream input(path, std::ios::binary);

        if (!input.is_open()) {
            throw std::runtime_error(
                "Failed to open input file " + path.string()
            );
        }
        std::optional<std::pair<std::string, std::string>> key_val;
        while ((key_val = task_writer::decode(input))) {
            data_.push_back({(*key_val).first, (*key_val).second});
        }
    }

    std::sort(data_.begin(), data_.end(), [](const EmitPair& a, const EmitPair& b) {
        return a.key < b.key;
    });
}

std::optional<std::string> ReduceIterator::next_key() {
    if (ind_ == data_.size()) {
        return std::nullopt;
    }
    return data_[ind_].key;
}

bool ReduceIterator::next(const std::string& key, std::string_view& value) {
    if (ind_ >= data_.size() || data_[ind_].key != key) {
        return false;
    }
    value = data_[ind_].value;
    ind_++;
    return true;
}
