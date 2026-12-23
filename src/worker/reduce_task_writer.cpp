#include "src/worker/reduce_task_writer.h"

ReduceTaskWriter::ReduceTaskWriter(int partition, std::size_t buffer_size, std::string& path,
                                    Task& task)
    :   TaskWriter(task, path),
        partition_(partition),
        buffer_capacity_(buffer_size),
        path_(dir_path_ / ("part-" + std::to_string(partition_))) {
        if (partition < 0) {
            throw std::invalid_argument("Partition cannot be a negative number");
        }
        if (!boost::filesystem::create_directories(dir_path_)) {
            throw std::runtime_error("Attempt directory already exists");
        }
        try {
            boost::filesystem::ofstream file;
            file.exceptions(std::ios::failbit | std::ios::badbit);
            file.open(path_);
            file.close();
        } catch (...) {
            cancel();
            throw;
        }
    }

void ReduceTaskWriter::emit(std::string_view& key, std::string_view& value) {
    const std::string string_key{key};
    const std::string string_val{value};
    buffer_.push_back({string_key, string_val});
    buffer_size_ += string_key.size() + string_val.size() + 4;
    if (buffer_size_ >= buffer_capacity_) {
        flush();
    }
}

void ReduceTaskWriter::flush() {
    if (buffer_size_ == 0) {
        return;
    }

    boost::filesystem::ofstream file;
    file.exceptions(std::ios::failbit | std::ios::badbit);
    file.open(path_, std::ios::binary | std::ios::app);

    for (const auto& entry : buffer_) {
        file << task_writer::encode(entry.key, entry.value);
    }

    file.close();
    buffer_.clear();
    buffer_size_ = 0;
}