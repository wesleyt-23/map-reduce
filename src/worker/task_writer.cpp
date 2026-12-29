#include "src/worker/task_writer.h"

#include <boost/filesystem/exception.hpp>
#include <boost/filesystem/operations.hpp>

#include <algorithm>
#include <iostream>
#include <limits>
#include <stdexcept>

namespace {

std::string decode_field(boost::filesystem::ifstream& input) {
    int character = input.get();
    if (character < '0' || character > '9') {
        throw std::runtime_error("Missing length prefix in task record");
    }

    std::size_t length = 0;
    while (character >= '0' && character <= '9') {
        const auto digit = static_cast<std::size_t>(character - '0');
        if (length > (std::numeric_limits<std::size_t>::max() - digit) / 10) {
            throw std::runtime_error("Length prefix exceeds supported size in task record");
        }
        length = length * 10 + digit;
        character = input.get();
    }
    if (character != ':') {
        throw std::runtime_error("Invalid length prefix in task record");
    }

    std::string field;
    char buffer[4096];
    while (length > 0) {
        const auto chunk_size = std::min(length, sizeof(buffer));
        if (!input.read(buffer, static_cast<std::streamsize>(chunk_size))) {
            throw std::runtime_error("Truncated field in task record");
        }
        field.append(buffer, chunk_size);
        length -= chunk_size;
    }
    if (input.get() != '\n') {
        throw std::runtime_error("Missing field terminator in task record");
    }

    return field;
}

}  // namespace

namespace task_writer {

std::string encode(std::string_view key, std::string_view value) {
    std::string encoded = std::to_string(key.size()) + ':';
    encoded += key;
    encoded += '\n';
    encoded += std::to_string(value.size()) + ':';
    encoded += value;
    encoded += '\n';
    return encoded;
}

std::optional<std::pair<std::string, std::string>> decode(boost::filesystem::ifstream& input) {
    if (input.eof() && !input.bad()) {
        return std::nullopt;
    }
    if (input.peek() == std::char_traits<char>::eof()) {
        if (input.eof() && !input.bad()) {
            return std::nullopt;
        }
        throw std::runtime_error("Failed to read task record");
    }

    auto key = decode_field(input);
    auto value = decode_field(input);
    return std::make_pair(std::move(key), std::move(value));
}

}  // namespace task_writer

TaskWriter::TaskWriter(const Task& task, const boost::filesystem::path& dir_path)
    : dir_path_(dir_path), task_(task) {}

bool TaskWriter::publish() {
    try {
        flush();
        const auto final_path = dir_path_.parent_path() / task_.task_id;

        boost::system::error_code ec;
        boost::filesystem::rename(dir_path_, final_path, ec);

        if (!ec) {
            return true;
        }

        if (ec == boost::system::errc::directory_not_empty ||
            ec == boost::system::errc::file_exists) {
            cancel();
            return false;
        }
        throw boost::filesystem::filesystem_error(
            "Failed to publish task", dir_path_, final_path, ec
        );
    } catch (...) {
        cancel();
        throw;
    }
}

void TaskWriter::cancel() {
    boost::system::error_code ec;
    boost::filesystem::remove_all(dir_path_, ec);

    if (ec) {
        std::cerr << "Failed to clean up " << dir_path_
                  << " (" << ec.message() << ")" << std::endl;
    }
}
