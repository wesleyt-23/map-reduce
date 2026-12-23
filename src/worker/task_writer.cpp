#include "src/worker/task_writer.h"

#include <boost/filesystem/exception.hpp>
#include <boost/filesystem/operations.hpp>

#include <iostream>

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
