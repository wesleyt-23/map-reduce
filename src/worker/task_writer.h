#pragma once

#include "src/worker/worker_queue.h"

#include <boost/filesystem/path.hpp>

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
