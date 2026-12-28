#include "src/master/master.h"

#include <CLI/CLI.hpp>

#include <iostream>
#include <string>

int main(int argc, char* argv[]) {
    CLI::App app{"MapReduce master"};
    std::string binary_path;
    long long split_bytes;
    std::string file_path;
    int num_partitions;
    int worker_capacity = 10;
    int num_workers = 0;
    app.add_option("--worker-binary", binary_path,
                   "Path to worker executable")
        ->required();
    app.add_option("--map-size", split_bytes,
                   "Size of map subproblem in bytes")
        ->required()
        ->check(CLI::PositiveNumber);
    app.add_option("--file-path", file_path,
                   "Path to input file")
        ->required();
    app.add_option("--num-partitions", num_partitions,
                   "Number of partitions for the output")
        ->required()
        ->check(CLI::PositiveNumber);
    app.add_option("--worker-capacity", worker_capacity,
                   "Maximum assigned tasks per worker")
        ->check(CLI::NonNegativeNumber)
        ->capture_default_str();
    app.add_option("--num-workers", num_workers, "Number of worker processes to launch")
        ->check(CLI::NonNegativeNumber)
        ->capture_default_str();
    CLI11_PARSE(app, argc, argv);
    boost::asio::io_context io;
    Master master(io, file_path, split_bytes, num_partitions,
                  boost::filesystem::path(binary_path), worker_capacity, num_workers);
    master.execute();
    std::cout << "Job output directory " << master.output_root() << std::endl;
    io.run();
    return master.failed_task_count() == 0 ? 0 : 1;
}
