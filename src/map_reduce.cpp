#include "src/map_reduce.h"

#include "src/master/master.h"
#include "src/worker/worker_runtime.h"

#include <CLI/CLI.hpp>
#include <boost/asio/io_context.hpp>
#include <boost/process/v2/ext/exe.hpp>
#include <boost/process/v2/pid.hpp>

#include <exception>
#include <iostream>
#include <string>
#include <string_view>
#include <utility>

namespace map_reduce {
namespace {

namespace bp = boost::process::v2;

int run_master(int argc, char* argv[]) {
    CLI::App app{"MapReduce master"};
    long long split_bytes;
    std::string file_path;
    std::string output_root;
    int num_partitions;
    int worker_capacity = 10;
    int num_workers = 2;
    unsigned short listen_port = 0;
    int max_concurrency = 2;
    bool external_workers = false;
    app.add_option("--map-size", split_bytes,
                   "Size of map subproblem in bytes")
        ->required()
        ->check(CLI::PositiveNumber);
    app.add_option("--file-path", file_path,
                   "Path to input file")
        ->required()
        ->check(CLI::ExistingFile);
    app.add_option("--output-root", output_root,
                   "New or empty job directory (default: unique temporary directory)");
    app.add_option("--num-partitions", num_partitions,
                   "Number of partitions for the output")
        ->required()
        ->check(CLI::PositiveNumber);
    app.add_option("--worker-capacity", worker_capacity,
                   "Maximum assigned tasks per worker")
        ->check(CLI::PositiveNumber)
        ->capture_default_str();
    app.add_option("--num-workers", num_workers, "Number of worker processes to launch")
        ->check(CLI::PositiveNumber)
        ->capture_default_str();
    app.add_option("--num-concurrent", max_concurrency, "Max number of workers per task")
        ->check(CLI::PositiveNumber)
        ->capture_default_str();
    app.add_option("--listen-port", listen_port, "Master's listening port")
        ->check(CLI::Range(1, 65535));
    app.add_flag("--external-workers", external_workers, "Use independently launched workers");
    CLI11_PARSE(app, argc, argv);

    if (external_workers) {
        num_workers = 0;
    }
    const auto executable = bp::ext::exe(bp::current_pid());
    boost::asio::io_context io;
    Master master(io, file_path, split_bytes, num_partitions,
                  executable, worker_capacity, num_workers,
                  max_concurrency, external_workers);
    master.execute(output_root, listen_port);
    std::cout << "Job output directory " << master.output_root() << std::endl;
    io.run();
    return master.failed_task_count() == 0 ? 0 : 1;
}

int run_worker(int argc, char* argv[], MapFunction map, ReduceFunction reduce) {
    CLI::App app{"MapReduce worker"};
    std::string master_host;
    unsigned short master_port = 0;
    std::string worker_id;
    int capacity = 10;
    int num_partitions;
    std::string output_root;

    app.add_option("--master-host", master_host, "Master hostname or IP address")
        ->required();
    app.add_option("--master-port", master_port, "Master TCP port")
        ->required();
    app.add_option("--worker-id", worker_id, "ID assigned by the master")
        ->envname("HOSTNAME")
        ->required();
    app.add_option("--capacity", capacity, "Maximum assigned tasks")
        ->check(CLI::NonNegativeNumber)
        ->capture_default_str();
    app.add_option("--num-partitions", num_partitions, "Number of reduce task partitions")
        ->required()
        ->check(CLI::PositiveNumber);
    app.add_option("--output-root", output_root, "Shared output directory for this job")
        ->required()
        ->check(CLI::ExistingDirectory);
    CLI11_PARSE(app, argc, argv);

    WorkerRuntime runtime(std::move(map), std::move(reduce), std::move(master_host),
                          master_port, std::move(worker_id), capacity, num_partitions, output_root);
    runtime.run();
    return runtime.worker_failed() ? 1 : 0;
}

}  // namespace

int run(int argc, char* argv[], MapFunction map, ReduceFunction reduce) {
    try {
        if (argc > 1 && std::string_view(argv[1]) == "worker") {
            return run_worker(argc - 1, argv + 1, std::move(map), std::move(reduce));
        }
        return run_master(argc, argv);
    } catch (const std::exception& error) {
        std::cerr << error.what() << '\n';
        return 1;
    }
}

}  // namespace map_reduce
