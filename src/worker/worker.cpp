#include "src/worker/worker_runtime.h"

#include <CLI/CLI.hpp>

#include <string>
#include <string_view>
#include <utility>

void map(std::string document, std::string contents, const Emit& emit) {
}

void reduce(std::string key, const Next& next, const ReduceEmit& emit) {
}

int main(int argc, char* argv[]) {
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

    WorkerRuntime runtime(map, reduce, std::move(master_host), master_port,
                          std::move(worker_id), capacity, num_partitions, output_root);
    runtime.run();
    return 0;
}
