#include "src/worker/worker_runtime.h"
#include "src/connection/connection.h"
#include "src/rpc/rpc.h"

#include <boost/asio/io_context.hpp>
#include <boost/asio/ip/tcp.hpp>
#include <gtest/gtest.h>
#include <nlohmann/json.hpp>

#include <chrono>
#include <future>
#include <memory>
#include <optional>
#include <string_view>
#include <thread>
#include <utility>

using namespace std::chrono_literals;
using boost::asio::ip::tcp;
using map_reduce::Connection;

class WorkerRuntimeTest : public ::testing::Test {
protected:
    void expect_threads_joined(const WorkerRuntime& runtime) {
        EXPECT_FALSE(runtime.socket_thread_.joinable());
        ASSERT_EQ(runtime.workers_.size(), 2u);
        for (const auto& worker : runtime.workers_) {
            EXPECT_FALSE(worker.joinable());
        }
    }
};

TEST_F(WorkerRuntimeTest, MasterDisconnectJoinsSocketAndIdleWorkerThreads) {
    boost::asio::io_context io;
    tcp::acceptor master(io, {boost::asio::ip::address_v4::loopback(), 0});
    std::shared_ptr<Connection> peer;
    std::optional<RegisterWorker> registration;
    master.async_accept([&](boost::system::error_code error, tcp::socket socket) {
        ASSERT_FALSE(error) << error.message();
        peer = std::make_shared<Connection>(
            std::move(socket),
            [&](std::shared_ptr<Connection>, std::string_view data) {
                registration = nlohmann::json::parse(data).get<RegisterWorker>();
            });
        peer->start();
    });

    auto runtime = std::make_shared<WorkerRuntime>(
        MapFunction{}, ReduceFunction{}, "127.0.0.1", master.local_endpoint().port(),
        "worker-0", 2, 1, ".");
    std::packaged_task<void()> run([runtime] { runtime->run(); });
    auto finished = run.get_future();
    std::thread runner(std::move(run));

    const auto deadline = std::chrono::steady_clock::now() + 2s;
    EXPECT_NO_THROW({
        while (!registration && io.run_one_until(deadline) != 0) {}
    });
    EXPECT_EQ(finished.wait_for(0s), std::future_status::timeout);
    if (peer) {
        peer->close();
    }

    if (finished.wait_for(2s) != std::future_status::ready) {
        // The runner owns the runtime so a stuck join can fail without hanging the test.
        runner.detach();
        FAIL() << "WorkerRuntime::run() did not return after the master disconnected";
    }
    runner.join();
    ASSERT_NO_THROW(finished.get());
    ASSERT_TRUE(registration.has_value());
    EXPECT_EQ(registration->worker_id, "worker-0");
    EXPECT_EQ(registration->capacity, 2);
    expect_threads_joined(*runtime);
}
