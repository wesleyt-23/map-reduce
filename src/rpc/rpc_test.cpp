#include "src/rpc/rpc.h"

#include <gtest/gtest.h>
#include <nlohmann/json.hpp>

#include <limits>
#include <stdexcept>
#include <utility>

namespace {

using nlohmann::json;

const json map_message = json::parse(R"({
    "message_type": 1,
    "task_type": 0,
    "task_id": "map_task_0",
    "attempt": 1,
    "partition_count": 4,
    "location": "input.txt",
    "offset": 0,
    "end_offset": 100
})");

TEST(AssignTaskRequestTest, MapUsesExistingWireFormat) {
    const auto request = map_message.get<AssignTaskRequest>();
    EXPECT_EQ(request.identity.task_id, "map_task_0");
    EXPECT_EQ(request.identity.attempt, 1);
    EXPECT_EQ(request.partition_count, 4);
    const auto* map = std::get_if<MapAssignment>(&request.assignment);
    ASSERT_NE(map, nullptr);
    EXPECT_EQ(map->location, "input.txt");
    EXPECT_EQ(map->offset, 0);
    EXPECT_EQ(map->end_offset, 100);
    EXPECT_EQ(json(request), map_message);
}

TEST(AssignTaskRequestTest, ReduceUsesExistingWireFormat) {
    const auto message = json::parse(R"({
        "message_type": 1,
        "task_type": 1,
        "task_id": "reduce_task_2",
        "attempt": 3,
        "partition_count": 4,
        "partition": 2
    })");
    const auto request = message.get<AssignTaskRequest>();
    EXPECT_EQ(request.identity.task_id, "reduce_task_2");
    EXPECT_EQ(request.identity.attempt, 3);
    EXPECT_EQ(request.partition_count, 4);
    const auto* reduce = std::get_if<ReduceAssignment>(&request.assignment);
    ASSERT_NE(reduce, nullptr);
    EXPECT_EQ(reduce->partition, 2);
    EXPECT_EQ(json(request), message);

    auto invalid = message;
    invalid["partition_count"] = 0;
    EXPECT_THROW(invalid.get<AssignTaskRequest>(), std::invalid_argument);
}

TEST(AssignTaskRequestTest, RejectsInvalidPayloadWithReadableIdentity) {
    auto message = map_message;
    message["partition_count"] = "4";
    EXPECT_THROW(message.get<AssignTaskRequest>(), std::invalid_argument);
    message["partition_count"] = 4.0;
    EXPECT_THROW(message.get<AssignTaskRequest>(), std::invalid_argument);
    message["partition_count"] = static_cast<std::uintmax_t>(std::numeric_limits<int>::max()) + 1;
    EXPECT_THROW(message.get<AssignTaskRequest>(), std::invalid_argument);
    message.erase("partition_count");
    EXPECT_THROW(message.get<AssignTaskRequest>(), json::out_of_range);

    const auto identity = message.get<AssignTaskIdentity>();
    EXPECT_EQ(identity.task_id, "map_task_0");
    EXPECT_EQ(identity.attempt, 1);
    message["attempt"] = 0;
    EXPECT_THROW(message.get<AssignTaskIdentity>(), std::invalid_argument);
}

const json conflict_message = json::parse(R"({
    "message_type": 2,
    "task_id": "map_task_0",
    "worker_id": "worker-1",
    "attempt": 2,
    "status": 3,
    "stored_attempt": 0
})");

TEST(AssignTaskResponseTest, ConflictRoundTripsWithStoredAttemptZero) {
    const auto response = conflict_message.get<AssignTaskResponse>();
    EXPECT_EQ(response.identity.task_id, "map_task_0");
    EXPECT_EQ(response.identity.attempt, 2);
    EXPECT_EQ(response.worker_id, "worker-1");
    EXPECT_EQ(response.status, AssignTaskStatus::ATTEMPT_CONFLICT);
    ASSERT_TRUE(response.stored_attempt.has_value());
    EXPECT_EQ(*response.stored_attempt, 0);
    EXPECT_EQ(json(response), conflict_message);
}

TEST(AssignTaskResponseTest, NonConflictRequiresAnEmptyStoredAttempt) {
    for (const auto& [code, status] : {
             std::pair{1, AssignTaskStatus::SUCCESS},
             std::pair{2, AssignTaskStatus::BUSY},
             std::pair{4, AssignTaskStatus::UNKNOWN_FAILURE},
         }) {
        SCOPED_TRACE(code);
        auto message = conflict_message;
        message["status"] = code;
        message.erase("stored_attempt");
        const auto response = message.get<AssignTaskResponse>();
        EXPECT_EQ(response.status, status);
        EXPECT_FALSE(response.stored_attempt.has_value());
        EXPECT_TRUE(json(response).value("stored_attempt", json(nullptr)).is_null());

        message["stored_attempt"] = nullptr;
        EXPECT_FALSE(message.get<AssignTaskResponse>().stored_attempt.has_value());
        message["stored_attempt"] = 0;
        EXPECT_THROW(message.get<AssignTaskResponse>(), std::invalid_argument);
    }
}

TEST(AssignTaskResponseTest, RejectsMissingOrInvalidConflictStoredAttempt) {
    auto message = conflict_message;
    message.erase("stored_attempt");
    EXPECT_THROW(message.get<AssignTaskResponse>(), std::invalid_argument);

    for (const auto& value : {json(nullptr), json(-1), json("0"), json(0.0)}) {
        SCOPED_TRACE(value.dump());
        message["stored_attempt"] = value;
        EXPECT_THROW(message.get<AssignTaskResponse>(), std::invalid_argument);
    }
}

TEST(AssignTaskResponseTest, RejectsUnknownOrMalformedStatus) {
    auto message = conflict_message;
    message.erase("stored_attempt");
    for (const auto& value : {json(0), json(5), json("1"), json(1.0)}) {
        SCOPED_TRACE(value.dump());
        message["status"] = value;
        EXPECT_THROW(message.get<AssignTaskResponse>(), std::invalid_argument);
    }
    message.erase("status");
    EXPECT_THROW(message.get<AssignTaskResponse>(), json::out_of_range);
}

TEST(AssignTaskResponseTest, RejectsEncodingInconsistentStoredAttempt) {
    auto response = conflict_message.get<AssignTaskResponse>();
    json encoded;
    response.stored_attempt.reset();
    EXPECT_THROW(to_json(encoded, response), std::invalid_argument);

    response.status = AssignTaskStatus::SUCCESS;
    response.stored_attempt = 0;
    EXPECT_THROW(to_json(encoded, response), std::invalid_argument);
}

const json registration_message = json::parse(R"({
    "message_type": 3,
    "worker_id": "worker-1",
    "capacity": 0
})");

TEST(RegisterWorkerTest, ZeroCapacityRoundTripsWithExistingWireFormat) {
    const auto registration = registration_message.get<RegisterWorker>();
    EXPECT_EQ(registration.worker_id, "worker-1");
    EXPECT_EQ(registration.capacity, 0);
    EXPECT_EQ(json(registration), registration_message);
}

TEST(RegisterWorkerTest, RejectsMissingOrInvalidCapacity) {
    auto message = registration_message;
    const auto overflow = static_cast<std::uintmax_t>(std::numeric_limits<int>::max()) + 1;
    for (const auto& capacity : {json(-1), json(1.5), json("2"), json(overflow)}) {
        SCOPED_TRACE(capacity.dump());
        message["capacity"] = capacity;
        EXPECT_THROW(message.get<RegisterWorker>(), std::invalid_argument);
    }
    message.erase("capacity");
    EXPECT_THROW(message.get<RegisterWorker>(), json::out_of_range);
}

TEST(RegisterWorkerTest, RequiresStringWorkerIdAndRegistrationMessageType) {
    auto message = registration_message;
    message["worker_id"] = 1;
    EXPECT_THROW(message.get<RegisterWorker>(), json::type_error);
    message.erase("worker_id");
    EXPECT_THROW(message.get<RegisterWorker>(), json::out_of_range);

    message = registration_message;
    message["message_type"] = 2;
    EXPECT_THROW(message.get<RegisterWorker>(), std::invalid_argument);
}

}  // namespace
