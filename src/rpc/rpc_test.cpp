#include "src/rpc/rpc.h"

#include <gtest/gtest.h>
#include <nlohmann/json.hpp>

#include <limits>
#include <stdexcept>
#include <utility>
#include <vector>

namespace {

using nlohmann::json;

const json map_message = json::parse(R"({
    "message_type": 1,
    "task_type": 0,
    "task_id": "map_task_0",
    "attempt": 1,
    "location": "input.txt",
    "offset": 0,
    "end_offset": 100
})");

TEST(AssignTaskRequestTest, MapRoundTripsWithoutPartitionCount) {
    const auto request = map_message.get<AssignTaskRequest>();
    EXPECT_EQ(request.identity.task_id, "map_task_0");
    EXPECT_EQ(request.identity.attempt, 1);
    const auto* map = std::get_if<MapAssignment>(&request.assignment);
    ASSERT_NE(map, nullptr);
    EXPECT_EQ(map->location, "input.txt");
    EXPECT_EQ(map->offset, 0);
    EXPECT_EQ(map->end_offset, 100);
    EXPECT_EQ(json(request), map_message);
}

const json reduce_message = json::parse(R"({
    "message_type": 1,
    "task_type": 1,
    "task_id": "reduce_task_2",
    "attempt": 3,
    "partition": 2,
    "map_tasks": ["output/map_task_0", "output/map task 1"]
})");

TEST(AssignTaskRequestTest, ReduceRoundTripsWithMapTaskLocations) {
    const auto request = reduce_message.get<AssignTaskRequest>();
    EXPECT_EQ(request.identity.task_id, "reduce_task_2");
    EXPECT_EQ(request.identity.attempt, 3);
    const auto* reduce = std::get_if<ReduceAssignment>(&request.assignment);
    ASSERT_NE(reduce, nullptr);
    EXPECT_EQ(reduce->partition, 2);
    EXPECT_EQ(reduce->map_tasks, (std::vector<std::string>{
        "output/map_task_0", "output/map task 1"
    }));
    EXPECT_EQ(json(request), reduce_message);
}

TEST(AssignTaskRequestTest, ReduceRoundTripsEmptyMapTaskArray) {
    auto message = reduce_message;
    message["map_tasks"] = json::array();
    const auto request = message.get<AssignTaskRequest>();
    const auto* reduce = std::get_if<ReduceAssignment>(&request.assignment);
    ASSERT_NE(reduce, nullptr);
    EXPECT_TRUE(reduce->map_tasks.empty());
    EXPECT_EQ(json(request), message);
}

TEST(AssignTaskRequestTest, ReduceRejectsMissingOrInvalidMapTaskArray) {
    auto message = reduce_message;
    message.erase("map_tasks");
    EXPECT_THROW(message.get<AssignTaskRequest>(), json::out_of_range);

    for (const auto& invalid : {json(nullptr), json("output/map_task_0"), json(4),
                                json::object(), json::array({"output/map_task_0", 4}),
                                json::array({nullptr})}) {
        message["map_tasks"] = invalid;
        EXPECT_THROW(message.get<AssignTaskRequest>(), json::type_error);
    }
}

TEST(AssignTaskRequestTest, RejectsInvalidPayloadWithReadableIdentity) {
    auto message = map_message;
    message["offset"] = "4";
    EXPECT_THROW(message.get<AssignTaskRequest>(), std::invalid_argument);
    message["offset"] = 4.0;
    EXPECT_THROW(message.get<AssignTaskRequest>(), std::invalid_argument);
    message["offset"] = -1;
    EXPECT_THROW(message.get<AssignTaskRequest>(), std::invalid_argument);
    message.erase("offset");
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

const json task_update_message = json::parse(R"({
    "message_type": 4,
    "task_id": "map_task_7",
    "attempt": 2,
    "worker_id": "worker-1",
    "status": 1,
    "output_path": "/tmp/job-1234/map_task_7"
})");

TEST(TaskUpdateTest, AllStatusesRoundTripWithoutErrorMessage) {
    for (const auto& [code, status] : {
             std::pair{1, TaskStatus::SUCCESS},
             std::pair{2, TaskStatus::FAILURE},
             std::pair{3, TaskStatus::ALREADY_COMMITTED},
         }) {
        SCOPED_TRACE(code);
        auto message = task_update_message;
        message["status"] = code;
        if (status == TaskStatus::FAILURE) {
            message.erase("output_path");
        }
        EXPECT_EQ(read_message_type(message), MessageType::TaskUpdate);
        const auto update = message.get<TaskUpdate>();
        EXPECT_EQ(update.identity.task_id, "map_task_7");
        EXPECT_EQ(update.identity.attempt, 2);
        EXPECT_EQ(update.worker_id, "worker-1");
        EXPECT_EQ(update.status, status);
        EXPECT_FALSE(update.error_message.has_value());
        if (status == TaskStatus::FAILURE) {
            EXPECT_FALSE(update.output_path.has_value());
        } else {
            ASSERT_TRUE(update.output_path.has_value());
            EXPECT_EQ(*update.output_path, "/tmp/job-1234/map_task_7");
        }
        EXPECT_EQ(json(update), message);
    }
}

TEST(TaskUpdateTest, NullErrorMessageIsTreatedAsAbsent) {
    for (int code : {1, 2, 3}) {
        SCOPED_TRACE(code);
        auto message = task_update_message;
        message["status"] = code;
        if (code == static_cast<int>(TaskStatus::FAILURE)) {
            message.erase("output_path");
        }
        message["error_message"] = nullptr;
        const auto update = message.get<TaskUpdate>();
        EXPECT_FALSE(update.error_message.has_value());
        EXPECT_FALSE(json(update).contains("error_message"));
    }
}

TEST(TaskUpdateTest, FailurePreservesErrorMessageIncludingEmptyString) {
    for (const auto* error : {"Could not write \"part-0\"\nDisk full", ""}) {
        SCOPED_TRACE(error);
        auto message = task_update_message;
        message["status"] = 2;
        message.erase("output_path");
        message["error_message"] = error;
        const auto update = message.get<TaskUpdate>();
        EXPECT_EQ(update.status, TaskStatus::FAILURE);
        ASSERT_TRUE(update.error_message.has_value());
        EXPECT_EQ(*update.error_message, error);
        EXPECT_FALSE(update.output_path.has_value());
        EXPECT_EQ(json(update), message);
    }
}

TEST(TaskUpdateTest, RejectsErrorMessageOnNonFailureWhenEncodingAndDecoding) {
    for (int code : {1, 3}) {
        SCOPED_TRACE(code);
        auto message = task_update_message;
        message["status"] = code;
        auto update = message.get<TaskUpdate>();
        update.error_message = "Disk full";
        json encoded;
        EXPECT_THROW(to_json(encoded, update), std::invalid_argument);

        message["error_message"] = "Disk full";
        EXPECT_THROW(message.get<TaskUpdate>(), std::invalid_argument);
    }
}

TEST(TaskUpdateTest, RejectsNonStringErrorMessageOnFailure) {
    auto message = task_update_message;
    message["status"] = 2;
    message.erase("output_path");
    for (const auto& error : {json(42), json(false), json::array(), json::object()}) {
        SCOPED_TRACE(error.dump());
        message["error_message"] = error;
        EXPECT_THROW(message.get<TaskUpdate>(), json::type_error);
    }
}

TEST(TaskUpdateTest, NonFailureRequiresOutputPathWhenEncodingAndDecoding) {
    for (int code : {1, 3}) {
        SCOPED_TRACE(code);
        auto message = task_update_message;
        message["status"] = code;
        auto update = message.get<TaskUpdate>();
        update.output_path.reset();
        json encoded;
        EXPECT_THROW(to_json(encoded, update), std::invalid_argument);

        message.erase("output_path");
        EXPECT_THROW(message.get<TaskUpdate>(), std::invalid_argument);
        message["output_path"] = nullptr;
        EXPECT_THROW(message.get<TaskUpdate>(), std::invalid_argument);
    }
}

TEST(TaskUpdateTest, RejectsNonStringOutputPathOnNonFailure) {
    for (int code : {1, 3}) {
        SCOPED_TRACE(code);
        auto message = task_update_message;
        message["status"] = code;
        for (const auto& path : {json(42), json(false), json::array(), json::object()}) {
            SCOPED_TRACE(path.dump());
            message["output_path"] = path;
            EXPECT_THROW(message.get<TaskUpdate>(), json::type_error);
        }
    }
}

TEST(TaskUpdateTest, RejectsOutputPathOnFailureWhenEncodingAndDecoding) {
    auto message = task_update_message;
    message["status"] = 2;
    EXPECT_THROW(message.get<TaskUpdate>(), std::invalid_argument);

    message.erase("output_path");
    auto update = message.get<TaskUpdate>();
    update.output_path = "/tmp/job-1234/map_task_7";
    json encoded;
    EXPECT_THROW(to_json(encoded, update), std::invalid_argument);
}

TEST(TaskUpdateTest, NullOutputPathOnFailureIsTreatedAsAbsent) {
    auto message = task_update_message;
    message["status"] = 2;
    message["output_path"] = nullptr;
    const auto update = message.get<TaskUpdate>();
    EXPECT_EQ(update.status, TaskStatus::FAILURE);
    EXPECT_FALSE(update.output_path.has_value());
    EXPECT_FALSE(json(update).contains("output_path"));
}

TEST(TaskUpdateTest, RejectsUnknownOrMalformedStatus) {
    auto message = task_update_message;
    for (const auto& status : {json(0), json(4), json(-1), json("1"), json(1.0), json(nullptr)}) {
        SCOPED_TRACE(status.dump());
        message["status"] = status;
        EXPECT_THROW(message.get<TaskUpdate>(), std::invalid_argument);
    }
}

TEST(TaskUpdateTest, RejectsMissingRequiredFields) {
    for (const auto* field : {"message_type", "task_id", "attempt", "worker_id", "status"}) {
        SCOPED_TRACE(field);
        auto message = task_update_message;
        message.erase(field);
        EXPECT_THROW(message.get<TaskUpdate>(), json::out_of_range);
    }
}

TEST(TaskUpdateTest, RejectsIncorrectMessageTypeAndInvalidIdentifiers) {
    auto message = task_update_message;
    message["message_type"] = 2;
    EXPECT_THROW(message.get<TaskUpdate>(), std::invalid_argument);

    message = task_update_message;
    message["task_id"] = "";
    EXPECT_THROW(message.get<TaskUpdate>(), std::invalid_argument);

    message = task_update_message;
    message["attempt"] = 0;
    EXPECT_THROW(message.get<TaskUpdate>(), std::invalid_argument);

    message = task_update_message;
    message["worker_id"] = 1;
    EXPECT_THROW(message.get<TaskUpdate>(), json::type_error);
}

const json cancel_task_message = json::parse(R"({
    "message_type": 5,
    "task_id": "map_task_7"
})");

TEST(CancelTaskRequestTest, RoundTripsWithOnlyMessageTypeAndTaskId) {
    EXPECT_EQ(read_message_type(cancel_task_message), MessageType::CancelTaskRequest);
    const auto request = cancel_task_message.get<CancelTaskRequest>();
    EXPECT_EQ(request.task_id, "map_task_7");
    EXPECT_EQ(json(request), cancel_task_message);
}

TEST(CancelTaskRequestTest, RejectsMissingRequiredFields) {
    for (const auto* field : {"message_type", "task_id"}) {
        SCOPED_TRACE(field);
        auto message = cancel_task_message;
        message.erase(field);
        EXPECT_THROW(message.get<CancelTaskRequest>(), json::out_of_range);
    }
}

TEST(CancelTaskRequestTest, RejectsIncorrectOrMalformedMessageType) {
    auto message = cancel_task_message;
    for (const auto& type : {json(4), json(99), json("5"), json(5.0), json(nullptr)}) {
        SCOPED_TRACE(type.dump());
        message["message_type"] = type;
        EXPECT_THROW(message.get<CancelTaskRequest>(), std::invalid_argument);
    }
}

TEST(CancelTaskRequestTest, RejectsEmptyOrNonStringTaskId) {
    auto message = cancel_task_message;
    for (const auto& id : {json(""), json(nullptr), json(7), json(false), json::array(), json::object()}) {
        SCOPED_TRACE(id.dump());
        message["task_id"] = id;
        EXPECT_THROW(message.get<CancelTaskRequest>(), std::invalid_argument);
    }
}

}  // namespace
