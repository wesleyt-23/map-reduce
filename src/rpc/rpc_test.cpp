#include "src/rpc/rpc.h"

#include <gtest/gtest.h>
#include <nlohmann/json.hpp>

#include <limits>
#include <stdexcept>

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

}  // namespace
