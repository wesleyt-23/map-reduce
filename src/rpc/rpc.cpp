#include "src/rpc/rpc.h"

#include <nlohmann/json.hpp>

#include <limits>
#include <stdexcept>
#include <utility>

using nlohmann::json;

namespace {

const std::string& read_required_string(const json& message, const char* key) {
    const auto* value = message.at(key).get_ptr<const std::string*>();
    if (value == nullptr || value->empty()) {
        throw std::invalid_argument(std::string(key) + " must be a nonempty string");
    }
    return *value;
}

template <typename Integer>
Integer read_integer(const json& message, const char* key, std::uintmax_t minimum = 0) {
    const auto& value = message.at(key);
    if (!value.is_number_integer() ||
        (!value.is_number_unsigned() && value.get<json::number_integer_t>() < 0)) {
        throw std::invalid_argument(std::string(key) + " must be a nonnegative integer");
    }

    const auto number = value.get<std::uintmax_t>();
    if (number < minimum || number > static_cast<std::uintmax_t>(std::numeric_limits<Integer>::max())) {
        throw std::invalid_argument(std::string(key) + " is outside its valid range");
    }
    return static_cast<Integer>(number);
}

}  // namespace

MessageType read_message_type(const json& message) {
    return static_cast<MessageType>(read_integer<int>(message, "message_type"));
}

void from_json(const json& message, AssignTaskIdentity& identity) {
    identity = {read_required_string(message, "task_id"), read_integer<int>(message, "attempt", 1)};
}

void to_json(json& message, const AssignTaskRequest& request) {
    message = {
        {"message_type", MessageType::AssignTaskRequest},
        {"task_id", request.identity.task_id},
        {"attempt", request.identity.attempt},
        {"partition_count", request.partition_count},
    };

    if (const auto* map = std::get_if<MapAssignment>(&request.assignment)) {
        message["task_type"] = TaskType::Map;
        message["location"] = map->location;
        message["offset"] = map->offset;
        message["end_offset"] = map->end_offset;
    } else {
        message["task_type"] = TaskType::Reduce;
        message["partition"] = std::get<ReduceAssignment>(request.assignment).partition;
    }
}

void from_json(const json& message, AssignTaskRequest& request) {
    if (read_message_type(message) != MessageType::AssignTaskRequest) {
        throw std::invalid_argument("Expected an assign task request");
    }

    auto identity = message.get<AssignTaskIdentity>();
    const int type = read_integer<int>(message, "task_type");
    switch (static_cast<TaskType>(type)) {
    case TaskType::Map: {
        const auto& location = read_required_string(message, "location");
        request = {
            std::move(identity),
            read_integer<int>(message, "partition_count"),
            MapAssignment{
                location,
                read_integer<std::uintmax_t>(message, "offset"),
                read_integer<std::uintmax_t>(message, "end_offset"),
            },
        };
        return;
    }
    case TaskType::Reduce:
        request = {
            std::move(identity),
            read_integer<int>(message, "partition_count", 1),
            ReduceAssignment{read_integer<int>(message, "partition")},
        };
        return;
    }
    throw std::runtime_error("Tasktype " + std::to_string(type) + " is invalid");
}
