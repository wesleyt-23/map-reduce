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
    };

    if (const auto* map = std::get_if<MapAssignment>(&request.assignment)) {
        message["task_type"] = TaskType::Map;
        message["location"] = map->location;
        message["offset"] = map->offset;
        message["end_offset"] = map->end_offset;
    } else if (const auto* reduce = std::get_if<ReduceAssignment>(&request.assignment)){
        message["task_type"] = TaskType::Reduce;
        message["partition"] = reduce->partition;
        message["map_tasks"] = reduce->map_tasks;
    }
}

void to_json(json& message, const AssignTaskResponse& response) {
    message = {
        {"message_type", MessageType::AssignTaskResponse},
        {"task_id", response.identity.task_id},
        {"attempt", response.identity.attempt},
        {"status", response.status},
        {"worker_id", response.worker_id}
    };

    if (response.status == AssignTaskStatus::ATTEMPT_CONFLICT) {
        if (!response.stored_attempt.has_value()) {
            throw std::invalid_argument("Attempt conflict response must specify stored attempt");
        }
        message["stored_attempt"] = response.stored_attempt.value();
    } else {
        if (response.stored_attempt.has_value()) {
            throw std::invalid_argument("Only attempt conflict response must specify stored attempt");
        }
    }
}

void to_json(json& message, const RegisterWorker& registration) {
    message = {
        {"message_type", MessageType::RegisterWorker},
        {"worker_id", registration.worker_id},
        {"capacity", registration.capacity},
    };
}

void to_json(json& message, const RegisterWorkerAck& ack) {
    message = {
        {"message_type", MessageType::RegisterWorkerAck},
        {"worker_id", ack.worker_id},
        {"capacity", ack.capacity},
    };
}

void to_json(json& message, const TaskUpdate& update) {
    message = {
        {"message_type", MessageType::TaskUpdate},
        {"task_id", update.identity.task_id},
        {"attempt", update.identity.attempt},
        {"worker_id", update.worker_id},
        {"status", update.status}
    };
    if (update.error_message.has_value()) {
        if (update.status != TaskStatus::FAILURE) {
            throw std::invalid_argument("Error message can only exist on failure task updates");
        }
        message ["error_message"] = *update.error_message;
    }
    if (update.output_path.has_value()) {
        if (update.status == TaskStatus::FAILURE) {
            throw std::invalid_argument("Failed tasks should not have output paths");
        }
        message["output_path"] = *update.output_path;
    } else if (update.status != TaskStatus::FAILURE) {
        throw std::invalid_argument("Successful and already completed tasks must specify output path");
    }
}

void to_json(json& message, const CancelTaskRequest& cancel) {
    message = {
        {"message_type", MessageType::CancelTaskRequest},
        {"task_id", cancel.task_id}
    };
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
            ReduceAssignment {
                read_integer<int>(message, "partition"),
                message.at("map_tasks").get<std::vector<std::string>>()
            },
        };
        return;
    }
    throw std::runtime_error("Tasktype " + std::to_string(type) + " is invalid");
}

void from_json(const json& message, AssignTaskResponse& response) {
    if (read_message_type(message) != MessageType::AssignTaskResponse) {
        throw std::invalid_argument("Expected an assign task request");
    }
    const int raw_status = read_integer<int>(message, "status");

    switch (raw_status) {
    case static_cast<int>(AssignTaskStatus::SUCCESS):
    case static_cast<int>(AssignTaskStatus::BUSY):
    case static_cast<int>(AssignTaskStatus::ATTEMPT_CONFLICT):
    case static_cast<int>(AssignTaskStatus::UNKNOWN_FAILURE):
        break;
    default:
        throw std::invalid_argument("Unknown assign task status: " +
                                    std::to_string(raw_status));
    }

    const auto status = static_cast<AssignTaskStatus>(raw_status);
    bool is_attempt_conflict = status == AssignTaskStatus::ATTEMPT_CONFLICT;
    std::optional<int> stored_attempt;
    if (message.contains("stored_attempt") &&
        !message.at("stored_attempt").is_null()) {
        stored_attempt = read_integer<int>(message, "stored_attempt");
    }
    if (is_attempt_conflict != stored_attempt.has_value()) {
        throw std::invalid_argument("Stored attempt must be set only for attempt conflict responses");
    }
    auto identity = message.get<AssignTaskIdentity>();
    response = {
        std::move(identity),
        message.at("worker_id"),
        status,
        stored_attempt
    };
}

void from_json(const json& message, RegisterWorker& registration) {
    if (read_message_type(message) != MessageType::RegisterWorker) {
        throw std::invalid_argument("Expected a register worker message");
    }

    registration = {
        message.at("worker_id").get<std::string>(),
        read_integer<int>(message, "capacity"),
    };
}

void from_json(const json& message, RegisterWorkerAck& ack) {
    if (read_message_type(message) != MessageType::RegisterWorkerAck) {
        throw std::invalid_argument("Expected a register worker acknwoledge message");
    }

    ack =  {
        message.at("worker_id").get<std::string>(),
        read_integer<int>(message, "capacity")
    };
}

void from_json(const json& message, TaskUpdate& update) {
    if (read_message_type(message) != MessageType::TaskUpdate) {
        throw std::invalid_argument("Expected a task pudate message");
    }

    const int raw_status = read_integer<int>(message, "status");

    switch (raw_status) {
    case static_cast<int>(TaskStatus::SUCCESS):
    case static_cast<int>(TaskStatus::FAILURE):
    case static_cast<int>(TaskStatus::ALREADY_COMMITTED):
        break;
    default:
        throw std::invalid_argument("Unknown task status: " +
                                    std::to_string(raw_status));
    }
    auto status = static_cast<TaskStatus>(raw_status);

    std::optional<std::string> error_message;
    if (message.contains("error_message") && !message.at("error_message").is_null()) {
        if (status != TaskStatus::FAILURE) {
            throw std::invalid_argument("Error message is only valid for failed attempts");
        }
        error_message = message.at("error_message");
    }
    
    std::optional<std::string> output_path;
    if (message.contains("output_path") && !message.at("output_path").is_null()) {
        if (status == TaskStatus::FAILURE) {
            throw std::invalid_argument("Failed tasks should not have output paths");
        }
        output_path = message.at("output_path");
    } else if (status != TaskStatus::FAILURE) {
        throw std::invalid_argument("Successful and completed tasks must specify an output path");
    }

    auto id = message.get<AssignTaskIdentity>();
    update = {
        std::move(id),
        status,
        message.at("worker_id"),
        std::move(error_message),
        output_path
    };
}

void from_json(const json& message, CancelTaskRequest& cancel) {
    if (read_message_type(message) != MessageType::CancelTaskRequest) {
         throw std::invalid_argument("Expected a cancel task message");
    }
    cancel = {read_required_string(message, "task_id")};
}

nlohmann::json job_complete() {
    nlohmann::json res = {
        {"message_type", MessageType::JobComplete}
    };
    return res;
}