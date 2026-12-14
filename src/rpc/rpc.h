#pragma once

#include <string>
#include <variant>
#include <optional>

enum class MessageType {
    AssignTaskRequest = 1,
    AssignTaskResponse = 2,
    RegisterWorker = 3
};
struct MessageHeader {
    std::string message_id;
    MessageType message_type;
};

enum class TaskType {
    Map,
    Reduce
};

struct AssignTaskRequest {
    std::string task_id;
    TaskType type;
    std::string location;
    int reduce_partition_count;
    int reduce_partition;
};

enum class AssignTaskStatus {
    SUCCESS = 1,
    BUSY = 2,
    ATTEMPT_CONFLICT = 3,
    UNKNOWN_FAILURE = 4
};

struct AssignTaskResponse  {
    std::string task_id;
    std::string worker_id;
    int attempt;
    AssignTaskStatus status;
    std::optional<int> stored_attempt;
};

struct RegisterWorker {
    std::string workerId;
};


using Payload = std::variant<
    AssignTaskRequest,
    AssignTaskResponse,
    RegisterWorker
>;
struct Message {
    MessageHeader header;
    Payload payload;
};
