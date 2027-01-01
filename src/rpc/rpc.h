#pragma once

#include <nlohmann/json_fwd.hpp>

#include <cstdint>
#include <optional>
#include <string>
#include <variant>
#include <vector>

enum class MessageType {
    AssignTaskRequest = 1,
    AssignTaskResponse = 2,
    RegisterWorker = 3,
    RegisterWorkerAck = 6,
    TaskUpdate = 4,
    CancelTaskRequest = 5,
    JobComplete = 7
};
struct MessageHeader {
    std::string message_id;
    MessageType message_type;
};

enum class TaskType {
    Map,
    Reduce
};

struct MapAssignment {
    std::string location;
    std::uintmax_t offset;
    std::uintmax_t end_offset;
};

struct ReduceAssignment {
    int partition;
    std::vector<std::string> map_tasks;
};

struct AssignTaskIdentity {
    std::string task_id;
    int attempt;
};

struct AssignTaskRequest {
    AssignTaskIdentity identity;
    std::variant<MapAssignment, ReduceAssignment> assignment;
};

enum class AssignTaskStatus {
    SUCCESS = 1,
    BUSY = 2,
    ATTEMPT_CONFLICT = 3,
    UNKNOWN_FAILURE = 4
};

struct AssignTaskResponse  {
    AssignTaskIdentity identity;
    std::string worker_id;
    AssignTaskStatus status;
    std::optional<int> stored_attempt;
};

struct CancelTaskRequest {
    std::string task_id;
};

struct RegisterWorker {
    std::string worker_id;
    int capacity;
};

struct RegisterWorkerAck {
    std::string worker_id;
    int capacity;
};

enum class TaskStatus {
    SUCCESS = 1,
    FAILURE = 2,
    ALREADY_COMMITTED = 3
};

struct TaskUpdate {
    AssignTaskIdentity identity;
    TaskStatus status;
    std::string worker_id;
    std::optional<std::string> error_message;
    std::optional<std::string> output_path;
};


using Payload = std::variant<
    AssignTaskRequest,
    AssignTaskResponse,
    RegisterWorker,
    RegisterWorkerAck,
    TaskUpdate,
    CancelTaskRequest
>;
struct Message {
    MessageHeader header;
    Payload payload;
};

MessageType read_message_type(const nlohmann::json& message);
void from_json(const nlohmann::json& message, AssignTaskIdentity& identity);
void to_json(nlohmann::json& message, const AssignTaskRequest& request);
void to_json(nlohmann::json& message, const AssignTaskResponse& response);
void to_json(nlohmann::json& message, const RegisterWorker& registration);
void to_json(nlohmann::json& message, const RegisterWorkerAck& ack);
void to_json(nlohmann::json& message, const TaskUpdate& update);
void to_json(nlohmann::json& message, const CancelTaskRequest& cancel);
void from_json(const nlohmann::json& message, AssignTaskRequest& request);
void from_json(const nlohmann::json& message, AssignTaskResponse& response);
void from_json(const nlohmann::json& message, RegisterWorker& registration);
void from_json(const nlohmann::json& message, RegisterWorkerAck& ack);
void from_json(const nlohmann::json& message, TaskUpdate& update);
void from_json(const nlohmann::json& message, CancelTaskRequest& cancel);
nlohmann::json job_complete();
