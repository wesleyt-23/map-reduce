#include "src/connection/connection.h"

#include <iostream>
#include <utility>
#include <stdexcept>


namespace map_reduce {

Connection::Connection(
    tcp::socket socket,
    MessageHandler on_message,
    DisconnectHandler on_disconnect
)
    : socket_(std::move(socket)),
      on_message_(std::move(on_message)),
      on_disconnect_(std::move(on_disconnect)) {}

void Connection::start() {
    read_header();
}

void Connection::read_header() {
    if (closed_) {
        return;
    }

    net::async_read(
        socket_,
        net::buffer(header_buffer_),
        [self = shared_from_this()] (
            const boost::system::error_code& error,
            std::size_t bytes_read
        ) {
            if (self->closed_) {
                return;
            }
            if (error) {
                self->close();
                return;
            }
            std::size_t message_size = 0;
            for (const char byte : self->header_buffer_) {
                message_size = (message_size << 8) | static_cast<unsigned char>(byte);
            }
            if (message_size > Connection::max_message_size) {
                self->close();
                return;
            }
            self->read_buffer_.resize(message_size);
            self->read_message();
        }
    );
}

void Connection::read_message() {
    net::async_read(
        socket_,
        net::buffer(read_buffer_),
        [self = shared_from_this()] (
            const boost::system::error_code& error,
            std::size_t bytes_read
        ) {
            if (self->closed_) {
                return;
            }
            if (error) {
                self->close();
                return;
            }
            if (self->on_message_) {
                self->on_message_(
                    self,
                    std::string_view(self->read_buffer_.data(), bytes_read)
                );
            }
            self->read_header();
        }
    );
}

/**
 * Send a message over the connection.
 * 
 * @param message message to send, formatted as a json string.
 */
void Connection::send(std::string message) {
    std::size_t message_size = message.size();
    if (message_size > max_message_size) {
        throw std::runtime_error("Message is too large");
    }
    std::string header;
    header.reserve(32);
    for (int i = 0; i < 4; i++) {
        header += message_size>>((3 - i) * 8) & 0xFF;
    }
    message = header + message;
    const bool was_idle = write_queue_.empty();
    write_queue_.push_back(std::make_shared<std::string>(std::move(message)));

    if (was_idle) {
        begin_write();
    }
}

void Connection::begin_write() {
    auto outgoing = write_queue_.front();

    net::async_write(
        socket_,
        net::buffer(*outgoing),
        [self = shared_from_this(), outgoing](
            const boost::system::error_code& error,
            std::size_t
        ) {
            if (self->closed_) {
                return;
            }
            if (error) {
                self->close();
                return;
            }

            self->write_queue_.pop_front();
            if (!self->write_queue_.empty()) {
                self->begin_write();
            }
        }
    );
}

void Connection::close() {
    if (closed_) {
        return;
    }
    closed_ = true;
    auto self = shared_from_this();
    boost::system::error_code error;
    socket_.close(error);

    if (on_disconnect_) {
        on_disconnect_(self);
    }
}

}  // namespace map_reduce
