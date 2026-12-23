#pragma once

#include <boost/asio.hpp>

#include <array>
#include <cstddef>
#include <deque>
#include <functional>
#include <memory>
#include <string>
#include <string_view>
#include <vector>

namespace map_reduce {

namespace net = boost::asio;
using net::ip::tcp;

class Connection : public std::enable_shared_from_this<Connection> {
public:
    static constexpr std::size_t max_message_size = 10000;

    using MessageHandler = std::function<void(
        std::shared_ptr<Connection>,
        std::string_view
    )>;
    using DisconnectHandler = std::function<void(std::shared_ptr<Connection>)>;

    Connection(
        tcp::socket socket,
        MessageHandler on_message = {},
        DisconnectHandler on_disconnect = {}
    );

    void start();

    void send(std::string message);

    void close();

private:
    void begin_write();
    void read_header();
    void read_message();

    tcp::socket socket_;
    std::vector<char> read_buffer_;
    MessageHandler on_message_;
    DisconnectHandler on_disconnect_;
    std::deque<std::shared_ptr<std::string>> write_queue_;
    std::array<char, 4> header_buffer_;
    bool closed_ = false;
};

}  // namespace map_reduce
