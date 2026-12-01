#include <utility>
#include <boost/asio.hpp>
#include <boost/beast/core/tcp_stream.hpp>
#include <array>
#include <charconv>
#include <csignal>
#include <functional>
#include <iostream>
#include <memory>
#include <stdexcept>
#include <string_view>

namespace net = boost::asio;
namespace beast = boost::beast;
using tcp = net::ip::tcp;
using Error = boost::system::error_code;
using namespace std::chrono_literals;

// Preserve HTTP and WebSocket bytes across the process boundary. Each direction
// owns one fixed buffer and cannot read ahead while a downstream write stalls.
class Relay final : public std::enable_shared_from_this<Relay> {
    tcp::socket client_;
    beast::tcp_stream backend_;
    std::array<std::array<char, 16384>, 2> buffers_{};
    std::array<net::steady_timer, 2> deadlines_;
    net::steady_timer idle_;
    std::chrono::seconds write_timeout_;
    std::size_t &active_;
    unsigned finished_{};
    bool closed_{};

    tcp::socket &from(unsigned side) { return side == 0 ? client_ : backend_.socket(); }
    tcp::socket &to(unsigned side) { return from(1 - side); }

    void close() {
        if (closed_)
            return;
        closed_ = true;
        Error ignored;
        client_.close(ignored);
        backend_.socket().close(ignored);
        for (auto &timer : deadlines_)
            timer.cancel();
        idle_.cancel();
    }

    void refresh_idle() {
        idle_.expires_after(45s);
        idle_.async_wait([self = shared_from_this()](Error error) {
            if (!error)
                self->close();
        });
    }

    void read(unsigned side) {
        auto self = shared_from_this();
        from(side).async_read_some(net::buffer(buffers_[side]), [self, side](Error error, std::size_t length) {
            if (error == net::error::eof) {
                Error ignored;
                self->to(side).shutdown(tcp::socket::shutdown_send, ignored);
                if (++self->finished_ == 2)
                    self->close();
            } else if (error) {
                self->close();
            } else {
                self->refresh_idle();
                self->write(side, length);
            }
        });
    }

    void write(unsigned side, std::size_t length) {
        auto self = shared_from_this();
        auto &timer = deadlines_[side];
        timer.expires_after(write_timeout_);
        timer.async_wait([self](Error error) { if (!error) self->close(); });
        net::async_write(to(side), net::buffer(buffers_[side].data(), length),
                         [self, side](Error error, std::size_t) {
                             self->deadlines_[side].cancel();
                             if (error)
                                 self->close();
                             else if (!self->closed_)
                                 self->read(side);
                         });
    }

  public:
    Relay(tcp::socket client, std::size_t &active, std::chrono::seconds timeout)
        : client_(std::move(client)), backend_(client_.get_executor()),
          deadlines_{net::steady_timer(client_.get_executor()), net::steady_timer(client_.get_executor())},
          idle_(client_.get_executor()), write_timeout_(timeout), active_(active) { ++active_; }
    ~Relay() { --active_; }

    void start(tcp::endpoint target) {
        backend_.expires_after(3s);
        backend_.async_connect(target, [self = shared_from_this()](Error error) {
            if (error) {
                self->close();
                return;
            }
            self->backend_.expires_never();
            self->refresh_idle();
            self->read(0);
            self->read(1);
        });
    }
};

static unsigned number(std::string_view value, unsigned minimum, unsigned maximum) {
    unsigned parsed{};
    const auto *last = value.data() + value.size();
    auto [end, error] = std::from_chars(value.data(), last, parsed);
    if (error != std::errc{} || end != last || parsed < minimum || parsed > maximum)
        throw std::invalid_argument("gateway argument outside allowed bounds");
    return parsed;
}

int main(int argc, char **argv) {
    try {
        if (argc != 5)
            throw std::invalid_argument("usage: qmt-standalone-gateway LISTEN_PORT UPSTREAM_PORT CONNECTIONS WRITE_TIMEOUT_SECONDS");
        const auto port = number(argv[1], 0, 65535);
        const auto upstream = number(argv[2], 1024, 65535);
        const auto limit = number(argv[3], 1, 1024);
        const auto timeout = std::chrono::seconds(number(argv[4], 1, 30));
        const auto loopback = net::ip::make_address_v4("127.0.0.1");
        const tcp::endpoint target(loopback, static_cast<unsigned short>(upstream));
        std::size_t active = 0;
        net::io_context io(1);
        tcp::acceptor listener(io, {loopback, static_cast<unsigned short>(port)});
        if (listener.local_endpoint() == target)
            throw std::invalid_argument("gateway and application endpoints must be distinct");
        std::function<void()> accept;
        accept = [&] {
            listener.async_accept([&](Error error, tcp::socket client) {
                if (!error) {
                    if (active < limit)
                        std::make_shared<Relay>(std::move(client), active, timeout)->start(target);
                    accept();
                } else if (error != net::error::operation_aborted) {
                    throw boost::system::system_error(error);
                }
            });
        };
        net::signal_set signals(io, SIGINT, SIGTERM);
        signals.async_wait([&](Error error, int) { if (!error) io.stop(); });
        accept();
        std::cout << listener.local_endpoint().port() << std::endl;
        io.run();
        return 0;
    } catch (const std::exception &error) {
        std::cerr << error.what() << '\n';
        return 2;
    }
}
