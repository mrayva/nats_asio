#include <gtest/gtest.h>

#include <algorithm>
#include <array>
#include <asio.hpp>
#include <atomic>
#include <chrono>
#include <nats_asio/nats_asio.hpp>
#include <nlohmann/json.hpp>
#include <sstream>
#include <string>
#include <thread>
#include <vector>

using namespace nats_asio;

namespace {

std::string read_line(asio::ip::tcp::socket& socket, asio::streambuf& buffer,
                      asio::error_code& ec) {
    asio::read_until(socket, buffer, "\r\n", ec);
    if (ec)
        return {};
    std::istream input(&buffer);
    std::string line;
    std::getline(input, line);
    if (!line.empty() && line.back() == '\r')
        line.pop_back();
    return line;
}

// Serves the client's handshake: reads the CONNECT line and the PING that always follows it (the
// server only pushes INFO updates to a client once it has answered a first PING), and answers
// the PING - the client counts itself connected only on that PONG.
std::string read_connect(asio::ip::tcp::socket& socket, asio::streambuf& buffer,
                         asio::error_code& ec) {
    auto connect = read_line(socket, buffer, ec);
    if (ec) return connect;
    const auto ping = read_line(socket, buffer, ec);
    if (ec) return connect;
    if (ping != "PING") ADD_FAILURE() << "expected PING after CONNECT, got: " << ping;
    asio::write(socket, asio::buffer(std::string_view("PONG\r\n")), ec);
    return connect;
}

void send_info(asio::ip::tcp::socket& socket, asio::error_code& ec) {
    static const std::string info = "INFO {\"max_payload\":1048576,\"headers\":true}\r\n";
    asio::write(socket, asio::buffer(info), ec);
}

// request() subscribes one wildcard "<inbox>.*" for all its replies and publishes each request
// with reply subject "<inbox>.<token>".
bool reply_matches_sub(const std::string& sub, const std::string& reply) {
    if (sub.size() < 2 || !sub.ends_with(".*"))
        return sub == reply;
    const auto prefix = sub.substr(0, sub.size() - 1); // keep the '.'
    return reply.size() > prefix.size() && reply.starts_with(prefix) &&
           reply.find('.', prefix.size()) == std::string::npos;
}

std::pair<std::string, std::string> parse_sub(const std::string& line) {
    std::istringstream input(line);
    std::string op;
    std::string subject;
    std::string sid;
    input >> op >> subject >> sid;
    return {subject, sid};
}

} // namespace

TEST(connection_protocol, advertises_headers_and_formats_no_reply_publish) {
    asio::io_context server_ioc;
    asio::ip::tcp::acceptor acceptor(server_ioc,
                                     asio::ip::tcp::endpoint(asio::ip::address_v4::loopback(), 0));
    const auto port = acceptor.local_endpoint().port();
    std::atomic<bool> server_ok{false};

    std::thread server([&] {
        asio::error_code ec;
        asio::ip::tcp::socket socket(server_ioc);
        acceptor.accept(socket, ec);
        if (ec)
            return;
        send_info(socket, ec);
        asio::streambuf buffer;
        const auto connect = read_connect(socket, buffer, ec);
        const auto publish = read_line(socket, buffer, ec);
        const auto payload = read_line(socket, buffer, ec);
        if (ec || !connect.starts_with("CONNECT "))
            return;

        const auto options = nlohmann::json::parse(connect.substr(8));
        server_ok.store(options.value("headers", false) && options.value("protocol", 0) == 1 &&
                            publish == "PUB events 3" && payload == "abc",
                        std::memory_order_release);
    });

    asio::io_context client_ioc;
    asio::steady_timer watchdog(client_ioc);
    std::atomic<bool> publish_ok{false};
    auto conn = create_connection(
        client_ioc,
        [&](iconnection& connection) -> asio::awaitable<void> {
            const std::string payload = "abc";
            auto status = co_await connection.publish(
                "events", std::span<const char>(payload.data(), payload.size()), std::nullopt);
            publish_ok.store(status.ok(), std::memory_order_release);
            watchdog.cancel();
            connection.stop();
        },
        [](iconnection&) -> asio::awaitable<void> { co_return; },
        [](iconnection&, string_view) -> asio::awaitable<void> { co_return; }, std::nullopt);

    connect_config config;
    config.address = "127.0.0.1";
    config.port = port;
    conn->start(config);
    watchdog.expires_after(std::chrono::seconds(2));
    watchdog.async_wait([&](const asio::error_code& ec) {
        if (!ec)
            conn->stop();
    });
    client_ioc.run();
    server.join();

    EXPECT_TRUE(publish_ok.load(std::memory_order_acquire));
    EXPECT_TRUE(server_ok.load(std::memory_order_acquire));
}

TEST(connection_callbacks, request_from_message_callback_is_reentrant) {
    asio::io_context server_ioc;
    asio::ip::tcp::acceptor acceptor(server_ioc,
                                     asio::ip::tcp::endpoint(asio::ip::address_v4::loopback(), 0));
    const auto port = acceptor.local_endpoint().port();
    std::atomic<bool> server_ok{false};

    std::thread server([&] {
        asio::error_code ec;
        asio::ip::tcp::socket socket(server_ioc);
        acceptor.accept(socket, ec);
        if (ec)
            return;
        send_info(socket, ec);
        asio::streambuf buffer;
        (void)read_connect(socket, buffer, ec);
        const auto event_sub = parse_sub(read_line(socket, buffer, ec));
        if (ec || event_sub.first != "events")
            return;

        const std::string event = "MSG events " + event_sub.second + " 0\r\n\r\n";
        asio::write(socket, asio::buffer(event), ec);

        const auto reply_sub = parse_sub(read_line(socket, buffer, ec));
        const auto request_line = read_line(socket, buffer, ec);
        (void)read_line(socket, buffer, ec); // empty request payload
        std::istringstream request(request_line);
        std::string op;
        std::string subject;
        std::string reply;
        std::size_t size = 1;
        request >> op >> subject >> reply >> size;
        if (ec || !reply_matches_sub(reply_sub.first, reply) || subject != "service" || size != 0)
            return;

        const std::string headers = "NATS/1.0\r\nX-Test: yes\r\n\r\n";
        const std::string response =
            "HMSG " + reply + " " + reply_sub.second + " " + std::to_string(headers.size()) + " " +
            std::to_string(headers.size() + 4) + "\r\n" + headers + "done\r\n";
        asio::write(socket, asio::buffer(response), ec);
        server_ok.store(!ec, std::memory_order_release);
    });

    asio::io_context client_ioc;
    asio::steady_timer watchdog(client_ioc);
    std::atomic<bool> request_ok{false};
    auto conn = create_connection(
        client_ioc,
        [&](iconnection& connection) -> asio::awaitable<void> {
            auto subscription_result = co_await connection.subscribe(
                "events",
                [&](string_view, optional<string_view>,
                    std::span<const char>) -> asio::awaitable<void> {
                    auto response_result =
                        co_await connection.request("service", {}, std::chrono::seconds(1));
                    auto& [response, request_status] = response_result;
                    const bool header_ok = std::any_of(
                        response.headers.begin(), response.headers.end(), [](const auto& header) {
                            return header.first == "X-Test" && header.second == "yes";
                        });
                    request_ok.store(
                        request_status.ok() && header_ok &&
                            std::string(response.payload.begin(), response.payload.end()) == "done",
                        std::memory_order_release);
                    watchdog.cancel();
                    connection.stop();
                });
            auto& [subscription, status] = subscription_result;
            if (status.failed())
                connection.stop();
            (void)subscription;
        },
        [](iconnection&) -> asio::awaitable<void> { co_return; },
        [](iconnection&, string_view) -> asio::awaitable<void> { co_return; }, std::nullopt);

    connect_config config;
    config.address = "127.0.0.1";
    config.port = port;
    conn->start(config);
    watchdog.expires_after(std::chrono::seconds(2));
    watchdog.async_wait([&](const asio::error_code& ec) {
        if (!ec)
            conn->stop();
    });
    client_ioc.run();
    server.join();

    EXPECT_TRUE(server_ok.load(std::memory_order_acquire));
    EXPECT_TRUE(request_ok.load(std::memory_order_acquire));
}

// subscribe(..., on_message_zero_copy_cb) had no test coverage anywhere in
// the repo before this - both the plain path here and the JetStream layer
// built on top of it (see live_server_regression.cpp's
// js_zero_copy_subscribe_delivers_correct_payload_and_metadata) were only
// ever verified by reading the code. This drives it with a real HMSG frame
// (the plain-message zero-copy path's on_message() counterpart carries no
// headers at all, since ordinary MSG never does - only HMSG exercises
// message_view's lazy_headers_view), checking subject/headers/payload all
// arrive intact through the view rather than the owning message/message_cb
// paths the rest of this file already covers.
TEST(connection_callbacks, zero_copy_subscribe_receives_subject_headers_and_payload) {
    asio::io_context server_ioc;
    asio::ip::tcp::acceptor acceptor(server_ioc,
                                     asio::ip::tcp::endpoint(asio::ip::address_v4::loopback(), 0));
    const auto port = acceptor.local_endpoint().port();
    std::atomic<bool> server_ok{false};

    std::thread server([&] {
        asio::error_code ec;
        asio::ip::tcp::socket socket(server_ioc);
        acceptor.accept(socket, ec);
        if (ec)
            return;
        send_info(socket, ec);
        asio::streambuf buffer;
        (void)read_connect(socket, buffer, ec);
        const auto sub = parse_sub(read_line(socket, buffer, ec));
        if (ec || sub.first != "events")
            return;

        const std::string headers = "NATS/1.0\r\nX-Test: yes\r\n\r\n";
        const std::string payload = "zero-copy-payload";
        const std::string frame =
            "HMSG events " + sub.second + " " + std::to_string(headers.size()) + " " +
            std::to_string(headers.size() + payload.size()) + "\r\n" + headers + payload + "\r\n";
        asio::write(socket, asio::buffer(frame), ec);
        server_ok.store(!ec, std::memory_order_release);
    });

    asio::io_context client_ioc;
    asio::steady_timer watchdog(client_ioc);
    std::atomic<bool> callback_ok{false};
    auto conn = create_connection(
        client_ioc,
        [&](iconnection& connection) -> asio::awaitable<void> {
            auto subscription_result2 = co_await connection.subscribe(
                "events",
                [&](const message_view& msg) -> asio::awaitable<void> {
                    const bool header_ok = std::any_of(
                        msg.headers.begin(), msg.headers.end(), [](const auto& header) {
                            return header.first == "X-Test" && header.second == "yes";
                        });
                    callback_ok.store(
                        msg.subject == "events" && header_ok &&
                            std::string(msg.payload.begin(), msg.payload.end()) ==
                                "zero-copy-payload",
                        std::memory_order_release);
                    watchdog.cancel();
                    connection.stop();
                    co_return;
                });
            auto& [subscription, status] = subscription_result2;
            if (status.failed())
                connection.stop();
            (void)subscription;
        },
        [](iconnection&) -> asio::awaitable<void> { co_return; },
        [](iconnection&, string_view) -> asio::awaitable<void> { co_return; }, std::nullopt);

    connect_config config;
    config.address = "127.0.0.1";
    config.port = port;
    conn->start(config);
    watchdog.expires_after(std::chrono::seconds(2));
    watchdog.async_wait([&](const asio::error_code& ec) {
        if (!ec)
            conn->stop();
    });
    client_ioc.run();
    server.join();

    EXPECT_TRUE(server_ok.load(std::memory_order_acquire));
    EXPECT_TRUE(callback_ok.load(std::memory_order_acquire));
}

TEST(connection_callbacks, request_from_connected_callback_is_reentrant) {
    asio::io_context server_ioc;
    asio::ip::tcp::acceptor acceptor(
        server_ioc, asio::ip::tcp::endpoint(asio::ip::address_v4::loopback(), 0));
    const auto port = acceptor.local_endpoint().port();
    std::atomic<bool> server_ok{false};

    std::thread server([&] {
        asio::error_code ec;
        asio::ip::tcp::socket socket(server_ioc);
        acceptor.accept(socket, ec);
        if (ec) return;
        send_info(socket, ec);
        asio::streambuf buffer;
        (void)read_connect(socket, buffer, ec);
        const auto reply_sub = parse_sub(read_line(socket, buffer, ec));
        const auto request_line = read_line(socket, buffer, ec);
        (void)read_line(socket, buffer, ec); // empty request payload

        std::istringstream request(request_line);
        std::string op;
        std::string subject;
        std::string reply;
        std::size_t size = 1;
        request >> op >> subject >> reply >> size;
        if (ec || !reply_matches_sub(reply_sub.first, reply) || subject != "startup" || size != 0) return;

        const std::string response =
            "MSG " + reply + " " + reply_sub.second + " 2\r\nok\r\n";
        asio::write(socket, asio::buffer(response), ec);
        server_ok.store(!ec, std::memory_order_release);
    });

    asio::io_context client_ioc;
    asio::steady_timer watchdog(client_ioc);
    std::atomic<bool> request_ok{false};
    auto conn = create_connection(
        client_ioc,
        [&](iconnection& connection) -> asio::awaitable<void> {
            auto response_result =
                co_await connection.request("startup", {}, std::chrono::seconds(1));
            auto& [response, status] = response_result;
            request_ok.store(
                status.ok() &&
                    std::string(response.payload.begin(), response.payload.end()) == "ok",
                std::memory_order_release);
            watchdog.cancel();
            connection.stop();
        },
        [](iconnection&) -> asio::awaitable<void> { co_return; },
        [](iconnection&, string_view) -> asio::awaitable<void> { co_return; },
        std::nullopt);

    connect_config config;
    config.address = "127.0.0.1";
    config.port = port;
    conn->start(config);
    watchdog.expires_after(std::chrono::seconds(2));
    watchdog.async_wait([&](const asio::error_code& ec) {
        if (!ec) conn->stop();
    });
    client_ioc.run();
    server.join();

    EXPECT_TRUE(server_ok.load(std::memory_order_acquire));
    EXPECT_TRUE(request_ok.load(std::memory_order_acquire));
}

// request_impl() used to wait for a reply by polling state->received every
// 5ms in a loop; it now uses a single timeout-bounded wait, woken early by
// the inbox subscribe callback via wake_timer->cancel() when a reply
// arrives (see the two tests above for that path). This test exercises the
// other half of that change - the timer's own expiry, when no reply ever
// comes - and checks two things a polling-loop regression could plausibly
// break: that it actually returns request_timeout rather than hanging
// forever waiting on a timer nothing will ever cancel, and that the
// measured wait lands close to the requested timeout (not near-instant,
// which would mean the wait isn't really bounded by it).
TEST(connection_callbacks, request_times_out_promptly_when_no_reply_arrives) {
    asio::io_context server_ioc;
    asio::ip::tcp::acceptor acceptor(server_ioc,
                                     asio::ip::tcp::endpoint(asio::ip::address_v4::loopback(), 0));
    const auto port = acceptor.local_endpoint().port();
    std::atomic<bool> server_ok{false};
    std::atomic<bool> client_done{false};

    std::thread server([&] {
        asio::error_code ec;
        asio::ip::tcp::socket socket(server_ioc);
        acceptor.accept(socket, ec);
        if (ec)
            return;
        send_info(socket, ec);
        asio::streambuf buffer;
        (void)read_connect(socket, buffer, ec);
        const auto reply_sub = parse_sub(read_line(socket, buffer, ec));
        const auto request_line = read_line(socket, buffer, ec);
        (void)read_line(socket, buffer, ec); // empty request payload

        std::istringstream request(request_line);
        std::string op;
        std::string subject;
        std::string reply;
        std::size_t size = 1;
        request >> op >> subject >> reply >> size;
        server_ok.store(!ec && reply_matches_sub(reply_sub.first, reply) && subject == "no_replier" && size == 0,
                        std::memory_order_release);
        // Deliberately never send a reply - that's the case under test.
        // Keep the socket (and so the connection) open until the client is
        // done: closing it here would surface as a disconnect on the
        // client side, which - independent of the request timeout under
        // test - can kick off reconnect handling and add unrelated delay
        // before the client-side coroutine even resumes.
        while (!client_done.load(std::memory_order_acquire)) {
            std::this_thread::sleep_for(std::chrono::milliseconds(10));
        }
    });

    asio::io_context client_ioc;
    asio::steady_timer watchdog(client_ioc);
    std::atomic<bool> timed_out_correctly{false};
    constexpr auto request_timeout = std::chrono::milliseconds(300);
    auto conn = create_connection(
        client_ioc,
        [&](iconnection& connection) -> asio::awaitable<void> {
            auto start = std::chrono::steady_clock::now();
            auto response_result2 = co_await connection.request("no_replier", {}, request_timeout);
            auto& [response, status] = response_result2;
            auto elapsed = std::chrono::steady_clock::now() - start;
            (void)response;
            // Generous bounds: must not return near-instantly (proves the
            // wait was genuinely bounded by the timeout, not short-
            // circuited by some other path) and must not take drastically
            // longer (proves it's not silently falling back to polling or
            // some larger interval).
            timed_out_correctly.store(
                status.failed() && elapsed >= request_timeout / 2 &&
                    elapsed <= request_timeout * 5,
                std::memory_order_release);
            client_done.store(true, std::memory_order_release);
            watchdog.cancel();
            connection.stop();
        },
        [](iconnection&) -> asio::awaitable<void> { co_return; },
        [](iconnection&, string_view) -> asio::awaitable<void> { co_return; }, std::nullopt);

    connect_config config;
    config.address = "127.0.0.1";
    config.port = port;
    conn->start(config);
    watchdog.expires_after(std::chrono::seconds(2));
    watchdog.async_wait([&](const asio::error_code& ec) {
        if (!ec)
            conn->stop();
    });
    client_ioc.run();
    server.join();

    EXPECT_TRUE(server_ok.load(std::memory_order_acquire));
    EXPECT_TRUE(timed_out_correctly.load(std::memory_order_acquire));
}

TEST(connection_lifecycle, restores_subscription_after_reconnect) {
    asio::io_context server_ioc;
    asio::ip::tcp::acceptor acceptor(server_ioc,
                                     asio::ip::tcp::endpoint(asio::ip::address_v4::loopback(), 0));
    const auto port = acceptor.local_endpoint().port();
    std::atomic<bool> restored{false};

    std::thread server([&] {
        for (int attempt = 0; attempt < 2; ++attempt) {
            asio::error_code ec;
            asio::ip::tcp::socket socket(server_ioc);
            acceptor.accept(socket, ec);
            if (ec)
                return;
            send_info(socket, ec);
            asio::streambuf buffer;
            (void)read_connect(socket, buffer, ec);
            const auto subscription = parse_sub(read_line(socket, buffer, ec));
            if (ec || subscription.first != "events")
                return;
            if (attempt == 1) {
                restored.store(true, std::memory_order_release);
            }
            socket.close(ec);
        }
    });

    asio::io_context client_ioc;
    asio::steady_timer watchdog(client_ioc);
    std::atomic<int> connections{0};
    auto conn = create_connection(
        client_ioc,
        [&](iconnection& connection) -> asio::awaitable<void> {
            const int count = connections.fetch_add(1, std::memory_order_acq_rel) + 1;
            if (count == 1) {
                auto subscription_result3 = co_await connection.subscribe(
                    "events",
                    [](string_view, optional<string_view>,
                       std::span<const char>) -> asio::awaitable<void> { co_return; });
                auto& [subscription, status] = subscription_result3;
                if (status.failed())
                    connection.stop();
                (void)subscription;
            } else {
                watchdog.cancel();
                connection.stop();
            }
        },
        [](iconnection&) -> asio::awaitable<void> { co_return; },
        [](iconnection&, string_view) -> asio::awaitable<void> { co_return; }, std::nullopt);

    connect_config config;
    config.address = "127.0.0.1";
    config.port = port;
    config.retry_initial_delay_ms = 1;
    config.retry_max_delay_ms = 1;
    config.retry_jitter_factor = 0;
    conn->start(config);
    watchdog.expires_after(std::chrono::seconds(2));
    watchdog.async_wait([&](const asio::error_code& ec) {
        if (!ec)
            conn->stop();
    });
    client_ioc.run();
    server.join();

    EXPECT_EQ(connections.load(std::memory_order_acquire), 2);
    EXPECT_TRUE(restored.load(std::memory_order_acquire));
}

// A server that stops answering PING must be treated as a lost connection and reconnected to -
// not as a reason to stop for good. The first fake server connection reads and ignores
// everything (PINGs included); the second accepts the reconnect.
TEST(connection_lifecycle, reconnects_after_unanswered_pings) {
    asio::io_context server_ioc;
    asio::ip::tcp::acceptor acceptor(server_ioc,
                                     asio::ip::tcp::endpoint(asio::ip::address_v4::loopback(), 0));
    const auto port = acceptor.local_endpoint().port();
    std::atomic<int> accepted{0};

    acceptor.non_blocking(true);
    std::thread server([&] {
        const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(4);
        for (int attempt = 0; attempt < 2; ++attempt) {
            asio::error_code ec;
            asio::ip::tcp::socket socket(server_ioc);
            // Polled with a deadline so a client that never reconnects fails the test instead of
            // leaving this thread blocked in accept() forever.
            do {
                acceptor.accept(socket, ec);
                if (ec == asio::error::would_block)
                    std::this_thread::sleep_for(std::chrono::milliseconds(5));
            } while (ec == asio::error::would_block && std::chrono::steady_clock::now() < deadline);
            if (ec)
                return;
            socket.non_blocking(false);
            accepted.fetch_add(1, std::memory_order_acq_rel);
            send_info(socket, ec);
            asio::streambuf buffer;
            (void)read_connect(socket, buffer, ec);
            if (attempt == 0) {
                // Never answer: read until the client gives up on this connection.
                while (!ec)
                    (void)read_line(socket, buffer, ec);
            }
            socket.close(ec);
        }
    });

    asio::io_context client_ioc;
    asio::steady_timer watchdog(client_ioc);
    std::atomic<int> connections{0};
    auto conn = create_connection(
        client_ioc,
        [&](iconnection& connection) -> asio::awaitable<void> {
            if (connections.fetch_add(1, std::memory_order_acq_rel) + 1 == 2) {
                watchdog.cancel();
                connection.stop();
            }
            co_return;
        },
        [](iconnection&) -> asio::awaitable<void> { co_return; },
        [](iconnection&, string_view) -> asio::awaitable<void> { co_return; }, std::nullopt);

    connect_config config;
    config.address = "127.0.0.1";
    config.port = port;
    config.ping_interval_ms = 50;
    config.max_pings_outstanding = 2;
    config.retry_initial_delay_ms = 1;
    config.retry_max_delay_ms = 1;
    config.retry_jitter_factor = 0;
    conn->start(config);
    watchdog.expires_after(std::chrono::seconds(3));
    watchdog.async_wait([&](const asio::error_code& ec) {
        if (!ec)
            conn->stop();
    });
    client_ioc.run();
    server.join();

    EXPECT_EQ(accepted.load(std::memory_order_acquire), 2) << "client never reconnected";
    EXPECT_EQ(connections.load(std::memory_order_acquire), 2);
}

// A reply that arrives after its request timed out must not be returned to a later request.
// Inboxes used to be recycled through a pool, so request B - reusing A's inbox - got A's late
// reply as its answer. The fake server holds A's reply until B has been published, then sends
// A's reply followed by B's. It understands both the old protocol shape (a SUB per inbox) and
// the new one (a single wildcard SUB).
TEST(connection_callbacks, late_reply_is_not_delivered_to_a_later_request) {
    asio::io_context server_ioc;
    asio::ip::tcp::acceptor acceptor(server_ioc,
                                     asio::ip::tcp::endpoint(asio::ip::address_v4::loopback(), 0));
    const auto port = acceptor.local_endpoint().port();
    std::atomic<bool> client_done{false};

    std::thread server([&] {
        asio::error_code ec;
        asio::ip::tcp::socket socket(server_ioc);
        acceptor.accept(socket, ec);
        if (ec)
            return;
        send_info(socket, ec);
        asio::streambuf buffer;
        (void)read_connect(socket, buffer, ec);
        std::vector<std::pair<std::string, std::string>> subs; // subject, sid
        std::vector<std::string> replies;                      // reply subject per PUB
        while (!ec && replies.size() < 2) {
            const auto line = read_line(socket, buffer, ec);
            if (line.starts_with("SUB ")) {
                subs.push_back(parse_sub(line));
            } else if (line.starts_with("PUB ")) {
                std::istringstream in(line);
                std::string op, subject, reply;
                in >> op >> subject >> reply;
                replies.push_back(reply);
                (void)read_line(socket, buffer, ec); // payload
            }
        }
        auto send_reply = [&](const std::string& reply, const std::string& payload) {
            for (auto it = subs.rbegin(); it != subs.rend(); ++it) {
                if (reply_matches_sub(it->first, reply)) {
                    const std::string msg = "MSG " + reply + " " + it->second + " " +
                                            std::to_string(payload.size()) + "\r\n" + payload +
                                            "\r\n";
                    asio::write(socket, asio::buffer(msg), ec);
                    return;
                }
            }
        };
        if (replies.size() == 2) {
            send_reply(replies[0], "reply-for-A");
            send_reply(replies[1], "reply-for-B");
        }
        while (!client_done.load(std::memory_order_acquire))
            std::this_thread::sleep_for(std::chrono::milliseconds(10));
    });

    asio::io_context client_ioc;
    asio::steady_timer watchdog(client_ioc);
    std::string a_result;
    std::string b_result;
    auto conn = create_connection(
        client_ioc,
        [&](iconnection& connection) -> asio::awaitable<void> {
            const std::string a = "A";
            auto ra_result = co_await connection.request(
                "svc", std::span<const char>(a.data(), a.size()), std::chrono::milliseconds(100));
            auto& [ra, sa] = ra_result;
            a_result = sa.ok() ? std::string(ra.payload.begin(), ra.payload.end()) : "timeout";
            const std::string b = "B";
            auto rb_result = co_await connection.request(
                "svc", std::span<const char>(b.data(), b.size()), std::chrono::seconds(2));
            auto& [rb, sb] = rb_result;
            b_result = sb.ok() ? std::string(rb.payload.begin(), rb.payload.end()) : sb.error();
            client_done.store(true, std::memory_order_release);
            watchdog.cancel();
            connection.stop();
        },
        [](iconnection&) -> asio::awaitable<void> { co_return; },
        [](iconnection&, string_view) -> asio::awaitable<void> { co_return; }, std::nullopt);

    connect_config config;
    config.address = "127.0.0.1";
    config.port = port;
    config.inbox_pool_size = 1; // made the old inbox reuse deterministic
    conn->start(config);
    watchdog.expires_after(std::chrono::seconds(4));
    watchdog.async_wait([&](const asio::error_code& ec) {
        if (!ec) {
            client_done.store(true, std::memory_order_release);
            conn->stop();
        }
    });
    client_ioc.run();
    server.join();

    EXPECT_EQ(a_result, "timeout");
    EXPECT_EQ(b_result, "reply-for-B");
}

// A server that accepts the TCP connection but never sends INFO must not stall the client: the
// attempt times out and is retried.
TEST(connection_lifecycle, connect_attempt_times_out_without_info) {
    asio::io_context server_ioc;
    asio::ip::tcp::acceptor acceptor(server_ioc,
                                     asio::ip::tcp::endpoint(asio::ip::address_v4::loopback(), 0));
    const auto port = acceptor.local_endpoint().port();
    std::atomic<int> accepted{0};

    acceptor.non_blocking(true);
    std::thread server([&] {
        const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(4);
        asio::ip::tcp::socket silent(server_ioc);
        for (int attempt = 0; attempt < 2; ++attempt) {
            asio::error_code ec;
            asio::ip::tcp::socket socket(server_ioc);
            do {
                acceptor.accept(socket, ec);
                if (ec == asio::error::would_block)
                    std::this_thread::sleep_for(std::chrono::milliseconds(5));
            } while (ec == asio::error::would_block && std::chrono::steady_clock::now() < deadline);
            if (ec)
                return;
            socket.non_blocking(false);
            accepted.fetch_add(1, std::memory_order_acq_rel);
            if (attempt == 0) {
                silent = std::move(socket); // keep it open, say nothing
                continue;
            }
            send_info(socket, ec);
            asio::streambuf buffer;
            (void)read_connect(socket, buffer, ec);
            (void)read_line(socket, buffer, ec); // until the client closes
        }
    });

    asio::io_context client_ioc;
    asio::steady_timer watchdog(client_ioc);
    std::atomic<bool> connected{false};
    auto conn = create_connection(
        client_ioc,
        [&](iconnection& connection) -> asio::awaitable<void> {
            connected.store(true, std::memory_order_release);
            watchdog.cancel();
            connection.stop();
            co_return;
        },
        [](iconnection&) -> asio::awaitable<void> { co_return; },
        [](iconnection&, string_view) -> asio::awaitable<void> { co_return; }, std::nullopt);

    connect_config config;
    config.address = "127.0.0.1";
    config.port = port;
    config.connect_timeout_ms = 200;
    config.retry_initial_delay_ms = 1;
    config.retry_max_delay_ms = 1;
    config.retry_jitter_factor = 0;
    conn->start(config);
    watchdog.expires_after(std::chrono::seconds(3));
    watchdog.async_wait([&](const asio::error_code& ec) {
        if (!ec)
            conn->stop();
    });
    client_ioc.run();
    server.join();

    EXPECT_EQ(accepted.load(std::memory_order_acquire), 2);
    EXPECT_TRUE(connected.load(std::memory_order_acquire));
}

// NATS carries status only on the header block's first line ("NATS/1.0 404 No Messages"); the
// parsers used to skip that line, so every Status check in the library was dead code.
TEST(header_parsing, status_line_becomes_status_and_description_headers) {
    const std::string with_status = "NATS/1.0 404 No Messages\r\nNats-Pending: 0\r\n\r\n";
    auto h = parse_headers(with_status);
    ASSERT_EQ(h.size(), 3u);
    EXPECT_EQ(h[0], (std::pair<std::string, std::string>{"Status", "404"}));
    EXPECT_EQ(h[1], (std::pair<std::string, std::string>{"Description", "No Messages"}));
    EXPECT_EQ(h[2], (std::pair<std::string, std::string>{"Nats-Pending", "0"}));
    EXPECT_EQ(status_code_of(h), 404);

    auto v = parse_headers_view_impl(with_status);
    ASSERT_EQ(v.size(), 3u);
    EXPECT_EQ(v[0].first, "Status");
    EXPECT_EQ(v[0].second, "404");
    EXPECT_EQ(v[1].second, "No Messages");
    EXPECT_EQ(status_code_of(v), 404);

    const std::string code_only = "NATS/1.0 503\r\n\r\n";
    auto c = parse_headers(code_only);
    ASSERT_EQ(c.size(), 1u);
    EXPECT_EQ(status_code_of(c), 503);

    const std::string plain = "NATS/1.0\r\nX-Test: yes\r\n\r\n";
    auto p = parse_headers(plain);
    ASSERT_EQ(p.size(), 1u);
    EXPECT_EQ(p[0].first, "X-Test");
    EXPECT_EQ(status_code_of(p), 0);
}

// Losing the connection under publish load makes in-flight writes fail, and each failure counts
// towards the circuit breaker - so a dropped connection could open it. Nothing reset it when the
// connection came back, so for circuit_breaker_timeout_ms (30 s) after a successful reconnect
// every publish, request and KV call was rejected with "circuit breaker is open". The fake server
// resets (RST) the first connection while 64 coroutines publish; with a threshold of 1 the write
// in flight at that moment is enough to open the breaker. The first publish on the second
// connection must go through.
//
// This also covers two bugs in the write queue that the same scenario hit: publishers still
// queued at stop() were never woken (stale queue entries swallowed the hand-off, so the
// io_context never finished), and writes queued on the dead connection went out on the new one.
TEST(connection_lifecycle, circuit_breaker_does_not_outlive_a_reconnect) {
    asio::io_context server_ioc;
    asio::ip::tcp::acceptor acceptor(server_ioc,
                                     asio::ip::tcp::endpoint(asio::ip::address_v4::loopback(), 0));
    const auto port = acceptor.local_endpoint().port();
    std::atomic<bool> client_done{false};

    acceptor.non_blocking(true);
    std::thread server([&] {
        const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(4);
        for (int attempt = 0; attempt < 2; ++attempt) {
            asio::error_code ec;
            asio::ip::tcp::socket socket(server_ioc);
            do {
                acceptor.accept(socket, ec);
                if (ec == asio::error::would_block)
                    std::this_thread::sleep_for(std::chrono::milliseconds(5));
            } while (ec == asio::error::would_block && std::chrono::steady_clock::now() < deadline);
            if (ec)
                return;
            socket.non_blocking(false);
            send_info(socket, ec);
            asio::streambuf buffer;
            (void)read_connect(socket, buffer, ec);
            if (attempt == 0) {
                // Let the publishers get going, then reset the connection mid-stream.
                std::size_t seen = 0;
                std::array<char, 65536> chunk;
                while (!ec && seen < 512 * 1024)
                    seen += socket.read_some(asio::buffer(chunk), ec);
                socket.set_option(asio::socket_base::linger(true, 0), ec);
                socket.close(ec);
                continue;
            }
            std::array<char, 65536> chunk;
            while (!ec && !client_done.load(std::memory_order_acquire))
                (void)socket.read_some(asio::buffer(chunk), ec);
        }
    });

    asio::io_context client_ioc;
    asio::steady_timer watchdog(client_ioc);
    std::atomic<int> connections{0};
    std::string after_reconnect = "not attempted";
    bool breaker_closed_on_reconnect = false;
    const std::string payload(1024, 'p');
    auto conn = create_connection(
        client_ioc,
        [&](iconnection& connection) -> asio::awaitable<void> {
            if (connections.fetch_add(1, std::memory_order_acq_rel) == 0) {
                for (int i = 0; i < 64; ++i) {
                    asio::co_spawn(
                        client_ioc,
                        [&]() -> asio::awaitable<void> {
                            for (;;) {
                                auto st = co_await connection.publish(
                                    "load", std::span<const char>(payload.data(), payload.size()),
                                    std::nullopt);
                                if (st.failed())
                                    co_return;
                            }
                        },
                        asio::detached);
                }
                co_return;
            }
            breaker_closed_on_reconnect =
                connection.circuit_breaker().state.load() == circuit_state::closed;
            auto st = co_await connection.publish(
                "after", std::span<const char>(payload.data(), payload.size()), std::nullopt);
            after_reconnect = st.ok() ? "ok" : st.error();
            client_done.store(true, std::memory_order_release);
            watchdog.cancel();
            connection.stop();
        },
        [](iconnection&) -> asio::awaitable<void> { co_return; },
        [](iconnection&, string_view) -> asio::awaitable<void> { co_return; }, std::nullopt);

    connect_config config;
    config.address = "127.0.0.1";
    config.port = port;
    config.retry_initial_delay_ms = 1;
    config.retry_max_delay_ms = 1;
    config.retry_jitter_factor = 0;
    config.circuit_breaker_threshold = 1;
    conn->start(config);
    watchdog.expires_after(std::chrono::seconds(3));
    watchdog.async_wait([&](const asio::error_code& ec) {
        if (!ec) {
            client_done.store(true, std::memory_order_release);
            conn->stop();
        }
    });
    // Bounded, so a publisher left suspended forever fails the test instead of hanging it.
    client_ioc.run_for(std::chrono::seconds(5));
    const bool io_finished = client_ioc.stopped();
    client_done.store(true, std::memory_order_release);
    client_ioc.stop();
    server.join();

    EXPECT_EQ(connections.load(), 2);
    EXPECT_TRUE(breaker_closed_on_reconnect);
    EXPECT_EQ(after_reconnect, "ok");
    EXPECT_TRUE(io_finished) << "operations still pending after stop() - a suspended publisher?";
}

// Failed connection attempts used to be retried silently - nothing reached the error callback,
// so an application had no way to tell why it never connected. Connects to a port nobody
// listens on and expects the failure to be reported with the address.
TEST(connection_lifecycle, failed_connect_attempts_are_reported) {
    uint16_t port = 0;
    {
        asio::io_context tmp;
        asio::ip::tcp::acceptor probe(tmp,
                                      asio::ip::tcp::endpoint(asio::ip::address_v4::loopback(), 0));
        port = probe.local_endpoint().port();
    } // closed again: connecting to it is refused

    asio::io_context client_ioc;
    std::vector<std::string> errors;
    std::shared_ptr<iconnection> conn;
    conn = create_connection(
        client_ioc, [](iconnection&) -> asio::awaitable<void> { co_return; },
        [](iconnection&) -> asio::awaitable<void> { co_return; },
        [&](iconnection& c, string_view err) -> asio::awaitable<void> {
            errors.emplace_back(err);
            if (errors.size() == 2)
                c.stop();
            co_return;
        },
        std::nullopt);

    connect_config config;
    config.address = "127.0.0.1";
    config.port = port;
    config.retry_initial_delay_ms = 1;
    config.retry_max_delay_ms = 1;
    config.retry_jitter_factor = 0;
    conn->start(config);
    client_ioc.run_for(std::chrono::seconds(3));
    conn->stop();

    ASSERT_EQ(errors.size(), 2u);
    const std::string expected = "connecting to 127.0.0.1:" + std::to_string(port) + " failed";
    EXPECT_NE(errors[0].find(expected), std::string::npos) << errors[0];
}

// The reason a live connection dropped used to be swallowed (the disconnected callback carries
// none); it now reaches the error callback.
TEST(connection_lifecycle, lost_connection_reason_is_reported) {
    asio::io_context server_ioc;
    asio::ip::tcp::acceptor acceptor(server_ioc,
                                     asio::ip::tcp::endpoint(asio::ip::address_v4::loopback(), 0));
    const auto port = acceptor.local_endpoint().port();
    std::thread server([&] {
        asio::error_code ec;
        asio::ip::tcp::socket socket(server_ioc);
        acceptor.accept(socket, ec);
        if (ec)
            return;
        send_info(socket, ec);
        asio::streambuf buffer;
        (void)read_connect(socket, buffer, ec);
        socket.close(ec);                    // drop it
    });

    asio::io_context client_ioc;
    std::vector<std::string> errors;
    auto conn = create_connection(
        client_ioc, [](iconnection&) -> asio::awaitable<void> { co_return; },
        [](iconnection&) -> asio::awaitable<void> { co_return; },
        [&](iconnection& c, string_view err) -> asio::awaitable<void> {
            errors.emplace_back(err);
            c.stop();
            co_return;
        },
        std::nullopt);

    connect_config config;
    config.address = "127.0.0.1";
    config.port = port;
    conn->start(config);
    client_ioc.run_for(std::chrono::seconds(3));
    conn->stop();
    server.join();

    ASSERT_FALSE(errors.empty());
    EXPECT_EQ(errors[0], "connection lost: closed by the server");
}

TEST(server_pool, parses_server_addresses) {
    auto check = [](std::string_view in, std::string host, uint16_t port) {
        auto a = parse_server_address(in);
        ASSERT_TRUE(a.has_value()) << in;
        EXPECT_EQ(a->host, host) << in;
        EXPECT_EQ(a->port, port) << in;
    };
    check("nats1", "nats1", 4222);
    check("nats1:4333", "nats1", 4333);
    check("nats://nats1:4333", "nats1", 4333);
    check("tls://user:pass@nats1:4443/", "nats1", 4443);
    check(" 10.0.0.5:4222 ", "10.0.0.5", 4222);
    check("[::1]:4999", "::1", 4999);
    check("[fe80::1]", "fe80::1", 4222);
    check("::1", "::1", 4222);
    EXPECT_FALSE(parse_server_address("").has_value());
    EXPECT_FALSE(parse_server_address("nats://").has_value());
    EXPECT_FALSE(parse_server_address("host:notaport").has_value());
    EXPECT_FALSE(parse_server_address("host:70000").has_value());
    EXPECT_FALSE(parse_server_address("[::1").has_value());
    EXPECT_EQ((server_address{"::1", 4222}).to_string(), "[::1]:4222");
}

namespace {

// A fake server on its own acceptor: serves up to `connections` clients one after another
// (INFO with optional extra fields, read CONNECT, then hold the connection until `release` is
// set or close it straight away when `close_after_connect`). Accept is polled with a deadline.
// `handshake_reply`, when set, is sent after CONNECT and PING instead of the PONG; one starting
// with -ERR rejects the client (the connection is closed and not counted as served).
struct fake_cluster_node {
    asio::io_context ioc;
    asio::ip::tcp::acceptor acceptor{ioc, asio::ip::tcp::endpoint(asio::ip::address_v4::loopback(), 0)};
    std::atomic<int> served{0};
    std::atomic<bool> release{false};
    std::string handshake_reply;
    std::thread thread;

    void run(int connections, std::string info_extra, bool close_after_connect) {
        acceptor.non_blocking(true);
        thread = std::thread([this, connections, info_extra, close_after_connect] {
            const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(4);
            for (int i = 0; i < connections; ++i) {
                asio::error_code ec;
                asio::ip::tcp::socket socket(ioc);
                do {
                    acceptor.accept(socket, ec);
                    if (ec == asio::error::would_block)
                        std::this_thread::sleep_for(std::chrono::milliseconds(2));
                } while (ec == asio::error::would_block &&
                         std::chrono::steady_clock::now() < deadline && !release.load());
                if (ec)
                    return;
                socket.non_blocking(false);
                const std::string info =
                    "INFO {\"max_payload\":1048576,\"headers\":true" + info_extra + "}\r\n";
                asio::write(socket, asio::buffer(info), ec);
                asio::streambuf buffer;
                if (handshake_reply.empty()) {
                    (void)read_connect(socket, buffer, ec);
                } else {
                    (void)read_line(socket, buffer, ec); // CONNECT
                    (void)read_line(socket, buffer, ec); // PING
                    asio::write(socket, asio::buffer(handshake_reply), ec);
                    if (handshake_reply.starts_with("-ERR")) {
                        socket.close(ec);
                        continue;
                    }
                }
                if (ec)
                    return;
                served.fetch_add(1);
                if (!close_after_connect) {
                    while (!release.load())
                        std::this_thread::sleep_for(std::chrono::milliseconds(5));
                }
                socket.close(ec);
            }
        });
    }
    uint16_t port() const { return acceptor.local_endpoint().port(); }
    std::string address() const { return "127.0.0.1:" + std::to_string(port()); }
    ~fake_cluster_node() {
        release.store(true);
        if (thread.joinable())
            thread.join();
    }
};

// Runs a client with `config` until it has connected `want` times (or `max_time` passes);
// returns the server it was connected to each time. Error callback messages go to `errors`.
std::vector<std::string> run_pool_client(connect_config config, int want,
                                         std::chrono::milliseconds max_time,
                                         std::vector<std::string>* errors = nullptr) {
    asio::io_context ioc;
    std::vector<std::string> connected_to;
    auto conn = create_connection(
        ioc,
        [&](iconnection& c) -> asio::awaitable<void> {
            connected_to.push_back(c.connected_server());
            if (static_cast<int>(connected_to.size()) >= want)
                c.stop();
            co_return;
        },
        [](iconnection&) -> asio::awaitable<void> { co_return; },
        [errors](iconnection&, string_view error) -> asio::awaitable<void> {
            if (errors) errors->emplace_back(error);
            co_return;
        },
        std::nullopt);
    config.retry_jitter_factor = 0;
    conn->start(config);
    ioc.run_for(max_time);
    conn->stop();
    ioc.run_for(std::chrono::milliseconds(100));
    return connected_to;
}

uint16_t closed_port() {
    asio::io_context tmp;
    asio::ip::tcp::acceptor probe(tmp, asio::ip::tcp::endpoint(asio::ip::address_v4::loopback(), 0));
    return probe.local_endpoint().port();
}

} // namespace

// The first server is down: the client must move on to the next one at once, not after the
// reconnect backoff (set to 10 s here, far beyond the test's budget).
TEST(server_pool, initial_connect_skips_a_dead_server_without_backing_off) {
    fake_cluster_node b;
    b.run(1, "", false);
    connect_config config;
    config.servers = {"127.0.0.1:" + std::to_string(closed_port()), b.address()};
    config.retry_initial_delay_ms = 10000;
    const auto start = std::chrono::steady_clock::now();
    auto connected = run_pool_client(config, 1, std::chrono::seconds(3));
    const auto elapsed = std::chrono::steady_clock::now() - start;
    ASSERT_EQ(connected.size(), 1u);
    EXPECT_EQ(connected[0], b.address());
    EXPECT_LT(elapsed, std::chrono::seconds(2));
}

// A server that rejects the client (bad credentials, ...) answers CONNECT with -ERR. That is a
// failed connection attempt, reported with the server's reason, and the client moves on to the
// next server at once. It used to count as connected the moment CONNECT was written - the
// connected callback ran, then the disconnect followed - and never got past that server.
TEST(server_pool, moves_on_from_a_server_that_rejects_the_connection) {
    fake_cluster_node a;
    a.handshake_reply = "-ERR 'Authorization Violation'\r\n";
    a.run(1, "", true);
    fake_cluster_node b;
    b.run(1, "", false);
    connect_config config;
    config.servers = {a.address(), b.address()};
    config.retry_initial_delay_ms = 10000;
    std::vector<std::string> errors;
    const auto start = std::chrono::steady_clock::now();
    auto connected = run_pool_client(config, 1, std::chrono::seconds(3), &errors);
    const auto elapsed = std::chrono::steady_clock::now() - start;
    ASSERT_EQ(connected.size(), 1u);
    EXPECT_EQ(connected[0], b.address());
    EXPECT_LT(elapsed, std::chrono::seconds(2));
    ASSERT_FALSE(errors.empty());
    EXPECT_NE(errors[0].find("server rejected the connection: 'Authorization Violation'"),
              std::string::npos)
        << errors[0];
}

// verbose: the server acknowledges CONNECT with +OK before the PONG.
TEST(connection_handshake, accepts_ok_before_the_pong) {
    fake_cluster_node a;
    a.handshake_reply = "+OK\r\nPONG\r\n";
    a.run(1, "", false);
    connect_config config;
    config.servers = {a.address()};
    config.verbose = true;
    auto connected = run_pool_client(config, 1, std::chrono::seconds(3));
    ASSERT_EQ(connected.size(), 1u);
    EXPECT_EQ(connected[0], a.address());
}

// A server that never answers the PING: the connect deadline ends the attempt.
TEST(connection_handshake, gives_up_on_a_server_that_never_answers) {
    fake_cluster_node a;
    a.handshake_reply = "+OK\r\n"; // no PONG
    a.run(1, "", false);
    connect_config config;
    config.servers = {a.address()};
    config.connect_timeout_ms = 300;
    config.retry_initial_delay_ms = 10000;
    std::vector<std::string> errors;
    auto connected = run_pool_client(config, 1, std::chrono::milliseconds(1500), &errors);
    EXPECT_TRUE(connected.empty());
    ASSERT_FALSE(errors.empty());
    EXPECT_NE(errors[0].find("connect timed out"), std::string::npos) << errors[0];
}

// The server the client is on goes away for good: it must fail over to another configured one.
TEST(server_pool, fails_over_when_the_connected_server_goes_away) {
    fake_cluster_node a;
    fake_cluster_node b;
    a.run(1, "", true); // serves once, then nothing listens there any more
    b.run(1, "", false);
    connect_config config;
    config.address = "127.0.0.1";
    config.port = a.port();
    config.servers = {b.address()};
    config.retry_initial_delay_ms = 10000;
    const auto a_address = a.address();
    auto connected = run_pool_client(config, 2, std::chrono::seconds(3));
    ASSERT_EQ(connected.size(), 2u);
    EXPECT_EQ(connected[0], a_address);
    EXPECT_EQ(connected[1], b.address());
}

// Only one cluster member is configured; the others are learnt from its INFO connect_urls.
TEST(server_pool, fails_over_to_servers_discovered_from_info) {
    fake_cluster_node b;
    b.run(1, "", false);
    fake_cluster_node a;
    a.run(1, ",\"connect_urls\":[\"" + b.address() + "\"]", true);
    connect_config config;
    config.address = "127.0.0.1";
    config.port = a.port();
    config.retry_initial_delay_ms = 10000;
    auto connected = run_pool_client(config, 2, std::chrono::seconds(3));
    ASSERT_EQ(connected.size(), 2u);
    EXPECT_EQ(connected[1], b.address());

    // ...and not when discovery is turned off.
    fake_cluster_node c;
    c.run(1, "", false);
    fake_cluster_node d;
    d.run(1, ",\"connect_urls\":[\"" + c.address() + "\"]", true);
    connect_config no_discovery;
    no_discovery.address = "127.0.0.1";
    no_discovery.port = d.port();
    no_discovery.discover_servers = false;
    no_discovery.retry_initial_delay_ms = 50;
    no_discovery.retry_max_delay_ms = 50;
    auto only_d = run_pool_client(no_discovery, 2, std::chrono::milliseconds(600));
    EXPECT_EQ(only_d.size(), 1u);
    EXPECT_EQ(c.served.load(), 0);
}

