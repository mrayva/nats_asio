// Cluster failover and TLS against real nats-server processes that the tests start, kill and
// restart themselves. The in-process fake servers in connection_regression.cpp and
// tls_regression.cpp pin down the protocol details; these check the same paths against the real
// server: INFO connect_urls discovery, route interest propagation after a resubscribe, TLS
// reconnect to a restarted server.
//
// Needs NATS_SERVER_BIN=<path to a nats-server binary>; every test skips without it (CI sets it).
#include <gtest/gtest.h>

#include <algorithm>
#include <asio.hpp>
#include <chrono>
#include <cstdlib>
#include <exception>
#include <filesystem>
#include <fstream>
#include <functional>
#include <memory>
#include <nats_asio/nats_asio.hpp>
#include <sstream>
#include <stdexcept>
#include <string>
#include <thread>
#include <vector>

#include <fcntl.h>
#include <signal.h>
#include <spawn.h>
#include <sys/wait.h>
#include <unistd.h>

#include "test_certs.hpp"

extern char** environ;

using namespace nats_asio;
using namespace std::chrono_literals;
namespace fs = std::filesystem;

namespace {

std::string server_bin() {
    const char* path = std::getenv("NATS_SERVER_BIN");
    return path ? path : "";
}

#define REQUIRE_NATS_SERVER()                                                                    \
    do {                                                                                         \
        if (server_bin().empty()) GTEST_SKIP() << "set NATS_SERVER_BIN to a nats-server binary"; \
        ASSERT_EQ(::access(server_bin().c_str(), X_OK), 0)                                       \
            << "NATS_SERVER_BIN is not executable: " << server_bin();                           \
    } while (0)

// For coroutine bodies, where ASSERT_* (which `return`s) can't be used.
#define CO_REQUIRE(cond)                                     \
    do {                                                     \
        if (!(cond)) {                                       \
            ADD_FAILURE() << "requirement failed: " #cond;   \
            co_return;                                       \
        }                                                    \
    } while (0)

// Distinct free ports on 127.0.0.1 (bound and released; nats-server binds them right after).
std::vector<uint16_t> free_ports(std::size_t count) {
    asio::io_context ioc;
    std::vector<asio::ip::tcp::acceptor> held;
    std::vector<uint16_t> ports;
    for (std::size_t i = 0; i < count; ++i) {
        held.emplace_back(ioc, asio::ip::tcp::endpoint(asio::ip::make_address("127.0.0.1"), 0));
        ports.push_back(held.back().local_endpoint().port());
    }
    return ports; // all held at once while choosing, so they are distinct
}

std::string local(uint16_t port) { return "127.0.0.1:" + std::to_string(port); }

std::string read_file(const fs::path& path) {
    std::ifstream in(path);
    std::stringstream ss;
    ss << in.rdbuf();
    return ss.str();
}

struct temp_dir {
    fs::path path;
    temp_dir() {
        std::string tmpl = (fs::temp_directory_path() / "nats_asio_topology_XXXXXX").string();
        if (!::mkdtemp(tmpl.data())) throw std::runtime_error("mkdtemp failed");
        path = tmpl;
    }
    ~temp_dir() {
        std::error_code ec;
        fs::remove_all(path, ec);
    }
    temp_dir(const temp_dir&) = delete;
    temp_dir& operator=(const temp_dir&) = delete;
};

// One nats-server process, stdout and stderr appended to `log`. Killed (SIGKILL) on destruction.
class server_process {
public:
    server_process(std::vector<std::string> args, fs::path log)
        : m_args(std::move(args)), m_log(std::move(log)) {
        std::string bin = server_bin();
        std::vector<char*> argv{bin.data()};
        for (auto& arg : m_args) argv.push_back(arg.data());
        argv.push_back(nullptr);

        posix_spawn_file_actions_t actions;
        posix_spawn_file_actions_init(&actions);
        posix_spawn_file_actions_addopen(&actions, STDOUT_FILENO, m_log.c_str(),
                                         O_WRONLY | O_CREAT | O_APPEND, 0644);
        posix_spawn_file_actions_adddup2(&actions, STDOUT_FILENO, STDERR_FILENO);
        const int rc = ::posix_spawn(&m_pid, bin.c_str(), &actions, nullptr, argv.data(), environ);
        posix_spawn_file_actions_destroy(&actions);
        if (rc != 0) {
            m_pid = 0;
            throw std::runtime_error("posix_spawn(" + bin + ") failed: " + std::to_string(rc));
        }
    }
    ~server_process() { kill(); }
    server_process(const server_process&) = delete;
    server_process& operator=(const server_process&) = delete;

    void signal(int sig) {
        if (m_pid > 0) ::kill(m_pid, sig);
    }

    void kill() {
        if (m_pid > 0) {
            ::kill(m_pid, SIGKILL);
            ::waitpid(m_pid, nullptr, 0);
            m_pid = 0;
        }
    }
    [[nodiscard]] std::string log() const { return read_file(m_log); }

private:
    std::vector<std::string> m_args;
    fs::path m_log;
    pid_t m_pid = 0;
};

bool wait_for(const std::function<bool()>& ready, std::chrono::milliseconds limit) {
    const auto deadline = std::chrono::steady_clock::now() + limit;
    while (!ready()) {
        if (std::chrono::steady_clock::now() >= deadline) return false;
        std::this_thread::sleep_for(50ms);
    }
    return true;
}

bool accepts_connections(uint16_t port) {
    asio::io_context ioc;
    asio::ip::tcp::socket socket(ioc);
    asio::error_code ec;
    socket.connect({asio::ip::make_address("127.0.0.1"), port}, ec);
    return !ec;
}

// A full-mesh cluster of `n` nodes on 127.0.0.1. The first `started` nodes start right away; the
// others when start(i) is called.
struct cluster {
    temp_dir dir;
    std::vector<uint16_t> client_ports;
    std::vector<uint16_t> route_ports;
    std::string routes;
    std::vector<std::string> extra_args; // added to every node started from now on
    std::vector<std::unique_ptr<server_process>> nodes;

    explicit cluster(int n, int started = -1) {
        auto ports = free_ports(2 * static_cast<std::size_t>(n));
        client_ports.assign(ports.begin(), ports.begin() + n);
        route_ports.assign(ports.begin() + n, ports.end());
        for (auto port : route_ports) {
            routes += (routes.empty() ? "" : ",") + std::string("nats-route://") + local(port);
        }
        nodes.resize(static_cast<std::size_t>(n));
        for (int i = 0; i < (started < 0 ? n : started); ++i) start(static_cast<std::size_t>(i));
    }

    void start(std::size_t i) {
        const std::string name = "node" + std::to_string(i + 1);
        std::vector<std::string> args{"-a", "127.0.0.1", "-p", std::to_string(client_ports[i]),
                                      "--cluster", "nats://" + local(route_ports[i]),
                                      "--cluster_name", "topology", "--routes", routes, "-n", name};
        args.insert(args.end(), extra_args.begin(), extra_args.end());
        nodes[i] = std::make_unique<server_process>(std::move(args), dir.path / (name + ".log"));
    }

    // Every node accepts clients. The routes may still be forming: a test proves the ones it
    // needs by getting a message across them (and a client learns of nodes whose routes come up
    // after it connected from the server's INFO updates).
    bool wait_ready(std::chrono::milliseconds limit) {
        return wait_for(
            [&] {
                for (auto port : client_ports) {
                    if (!accepts_connections(port)) return false;
                }
                return true;
            },
            limit);
    }

    [[nodiscard]] std::string logs() const {
        std::string out;
        for (std::size_t i = 0; i < nodes.size(); ++i) {
            if (nodes[i]) out += "--- node" + std::to_string(i + 1) + ":\n" + nodes[i]->log();
        }
        return out;
    }
};

// What a connection's callbacks saw. Shared with the callbacks (not owned by the connection's
// user), so it outlives a connection that is still winding down.
struct events {
    int connects = 0;
    int disconnects = 0;
    std::vector<std::string> errors;

    [[nodiscard]] std::string describe() const {
        std::string out = "connects=" + std::to_string(connects) +
                          " disconnects=" + std::to_string(disconnects) + " errors:";
        for (const auto& e : errors) out += "\n  " + e;
        return out;
    }
};

struct client {
    iconnection_sptr conn;
    std::shared_ptr<events> ev = std::make_shared<events>();

    client(asio::io_context& ioc, optional<ssl_config> ssl) {
        conn = create_connection(
            ioc,
            [ev = ev](iconnection&) -> asio::awaitable<void> {
                ++ev->connects;
                co_return;
            },
            [ev = ev](iconnection&) -> asio::awaitable<void> {
                ++ev->disconnects;
                co_return;
            },
            [ev = ev](iconnection&, string_view error) -> asio::awaitable<void> {
                ev->errors.emplace_back(error);
                co_return;
            },
            std::move(ssl));
    }
    ~client() { conn->stop(); }
    client(const client&) = delete;
    client& operator=(const client&) = delete;
};

connect_config fast_retry_config(uint16_t port) {
    connect_config config;
    config.address = "127.0.0.1";
    config.port = port;
    config.retry_initial_delay_ms = 100;
    config.retry_max_delay_ms = 500;
    config.retry_jitter_factor = 0;
    config.connect_timeout_ms = 2000;
    return config;
}

asio::awaitable<bool> eventually(std::function<bool()> ready, std::chrono::milliseconds limit) {
    asio::steady_timer timer(co_await asio::this_coro::executor);
    const auto deadline = std::chrono::steady_clock::now() + limit;
    while (!ready()) {
        if (std::chrono::steady_clock::now() >= deadline) co_return false;
        timer.expires_after(20ms);
        co_await timer.async_wait(asio::use_awaitable);
    }
    co_return true;
}

// Answers every request on `subject` with its own payload. Captures the connection by raw
// pointer: a shared_ptr held in the connection's own subscription would be a reference cycle.
asio::awaitable<bool> serve_echo(iconnection& conn, const std::string& subject) {
    auto sub = co_await conn.subscribe(
        subject,
        [c = &conn](string_view, optional<string_view> reply_to,
                    std::span<const char> payload) -> asio::awaitable<void> {
            if (reply_to) co_await c->publish(*reply_to, payload, std::nullopt);
        });
    co_return sub.second.ok();
}

// Retries for up to 5 s, because interest for a just-(re)made subscription reaches the other
// cluster nodes asynchronously (until it does, the server answers "no responders"); a reply path
// that is broken outright fails every attempt.
asio::awaitable<bool> echo_round_trip(iconnection& conn, const std::string& subject,
                                      const std::string& body) {
    asio::steady_timer pause(co_await asio::this_coro::executor);
    const auto deadline = std::chrono::steady_clock::now() + 5s;
    std::string last_error;
    while (std::chrono::steady_clock::now() < deadline) {
        auto reply = co_await conn.request(subject, std::span<const char>(body.data(), body.size()),
                                           std::chrono::seconds(1));
        if (reply.second.ok() &&
            std::string(reply.first.payload.begin(), reply.first.payload.end()) == body) {
            co_return true;
        }
        last_error = reply.second.ok() ? "wrong payload" : reply.second.error();
        pause.expires_after(100ms);
        co_await pause.async_wait(asio::use_awaitable);
    }
    ADD_FAILURE() << "request on " << subject << " never answered: " << last_error;
    co_return false;
}

// Until a message published through `to` reaches a subscriber on `from`: the route between their
// nodes is up (and with it the INFO update that tells `from`'s clients about `to`'s node).
asio::awaitable<bool> route_is_up(asio::io_context& ioc, iconnection& from, iconnection& to) {
    auto received = std::make_shared<int>(0);
    auto sub = co_await from.subscribe(
        "topology.route_probe",
        [received](string_view, optional<string_view>, std::span<const char>)
            -> asio::awaitable<void> {
            ++*received;
            co_return;
        });
    if (sub.second.failed()) co_return false;
    static const std::string body = "probe";
    co_return co_await eventually(
        [&] {
            if (*received > 0) return true;
            asio::co_spawn(ioc,
                           to.publish("topology.route_probe",
                                      std::span<const char>(body.data(), body.size()),
                                      std::nullopt),
                           asio::detached);
            return false;
        },
        10s);
}

// Runs `body` on its own io_context and fails the test if it hasn't finished within `limit`.
void run_on_io(const std::function<asio::awaitable<void>(asio::io_context&)>& body,
               std::chrono::seconds limit = 60s) {
    asio::io_context ioc;
    bool finished = false;
    asio::co_spawn(ioc, body(ioc), [&](std::exception_ptr error) {
        finished = true;
        if (error) {
            try {
                std::rethrow_exception(error);
            } catch (const std::exception& e) {
                ADD_FAILURE() << "exception: " << e.what();
            } catch (...) {
                ADD_FAILURE() << "unknown exception";
            }
        }
        ioc.stop();
    });
    ioc.run_for(limit);
    if (!finished) ADD_FAILURE() << "test body did not finish within " << limit.count() << " s";
}

} // namespace

// The client is given node 1 only. Once node 1 dies it has to reconnect to a node it learned
// from INFO's connect_urls, and take its subscriptions - including the request router's inbox
// subscription, made before the failover - with it, so that messages and replies published on
// another node reach it again over the routes.
TEST(server_topology, fails_over_to_a_discovered_cluster_node_with_its_subscriptions) {
    REQUIRE_NATS_SERVER();
    cluster nodes(3);
    ASSERT_TRUE(nodes.wait_ready(15s)) << nodes.logs();

    run_on_io([&](asio::io_context& ioc) -> asio::awaitable<void> {
        client a(ioc, std::nullopt);
        a.conn->start(fast_retry_config(nodes.client_ports[0]));
        CO_REQUIRE(co_await eventually([&] { return a.ev->connects == 1; }, 5s));
        EXPECT_EQ(a.conn->connected_server(), local(nodes.client_ports[0]));

        int received = 0;
        auto sub = co_await a.conn->subscribe(
            "topology.events",
            [&received](string_view, optional<string_view>, std::span<const char>)
                -> asio::awaitable<void> {
                ++received;
                co_return;
            });
        CO_REQUIRE(sub.second.ok());

        // The echo responder lives on node 3 and never moves.
        client b(ioc, std::nullopt);
        auto b_config = fast_retry_config(nodes.client_ports[2]);
        b_config.discover_servers = false;
        b.conn->start(b_config);
        CO_REQUIRE(co_await eventually([&] { return b.ev->connects == 1; }, 5s));
        CO_REQUIRE(co_await serve_echo(*b.conn, "topology.echo"));
        CO_REQUIRE(co_await echo_round_trip(*a.conn, "topology.echo", "before"));

        nodes.nodes[0]->kill();

        const bool reconnected = co_await eventually([&] { return a.ev->connects == 2; }, 10s);
        if (!reconnected) {
            ADD_FAILURE() << "no failover: " << a.ev->describe() << "\n" << nodes.logs();
            co_return;
        }
        const auto now_on = a.conn->connected_server();
        EXPECT_TRUE(now_on == local(nodes.client_ports[1]) ||
                    now_on == local(nodes.client_ports[2]))
            << "reconnected to " << now_on;

        // The subscription made on node 1 must now deliver messages published on node 3.
        const std::string body = "event";
        const bool delivered = co_await eventually(
            [&] {
                if (received > 0) return true;
                asio::co_spawn(ioc,
                               b.conn->publish("topology.events",
                                               std::span<const char>(body.data(), body.size()),
                                               std::nullopt),
                               asio::detached);
                return false;
            },
            5s);
        EXPECT_TRUE(delivered) << "subscription did not survive the failover";

        EXPECT_TRUE(co_await echo_round_trip(*a.conn, "topology.echo", "after"))
            << "request() broke after the failover: " << a.ev->describe();
    });
}

// Node 2 joins the cluster after the client connected to node 1, so the INFO the client got on
// connecting did not list it. The server announces it with an INFO update; the client has to
// pick that up, or it has nowhere to go when node 1 dies (a rolling restart, a scale-up).
TEST(server_topology, learns_about_a_node_that_joins_after_it_connected) {
    REQUIRE_NATS_SERVER();
    cluster nodes(2, /*started=*/1);
    ASSERT_TRUE(wait_for([&] { return accepts_connections(nodes.client_ports[0]); }, 10s))
        << nodes.logs();

    run_on_io([&](asio::io_context& ioc) -> asio::awaitable<void> {
        client a(ioc, std::nullopt);
        a.conn->start(fast_retry_config(nodes.client_ports[0]));
        CO_REQUIRE(co_await eventually([&] { return a.ev->connects == 1; }, 5s));
        int received = 0;
        auto sub = co_await a.conn->subscribe(
            "topology.events",
            [&received](string_view, optional<string_view>, std::span<const char>)
                -> asio::awaitable<void> {
                ++received;
                co_return;
            });
        CO_REQUIRE(sub.second.ok());

        nodes.start(1);
        client b(ioc, std::nullopt);
        auto b_config = fast_retry_config(nodes.client_ports[1]);
        b_config.discover_servers = false;
        b.conn->start(b_config);
        CO_REQUIRE(co_await eventually([&] { return b.ev->connects == 1; }, 10s));

        // A message from node 2 reaching the subscriber on node 1 means the route is up, and the
        // server sends its INFO update when the route comes up.
        const std::string body = "event";
        const bool routed = co_await eventually(
            [&] {
                if (received > 0) return true;
                asio::co_spawn(ioc,
                               b.conn->publish("topology.events",
                                               std::span<const char>(body.data(), body.size()),
                                               std::nullopt),
                               asio::detached);
                return false;
            },
            10s);
        if (!routed) {
            ADD_FAILURE() << "node 2 never joined the cluster\n" << nodes.logs();
            co_return;
        }

        nodes.nodes[0]->kill();

        const bool reconnected = co_await eventually([&] { return a.ev->connects == 2; }, 10s);
        if (!reconnected) {
            ADD_FAILURE() << "no failover to the node that joined later: " << a.ev->describe()
                          << "\n" << nodes.logs();
            co_return;
        }
        EXPECT_EQ(a.conn->connected_server(), local(nodes.client_ports[1]));
    });
}

// A server shutting down gracefully (lame duck mode, SIGUSR2) announces it in an INFO update,
// then closes its clients after a grace period. The client reports it through the error callback
// - once, and before the disconnect, so the application can tell why that happens - and then
// fails over to another node as usual.
TEST(server_topology, reports_lame_duck_mode_before_failing_over) {
    REQUIRE_NATS_SERVER();
    cluster nodes(2, /*started=*/0);
    const auto conf = nodes.dir.path / "lame_duck.conf";
    // Grace period 1 s instead of 10 s; the duration has a 30 s minimum but with a single client
    // only the grace period matters.
    std::ofstream(conf) << "lame_duck_grace_period: \"1s\"\nlame_duck_duration: \"30s\"\n";
    nodes.extra_args = {"-c", conf.string()};
    nodes.start(0);
    nodes.start(1);
    ASSERT_TRUE(nodes.wait_ready(15s)) << nodes.logs();

    run_on_io([&](asio::io_context& ioc) -> asio::awaitable<void> {
        client a(ioc, std::nullopt);
        a.conn->start(fast_retry_config(nodes.client_ports[0]));
        CO_REQUIRE(co_await eventually([&] { return a.ev->connects == 1; }, 5s));
        // Node 1 can only point its clients elsewhere once its route to node 2 is up.
        client b(ioc, std::nullopt);
        auto b_config = fast_retry_config(nodes.client_ports[1]);
        b_config.discover_servers = false;
        b.conn->start(b_config);
        CO_REQUIRE(co_await eventually([&] { return b.ev->connects == 1; }, 5s));
        CO_REQUIRE(co_await route_is_up(ioc, *a.conn, *b.conn));

        auto lame_duck_reports = [&] {
            return std::count_if(a.ev->errors.begin(), a.ev->errors.end(), [](const auto& e) {
                return e.find("lame duck") != std::string::npos;
            });
        };
        nodes.nodes[0]->signal(SIGUSR2);

        const bool reported = co_await eventually([&] { return lame_duck_reports() > 0; }, 5s);
        if (!reported) {
            ADD_FAILURE() << "lame duck mode not reported: " << a.ev->describe() << "\n"
                          << nodes.logs();
            co_return;
        }
        EXPECT_EQ(a.ev->disconnects, 0) << "reported only after the disconnect";
        EXPECT_NE(a.ev->errors.back().find(local(nodes.client_ports[0])), std::string::npos)
            << a.ev->errors.back();

        const bool reconnected = co_await eventually([&] { return a.ev->connects == 2; }, 10s);
        if (!reconnected) {
            ADD_FAILURE() << "no failover after lame duck mode: " << a.ev->describe();
            co_return;
        }
        EXPECT_EQ(a.conn->connected_server(), local(nodes.client_ports[1]));
        EXPECT_EQ(lame_duck_reports(), 1) << a.ev->describe();
    });
}

// The first server rejects the client's credentials. The client must not count that as a
// connection: it reports the server's reason and moves straight on to the next server (the
// reconnect backoff is set far beyond the time allowed).
TEST(server_topology, moves_on_from_a_server_that_rejects_the_credentials) {
    REQUIRE_NATS_SERVER();
    temp_dir dir;
    const auto ports = free_ports(2);
    server_process guarded({"-a", "127.0.0.1", "-p", std::to_string(ports[0]), "--user", "app",
                            "--pass", "right-password"},
                           dir.path / "guarded.log");
    server_process open({"-a", "127.0.0.1", "-p", std::to_string(ports[1])}, dir.path / "open.log");
    ASSERT_TRUE(wait_for([&] { return accepts_connections(ports[0]) && accepts_connections(ports[1]); },
                         10s));

    run_on_io([&](asio::io_context& ioc) -> asio::awaitable<void> {
        client a(ioc, std::nullopt);
        auto config = fast_retry_config(ports[0]);
        config.servers = {local(ports[0]), local(ports[1])};
        config.discover_servers = false;
        config.retry_initial_delay_ms = 30000;
        config.user = "app";
        config.password = "wrong-password";
        a.conn->start(config);

        const bool connected = co_await eventually([&] { return a.ev->connects >= 1; }, 3s);
        if (!connected) {
            ADD_FAILURE() << "never connected: " << a.ev->describe();
            co_return;
        }
        EXPECT_EQ(a.ev->connects, 1);
        EXPECT_EQ(a.conn->connected_server(), local(ports[1]));
        CO_REQUIRE(!a.ev->errors.empty());
        EXPECT_NE(a.ev->errors[0].find("Authorization Violation"), std::string::npos)
            << a.ev->errors[0];
        EXPECT_TRUE(co_await serve_echo(*a.conn, "topology.echo"));
        EXPECT_TRUE(co_await echo_round_trip(*a.conn, "topology.echo", "after"));
    });
}

// Discovery off: the client may only use the servers it was given, and has to move on to the
// next one in the list when the first goes away.
TEST(server_topology, fails_over_along_an_explicit_server_list) {
    REQUIRE_NATS_SERVER();
    temp_dir dir;
    const auto ports = free_ports(2);
    auto first = std::make_unique<server_process>(
        std::vector<std::string>{"-a", "127.0.0.1", "-p", std::to_string(ports[0])},
        dir.path / "first.log");
    server_process second({"-a", "127.0.0.1", "-p", std::to_string(ports[1])},
                          dir.path / "second.log");
    ASSERT_TRUE(wait_for([&] { return accepts_connections(ports[0]) && accepts_connections(ports[1]); },
                         10s));

    run_on_io([&](asio::io_context& ioc) -> asio::awaitable<void> {
        client a(ioc, std::nullopt);
        auto config = fast_retry_config(ports[0]);
        config.servers = {"nats://" + local(ports[0]), local(ports[1])};
        config.discover_servers = false;
        a.conn->start(config);
        CO_REQUIRE(co_await eventually([&] { return a.ev->connects == 1; }, 5s));
        EXPECT_EQ(a.conn->connected_server(), local(ports[0]));
        CO_REQUIRE(co_await serve_echo(*a.conn, "topology.echo"));

        first->kill();

        const bool reconnected = co_await eventually([&] { return a.ev->connects == 2; }, 10s);
        if (!reconnected) {
            ADD_FAILURE() << "no failover: " << a.ev->describe();
            co_return;
        }
        EXPECT_EQ(a.conn->connected_server(), local(ports[1]));
        EXPECT_TRUE(co_await echo_round_trip(*a.conn, "topology.echo", "after"));
    });
}

// The server restarts on the same port: the client has to reconnect with a fresh TLS session.
// It used to reuse the dead stream's TLS state, which the new server rejected as a handshake
// error, forever.
TEST(server_topology, tls_reconnects_after_the_server_restarts) {
    REQUIRE_NATS_SERVER();
    temp_dir dir;
    const auto cert = dir.path / "server.pem";
    const auto key = dir.path / "server.key";
    std::ofstream(cert) << nats_asio_test_certs::kGoodCert;
    std::ofstream(key) << nats_asio_test_certs::kGoodKey;
    const uint16_t port = free_ports(1)[0];
    auto server_args = [&] {
        return std::vector<std::string>{"-a", "127.0.0.1", "-p", std::to_string(port), "--tls",
                                        "--tlscert", cert.string(), "--tlskey", key.string()};
    };
    auto server = std::make_unique<server_process>(server_args(), dir.path / "first.log");
    ASSERT_TRUE(wait_for([&] { return accepts_connections(port); }, 10s)) << server->log();

    run_on_io([&](asio::io_context& ioc) -> asio::awaitable<void> {
        ssl_config tls;
        tls.ca = nats_asio_test_certs::kGoodCert;
        client a(ioc, tls);
        a.conn->start(fast_retry_config(port));
        const bool connected = co_await eventually([&] { return a.ev->connects == 1; }, 5s);
        if (!connected) {
            ADD_FAILURE() << "no TLS connection: " << a.ev->describe() << "\n" << server->log();
            co_return;
        }
        CO_REQUIRE(co_await serve_echo(*a.conn, "topology.echo"));
        CO_REQUIRE(co_await echo_round_trip(*a.conn, "topology.echo", "before"));

        server->kill();
        server = std::make_unique<server_process>(server_args(), dir.path / "second.log");

        const bool reconnected = co_await eventually([&] { return a.ev->connects == 2; }, 10s);
        if (!reconnected) {
            ADD_FAILURE() << "no TLS reconnect: " << a.ev->describe() << "\n" << server->log();
            co_return;
        }
        EXPECT_TRUE(co_await echo_round_trip(*a.conn, "topology.echo", "after"));
        EXPECT_EQ(server->log().find("TLS handshake error"), std::string::npos) << server->log();
    });
}

// The server's certificate chains to the trusted CA but names another host: refuse it, and say
// why.
TEST(server_topology, tls_refuses_a_certificate_for_another_host) {
    REQUIRE_NATS_SERVER();
    temp_dir dir;
    const auto cert = dir.path / "server.pem";
    const auto key = dir.path / "server.key";
    std::ofstream(cert) << nats_asio_test_certs::kWrongCert;
    std::ofstream(key) << nats_asio_test_certs::kWrongKey;
    const uint16_t port = free_ports(1)[0];
    server_process server({"-a", "127.0.0.1", "-p", std::to_string(port), "--tls", "--tlscert",
                           cert.string(), "--tlskey", key.string()},
                          dir.path / "server.log");
    ASSERT_TRUE(wait_for([&] { return accepts_connections(port); }, 10s)) << server.log();

    run_on_io([&](asio::io_context& ioc) -> asio::awaitable<void> {
        ssl_config tls;
        tls.ca = nats_asio_test_certs::kWrongCert;
        client a(ioc, tls);
        a.conn->start(fast_retry_config(port));
        const bool errored = co_await eventually([&] { return !a.ev->errors.empty(); }, 5s);
        EXPECT_TRUE(errored) << "no error reported";
        EXPECT_EQ(a.ev->connects, 0) << "connected to a server presenting another host's certificate";
        if (errored) {
            EXPECT_NE(a.ev->errors[0].find("certificate verify failed"), std::string::npos)
                << a.ev->errors[0];
        }
    });
}
