// TLS regression tests against an in-process TLS fake server. The certificates below are
// throwaway, self-signed test fixtures (EC P-256, valid until 2126), generated only for these
// tests - never trusted anywhere else.
#include <gtest/gtest.h>

#include <asio.hpp>
#include <asio/ssl.hpp>
#include <atomic>
#include <chrono>
#include <nats_asio/nats_asio.hpp>
#include <string>
#include <thread>
#include <vector>

using namespace nats_asio;

namespace {

// CN=localhost, SAN DNS:localhost, IP:127.0.0.1
const char* kGoodCert = R"(-----BEGIN CERTIFICATE-----
MIIBmzCCAUGgAwIBAgIUFDg5Ww9vqjOKv3/TfFGnGMccZ24wCgYIKoZIzj0EAwIw
FDESMBAGA1UEAwwJbG9jYWxob3N0MCAXDTI2MTIxNDAwNTA1NVoYDzIxMjYxMTIw
MDA1MDU1WjAUMRIwEAYDVQQDDAlsb2NhbGhvc3QwWTATBgcqhkjOPQIBBggqhkjO
PQMBBwNCAARcRHQ82Eqqvcl3uiMP6xoDUPO1swMl0HIk0sPdz4oKhYtJINaSXoI9
/vWv7s9DkW9lGLGlL2hyR5CYlDP4Wqrco28wbTAdBgNVHQ4EFgQUS3VskipiAZbU
X32aM2YE5J5mVOswHwYDVR0jBBgwFoAUS3VskipiAZbUX32aM2YE5J5mVOswDwYD
VR0TAQH/BAUwAwEB/zAaBgNVHREEEzARgglsb2NhbGhvc3SHBH8AAAEwCgYIKoZI
zj0EAwIDSAAwRQIhAIwIicTitFAEUYewCvhmVQt4kM2PKQzj99Nu7Oi05M6OAiBF
DiUN3IiqEOi8p6yOlnQTBJzDu0QMS4BvYzJJrSm7iw==
-----END CERTIFICATE-----
)";
const char* kGoodKey = R"(-----BEGIN PRIVATE KEY-----
MIGHAgEAMBMGByqGSM49AgEGCCqGSM49AwEHBG0wawIBAQQgn3aCdH8aEmSE8ATO
cRQ7P6Zop9pEvYIMUGB2o17CJL2hRANCAARcRHQ82Eqqvcl3uiMP6xoDUPO1swMl
0HIk0sPdz4oKhYtJINaSXoI9/vWv7s9DkW9lGLGlL2hyR5CYlDP4Wqrc
-----END PRIVATE KEY-----
)";
// CN=wrong.example, SAN DNS:wrong.example only
const char* kWrongCert = R"(-----BEGIN CERTIFICATE-----
MIIBoDCCAUegAwIBAgIUevCnPwzzTRZ3Cv/+Yo7UZZM3IlwwCgYIKoZIzj0EAwIw
GDEWMBQGA1UEAwwNd3JvbmcuZXhhbXBsZTAgFw0yNjEyMTQwMDUwNTVaGA8yMTI2
MTEyMDAwNTA1NVowGDEWMBQGA1UEAwwNd3JvbmcuZXhhbXBsZTBZMBMGByqGSM49
AgEGCCqGSM49AwEHA0IABJDvRCDELuT+UsCTSVrKkt7qAsh6uYIK7q/pIVgjyy5f
vn+7T1bygm+HH3DkWVf2fyifw8PqW29QHaaso9zN+n2jbTBrMB0GA1UdDgQWBBSJ
6NbD6SS0TRKyB0k4SqErCwT10TAfBgNVHSMEGDAWgBSJ6NbD6SS0TRKyB0k4SqEr
CwT10TAPBgNVHRMBAf8EBTADAQH/MBgGA1UdEQQRMA+CDXdyb25nLmV4YW1wbGUw
CgYIKoZIzj0EAwIDRwAwRAIgVj9opz10C5yTUZZj6zAc5SukrGfa7bjXUXbyApyA
jlYCICu3T2v1oTrTl8JE7s+QGAjGZoKz5pn2A+y8zaHWIubT
-----END CERTIFICATE-----
)";
const char* kWrongKey = R"(-----BEGIN PRIVATE KEY-----
MIGHAgEAMBMGByqGSM49AgEGCCqGSM49AwEHBG0wawIBAQQguJNOvWlKefE7aBma
CineSg0oh9d4iJeS+QqBJBF6AzuhRANCAASQ70QgxC7k/lLAk0laypLe6gLIermC
Cu6v6SFYI8suX75/u09W8oJvhx9w5FlX9n8on8PD6ltvUB2mrKPczfp9
-----END PRIVATE KEY-----
)";

using tcp = asio::ip::tcp;

// Accepts up to `connections` clients, one after another: sends INFO in plaintext, completes the
// server side of the TLS handshake, reads the CONNECT line through TLS, then closes. Counts the
// connections whose CONNECT arrived. The accept is polled against a deadline so a client that
// never (re)connects fails the test instead of hanging it.
struct tls_fake_server {
    asio::io_context ioc;
    tcp::acceptor acceptor{ioc, tcp::endpoint(asio::ip::address_v4::loopback(), 0)};
    asio::ssl::context ctx{asio::ssl::context::tls_server};
    std::atomic<int> handshakes{0};
    std::atomic<int> connects{0};
    std::thread thread;

    tls_fake_server(const char* cert, const char* key, int connections,
                    std::chrono::milliseconds accept_for = std::chrono::seconds(4)) {
        ctx.use_certificate_chain(asio::buffer(std::string(cert)));
        ctx.use_private_key(asio::buffer(std::string(key)), asio::ssl::context::pem);
        acceptor.non_blocking(true);
        thread = std::thread([this, connections, accept_for] {
            const auto deadline = std::chrono::steady_clock::now() + accept_for;
            for (int i = 0; i < connections; ++i) {
                asio::ssl::stream<tcp::socket> stream(ioc, ctx);
                asio::error_code ec;
                do {
                    acceptor.accept(stream.next_layer(), ec);
                    if (ec == asio::error::would_block)
                        std::this_thread::sleep_for(std::chrono::milliseconds(5));
                } while (ec == asio::error::would_block &&
                         std::chrono::steady_clock::now() < deadline);
                if (ec)
                    return;
                stream.next_layer().non_blocking(false);
                const std::string info = "INFO {\"max_payload\":1048576,\"headers\":true,"
                                         "\"tls_required\":true}\r\n";
                asio::write(stream.next_layer(), asio::buffer(info), ec);
                stream.handshake(asio::ssl::stream_base::server, ec);
                if (ec) {
                    --i; // a rejected handshake doesn't count as a served connection
                    continue;
                }
                handshakes.fetch_add(1);
                asio::streambuf buf;
                asio::read_until(stream, buf, "\r\n", ec);
                std::string line(asio::buffers_begin(buf.data()), asio::buffers_end(buf.data()));
                if (!ec && line.starts_with("CONNECT "))
                    connects.fetch_add(1);
                stream.next_layer().close(ec);
            }
        });
    }
    uint16_t port() const { return acceptor.local_endpoint().port(); }
    ~tls_fake_server() {
        if (thread.joinable())
            thread.join();
    }
};

struct client_result {
    int connected = 0;
    std::vector<std::string> errors;
};

client_result run_tls_client(uint16_t port, const char* ca, int stop_after_connects,
                             std::chrono::milliseconds max_time) {
    asio::io_context ioc;
    asio::steady_timer watchdog(ioc);
    client_result result;
    ssl_config tls;
    tls.ca = ca;
    tls.verify = true;
    std::shared_ptr<iconnection> conn;
    conn = create_connection(
        ioc,
        [&](iconnection& c) -> asio::awaitable<void> {
            if (++result.connected >= stop_after_connects) {
                watchdog.cancel();
                c.stop();
            }
            co_return;
        },
        [](iconnection&) -> asio::awaitable<void> { co_return; },
        [&](iconnection&, string_view err) -> asio::awaitable<void> {
            result.errors.emplace_back(err);
            co_return;
        },
        tls);
    connect_config config;
    config.address = "127.0.0.1";
    config.port = port;
    config.retry_initial_delay_ms = 5;
    config.retry_max_delay_ms = 5;
    config.retry_jitter_factor = 0;
    conn->start(config);
    watchdog.expires_after(max_time);
    watchdog.async_wait([&](const asio::error_code& ec) {
        if (!ec)
            conn->stop();
    });
    ioc.run();
    return result;
}

} // namespace

// TLS never worked at all (the plaintext INFO was read through the TLS stream), and a reconnect
// reused the dead TLS stream. The fake server closes each connection after its CONNECT, so the
// client has to connect over TLS, lose the connection, and reconnect over TLS again.
TEST(connection_tls, connects_and_reconnects) {
    tls_fake_server server(kGoodCert, kGoodKey, 2);
    auto result = run_tls_client(server.port(), kGoodCert, 2, std::chrono::seconds(3));
    server.acceptor.close();
    EXPECT_EQ(result.connected, 2);
    EXPECT_EQ(server.connects.load(), 2);
}

// The certificate chains to the trusted CA but was issued for another host: the client must
// refuse it. It used to accept any certificate the CA had signed.
TEST(connection_tls, rejects_certificate_for_another_host) {
    tls_fake_server server(kWrongCert, kWrongKey, 1, std::chrono::milliseconds(600));
    auto result = run_tls_client(server.port(), kWrongCert, 1, std::chrono::milliseconds(500));
    EXPECT_EQ(result.connected, 0);
    EXPECT_EQ(server.connects.load(), 0);
    // ...and say why, rather than retrying silently.
    ASSERT_FALSE(result.errors.empty());
    EXPECT_NE(result.errors[0].find("certificate verify failed"), std::string::npos)
        << result.errors[0];
}
