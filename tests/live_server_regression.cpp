// Regression tests that need a real nats-server rather than the fake
// protocol server used by connection_regression.cpp - for behavior that's
// only worth testing end-to-end against actual JetStream semantics (ack/nak
// redelivery timing, sequence numbering, etc).
//
// Skips (exit 125, recognized by CTest's SKIP_RETURN_CODE) rather than fails
// when no server is reachable on NATS_HOST:NATS_PORT (default
// 127.0.0.1:4222), so it doesn't break `ctest` for anyone without one
// running locally.
//
// nak_with_delay_survives_the_wait_for_redelivery guards against a real bug
// found in this codebase: js_subscription::send_ack() used to take its ack
// body by string_view. nak()'s delayed-NAK path built that body from a
// fmt::format() temporary, whose lifetime isn't extended through the call -
// if the underlying socket write didn't complete synchronously, the
// coroutine resumed reading already-freed memory. Fixed by taking the ack
// body by value instead, so it's owned by the coroutine frame for its full
// lifetime. This test publishes a message, NAKs it with a delay on first
// delivery (the exact path that used to dangle), and verifies it comes back
// redelivered after roughly the requested delay - which requires the NAK
// payload to have actually reached the server intact, not corrupted or
// crashed. Run under ASan in CI, which is what actually caught this bug.
//
// js_message_metadata_is_populated_from_ack_subject guards against a real
// bug: parse_js_message_metadata() only ever read Nats-* headers, but
// nats-server doesn't attach those to ordinary consumer deliveries - the
// actual, always-present carrier is the $JS.ACK reply-to subject, which the
// code never parsed. stream/consumer/stream_sequence/consumer_sequence/
// num_delivered/num_pending/timestamp were silently zero or empty on every
// JetStream message, for both push and pull consumers, until fixed. This
// test checks every one of those fields against known-correct values on a
// fresh stream's first message, then NAKs it and checks num_delivered
// increments to 2 on redelivery - not just "non-zero once" but genuinely
// tracking the server's own count, which a hardcoded or stale value
// wouldn't survive.

#include <nats_asio/nats_asio.hpp>
#include <asio/connect.hpp>
#include <asio/co_spawn.hpp>
#include <asio/detached.hpp>
#include <asio/io_context.hpp>
#include <asio/ip/tcp.hpp>
#include <asio/steady_timer.hpp>
#include <asio/use_awaitable.hpp>
#include <fmt/format.h>
#include <js_stream_utils.hpp>
#include <nlohmann/json.hpp>
#include <spdlog/sinks/stdout_color_sinks.h>
#include <spdlog/spdlog.h>

#include <algorithm>
#include <atomic>
#include <cstdlib>
#include <functional>
#include <iostream>
#include <optional>
#include <string>
#include <thread>
#include <vector>

namespace {

bool server_reachable(const std::string& host, uint16_t port) {
    asio::io_context ioc;
    asio::ip::tcp::socket socket(ioc);
    asio::error_code ec;
    asio::ip::tcp::resolver resolver(ioc);
    auto endpoints = resolver.resolve(host, std::to_string(port), ec);
    if (ec) return false;
    asio::connect(socket, endpoints, ec);
    return !ec;
}

asio::awaitable<bool> nak_with_delay_survives_the_wait_for_redelivery(
    asio::io_context& ioc, const std::string& host, uint16_t port,
    std::shared_ptr<spdlog::logger> log) {
    auto conn = nats_asio::connect(ioc, host, port);

    asio::steady_timer timer(co_await asio::this_coro::executor);
    for (int i = 0; i < 100 && !conn->is_connected(); ++i) {
        timer.expires_after(std::chrono::milliseconds(50));
        co_await timer.async_wait(asio::use_awaitable);
    }
    if (!conn->is_connected()) {
        log->error("could not connect to nats-server");
        co_return false;
    }

    const std::string stream = "REGRESSION_NAK_UAF";
    const std::string subject = "regression.nak_uaf.subj";

    // Fresh stream each run so there's never a leftover message from a
    // previous run confusing delivery-count bookkeeping.
    {
        std::string create_payload =
            "{\"name\":\"" + stream + "\",\"subjects\":[\"" + subject +
            "\"],\"retention\":\"limits\",\"storage\":\"file\",\"num_replicas\":1}";
        std::span<const char> payload(create_payload.data(), create_payload.size());
        auto resp_result = co_await conn->request("$JS.API.STREAM.CREATE." + stream, payload,
                                                std::chrono::milliseconds(5000));
        auto& [resp, s] = resp_result;
        (void)resp;
        if (s.failed()) {
            log->error("failed to create stream: {}", s.error());
            conn->stop();
            co_return false;
        }
    }

    bool ok = false;
    auto delivery_count = std::make_shared<int>(0);
    auto done = std::make_shared<bool>(false);
    auto delay_start = std::make_shared<std::chrono::steady_clock::time_point>();

    std::string payload_str = "hello-nak-regression";
    std::span<const char> payload(payload_str.data(), payload_str.size());
    auto ack_result =
        co_await conn->js_publish(subject, payload, std::chrono::milliseconds(5000), true);
    auto& [ack, pub_status] = ack_result;
    if (pub_status.failed()) {
        log->error("js_publish failed: {}", pub_status.error());
        conn->stop();
        co_return false;
    }

    nats_asio::js_consumer_config config;
    config.stream = stream;
    config.filter_subject = subject;
    config.ack = nats_asio::js_ack_policy::explicit_;
    config.max_deliver = 5;
    config.ack_wait = std::chrono::seconds(30);

    auto sub_result = co_await conn->js_subscribe(
        config,
        [&ok, done, delivery_count, delay_start, log](
            nats_asio::ijs_subscription& s,
            const nats_asio::js_message& msg) -> asio::awaitable<void> {
            ++(*delivery_count);

            if (*delivery_count == 1) {
                *delay_start = std::chrono::steady_clock::now();
                // The exact call that used to dangle: nak()'s delayed path
                // builds the ack body from a temporary internally.
                auto s2 = co_await s.nak(msg, std::chrono::milliseconds(300));
                if (s2.failed()) {
                    log->error("nak failed: {}", s2.error());
                    *done = true;
                }
            } else {
                auto elapsed = std::chrono::steady_clock::now() - *delay_start;
                auto elapsed_ms =
                    std::chrono::duration_cast<std::chrono::milliseconds>(elapsed).count();
                // Redelivery should happen close to the requested 300ms, not
                // near-instantly (which would mean the NAK payload never
                // reached the server intact) and not after the 30s ack_wait
                // (which would mean the server never got a NAK at all).
                if (elapsed_ms < 100 || elapsed_ms > 10000) {
                    log->error("redelivery after {}ms - expected ~300ms", elapsed_ms);
                    *done = true;
                    co_return;
                }
                auto s2 = co_await s.ack(msg);
                if (s2.failed()) {
                    log->error("ack failed: {}", s2.error());
                } else {
                    ok = true;
                }
                *done = true;
            }
            co_return;
        });
    auto& [sub, sub_status] = sub_result;

    if (sub_status.failed()) {
        log->error("js_subscribe failed: {}", sub_status.error());
        conn->stop();
        co_return false;
    }

    for (int i = 0; i < 200 && !*done; ++i) {
        timer.expires_after(std::chrono::milliseconds(50));
        co_await timer.async_wait(asio::use_awaitable);
    }
    if (!*done) {
        log->error("timed out waiting for redelivery after nak");
        ok = false;
    }

    // Best-effort cleanup; don't fail the test over it.
    {
        std::span<const char> empty;
        auto resp_result2 = co_await conn->request("$JS.API.STREAM.DELETE." + stream, empty,
                                                std::chrono::milliseconds(3000));
        auto& [resp, s] = resp_result2;
        (void)resp;
        (void)s;
    }

    conn->stop();
    co_return ok;
}

asio::awaitable<bool> js_message_metadata_is_populated_from_ack_subject(
    asio::io_context& ioc, const std::string& host, uint16_t port,
    std::shared_ptr<spdlog::logger> log) {
    auto conn = nats_asio::connect(ioc, host, port);

    asio::steady_timer timer(co_await asio::this_coro::executor);
    for (int i = 0; i < 100 && !conn->is_connected(); ++i) {
        timer.expires_after(std::chrono::milliseconds(50));
        co_await timer.async_wait(asio::use_awaitable);
    }
    if (!conn->is_connected()) {
        log->error("could not connect to nats-server");
        co_return false;
    }

    const std::string stream = "REGRESSION_JS_METADATA";
    const std::string subject = "regression.js_metadata.subj";

    // Fresh stream each run so stream_sequence/consumer_sequence == 1 on the
    // first delivery is a meaningful check, not a leftover from a prior run.
    {
        std::string create_payload =
            "{\"name\":\"" + stream + "\",\"subjects\":[\"" + subject +
            "\"],\"retention\":\"limits\",\"storage\":\"file\",\"num_replicas\":1}";
        std::span<const char> payload(create_payload.data(), create_payload.size());
        auto resp_result3 = co_await conn->request("$JS.API.STREAM.CREATE." + stream, payload,
                                                std::chrono::milliseconds(5000));
        auto& [resp, s] = resp_result3;
        (void)resp;
        if (s.failed()) {
            log->error("failed to create stream: {}", s.error());
            conn->stop();
            co_return false;
        }
    }

    std::string payload_str = "hello-metadata-regression";
    std::span<const char> payload(payload_str.data(), payload_str.size());
    auto ack_result2 =
        co_await conn->js_publish(subject, payload, std::chrono::milliseconds(5000), true);
    auto& [ack, pub_status] = ack_result2;
    if (pub_status.failed()) {
        log->error("js_publish failed: {}", pub_status.error());
        conn->stop();
        co_return false;
    }

    nats_asio::js_consumer_config config;
    config.stream = stream;
    config.filter_subject = subject;
    config.ack = nats_asio::js_ack_policy::explicit_;
    config.max_deliver = 5;
    config.ack_wait = std::chrono::seconds(30);

    auto ok = std::make_shared<bool>(false);
    auto done = std::make_shared<bool>(false);

    auto sub_result2 = co_await conn->js_subscribe(
        config,
        [ok, done, stream, log](nats_asio::ijs_subscription& s,
                                const nats_asio::js_message& msg) -> asio::awaitable<void> {
            if (msg.num_delivered <= 1) {
                // First delivery: every metadata field should reflect this
                // being the first (and so far only) message on a fresh
                // stream/consumer, parsed from the $JS.ACK reply-to subject.
                bool fields_ok = true;
                auto check = [&](bool cond, const char* what) {
                    if (!cond) {
                        log->error("metadata check failed: {}", what);
                        fields_ok = false;
                    }
                };
                check(msg.stream == stream, "stream");
                check(!msg.consumer.empty(), "consumer (server-assigned name)");
                check(msg.stream_sequence == 1, "stream_sequence == 1");
                check(msg.consumer_sequence == 1, "consumer_sequence == 1");
                check(msg.num_delivered == 1, "num_delivered == 1");
                check(msg.num_pending == 0, "num_pending == 0");

                auto now = std::chrono::system_clock::now();
                auto age = std::chrono::duration_cast<std::chrono::seconds>(now - msg.timestamp).count();
                check(age >= -5 && age <= 60, "timestamp is recent (not zero/epoch)");

                if (!fields_ok) {
                    *done = true;
                    co_return;
                }

                // NAK to trigger redelivery, so we can also confirm
                // num_delivered genuinely increments rather than being
                // hardcoded/stale.
                auto s2 = co_await s.nak(msg, std::chrono::milliseconds(200));
                if (s2.failed()) {
                    log->error("nak failed: {}", s2.error());
                    *done = true;
                }
            } else {
                if (msg.num_delivered != 2) {
                    log->error("expected num_delivered == 2 on redelivery, got {}", msg.num_delivered);
                    *done = true;
                    co_return;
                }
                auto s2 = co_await s.ack(msg);
                if (s2.failed()) {
                    log->error("ack failed: {}", s2.error());
                } else {
                    *ok = true;
                }
                *done = true;
            }
            co_return;
        });
    auto& [sub, sub_status] = sub_result2;

    if (sub_status.failed()) {
        log->error("js_subscribe failed: {}", sub_status.error());
        conn->stop();
        co_return false;
    }

    for (int i = 0; i < 200 && !*done; ++i) {
        timer.expires_after(std::chrono::milliseconds(50));
        co_await timer.async_wait(asio::use_awaitable);
    }
    if (!*done) {
        log->error("timed out waiting for redelivery");
        *ok = false;
    }

    // Best-effort cleanup; don't fail the test over it.
    {
        std::span<const char> empty;
        auto resp_result4 = co_await conn->request("$JS.API.STREAM.DELETE." + stream, empty,
                                                std::chrono::milliseconds(3000));
        auto& [resp, s] = resp_result4;
        (void)resp;
        (void)s;
    }

    conn->stop();
    co_return *ok;
}

// Zero-copy counterpart of js_message_metadata_is_populated_from_ack_subject:
// same scenario (fresh stream, first delivery, NAK then redelivery/ack), but
// through js_subscribe's on_js_message_zero_copy_cb overload instead of the
// owning one. Both the plain message_view zero-copy path this builds on
// (on_message_zero_copy_cb) and this JetStream-specific layer on top of it
// had no test coverage before this - this closes both at once, since the JS
// path can't be exercised without going through the plain one first.
// Checks the same metadata fields as the owning-path test (proving
// parse_js_message_metadata_view's token-parsing matches the owning
// version's), plus the payload itself, which is now a std::span into the
// connection's read buffer rather than an owned copy - if the zero-copy
// dispatch ever consumed the buffer before or during the callback instead
// of only after it returns, this would read garbage or truncated data
// rather than "hello-metadata-regression-zero-copy".
asio::awaitable<bool> js_zero_copy_subscribe_delivers_correct_payload_and_metadata(
    asio::io_context& ioc, const std::string& host, uint16_t port,
    std::shared_ptr<spdlog::logger> log) {
    auto conn = nats_asio::connect(ioc, host, port);

    asio::steady_timer timer(co_await asio::this_coro::executor);
    for (int i = 0; i < 100 && !conn->is_connected(); ++i) {
        timer.expires_after(std::chrono::milliseconds(50));
        co_await timer.async_wait(asio::use_awaitable);
    }
    if (!conn->is_connected()) {
        log->error("could not connect to nats-server");
        co_return false;
    }

    const std::string stream = "REGRESSION_JS_METADATA_ZERO_COPY";
    const std::string subject = "regression.js_metadata_zero_copy.subj";
    const std::string payload_str = "hello-metadata-regression-zero-copy";

    {
        std::string create_payload =
            "{\"name\":\"" + stream + "\",\"subjects\":[\"" + subject +
            "\"],\"retention\":\"limits\",\"storage\":\"file\",\"num_replicas\":1}";
        std::span<const char> create_span(create_payload.data(), create_payload.size());
        auto resp_result5 = co_await conn->request("$JS.API.STREAM.CREATE." + stream, create_span,
                                                std::chrono::milliseconds(5000));
        auto& [resp, s] = resp_result5;
        (void)resp;
        if (s.failed()) {
            log->error("failed to create stream: {}", s.error());
            conn->stop();
            co_return false;
        }
    }

    std::span<const char> payload(payload_str.data(), payload_str.size());
    auto ack_result3 =
        co_await conn->js_publish(subject, payload, std::chrono::milliseconds(5000), true);
    auto& [ack, pub_status] = ack_result3;
    if (pub_status.failed()) {
        log->error("js_publish failed: {}", pub_status.error());
        conn->stop();
        co_return false;
    }

    nats_asio::js_consumer_config config;
    config.stream = stream;
    config.filter_subject = subject;
    config.ack = nats_asio::js_ack_policy::explicit_;
    config.max_deliver = 5;
    config.ack_wait = std::chrono::seconds(30);

    auto ok = std::make_shared<bool>(false);
    auto done = std::make_shared<bool>(false);

    auto sub_result3 = co_await conn->js_subscribe(
        config,
        [ok, done, stream, subject, payload_str, log](
            nats_asio::ijs_subscription& s,
            const nats_asio::js_message_view& msg) -> asio::awaitable<void> {
            if (msg.num_delivered <= 1) {
                bool fields_ok = true;
                auto check = [&](bool cond, const char* what) {
                    if (!cond) {
                        log->error("metadata check failed: {}", what);
                        fields_ok = false;
                    }
                };
                check(msg.msg.subject == subject, "subject");
                check(std::string(msg.msg.payload.begin(), msg.msg.payload.end()) == payload_str,
                     "payload");
                check(msg.stream == stream, "stream");
                check(!msg.consumer.empty(), "consumer (server-assigned name)");
                check(msg.stream_sequence == 1, "stream_sequence == 1");
                check(msg.consumer_sequence == 1, "consumer_sequence == 1");
                check(msg.num_delivered == 1, "num_delivered == 1");
                check(msg.num_pending == 0, "num_pending == 0");

                auto now = std::chrono::system_clock::now();
                auto age = std::chrono::duration_cast<std::chrono::seconds>(now - msg.timestamp).count();
                check(age >= -5 && age <= 60, "timestamp is recent (not zero/epoch)");

                if (!fields_ok) {
                    *done = true;
                    co_return;
                }

                auto s2 = co_await s.nak(msg, std::chrono::milliseconds(200));
                if (s2.failed()) {
                    log->error("nak failed: {}", s2.error());
                    *done = true;
                }
            } else {
                if (msg.num_delivered != 2) {
                    log->error("expected num_delivered == 2 on redelivery, got {}", msg.num_delivered);
                    *done = true;
                    co_return;
                }
                auto s2 = co_await s.ack(msg);
                if (s2.failed()) {
                    log->error("ack failed: {}", s2.error());
                } else {
                    *ok = true;
                }
                *done = true;
            }
            co_return;
        });
    auto& [sub, sub_status] = sub_result3;

    if (sub_status.failed()) {
        log->error("js_subscribe failed: {}", sub_status.error());
        conn->stop();
        co_return false;
    }

    for (int i = 0; i < 200 && !*done; ++i) {
        timer.expires_after(std::chrono::milliseconds(50));
        co_await timer.async_wait(asio::use_awaitable);
    }
    if (!*done) {
        log->error("timed out waiting for redelivery");
        *ok = false;
    }

    {
        std::span<const char> empty;
        auto resp_result6 = co_await conn->request("$JS.API.STREAM.DELETE." + stream, empty,
                                                std::chrono::milliseconds(3000));
        auto& [resp, s] = resp_result6;
        (void)resp;
        (void)s;
    }

    conn->stop();
    co_return *ok;
}

// kv_get_impl has no CLI mode exposing it (nats_tool has kvcreate/kvupdate/
// kvkeys/kvhistory/kvpurge/kvrevert but no kvget), so unlike every other KV
// operation it had zero exercising test anywhere before this - only ever
// verified by reading the code. Checks the two things that actually matter
// for a "get": it returns the latest value after an update (not a stale
// one), and it reports a clean "not found" for a key that was never put,
// rather than some other error or a garbage entry.
asio::awaitable<bool> kv_get_returns_latest_value_and_reports_missing_keys(
    asio::io_context& ioc, const std::string& host, uint16_t port,
    std::shared_ptr<spdlog::logger> log) {
    auto conn = nats_asio::connect(ioc, host, port);

    asio::steady_timer timer(co_await asio::this_coro::executor);
    for (int i = 0; i < 100 && !conn->is_connected(); ++i) {
        timer.expires_after(std::chrono::milliseconds(50));
        co_await timer.async_wait(asio::use_awaitable);
    }
    if (!conn->is_connected()) {
        log->error("could not connect to nats-server");
        co_return false;
    }

    const std::string bucket = "regression_kv_get";
    const std::string stream = "KV_" + bucket;

    {
        std::string create_payload =
            "{\"name\":\"" + stream + "\",\"subjects\":[\"$KV." + bucket +
            ".>\"],\"retention\":\"limits\",\"max_msgs_per_subject\":10,\"discard\":\"new\","
            "\"storage\":\"file\",\"num_replicas\":1,\"allow_direct\":true,"
            "\"allow_rollup_hdrs\":true}";
        std::span<const char> payload(create_payload.data(), create_payload.size());
        auto resp_result7 = co_await conn->request("$JS.API.STREAM.CREATE." + stream, payload,
                                                std::chrono::milliseconds(5000));
        auto& [resp, s] = resp_result7;
        (void)resp;
        if (s.failed()) {
            log->error("failed to create KV bucket stream: {}", s.error());
            conn->stop();
            co_return false;
        }
    }

    bool ok = true;

    // A key that was never put should come back as not-found, not some
    // other error and not a garbage/default-constructed entry mistaken for
    // success.
    {
        auto entry_result = co_await conn->kv_get(bucket, "never_put", std::chrono::milliseconds(5000));
        auto& [entry, s] = entry_result;
        (void)entry;
        if (s.code() != nats_asio::error_code::key_not_found) {
            log->error("expected key_not_found for a never-put key, got: {}", s.error());
            ok = false;
        }
    }

    // Put twice, then get: must return the second (latest) value, not the
    // first - proving it's reading the current head of the key, not just
    // "a" revision.
    {
        std::string v1 = "first-value";
        std::span<const char> v1_span(v1.data(), v1.size());
        auto rev1_result = co_await conn->kv_put(bucket, "mykey", v1_span, std::chrono::milliseconds(5000));
        auto& [rev1, s1] = rev1_result;
        if (s1.failed()) {
            log->error("kv_put (first) failed: {}", s1.error());
            ok = false;
        }

        std::string v2 = "second-value";
        std::span<const char> v2_span(v2.data(), v2.size());
        auto rev2_result = co_await conn->kv_put(bucket, "mykey", v2_span, std::chrono::milliseconds(5000));
        auto& [rev2, s2] = rev2_result;
        if (s2.failed()) {
            log->error("kv_put (second) failed: {}", s2.error());
            ok = false;
        }

        auto entry_result2 = co_await conn->kv_get(bucket, "mykey", std::chrono::milliseconds(5000));
        auto& [entry, s3] = entry_result2;
        if (s3.failed()) {
            log->error("kv_get failed: {}", s3.error());
            ok = false;
        } else {
            std::string got(entry.value.begin(), entry.value.end());
            if (got != v2) {
                log->error("kv_get returned '{}', expected latest value '{}'", got, v2);
                ok = false;
            }
            if (entry.revision != rev2) {
                log->error("kv_get returned revision {}, expected latest revision {}", entry.revision, rev2);
                ok = false;
            }
            if (entry.op != nats_asio::kv_entry::operation::put) {
                log->error("kv_get returned unexpected op for a live key");
                ok = false;
            }
        }
    }

    // Best-effort cleanup; don't fail the test over it.
    {
        std::span<const char> empty;
        auto resp_result8 = co_await conn->request("$JS.API.STREAM.DELETE." + stream, empty,
                                                std::chrono::milliseconds(3000));
        auto& [resp, s] = resp_result8;
        (void)resp;
        (void)s;
    }

    conn->stop();
    co_return ok;
}

// Guards against a real bug: unlike publish/subscribe, request() (and
// everything built on it - create_consumer and every KV op) had no redirect
// onto m_strand when called from a thread other than the connection's own,
// so the strand-bound state it touches (state->response written from the
// strand-bound subscribe callback, read back from the calling coroutine)
// could be accessed from two different threads with no ordering between
// them. Fixed by adding the same strand redirect every other method already
// had. The concurrency stress scenarios in nats_tool_integration.sh only
// exercise publish this way - this is the equivalent for request()/KV,
// firing many concurrent operations at a single shared connection from
// several independent OS threads, none of which is the connection's own.
// Meaningful mainly under TSan (see ci.yml): a clean exit alone only proves
// nothing crashed outright, not that there was no race.
asio::awaitable<bool> concurrent_request_and_kv_ops_from_multiple_threads_are_safe(
    asio::io_context& ioc, const std::string& host, uint16_t port,
    std::shared_ptr<spdlog::logger> log) {
    auto conn = nats_asio::connect(ioc, host, port);

    asio::steady_timer timer(co_await asio::this_coro::executor);
    for (int i = 0; i < 100 && !conn->is_connected(); ++i) {
        timer.expires_after(std::chrono::milliseconds(50));
        co_await timer.async_wait(asio::use_awaitable);
    }
    if (!conn->is_connected()) {
        log->error("could not connect to nats-server");
        co_return false;
    }

    const std::string subject = "regression.concurrent_req.subj";
    const std::string bucket = "regression_concurrent_kv";
    const std::string stream = "KV_" + bucket;

    // Echo responder for the request() stress, on the same connection. Captures the connection
    // by raw pointer: a shared_ptr stored in the connection's own subscription would keep the
    // connection alive forever (a reference cycle - LeakSanitizer reports the whole connection).
    auto sub_result4 = co_await conn->subscribe(
        subject,
        [c = conn.get()](nats_asio::string_view /*s*/,
                         nats_asio::optional<nats_asio::string_view> reply_to,
                         std::span<const char> payload) -> asio::awaitable<void> {
            if (reply_to) {
                co_await c->publish(*reply_to, payload, std::nullopt);
            }
            co_return;
        });
    auto& [sub, sub_status] = sub_result4;
    if (sub_status.failed()) {
        log->error("subscribe failed: {}", sub_status.error());
        conn->stop();
        co_return false;
    }

    {
        std::string create_payload =
            "{\"name\":\"" + stream + "\",\"subjects\":[\"$KV." + bucket +
            ".>\"],\"retention\":\"limits\",\"max_msgs_per_subject\":10,\"discard\":\"new\","
            "\"storage\":\"file\",\"num_replicas\":1,\"allow_direct\":true,"
            "\"allow_rollup_hdrs\":true}";
        std::span<const char> payload(create_payload.data(), create_payload.size());
        auto resp_result9 = co_await conn->request("$JS.API.STREAM.CREATE." + stream, payload,
                                                std::chrono::milliseconds(5000));
        auto& [resp, s] = resp_result9;
        (void)resp;
        if (s.failed()) {
            log->error("failed to create KV bucket stream: {}", s.error());
            conn->stop();
            co_return false;
        }
    }

    constexpr int num_threads = 4;
    constexpr int ops_per_thread = 25;
    auto req_success = std::make_shared<std::atomic<int>>(0);
    auto req_failure = std::make_shared<std::atomic<int>>(0);
    auto kv_success = std::make_shared<std::atomic<int>>(0);
    auto kv_failure = std::make_shared<std::atomic<int>>(0);
    auto threads_done = std::make_shared<std::atomic<int>>(0);

    std::vector<std::thread> workers;
    workers.reserve(num_threads);
    for (int t = 0; t < num_threads; ++t) {
        workers.emplace_back([t, conn, subject, bucket, req_success, req_failure, kv_success,
                              kv_failure, threads_done]() {
            asio::io_context worker_ioc;
            // Bounds worker_ioc.run() regardless of outcome, so the join()
            // below is always safe to call unconditionally - a stuck
            // operation fails this test cleanly instead of risking hanging
            // the whole process past CTest's own process-level timeout.
            asio::steady_timer worker_timeout(worker_ioc);
            worker_timeout.expires_after(std::chrono::seconds(15));
            worker_timeout.async_wait([&](const asio::error_code& ec) {
                if (!ec) worker_ioc.stop();
            });

            asio::co_spawn(
                worker_ioc,
                [&]() -> asio::awaitable<void> {
                    for (int i = 0; i < ops_per_thread; ++i) {
                        std::string payload = fmt::format("t{}-i{}", t, i);
                        std::span<const char> pspan(payload.data(), payload.size());
                        auto resp_result10 = co_await conn->request(
                            subject, pspan, std::chrono::milliseconds(3000));
                        auto& [resp, s] = resp_result10;
                        if (s.ok() &&
                            std::string(resp.payload.begin(), resp.payload.end()) == payload) {
                            req_success->fetch_add(1, std::memory_order_relaxed);
                        } else {
                            req_failure->fetch_add(1, std::memory_order_relaxed);
                        }

                        std::string key = fmt::format("t{}_key{}", t, i);
                        std::string value = fmt::format("t{}-value{}", t, i);
                        std::span<const char> vspan(value.data(), value.size());
                        // 5000ms, not 3000: matches the js_publish/stream-create
                        // timeouts elsewhere in this file, giving some margin
                        // for the very first op racing the freshly-created
                        // stream and all 4 threads' startup burst.
                        auto rev_result = co_await conn->kv_put(
                            bucket, key, vspan, std::chrono::milliseconds(5000));
                        auto& [rev, put_s] = rev_result;
                        if (put_s.failed()) {
                            kv_failure->fetch_add(1, std::memory_order_relaxed);
                            continue;
                        }
                        auto entry_result3 = co_await conn->kv_get(
                            bucket, key, std::chrono::milliseconds(5000));
                        auto& [entry, get_s] = entry_result3;
                        std::string got(entry.value.begin(), entry.value.end());
                        if (get_s.ok() && got == value && entry.revision == rev) {
                            kv_success->fetch_add(1, std::memory_order_relaxed);
                        } else {
                            kv_failure->fetch_add(1, std::memory_order_relaxed);
                        }
                    }
                    threads_done->fetch_add(1, std::memory_order_relaxed);
                    worker_timeout.cancel();
                    co_return;
                },
                asio::detached);

            worker_ioc.run();
        });
    }

    // Poll rather than block: this coroutine runs on `ioc`, which is what
    // actually carries out the strand-redirected work the worker threads
    // above are waiting on, so it must keep yielding back to `ioc`'s event
    // loop between checks rather than blocking synchronously.
    for (int i = 0; i < 400 && threads_done->load(std::memory_order_relaxed) < num_threads; ++i) {
        timer.expires_after(std::chrono::milliseconds(50));
        co_await timer.async_wait(asio::use_awaitable);
    }

    // Safe unconditionally: each worker's own hard-timeout bounds its
    // io_context::run(), so this can't hang even if the poll above timed
    // out with a thread stuck mid-operation.
    for (auto& w : workers) {
        if (w.joinable()) w.join();
    }

    bool ok = threads_done->load() == num_threads && req_failure->load() == 0 &&
              req_success->load() == num_threads * ops_per_thread && kv_failure->load() == 0 &&
              kv_success->load() == num_threads * ops_per_thread;
    if (!ok) {
        log->error("threads_done={}/{} req: {} ok / {} failed, kv: {} ok / {} failed",
                  threads_done->load(), num_threads, req_success->load(), req_failure->load(),
                  kv_success->load(), kv_failure->load());
    }

    // Best-effort cleanup; don't fail the test over it.
    {
        std::span<const char> empty;
        auto resp_result11 = co_await conn->request("$JS.API.STREAM.DELETE." + stream, empty,
                                                std::chrono::milliseconds(3000));
        auto& [resp, s] = resp_result11;
        (void)resp;
        (void)s;
    }

    conn->stop();
    co_return ok;
}

// Guards against a real bug found via nats_sidecar's subscription_registry
// (a KV-backed create-or-adopt dedup registry, see that repo's own
// subscription_registry.cpp::resolve_id): at K=16000 concurrent subscribe
// requests fanned out to a 12-instance fleet (each instance its own
// connection, all racing the same shared registry KV bucket), 2 requests
// logged a "hash collision" - a losing racer's kv_get, after its kv_create
// returned already_exists, came back with a value that did NOT belong to the
// key it queried. Independently recomputing the real 64-bit FNV-1a hash of
// both the winning and losing racers' expressions confirmed this was NOT a
// genuine hash collision (astronomically unlikely at n=16000 anyway) - the
// value returned for one key's kv_get hashed to a completely different key.
// That points at cross-talk somewhere in the request/reply path, either
// client-side or server-side. A single-connection version of this test
// (64-way in-flight, one connection) did NOT reproduce it - the real
// failure's concurrency shape is multiple INDEPENDENT connections racing the
// same bucket/keys, a genuinely different (and more realistic) race than any
// one connection's own internal coroutine interleaving, so this test spreads
// racers across multiple real connections instead of funneling them through
// one, to match production.
asio::awaitable<bool> concurrent_kv_create_at_scale_never_cross_talks(
    asio::io_context& ioc, const std::string& host, uint16_t port,
    std::shared_ptr<spdlog::logger> log) {
    constexpr int num_conns = 12;
    std::vector<nats_asio::iconnection_sptr> conns;
    for (int i = 0; i < num_conns; ++i) {
        conns.push_back(nats_asio::connect(ioc, host, port));
    }

    asio::steady_timer timer(co_await asio::this_coro::executor);
    for (int i = 0; i < 100; ++i) {
        bool all_connected = std::all_of(conns.begin(), conns.end(),
                                          [](auto& c) { return c->is_connected(); });
        if (all_connected) break;
        timer.expires_after(std::chrono::milliseconds(50));
        co_await timer.async_wait(asio::use_awaitable);
    }
    if (!std::all_of(conns.begin(), conns.end(), [](auto& c) { return c->is_connected(); })) {
        log->error("could not connect all {} connections to nats-server", num_conns);
        co_return false;
    }

    const std::string bucket = "regression_kv_create_scale";
    const std::string stream = "KV_" + bucket;

    {
        std::string create_payload =
            "{\"name\":\"" + stream + "\",\"subjects\":[\"$KV." + bucket +
            ".>\"],\"retention\":\"limits\",\"max_msgs_per_subject\":10,\"discard\":\"new\","
            "\"storage\":\"file\",\"num_replicas\":1,\"allow_direct\":true,"
            "\"allow_rollup_hdrs\":true}";
        std::span<const char> payload(create_payload.data(), create_payload.size());
        auto resp_result12 = co_await conns[0]->request("$JS.API.STREAM.CREATE." + stream, payload,
                                                     std::chrono::milliseconds(5000));
        auto& [resp, s] = resp_result12;
        (void)resp;
        if (s.failed()) {
            log->error("failed to create KV bucket stream: {}", s.error());
            for (auto& c : conns) c->stop();
            co_return false;
        }
    }

    constexpr int num_keys = 4000;
    // Every one of the 12 fleet instances fans out and independently attempts
    // EVERY expression (that's what "fanout delivery" means in
    // run_cycle_setmember.sh's own comment) - so each key here is raced by
    // all 12 connections, not a subset, matching production exactly rather
    // than approximating it.
    constexpr int racers_per_key = num_conns;
    // bulk_subscribe.py's own --concurrency 64 bounds outstanding CLIENT
    // requests, but each one fans out to all 12 instances at once - so real
    // concurrent registry load is up to 64*12, not 64.
    constexpr int max_in_flight = 64 * num_conns;
    const int total_ops = num_keys * racers_per_key;
    // Generous: with up to 768 requests in flight, a reply can take seconds under
    // ThreadSanitizer on a 2-CPU runner, and this test is about replies reaching the right
    // waiter, not about latency.
    static constexpr auto op_timeout = std::chrono::milliseconds(30000);

    auto in_flight = std::make_shared<std::atomic<int>>(0);
    auto cross_talk = std::make_shared<std::atomic<int>>(0);
    // A kv_get after the lost race that failed outright (a timeout, typically, on a slow
    // sanitizer run) - not cross-talk, which is a reply carrying another key's value.
    auto failed_gets = std::make_shared<std::atomic<int>>(0);
    auto other_failures = std::make_shared<std::atomic<int>>(0);
    auto completed = std::make_shared<std::atomic<int>>(0);

    for (int k = 0; k < num_keys; ++k) {
        std::string key = fmt::format("key{}", k);
        std::string expected_value = fmt::format("value-for-key{}", k);
        for (int r = 0; r < racers_per_key; ++r) {
            while (in_flight->load(std::memory_order_relaxed) >= max_in_flight) {
                timer.expires_after(std::chrono::milliseconds(2));
                co_await timer.async_wait(asio::use_awaitable);
            }
            in_flight->fetch_add(1, std::memory_order_relaxed);
            auto conn = conns[r];
            asio::co_spawn(
                ioc,
                [conn, bucket, key, expected_value, in_flight, cross_talk, failed_gets,
                 other_failures, completed, log]() -> asio::awaitable<void> {
                    std::span<const char> vspan(expected_value.data(), expected_value.size());
                    auto rev_result2 = co_await conn->kv_create(
                        bucket, key, vspan, op_timeout);
                    auto& [rev, create_s] = rev_result2;
                    (void)rev;
                    if (create_s.failed()) {
                        if (create_s.code() != nats_asio::error_code::already_exists) {
                            other_failures->fetch_add(1, std::memory_order_relaxed);
                            in_flight->fetch_sub(1, std::memory_order_relaxed);
                            completed->fetch_add(1, std::memory_order_relaxed);
                            co_return;
                        }
                        auto entry_result4 = co_await conn->kv_get(
                            bucket, key, op_timeout);
                        auto& [entry, get_s] = entry_result4;
                        std::string got(entry.value.begin(), entry.value.end());
                        if (get_s.failed()) {
                            failed_gets->fetch_add(1, std::memory_order_relaxed);
                            log->warn("kv_get {} after losing the create race failed: {}", key,
                                      get_s.error());
                        } else if (got != expected_value) {
                            cross_talk->fetch_add(1, std::memory_order_relaxed);
                            log->error("kv_get {} returned another key's value: {}", key, got);
                        }
                    }
                    in_flight->fetch_sub(1, std::memory_order_relaxed);
                    completed->fetch_add(1, std::memory_order_relaxed);
                    co_return;
                },
                asio::detached);
        }
    }

    // Up to 200 s: the 48,000 operations take a few seconds normally but close to a minute under
    // ThreadSanitizer, more on a small CI runner. Returns as soon as they are all done.
    for (int i = 0; i < 20000 && completed->load(std::memory_order_relaxed) < total_ops; ++i) {
        timer.expires_after(std::chrono::milliseconds(10));
        co_await timer.async_wait(asio::use_awaitable);
    }

    // Final independent re-read of every key (also windowed, same
    // concurrency shape) catches storage-level corruption - a value actually
    // persisted under the wrong key - as distinct from transport-level
    // cross-talk above (a get reply misdelivered to the wrong waiter, while
    // the store itself is fine).
    auto verify_in_flight = std::make_shared<std::atomic<int>>(0);
    auto storage_mismatches = std::make_shared<std::atomic<int>>(0);
    auto verify_completed = std::make_shared<std::atomic<int>>(0);
    for (int k = 0; k < num_keys; ++k) {
        std::string key = fmt::format("key{}", k);
        std::string expected_value = fmt::format("value-for-key{}", k);
        while (verify_in_flight->load(std::memory_order_relaxed) >= max_in_flight) {
            timer.expires_after(std::chrono::milliseconds(2));
            co_await timer.async_wait(asio::use_awaitable);
        }
        verify_in_flight->fetch_add(1, std::memory_order_relaxed);
        auto conn = conns[k % num_conns];
        asio::co_spawn(
            ioc,
            [conn, bucket, key, expected_value, verify_in_flight, storage_mismatches,
             verify_completed]() -> asio::awaitable<void> {
                auto entry_result5 = co_await conn->kv_get(
                    bucket, key, op_timeout);
                auto& [entry, get_s] = entry_result5;
                std::string got(entry.value.begin(), entry.value.end());
                if (get_s.failed() || got != expected_value) {
                    storage_mismatches->fetch_add(1, std::memory_order_relaxed);
                }
                verify_in_flight->fetch_sub(1, std::memory_order_relaxed);
                verify_completed->fetch_add(1, std::memory_order_relaxed);
                co_return;
            },
            asio::detached);
    }
    for (int i = 0; i < 3000 && verify_completed->load(std::memory_order_relaxed) < num_keys; ++i) {
        timer.expires_after(std::chrono::milliseconds(10));
        co_await timer.async_wait(asio::use_awaitable);
    }

    bool ok = completed->load() == total_ops && verify_completed->load() == num_keys &&
              cross_talk->load() == 0 && failed_gets->load() == 0 &&
              other_failures->load() == 0 &&
              storage_mismatches->load() == 0;
    if (!ok) {
        log->error("completed={}/{} verify_completed={}/{} cross_talk={} failed_gets={} "
                   "other_failures={} storage_mismatches={}",
                   completed->load(), total_ops, verify_completed->load(), num_keys,
                   cross_talk->load(), failed_gets->load(), other_failures->load(),
                   storage_mismatches->load());
    }

    {
        std::span<const char> empty;
        auto resp_result13 = co_await conns[0]->request("$JS.API.STREAM.DELETE." + stream, empty,
                                                     std::chrono::milliseconds(3000));
        auto& [resp, s] = resp_result13;
        (void)resp;
        (void)s;
    }

    for (auto& c : conns) c->stop();
    co_return ok;
}

namespace {
// Returns the "subjects" list from a stream's current config, or nullopt if
// the stream doesn't exist / the request failed.
asio::awaitable<std::optional<std::vector<std::string>>> fetch_stream_subjects(
    nats_asio::iconnection_sptr conn, const std::string& stream) {
    std::span<const char> empty;
    auto resp_result14 = co_await conn->request("$JS.API.STREAM.INFO." + stream, empty,
                                            std::chrono::milliseconds(5000));
    auto& [resp, s] = resp_result14;
    if (s.failed() || resp.payload.empty()) {
        co_return std::nullopt;
    }
    try {
        auto info = nlohmann::json::parse(std::string(resp.payload.begin(), resp.payload.end()));
        if (info.contains("error") || !info.contains("config") ||
            !info["config"].contains("subjects")) {
            co_return std::nullopt;
        }
        co_return info["config"]["subjects"].get<std::vector<std::string>>();
    } catch (const std::exception&) {
        co_return std::nullopt;
    }
}
}  // namespace

// Guards against real bugs in ensure_stream_for_subject() (samples-side,
// used by publisher.hpp's --create_stream flag on `pub --js`) - untested
// anywhere before this: neither the unit tests (it needs a live server for
// real JetStream STREAM.INFO/CREATE/UPDATE semantics) nor the shell
// integration suite (which always pre-creates streams manually, bypassing
// this code path entirely). Exercises all three branches: create a
// never-existing stream, no-op when the stream already includes the
// subject, and update an existing stream to add a new subject without
// losing the one it already had.
asio::awaitable<bool> ensure_stream_for_subject_creates_updates_and_leaves_existing_subjects(
    asio::io_context& ioc, const std::string& host, uint16_t port,
    std::shared_ptr<spdlog::logger> log) {
    auto conn = nats_asio::connect(ioc, host, port);

    asio::steady_timer timer(co_await asio::this_coro::executor);
    for (int i = 0; i < 100 && !conn->is_connected(); ++i) {
        timer.expires_after(std::chrono::milliseconds(50));
        co_await timer.async_wait(asio::use_awaitable);
    }
    if (!conn->is_connected()) {
        log->error("could not connect to nats-server");
        co_return false;
    }

    const std::string stream = "REGRESSION_ENSURE_STREAM";
    const std::string subject_a = "regression.ensure_stream.a";
    const std::string subject_b = "regression.ensure_stream.b";
    bool ok = true;

    // Fresh start: delete any leftover stream from a previous interrupted run.
    {
        std::span<const char> empty;
        auto resp_result15 = co_await conn->request("$JS.API.STREAM.DELETE." + stream, empty,
                                                std::chrono::milliseconds(3000));
        auto& [resp, s] = resp_result15;
        (void)resp;
        (void)s;
    }

    // 1. Stream doesn't exist yet -> should create it with subject_a.
    {
        bool created = co_await nats_tool::ensure_stream_for_subject(conn, stream, subject_a, log);
        if (!created) {
            log->error("ensure_stream_for_subject failed to create a new stream");
            ok = false;
        }
        auto subjects = co_await fetch_stream_subjects(conn, stream);
        if (!subjects || std::find(subjects->begin(), subjects->end(), subject_a) == subjects->end()) {
            log->error("newly created stream is missing subject_a");
            ok = false;
        }
    }

    // 2. Stream already includes subject_a -> should be a no-op, not
    // duplicate the subject or otherwise corrupt the stream config.
    {
        bool result = co_await nats_tool::ensure_stream_for_subject(conn, stream, subject_a, log);
        if (!result) {
            log->error("ensure_stream_for_subject failed on an already-included subject");
            ok = false;
        }
        auto subjects = co_await fetch_stream_subjects(conn, stream);
        std::size_t count_a =
            subjects ? std::count(subjects->begin(), subjects->end(), subject_a) : 0;
        if (count_a != 1) {
            log->error("subject_a appears {} times after a no-op call, expected exactly 1", count_a);
            ok = false;
        }
    }

    // 3. Stream exists but doesn't include subject_b -> should update the
    // stream to add it, keeping subject_a too.
    {
        bool updated = co_await nats_tool::ensure_stream_for_subject(conn, stream, subject_b, log);
        if (!updated) {
            log->error("ensure_stream_for_subject failed to update an existing stream");
            ok = false;
        }
        auto subjects = co_await fetch_stream_subjects(conn, stream);
        if (!subjects) {
            log->error("could not fetch stream config after update");
            ok = false;
        } else {
            bool has_a = std::find(subjects->begin(), subjects->end(), subject_a) != subjects->end();
            bool has_b = std::find(subjects->begin(), subjects->end(), subject_b) != subjects->end();
            if (!has_a || !has_b) {
                log->error("stream subjects after update: has_a={} has_b={}, expected both", has_a,
                          has_b);
                ok = false;
            }
        }
    }

    // Best-effort cleanup; don't fail the test over it.
    {
        std::span<const char> empty;
        auto resp_result16 = co_await conn->request("$JS.API.STREAM.DELETE." + stream, empty,
                                                std::chrono::milliseconds(3000));
        auto& [resp, s] = resp_result16;
        (void)resp;
        (void)s;
    }

    conn->stop();
    co_return ok;
}

using test_case_fn = std::function<asio::awaitable<bool>(
    asio::io_context&, const std::string&, uint16_t, std::shared_ptr<spdlog::logger>)>;

// kv_keys() used to return only the first reply of STREAM.INFO's subject listing, which the
// server caps at 100,000 subjects - a bucket with more keys silently came back truncated. Fills
// a memory bucket past one page (core publishes straight to the KV subjects, which the stream
// stores like any put) and requires every key back, once each.
asio::awaitable<bool> kv_keys_returns_every_key_past_one_server_page(
    asio::io_context& ioc, const std::string& host, uint16_t port,
    std::shared_ptr<spdlog::logger> log) {
    auto conn = nats_asio::connect(ioc, host, port);
    asio::steady_timer timer(co_await asio::this_coro::executor);
    for (int i = 0; i < 100 && !conn->is_connected(); ++i) {
        timer.expires_after(std::chrono::milliseconds(50));
        co_await timer.async_wait(asio::use_awaitable);
    }
    if (!conn->is_connected()) {
        log->error("could not connect to nats-server");
        co_return false;
    }

    constexpr std::size_t kKeys = 100'050; // just past the server's 100,000-subject page
    const std::string bucket = "regression_kv_keys_paging";
    const std::string stream = "KV_" + bucket;
    auto api = [&](const std::string& subject, const std::string& body)
        -> asio::awaitable<std::pair<nats_asio::message, nats_asio::status>> {
        co_return co_await conn->request(subject, std::span<const char>(body.data(), body.size()),
                                         std::chrono::milliseconds(10000));
    };
    (void)co_await api("$JS.API.STREAM.DELETE." + stream, "");
    {
        auto resp_result17 = co_await api("$JS.API.STREAM.CREATE." + stream,
            "{\"name\":\"" + stream + "\",\"subjects\":[\"$KV." + bucket + ".>\"],"
            "\"retention\":\"limits\",\"max_msgs_per_subject\":1,\"discard\":\"new\","
            "\"storage\":\"memory\",\"num_replicas\":1,\"allow_direct\":true}");
        auto& [resp, s] = resp_result17;
        std::string body(resp.payload.begin(), resp.payload.end());
        if (s.failed() || body.find("\"error\"") != std::string::npos) {
            log->error("failed to create bucket stream: {} {}", s.error(), body);
            conn->stop();
            co_return false;
        }
    }

    const std::string value = "v";
    for (std::size_t i = 0; i < kKeys; ++i) {
        auto st = conn->publish_queued(fmt::format("$KV.{}.k{}", bucket, i),
                                       std::span<const char>(value.data(), value.size()));
        if (st.failed()) {
            log->error("publish_queued failed at {}: {}", i, st.error());
            conn->stop();
            co_return false;
        }
        if (i % 4096 == 0) (void)co_await conn->flush();
    }
    (void)co_await conn->flush();

    // Wait until the stream holds every key.
    uint64_t stored = 0;
    for (int i = 0; i < 200 && stored < kKeys; ++i) {
        auto resp_result18 = co_await api("$JS.API.STREAM.INFO." + stream, "{}");
        auto& [resp, s] = resp_result18;
        if (s.ok()) {
            auto j = nlohmann::json::parse(std::string(resp.payload.begin(), resp.payload.end()),
                                           nullptr, false);
            if (!j.is_discarded()) stored = j["state"].value("messages", uint64_t{0});
        }
        if (stored < kKeys) {
            timer.expires_after(std::chrono::milliseconds(25));
            co_await timer.async_wait(asio::use_awaitable);
        }
    }

    bool ok = true;
    if (stored != kKeys) {
        log->error("stream stored {} of {} keys", stored, kKeys);
        ok = false;
    } else {
        auto keys_result = co_await conn->kv_keys(bucket, std::chrono::milliseconds(10000));
        auto& [keys, s] = keys_result;
        std::sort(keys.begin(), keys.end());
        const auto unique = static_cast<std::size_t>(
            std::unique(keys.begin(), keys.end()) - keys.begin());
        if (s.failed()) {
            log->error("kv_keys failed: {}", s.error());
            ok = false;
        } else if (keys.size() != kKeys || unique != kKeys) {
            log->error("kv_keys returned {} keys ({} unique), expected {}", keys.size(), unique, kKeys);
            ok = false;
        }
    }

    (void)co_await api("$JS.API.STREAM.DELETE." + stream, "");
    conn->stop();
    co_return ok;
}

// The server reports "no subscribers" for a request with a 503 status message (when the client
// asks for it with no_responders in CONNECT). The client used to neither ask nor parse status
// lines, so such requests - and JetStream publishes to a subject no stream captures - only
// failed after their full timeout.
asio::awaitable<bool> requests_nobody_serves_fail_fast_with_no_responders(
    asio::io_context& ioc, const std::string& host, uint16_t port,
    std::shared_ptr<spdlog::logger> log) {
    auto conn = nats_asio::connect(ioc, host, port);
    asio::steady_timer timer(co_await asio::this_coro::executor);
    for (int i = 0; i < 100 && !conn->is_connected(); ++i) {
        timer.expires_after(std::chrono::milliseconds(50));
        co_await timer.async_wait(asio::use_awaitable);
    }
    if (!conn->is_connected()) {
        log->error("could not connect to nats-server");
        co_return false;
    }

    bool ok = true;
    const std::string body = "x";
    std::span<const char> payload(body.data(), body.size());

    auto start = std::chrono::steady_clock::now();
    auto resp_result19 = co_await conn->request("regression.nobody_listens.request", payload,
                                            std::chrono::milliseconds(5000));
    auto& [resp, s] = resp_result19;
    auto elapsed = std::chrono::steady_clock::now() - start;
    (void)resp;
    if (s.code() != nats_asio::error_code::no_responders || elapsed > std::chrono::seconds(1)) {
        log->error("request: expected no_responders within 1s, got '{}' after {} ms", s.error(),
                   std::chrono::duration_cast<std::chrono::milliseconds>(elapsed).count());
        ok = false;
    }

    start = std::chrono::steady_clock::now();
    auto ack_result4 = co_await conn->js_publish("regression.nobody_listens.js", payload,
                                               std::chrono::milliseconds(5000), true);
    auto& [ack, ps] = ack_result4;
    elapsed = std::chrono::steady_clock::now() - start;
    (void)ack;
    if (ps.code() != nats_asio::error_code::no_responders || elapsed > std::chrono::seconds(1)) {
        log->error("js_publish: expected no_responders within 1s, got '{}' after {} ms",
                   ps.error(),
                   std::chrono::duration_cast<std::chrono::milliseconds>(elapsed).count());
        ok = false;
    }

    conn->stop();
    co_return ok;
}

// A push consumer with idle heartbeats and flow control receives status-100 control messages.
// They used to reach the user callback as empty "messages" (status lines weren't parsed), and
// flow-control requests were never answered, so a consumer that fell behind stalled. Pushes
// enough data through a flow-controlled consumer to trigger flow control, then idles past
// several heartbeats; every stream message must arrive and nothing else may reach the callback.
asio::awaitable<bool> push_consumer_handles_heartbeats_and_flow_control(
    asio::io_context& ioc, const std::string& host, uint16_t port,
    std::shared_ptr<spdlog::logger> log) {
    auto conn = nats_asio::connect(ioc, host, port);
    asio::steady_timer timer(co_await asio::this_coro::executor);
    for (int i = 0; i < 100 && !conn->is_connected(); ++i) {
        timer.expires_after(std::chrono::milliseconds(50));
        co_await timer.async_wait(asio::use_awaitable);
    }
    if (!conn->is_connected()) {
        log->error("could not connect to nats-server");
        co_return false;
    }

    const std::string stream = "REGRESSION_PUSH_FLOW_CONTROL";
    const std::string subject = "regression.push_flow_control";
    auto api = [&](const std::string& subj, const std::string& body)
        -> asio::awaitable<std::pair<nats_asio::message, nats_asio::status>> {
        co_return co_await conn->request(subj, std::span<const char>(body.data(), body.size()),
                                         std::chrono::milliseconds(5000));
    };
    (void)co_await api("$JS.API.STREAM.DELETE." + stream, "");
    {
        auto resp_result20 = co_await api("$JS.API.STREAM.CREATE." + stream,
            "{\"name\":\"" + stream + "\",\"subjects\":[\"" + subject + "\"],"
            "\"retention\":\"limits\",\"storage\":\"memory\",\"num_replicas\":1}");
        auto& [resp, s] = resp_result20;
        std::string body(resp.payload.begin(), resp.payload.end());
        if (s.failed() || body.find("\"error\"") != std::string::npos) {
            log->error("failed to create stream: {} {}", s.error(), body);
            conn->stop();
            co_return false;
        }
    }

    constexpr int kMessages = 4000;
    const std::string value(16 * 1024, 'v'); // 64 MiB in all: well past flow-control thresholds
    for (int i = 0; i < kMessages; ++i) {
        auto st = conn->publish_queued(subject, std::span<const char>(value.data(), value.size()));
        if (st.failed()) {
            log->error("publish_queued failed at {}: {}", i, st.error());
            conn->stop();
            co_return false;
        }
        if (i % 256 == 0) (void)co_await conn->flush();
    }
    (void)co_await conn->flush();

    auto received = std::make_shared<int>(0);
    auto bogus = std::make_shared<int>(0);
    nats_asio::js_consumer_config config;
    config.stream = stream;
    config.ack = nats_asio::js_ack_policy::none;
    config.flow_control = true;
    config.idle_heartbeat = std::chrono::milliseconds(100);
    auto sub_result5 = co_await conn->js_subscribe(
        config,
        [received, bogus, &value](nats_asio::ijs_subscription&,
                                  const nats_asio::js_message& msg) -> asio::awaitable<void> {
            if (msg.msg.payload.size() == value.size()) {
                ++*received;
            } else {
                ++*bogus;
            }
            co_return;
        });
    auto& [sub, sub_status] = sub_result5;
    if (sub_status.failed()) {
        log->error("js_subscribe failed: {}", sub_status.error());
        conn->stop();
        co_return false;
    }

    for (int i = 0; i < 300 && *received < kMessages; ++i) {
        timer.expires_after(std::chrono::milliseconds(50));
        co_await timer.async_wait(asio::use_awaitable);
    }
    // Idle past several heartbeats.
    timer.expires_after(std::chrono::milliseconds(500));
    co_await timer.async_wait(asio::use_awaitable);

    bool ok = true;
    if (*received != kMessages) {
        log->error("received {} of {} messages (consumer stalled?)", *received, kMessages);
        ok = false;
    }
    if (*bogus != 0) {
        log->error("{} control/empty messages reached the user callback", *bogus);
        ok = false;
    }

    sub->stop();
    (void)co_await api("$JS.API.STREAM.DELETE." + stream, "");
    conn->stop();
    co_return ok;
}

// Runs one test case on its own fresh io_context (each case owns its
// connection's lifetime start to finish) under a hard timeout, and prints a
// PASS/FAIL line matching nats_tool_integration.sh's convention.
bool run_case(const std::string& name, const std::string& host, uint16_t port,
              const std::shared_ptr<spdlog::logger>& log, test_case_fn test_fn,
              std::chrono::seconds limit = std::chrono::seconds(20)) {
    // LIVE_CASE=<name> runs just that case (e.g. to look at one case under a sanitizer).
    if (const char* only = std::getenv("LIVE_CASE"); only && name != only) {
        return true;
    }
    asio::io_context ioc;
    bool result = false;
    asio::steady_timer hard_timeout(ioc);
    hard_timeout.expires_after(limit);
    bool hard_timeout_fired = false;
    hard_timeout.async_wait([&](const asio::error_code& ec) {
        if (!ec) {
            hard_timeout_fired = true;
            ioc.stop();
        }
    });

    asio::co_spawn(ioc,
        [&]() -> asio::awaitable<void> {
            result = co_await test_fn(ioc, host, port, log);
            hard_timeout.cancel();
        },
        asio::detached);

    ioc.run();

    std::cout << (result ? "PASS" : "FAIL") << ": " << name
              << (hard_timeout_fired ? " (hit the " + std::to_string(limit.count()) + " s limit)" : "")
              << std::endl;
    return result;
}

} // namespace

int main() {
    constexpr int kSkipExitCode = 125;

    const char* host_env = std::getenv("NATS_HOST");
    const char* port_env = std::getenv("NATS_PORT");
    std::string host = host_env ? host_env : "127.0.0.1";
    uint16_t port = port_env ? static_cast<uint16_t>(std::atoi(port_env)) : 4222;

    if (!server_reachable(host, port)) {
        std::cout << "SKIP: no NATS server reachable on " << host << ":" << port << "\n";
        return kSkipExitCode;
    }

    auto log = spdlog::stdout_color_mt("live_server_regression");
    log->set_level(spdlog::level::info);

    bool all_ok = true;
    all_ok = run_case("nak_with_delay_survives_the_wait_for_redelivery", host, port, log,
                      nak_with_delay_survives_the_wait_for_redelivery) && all_ok;
    all_ok = run_case("js_message_metadata_is_populated_from_ack_subject", host, port, log,
                      js_message_metadata_is_populated_from_ack_subject) && all_ok;
    all_ok = run_case("js_zero_copy_subscribe_delivers_correct_payload_and_metadata", host, port,
                      log, js_zero_copy_subscribe_delivers_correct_payload_and_metadata) && all_ok;
    all_ok = run_case("kv_get_returns_latest_value_and_reports_missing_keys", host, port, log,
                      kv_get_returns_latest_value_and_reports_missing_keys) && all_ok;
    all_ok = run_case("concurrent_request_and_kv_ops_from_multiple_threads_are_safe", host, port,
                      log, concurrent_request_and_kv_ops_from_multiple_threads_are_safe) && all_ok;
    // Heavy (48,000 KV operations): far slower under the sanitizer builds than the 20 s default.
    all_ok = run_case("concurrent_kv_create_at_scale_never_cross_talks", host, port, log,
                      concurrent_kv_create_at_scale_never_cross_talks,
                      std::chrono::seconds(240)) && all_ok;
    all_ok = run_case("ensure_stream_for_subject_creates_updates_and_leaves_existing_subjects",
                      host, port, log,
                      ensure_stream_for_subject_creates_updates_and_leaves_existing_subjects) &&
             all_ok;

    all_ok = run_case("kv_keys_returns_every_key_past_one_server_page", host, port, log,
                      kv_keys_returns_every_key_past_one_server_page) && all_ok;
    all_ok = run_case("requests_nobody_serves_fail_fast_with_no_responders", host, port, log,
                      requests_nobody_serves_fail_fast_with_no_responders) && all_ok;
    all_ok = run_case("push_consumer_handles_heartbeats_and_flow_control", host, port, log,
                      push_consumer_handles_heartbeats_and_flow_control) && all_ok;

    return all_ok ? 0 : 1;
}
