/*
MIT License

Copyright (c) 2019 Vladislav Troinich

Permission is hereby granted, free of charge, to any person obtaining a copy
of this software and associated documentation files (the "Software"), to deal
in the Software without restriction, including without limitation the rights
to use, copy, modify, merge, publish, distribute, sublicense, and/or sell
                                                          copies of the Software, and to permit
persons to whom the Software is furnished to do so, subject to the following conditions:

The above copyright notice and this permission notice shall be included in all
copies or substantial portions of the Software.

   THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM,
OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN THE
    SOFTWARE.
*/

#pragma once

#include <fmt/format.h>

#ifdef __linux__
#include <sys/socket.h>  // For SO_BUSY_POLL
#endif

#include <asio/as_tuple.hpp>
#include <asio/awaitable.hpp>
#include <asio/buffer.hpp>
#include <asio/co_spawn.hpp>
#include <asio/connect.hpp>
#include <asio/detached.hpp>
#include <asio/dispatch.hpp>
#include <asio/strand.hpp>
#include <asio/ip/tcp.hpp>
#include <asio/read.hpp>
#include <asio/read_until.hpp>
#include <asio/ssl/context.hpp>
#include <asio/ssl/stream.hpp>
#include <asio/ssl/host_name_verification.hpp>
#include <asio/steady_timer.hpp>
#include <asio/streambuf.hpp>
#include <asio/use_awaitable.hpp>
#include <array>
#include <atomic>
#include <cctype>
#include <charconv>
#include <concepts>
#include <concurrentqueue/moodycamel/concurrentqueue.h>
#include <deque>
#include <gtl/lru_cache.hpp>
#include <istream>
#include <magic_enum/magic_enum.hpp>
#include <memory>
#include <mutex>
#include <nlohmann/json.hpp>
#include <limits>
#include <random>
#include <simdjson.h>
#include <string>
#include <stringzilla/stringzilla.hpp>
#include <utility>

#include "interface.hpp"

namespace nats_asio {

namespace ssl = asio::ssl;

namespace protocol {
    constexpr string_view crlf = "\r\n";
    constexpr string_view pub_fmt = "PUB {} {} {}\r\n";
    constexpr string_view pub_no_reply_fmt = "PUB {} {}\r\n";
    constexpr string_view hpub_fmt = "HPUB {} {} {} {}\r\n";      // subject reply hdr_len total_len
    constexpr string_view hpub_no_reply_fmt = "HPUB {} {} {}\r\n"; // subject hdr_len total_len
    constexpr string_view sub_fmt = "SUB {} {} {}\r\n";
    constexpr string_view unsub_fmt = "UNSUB {}\r\n";
    // PING straight after CONNECT, as every NATS client sends it: the server pushes INFO updates
    // (the connect_urls of nodes that join the cluster later) only to clients it has answered a
    // first PING. Without one, a client learnt no topology change until its own ping loop's first
    // PING, 30 s into each connection by default - and had no node to fail over to that joined
    // in that window.
    constexpr string_view connect_fmt = "CONNECT {}\r\nPING\r\n";
    constexpr string_view pong = "PONG\r\n";
    constexpr string_view nats_hdr_line = "NATS/1.0\r\n";

    constexpr string_view op_msg = "MSG";
    constexpr string_view op_hmsg = "HMSG";
    constexpr string_view op_ping = "PING";
    constexpr string_view op_pong = "PONG";
    constexpr string_view op_ok = "+OK";
    constexpr string_view op_err = "-ERR";
    constexpr string_view op_info = "INFO";
    constexpr string_view delim = " ";
}

// ============================================================================
// Fast Integer Parsing - Uses std::from_chars (no exceptions, ~20% faster)
// ============================================================================

// Parse integer from string_view without exceptions
// Returns true on success, false on parse error
template<typename T>
inline bool parse_int(string_view sv, T& out) {
    if (sv.empty()) return false;
    auto [ptr, ec] = std::from_chars(sv.data(), sv.data() + sv.size(), out);
    return ec == std::errc{} && ptr == sv.data() + sv.size();
}

// Parse integer with default value on failure
template<typename T>
inline T parse_int_or(string_view sv, T default_val) {
    T result;
    return parse_int(sv, result) ? result : default_val;
}

// ============================================================================
// Fast Timestamp Parsing - Parses ISO 8601 without streams (~10x faster)
// ============================================================================

// Parse ISO 8601 timestamp: 2021-08-15T23:24:24.123456789Z
// Returns system_clock::time_point, or epoch on parse error
// Uses from_chars for fast integer parsing, avoids iostreams entirely
inline std::chrono::system_clock::time_point fast_parse_timestamp(string_view sv) {
    // Minimum format: YYYY-MM-DDTHH:MM:SSZ (20 chars)
    if (sv.size() < 20) {
        return std::chrono::system_clock::time_point{};
    }

    int year, month, day, hour, minute, second;
    const char* p = sv.data();
    const char* end = p + sv.size();

    // Parse YYYY-MM-DDTHH:MM:SS
    auto parse_field = [&p, end](int& out, size_t len) -> bool {
        if (p + len > end) return false;
        auto [ptr, ec] = std::from_chars(p, p + len, out);
        if (ec != std::errc{} || ptr != p + len) return false;
        p = ptr;
        return true;
    };

    auto skip_char = [&p, end](char c) -> bool {
        if (p >= end || *p != c) return false;
        ++p;
        return true;
    };

    if (!parse_field(year, 4)) return {};
    if (!skip_char('-')) return {};
    if (!parse_field(month, 2)) return {};
    if (!skip_char('-')) return {};
    if (!parse_field(day, 2)) return {};
    if (!skip_char('T')) return {};
    if (!parse_field(hour, 2)) return {};
    if (!skip_char(':')) return {};
    if (!parse_field(minute, 2)) return {};
    if (!skip_char(':')) return {};
    if (!parse_field(second, 2)) return {};

    // Parse optional fractional seconds (.123456789)
    long nanoseconds = 0;
    if (p < end && *p == '.') {
        ++p;
        const char* frac_start = p;
        // Read up to 9 digits
        while (p < end && *p >= '0' && *p <= '9' && (p - frac_start) < 9) {
            ++p;
        }
        size_t frac_len = p - frac_start;
        if (frac_len > 0) {
            int frac_val = 0;
            std::from_chars(frac_start, p, frac_val);
            // Scale to nanoseconds (pad with zeros if needed)
            static const long scale[] = {
                1000000000L, 100000000L, 10000000L, 1000000L,
                100000L, 10000L, 1000L, 100L, 10L, 1L
            };
            if (frac_len <= 9) {
                nanoseconds = frac_val * scale[frac_len];
            }
        }
    }

    // Build time_t using a simplified calculation (assumes UTC)
    // Days since epoch calculation
    auto days_from_civil = [](int y, int m, int d) -> long {
        y -= m <= 2;
        const int era = (y >= 0 ? y : y - 399) / 400;
        const unsigned yoe = static_cast<unsigned>(y - era * 400);
        const unsigned doy = (153 * (m > 2 ? m - 3 : m + 9) + 2) / 5 + d - 1;
        const unsigned doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
        return era * 146097 + static_cast<long>(doe) - 719468;
    };

    long days = days_from_civil(year, month, day);
    long seconds_since_epoch = days * 86400L + hour * 3600L + minute * 60L + second;

    auto tp = std::chrono::system_clock::from_time_t(
        static_cast<std::time_t>(seconds_since_epoch));

    // Add nanoseconds (converted to system_clock duration)
    tp += std::chrono::duration_cast<std::chrono::system_clock::duration>(
        std::chrono::nanoseconds(nanoseconds));

    return tp;
}

// ============================================================================
// Optional Compression Support - Define NATS_ASIO_USE_ZSTD and link zstd
// ============================================================================

#ifdef NATS_ASIO_USE_ZSTD
#include <zstd.h>

// Compress data using zstd, returns empty vector on failure
inline std::vector<char> zstd_compress(std::span<const char> data, int level = 3) {
    size_t bound = ZSTD_compressBound(data.size());
    std::vector<char> compressed(bound);

    size_t result = ZSTD_compress(compressed.data(), bound,
                                   data.data(), data.size(), level);
    if (ZSTD_isError(result)) {
        return {};
    }

    compressed.resize(result);
    return compressed;
}

// Decompress zstd data, returns empty vector on failure
inline std::vector<char> zstd_decompress(std::span<const char> data) {
    // Get decompressed size from frame header
    unsigned long long decompressed_size = ZSTD_getFrameContentSize(data.data(), data.size());
    if (decompressed_size == ZSTD_CONTENTSIZE_ERROR ||
        decompressed_size == ZSTD_CONTENTSIZE_UNKNOWN) {
        // Unknown size, use streaming or estimate
        decompressed_size = data.size() * 4;  // Estimate 4x expansion
    }

    std::vector<char> decompressed(decompressed_size);
    size_t result = ZSTD_decompress(decompressed.data(), decompressed.size(),
                                     data.data(), data.size());
    if (ZSTD_isError(result)) {
        return {};
    }

    decompressed.resize(result);
    return decompressed;
}

// Check if data looks like zstd compressed (magic number check)
inline bool is_zstd_compressed(std::span<const char> data) {
    if (data.size() < 4) return false;
    // zstd magic number: 0xFD2FB528 (little-endian)
    return static_cast<unsigned char>(data[0]) == 0x28 &&
           static_cast<unsigned char>(data[1]) == 0xB5 &&
           static_cast<unsigned char>(data[2]) == 0x2F &&
           static_cast<unsigned char>(data[3]) == 0xFD;
}
#endif // NATS_ASIO_USE_ZSTD

// ============================================================================
// Inbox Pool - Reuse inbox strings for request-reply pattern
// ============================================================================

class inbox_pool {
public:
    explicit inbox_pool(size_t pool_size = 64, string_view prefix = "_INBOX.")
        : m_pool(pool_size), m_prefix(prefix), m_counter(0) {
        // Pre-generate inbox strings
        for (size_t i = 0; i < pool_size; ++i) {
            m_pool.enqueue(generate_inbox_string());
        }
    }

    // Get an inbox from the pool (or generate new if empty)
    std::string acquire() {
        std::string inbox;
        if (m_pool.try_dequeue(inbox)) {
            return inbox;
        }
        // Pool empty, generate new
        return generate_inbox_string();
    }

    // Return an inbox to the pool for reuse
    void release(std::string&& inbox) {
        // Only return if pool isn't full
        m_pool.enqueue(std::move(inbox));
    }

    // RAII handle for automatic inbox management
    class scoped_inbox {
    public:
        scoped_inbox(inbox_pool& pool) : m_pool(&pool), m_inbox(pool.acquire()) {}
        ~scoped_inbox() { if (m_pool) m_pool->release(std::move(m_inbox)); }

        scoped_inbox(scoped_inbox&& other) noexcept
            : m_pool(other.m_pool), m_inbox(std::move(other.m_inbox)) {
            other.m_pool = nullptr;
        }

        scoped_inbox& operator=(scoped_inbox&& other) noexcept {
            if (this != &other) {
                if (m_pool) m_pool->release(std::move(m_inbox));
                m_pool = other.m_pool;
                m_inbox = std::move(other.m_inbox);
                other.m_pool = nullptr;
            }
            return *this;
        }

        scoped_inbox(const scoped_inbox&) = delete;
        scoped_inbox& operator=(const scoped_inbox&) = delete;

        const std::string& get() const { return m_inbox; }
        operator const std::string&() const { return m_inbox; }

    private:
        inbox_pool* m_pool;
        std::string m_inbox;
    };

    scoped_inbox get_scoped() { return scoped_inbox(*this); }

private:
    std::string generate_inbox_string() {
        // Generate unique inbox: _INBOX.<random>.<counter>
        uint64_t count = m_counter.fetch_add(1, std::memory_order_relaxed);
        // Use a simple hash of time + counter for uniqueness
        auto now = std::chrono::steady_clock::now().time_since_epoch().count();
        uint64_t hash = now ^ (count * 0x9E3779B97F4A7C15ULL);

        // Convert to base62 string for compactness
        static constexpr char chars[] =
            "0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz";
        char buf[12];
        for (int i = 0; i < 11; ++i) {
            buf[i] = chars[hash % 62];
            hash /= 62;
        }
        buf[11] = '\0';

        std::string result;
        result.reserve(m_prefix.size() + 11);
        result += m_prefix;
        result += buf;
        return result;
    }

    moodycamel::ConcurrentQueue<std::string> m_pool;
    std::string m_prefix;
    std::atomic<uint64_t> m_counter;
};

// ============================================================================
// Circuit Breaker - Auto-disable publishing on repeated failures
// ============================================================================

class circuit_breaker_impl {
public:
    circuit_breaker_impl() = default;

    void configure(uint32_t threshold, uint32_t timeout_ms, uint32_t half_open_max) {
        m_threshold = threshold;
        m_timeout = std::chrono::milliseconds(timeout_ms);
        m_half_open_max = half_open_max;
    }

    // Check if request should be allowed
    // Returns true if allowed, false if circuit is open
    bool allow_request() {
        if (m_threshold == 0) return true;  // Disabled

        auto state = m_stats.state.load(std::memory_order_acquire);

        switch (state) {
            case circuit_state::closed:
                return true;

            case circuit_state::open: {
                // Check if timeout expired -> transition to half-open
                auto now = std::chrono::steady_clock::now();
                if (now - m_stats.opened_at >= m_timeout) {
                    // Try to transition to half-open
                    circuit_state expected = circuit_state::open;
                    if (m_stats.state.compare_exchange_strong(expected, circuit_state::half_open,
                                                              std::memory_order_acq_rel)) {
                        // Both counters feed the half-open budget check
                        // below (success_count + failure_count <
                        // half_open_max) - leaving failure_count at
                        // whatever caused this open in the first place
                        // would corrupt that budget with a stale value
                        // unrelated to half-open probation, potentially
                        // exceeding half_open_max before a single probe
                        // runs (e.g. the default threshold=5 > half_open_max=3).
                        m_stats.success_count.store(0, std::memory_order_relaxed);
                        m_stats.failure_count.store(0, std::memory_order_relaxed);
                    }
                    return true;
                }
                m_stats.rejected_count.fetch_add(1, std::memory_order_relaxed);
                return false;
            }

            case circuit_state::half_open:
                // Allow limited requests to test recovery
                if (m_stats.success_count.load(std::memory_order_relaxed) +
                    m_stats.failure_count.load(std::memory_order_relaxed) < m_half_open_max) {
                    return true;
                }
                m_stats.rejected_count.fetch_add(1, std::memory_order_relaxed);
                return false;
        }
        return true;
    }

    // Record successful operation
    void record_success() {
        if (m_threshold == 0) return;

        auto state = m_stats.state.load(std::memory_order_acquire);

        if (state == circuit_state::half_open) {
            uint32_t successes = m_stats.success_count.fetch_add(1, std::memory_order_relaxed) + 1;
            // If enough successes in half-open, close the circuit
            if (successes >= m_half_open_max) {
                m_stats.state.store(circuit_state::closed, std::memory_order_release);
                m_stats.failure_count.store(0, std::memory_order_relaxed);
            }
        } else if (state == circuit_state::closed) {
            // Decay failure count on success (gradual recovery)
            uint32_t failures = m_stats.failure_count.load(std::memory_order_relaxed);
            if (failures > 0) {
                m_stats.failure_count.compare_exchange_weak(failures, failures - 1,
                                                            std::memory_order_relaxed);
            }
        }
    }

    // Record failed operation
    void record_failure() {
        if (m_threshold == 0) return;

        m_stats.last_failure_time = std::chrono::steady_clock::now();
        auto state = m_stats.state.load(std::memory_order_acquire);

        if (state == circuit_state::half_open) {
            // Any failure in half-open -> back to open
            m_stats.state.store(circuit_state::open, std::memory_order_release);
            m_stats.opened_at = std::chrono::steady_clock::now();
        } else if (state == circuit_state::closed) {
            uint32_t failures = m_stats.failure_count.fetch_add(1, std::memory_order_relaxed) + 1;
            if (failures >= m_threshold) {
                // Open the circuit
                circuit_state expected = circuit_state::closed;
                if (m_stats.state.compare_exchange_strong(expected, circuit_state::open,
                                                          std::memory_order_acq_rel)) {
                    m_stats.opened_at = std::chrono::steady_clock::now();
                }
            }
        }
    }

    // Reset circuit breaker to closed state
    void reset() noexcept {
        m_stats.reset();
    }

    const circuit_breaker_stats& stats() const noexcept { return m_stats; }

private:
    circuit_breaker_stats m_stats;
    uint32_t m_threshold{0};
    std::chrono::milliseconds m_timeout{30000};
    uint32_t m_half_open_max{3};
};

// ============================================================================
// Offline Message Queue - Queues messages when disconnected
// ============================================================================

// Message stored in offline queue
struct offline_message {
    std::string subject;
    std::vector<char> payload;
    headers_t headers;
    optional<std::string> reply_to;
    std::chrono::steady_clock::time_point queued_at;
};

// Thread-safe offline message queue with size limits
class offline_queue {
public:
    offline_queue(uint32_t max_size = 10000, uint32_t max_bytes = 10485760)
        : m_max_size(max_size), m_max_bytes(max_bytes) {}

    // Enqueue a message, returns true if successful, false if queue is full or disabled
    bool enqueue(string_view subject, std::span<const char> payload,
                 const headers_t& headers, optional<string_view> reply_to) {
        if (m_max_size == 0) return false;  // Queue disabled

        std::lock_guard lock(m_mutex);

        size_t msg_bytes = subject.size() + payload.size();
        for (const auto& [k, v] : headers) {
            msg_bytes += k.size() + v.size();
        }
        if (reply_to) msg_bytes += reply_to->size();

        // Check limits
        if (m_queue.size() >= m_max_size || m_current_bytes + msg_bytes > m_max_bytes) {
            return false;
        }

        offline_message msg;
        msg.subject = std::string(subject);
        msg.payload.assign(payload.begin(), payload.end());
        msg.headers = headers;
        if (reply_to) msg.reply_to = std::string(*reply_to);
        msg.queued_at = std::chrono::steady_clock::now();

        m_queue.push_back(std::move(msg));
        m_current_bytes += msg_bytes;
        return true;
    }

    // Drain all messages from the queue
    std::vector<offline_message> drain() {
        std::lock_guard lock(m_mutex);
        std::vector<offline_message> result = std::move(m_queue);
        m_queue.clear();
        m_current_bytes = 0;
        return result;
    }

    size_t size() const {
        std::lock_guard lock(m_mutex);
        return m_queue.size();
    }

    size_t bytes() const {
        std::lock_guard lock(m_mutex);
        return m_current_bytes;
    }

    bool empty() const {
        std::lock_guard lock(m_mutex);
        return m_queue.empty();
    }

    void clear() {
        std::lock_guard lock(m_mutex);
        m_queue.clear();
        m_current_bytes = 0;
    }

private:
    mutable std::mutex m_mutex;
    std::vector<offline_message> m_queue;
    uint32_t m_max_size;
    uint32_t m_max_bytes;
    size_t m_current_bytes{0};
};

// ============================================================================
// Fast JSON Parsing - Uses simdjson (~10x faster than nlohmann::json)
// ============================================================================

// Thread-local simdjson parser for parsing server responses
// simdjson is ~10x faster than nlohmann::json for parsing
class fast_json {
public:
    // Parse JSON from string_view, returns true on success
    bool parse(string_view sv) {
        m_padded = simdjson::padded_string(sv.data(), sv.size());
        auto result = m_parser.parse(m_padded);
        if (result.error()) {
            m_error = simdjson::error_message(result.error());
            return false;
        }
        m_doc = std::move(result.value());
        m_error.clear();
        return true;
    }

    // Get string value at path (returns empty on error)
    std::string_view get_string(std::string_view key) const {
        auto result = m_doc[key].get_string();
        return result.error() ? std::string_view{} : result.value();
    }

    // Get nested string value (e.g., "config", "deliver_subject")
    std::string_view get_string(std::string_view key1, std::string_view key2) const {
        auto obj = m_doc[key1];
        if (obj.error()) return {};
        auto result = obj[key2].get_string();
        return result.error() ? std::string_view{} : result.value();
    }

    // Get int64 value (returns default_val on error)
    int64_t get_int(std::string_view key, int64_t default_val = 0) const {
        auto result = m_doc[key].get_int64();
        return result.error() ? default_val : result.value();
    }

    // Get nested int64 value
    int64_t get_int(std::string_view key1, std::string_view key2, int64_t default_val = 0) const {
        auto obj = m_doc[key1];
        if (obj.error()) return default_val;
        auto result = obj[key2].get_int64();
        return result.error() ? default_val : result.value();
    }

    // Get uint64 value (returns default_val on error)
    uint64_t get_uint(std::string_view key, uint64_t default_val = 0) const {
        auto result = m_doc[key].get_uint64();
        return result.error() ? default_val : result.value();
    }

    // Get nested uint64 value
    uint64_t get_uint(std::string_view key1, std::string_view key2, uint64_t default_val = 0) const {
        auto obj = m_doc[key1];
        if (obj.error()) return default_val;
        auto result = obj[key2].get_uint64();
        return result.error() ? default_val : result.value();
    }

    // Get bool value (returns default_val on error)
    bool get_bool(std::string_view key, bool default_val = false) const {
        auto result = m_doc[key].get_bool();
        return result.error() ? default_val : result.value();
    }

    // Check if key exists
    bool contains(std::string_view key) const {
        return !m_doc[key].error();
    }

    // Check if nested key exists
    bool contains(std::string_view key1, std::string_view key2) const {
        auto obj = m_doc[key1];
        if (obj.error()) return false;
        return !obj[key2].error();
    }

    // Get error description from last failed "error" field
    std::string_view get_error_description() const {
        auto err = m_doc["error"];
        if (err.error()) return {};
        auto desc = err["description"].get_string();
        return desc.error() ? std::string_view{} : desc.value();
    }

    // Get raw document for complex access patterns
    const simdjson::dom::element& doc() const { return m_doc; }

    // Get parse error message
    const std::string& error() const { return m_error; }

    // Iterate over array of strings (e.g., for keys list)
    template<typename Func>
    bool for_each_string_in_array(std::string_view key, Func&& func) const {
        auto arr = m_doc[key].get_array();
        if (arr.error()) return false;
        for (auto elem : arr.value()) {
            auto str = elem.get_string();
            if (!str.error()) {
                func(str.value());
            }
        }
        return true;
    }

private:
    simdjson::dom::parser m_parser;
    simdjson::dom::element m_doc;
    simdjson::padded_string m_padded;
    std::string m_error;
};

// ============================================================================
// Buffer Pool - Lock-free pool using moodycamel::ConcurrentQueue
// ============================================================================

// Lock-free buffer pool for reusing string and vector buffers
// Uses moodycamel::ConcurrentQueue for high-performance concurrent access
template<typename T>
class buffer_pool {
public:
    explicit buffer_pool(size_t initial_capacity = 32, size_t default_buffer_size = 256)
        : m_pool(initial_capacity), m_default_size(default_buffer_size), m_current_size(0) {}

    ~buffer_pool() = default;

    // Non-copyable, non-movable (pools are typically singletons or connection-owned)
    buffer_pool(const buffer_pool&) = delete;
    buffer_pool& operator=(const buffer_pool&) = delete;

    // Acquire a buffer from the pool (or create new if empty)
    T acquire() {
        T buf;
        if (m_pool.try_dequeue(buf)) {
            m_current_size.fetch_sub(1, std::memory_order_relaxed);
            return buf;
        }
        // Pool empty, create new buffer with reserved capacity
        if constexpr (requires { buf.reserve(m_default_size); }) {
            buf.reserve(m_default_size);
        }
        return buf;
    }

    // Return a buffer to the pool for reuse
    void release(T&& buf) {
        // Clear but keep capacity
        if constexpr (requires { buf.clear(); }) {
            buf.clear();
        }
        // Limit pool growth to prevent unbounded memory
        size_t current = m_current_size.load(std::memory_order_relaxed);
        if (current < m_max_pool_size) {
            if (m_pool.enqueue(std::move(buf))) {
                m_current_size.fetch_add(1, std::memory_order_relaxed);
            }
        }
        // If pool is full, buffer is simply destroyed (memory returned to allocator)
    }

    // Get approximate pool size (for diagnostics - not exact due to lock-free nature)
    size_t size() const {
        return m_current_size.load(std::memory_order_relaxed);
    }

    void set_max_pool_size(size_t max_size) {
        m_max_pool_size = max_size;
    }

private:
    moodycamel::ConcurrentQueue<T> m_pool;
    size_t m_default_size;
    std::atomic<size_t> m_current_size;
    size_t m_max_pool_size = 1024;  // Limit to prevent unbounded growth
};

// RAII handle that automatically returns buffer to pool
template<typename T>
class pooled_buffer {
public:
    pooled_buffer(buffer_pool<T>& pool) : m_pool(&pool), m_buffer(pool.acquire()) {}

    ~pooled_buffer() {
        if (m_pool) {
            m_pool->release(std::move(m_buffer));
        }
    }

    // Move-only
    pooled_buffer(pooled_buffer&& other) noexcept
        : m_pool(other.m_pool), m_buffer(std::move(other.m_buffer)) {
        other.m_pool = nullptr;
    }

    pooled_buffer& operator=(pooled_buffer&& other) noexcept {
        if (this != &other) {
            if (m_pool) {
                m_pool->release(std::move(m_buffer));
            }
            m_pool = other.m_pool;
            m_buffer = std::move(other.m_buffer);
            other.m_pool = nullptr;
        }
        return *this;
    }

    pooled_buffer(const pooled_buffer&) = delete;
    pooled_buffer& operator=(const pooled_buffer&) = delete;

    // Access the underlying buffer
    T& get() { return m_buffer; }
    const T& get() const { return m_buffer; }
    T* operator->() { return &m_buffer; }
    const T* operator->() const { return &m_buffer; }
    T& operator*() { return m_buffer; }
    const T& operator*() const { return m_buffer; }

private:
    buffer_pool<T>* m_pool;
    T m_buffer;
};

// Convenience type aliases
using string_pool = buffer_pool<std::string>;
using char_vector_pool = buffer_pool<std::vector<char>>;
using const_buffer_vector_pool = buffer_pool<std::vector<asio::const_buffer>>;

using pooled_string = pooled_buffer<std::string>;
using pooled_char_vector = pooled_buffer<std::vector<char>>;
using pooled_const_buffer_vector = pooled_buffer<std::vector<asio::const_buffer>>;

// Shared buffer pools (can be used globally or per-connection)
struct buffer_pools {
    string_pool strings{64, 256};           // For command strings, subjects
    string_pool large_strings{32, 4096};    // For header serialization
    char_vector_pool payloads{32, 1024};    // For message payloads
    const_buffer_vector_pool buffer_vectors{64, 4};  // For async_write buffers
};

// ============================================================================
// Write Queue - Lock-free queue for coalescing multiple writes
// ============================================================================

// Thread-safe write queue that buffers messages for batched sending.
// Producers may run outside the connection strand; the consumer runs on it.
class write_queue {
public:
    write_queue(size_t initial_capacity = 1024)
        : m_queue(initial_capacity), m_pending_bytes(0),
          m_flush_interval_us(1000),  // 1ms default
          m_max_pending_bytes(64 * 1024) {}  // 64KB default

    // Queue a pre-formatted NATS message (e.g., "PUB subject len\r\npayload\r\n")
    // Returns false if queue is full (shouldn't happen with unbounded queue)
    bool enqueue(std::string&& data) {
        size_t size = data.size();
        // Account before enqueueing so a concurrent consumer cannot dequeue the
        // item before its bytes are reflected in m_pending_bytes.
        m_pending_bytes.fetch_add(size, std::memory_order_relaxed);
        if (m_queue.enqueue(std::move(data))) {
            return true;
        }
        m_pending_bytes.fetch_sub(size, std::memory_order_relaxed);
        return false;
    }

    // Dequeue all pending messages into output buffer
    // Returns number of messages dequeued
    // Uses bulk dequeue for better performance (reduces atomic operations)
    size_t dequeue_all(std::string& output) {
        constexpr size_t bulk_size = 64;
        std::string items[bulk_size];
        size_t total_count = 0;
        size_t total_bytes = 0;

        // Bulk dequeue is more efficient than one-by-one
        size_t count;
        while ((count = m_queue.try_dequeue_bulk(items, bulk_size)) > 0) {
            for (size_t i = 0; i < count; ++i) {
                total_bytes += items[i].size();
                output.append(std::move(items[i]));
            }
            total_count += count;
        }

        if (total_bytes > 0) {
            m_pending_bytes.fetch_sub(total_bytes, std::memory_order_relaxed);
        }
        return total_count;
    }

    // Get approximate pending bytes (for flush threshold checking)
    size_t pending_bytes() const noexcept {
        return m_pending_bytes.load(std::memory_order_relaxed);
    }

    // Check if queue should be flushed (exceeds threshold)
    bool should_flush() const noexcept {
        return m_pending_bytes.load(std::memory_order_relaxed) >=
               m_max_pending_bytes.load(std::memory_order_acquire);
    }

    // Check if queue is empty
    bool empty() const noexcept {
        return m_pending_bytes.load(std::memory_order_relaxed) == 0;
    }

    // Configuration
    void set_flush_interval(std::chrono::microseconds interval) {
        m_flush_interval_us.store(interval.count(), std::memory_order_release);
    }

    std::chrono::microseconds flush_interval() const noexcept {
        return std::chrono::microseconds(
            m_flush_interval_us.load(std::memory_order_acquire));
    }

    void set_max_pending_bytes(size_t max_bytes) {
        m_max_pending_bytes.store(max_bytes, std::memory_order_release);
    }

    size_t max_pending_bytes() const noexcept {
        return m_max_pending_bytes.load(std::memory_order_acquire);
    }

private:
    moodycamel::ConcurrentQueue<std::string> m_queue;
    std::atomic<size_t> m_pending_bytes;
    std::atomic<int64_t> m_flush_interval_us;
    std::atomic<size_t> m_max_pending_bytes;
};

// ============================================================================
// Pre-formatted PUB Template - Caches command prefix for repeated subjects
// ============================================================================

// Caches "PUB subject len\r\n" for subjects with fixed-size payloads
// Eliminates fmt::format overhead for high-frequency publishing
class pub_template {
public:
    pub_template() = default;

    // Create template for subject with fixed payload size
    pub_template(string_view subject, size_t payload_size) {
        m_prefix = fmt::format("PUB {} {}\r\n", subject, payload_size);
        m_payload_size = payload_size;
    }

    // Create template with reply-to for request patterns
    pub_template(string_view subject, string_view reply_to, size_t payload_size) {
        m_prefix = fmt::format("PUB {} {} {}\r\n", subject, reply_to, payload_size);
        m_payload_size = payload_size;
    }

    // Get the cached prefix
    const std::string& prefix() const { return m_prefix; }
    string_view prefix_view() const { return m_prefix; }

    // Get spans for scatter-gather write: [prefix, payload, crlf]
    std::array<std::span<const char>, 3> get_iov(std::span<const char> payload) const {
        return {{
            std::span<const char>(m_prefix.data(), m_prefix.size()),
            payload,
            std::span<const char>("\r\n", 2)
        }};
    }

    // Build complete message into buffer (for batching)
    void append_to(std::string& out, std::span<const char> payload) const {
        out += m_prefix;
        out.append(payload.data(), payload.size());
        out += "\r\n";
    }

    size_t payload_size() const { return m_payload_size; }
    bool valid() const { return !m_prefix.empty(); }

private:
    std::string m_prefix;
    size_t m_payload_size = 0;
};

// Thread-safe LRU cache of pub_templates keyed by subject+size
// Uses gtl::lru_cache with mutex for proper LRU eviction
class pub_template_cache {
public:
    pub_template_cache(size_t max_entries = 1024)
        : m_max_entries(max_entries), m_cache(std::make_unique<cache_t>(max_entries)) {}

    // Get or create template for subject with payload size
    // Note: Returns by value since LRU cache may evict entries
    pub_template get(string_view subject, size_t payload_size) {
        auto key = make_key(subject, payload_size);

        std::lock_guard<std::mutex> lock(m_mutex);
        if (auto cached = m_cache->get(key)) {
            return *cached;
        }

        pub_template tpl(subject, payload_size);
        m_cache->insert(key, tpl);
        return tpl;
    }

    // Get or create template with reply-to
    pub_template get(string_view subject, string_view reply_to, size_t payload_size) {
        auto key = make_key_with_reply(subject, reply_to, payload_size);

        std::lock_guard<std::mutex> lock(m_mutex);
        if (auto cached = m_cache->get(key)) {
            return *cached;
        }

        pub_template tpl(subject, reply_to, payload_size);
        m_cache->insert(key, tpl);
        return tpl;
    }

    void clear() {
        std::lock_guard<std::mutex> lock(m_mutex);
        // Workaround for GTL lru_cache::clear() bug - recreate the cache
        m_cache = std::make_unique<cache_t>(m_max_entries);
    }

    size_t size() const {
        std::lock_guard<std::mutex> lock(m_mutex);
        return m_cache->size();
    }

private:
    using cache_t = gtl::lru_cache<std::string, pub_template>;

    // Fast key generation using to_chars instead of fmt::format
    // Avoids format string parsing overhead on every cache lookup
    static std::string make_key(string_view subject, size_t payload_size) {
        std::string key;
        key.reserve(subject.size() + 21);  // max uint64 digits (20) + colon
        key.append(subject);
        key.push_back(':');
        char buf[24];
        auto [ptr, ec] = std::to_chars(buf, buf + sizeof(buf), payload_size);
        key.append(buf, ptr - buf);
        return key;
    }

    static std::string make_key_with_reply(string_view subject, string_view reply_to, size_t payload_size) {
        std::string key;
        key.reserve(subject.size() + reply_to.size() + 22);
        key.append(subject);
        key.push_back(':');
        key.append(reply_to);
        key.push_back(':');
        char buf[24];
        auto [ptr, ec] = std::to_chars(buf, buf + sizeof(buf), payload_size);
        key.append(buf, ptr - buf);
        return key;
    }

    size_t m_max_entries;
    mutable std::mutex m_mutex;
    std::unique_ptr<cache_t> m_cache;
};

// ============================================================================
// Subject Builders - Efficient subject string construction
// ============================================================================

// Fast subject building using string concatenation (faster than fmt::format for simple cases)
namespace subjects {

// Build KV subject: $KV.{bucket}.{key}
inline std::string kv_subject(string_view bucket, string_view key) {
    std::string result;
    result.reserve(4 + bucket.size() + 1 + key.size());  // "$KV." + bucket + "." + key
    result += "$KV.";
    result.append(bucket.data(), bucket.size());
    result += '.';
    result.append(key.data(), key.size());
    return result;
}

// Build KV wildcard subject: $KV.{bucket}.>
inline std::string kv_wildcard(string_view bucket) {
    std::string result;
    result.reserve(4 + bucket.size() + 2);  // "$KV." + bucket + ".>"
    result += "$KV.";
    result.append(bucket.data(), bucket.size());
    result += ".>";
    return result;
}

// Build KV prefix: $KV.{bucket}.
inline std::string kv_prefix(string_view bucket) {
    std::string result;
    result.reserve(4 + bucket.size() + 1);  // "$KV." + bucket + "."
    result += "$KV.";
    result.append(bucket.data(), bucket.size());
    result += '.';
    return result;
}

// Build KV stream name: KV_{bucket}
inline std::string kv_stream_name(string_view bucket) {
    std::string result;
    result.reserve(3 + bucket.size());  // "KV_" + bucket
    result += "KV_";
    result.append(bucket.data(), bucket.size());
    return result;
}

// Build JetStream direct get subject: $JS.API.DIRECT.GET.{stream}
inline std::string js_direct_get(string_view stream) {
    std::string result;
    result.reserve(20 + stream.size());  // "$JS.API.DIRECT.GET." + stream
    result += "$JS.API.DIRECT.GET.";
    result.append(stream.data(), stream.size());
    return result;
}

// Build JetStream stream info subject: $JS.API.STREAM.INFO.{stream}
inline std::string js_stream_info(string_view stream) {
    std::string result;
    result.reserve(20 + stream.size());  // "$JS.API.STREAM.INFO." + stream
    result += "$JS.API.STREAM.INFO.";
    result.append(stream.data(), stream.size());
    return result;
}

// Build JetStream consumer info subject: $JS.API.CONSUMER.INFO.{stream}.{consumer}
inline std::string js_consumer_info(string_view stream, string_view consumer) {
    std::string result;
    result.reserve(22 + stream.size() + 1 + consumer.size());
    result += "$JS.API.CONSUMER.INFO.";
    result.append(stream.data(), stream.size());
    result += '.';
    result.append(consumer.data(), consumer.size());
    return result;
}

// Build JetStream consumer delete subject: $JS.API.CONSUMER.DELETE.{stream}.{consumer}
inline std::string js_consumer_delete(string_view stream, string_view consumer) {
    std::string result;
    result.reserve(24 + stream.size() + 1 + consumer.size());
    result += "$JS.API.CONSUMER.DELETE.";
    result.append(stream.data(), stream.size());
    result += '.';
    result.append(consumer.data(), consumer.size());
    return result;
}

// Build JetStream consumer fetch subject: $JS.API.CONSUMER.MSG.NEXT.{stream}.{consumer}
inline std::string js_consumer_fetch(string_view stream, string_view consumer) {
    std::string result;
    result.reserve(26 + stream.size() + 1 + consumer.size());
    result += "$JS.API.CONSUMER.MSG.NEXT.";
    result.append(stream.data(), stream.size());
    result += '.';
    result.append(consumer.data(), consumer.size());
    return result;
}

// Build JetStream durable consumer create: $JS.API.CONSUMER.DURABLE.CREATE.{stream}.{consumer}
inline std::string js_consumer_durable_create(string_view stream, string_view consumer) {
    std::string result;
    result.reserve(32 + stream.size() + 1 + consumer.size());
    result += "$JS.API.CONSUMER.DURABLE.CREATE.";
    result.append(stream.data(), stream.size());
    result += '.';
    result.append(consumer.data(), consumer.size());
    return result;
}

// Build JetStream ephemeral consumer create: $JS.API.CONSUMER.CREATE.{stream}
inline std::string js_consumer_create(string_view stream) {
    std::string result;
    result.reserve(24 + stream.size());
    result += "$JS.API.CONSUMER.CREATE.";
    result.append(stream.data(), stream.size());
    return result;
}

}  // namespace subjects

// Cache for KV bucket prefixes - avoids repeated string construction
// Thread-safe LRU cache keyed by bucket name
class kv_prefix_cache {
public:
    // Cached prefixes for a single bucket
    struct bucket_prefixes {
        std::string kv_prefix;       // $KV.{bucket}.
        std::string stream_name;     // KV_{bucket}
        std::string direct_get;      // $JS.API.DIRECT.GET.KV_{bucket}
        std::string stream_info;     // $JS.API.STREAM.INFO.KV_{bucket}
    };

    kv_prefix_cache(size_t max_entries = 64)
        : m_max_entries(max_entries), m_cache(std::make_unique<cache_t>(max_entries)) {}

    // Get or create prefixes for bucket (returns by value - small struct)
    bucket_prefixes get(string_view bucket) {
        std::string key(bucket);

        std::lock_guard<std::mutex> lock(m_mutex);
        if (auto cached = m_cache->get(key)) {
            return *cached;
        }

        bucket_prefixes prefixes;
        prefixes.kv_prefix = subjects::kv_prefix(bucket);
        prefixes.stream_name = subjects::kv_stream_name(bucket);
        prefixes.direct_get = subjects::js_direct_get(prefixes.stream_name);
        prefixes.stream_info = subjects::js_stream_info(prefixes.stream_name);

        m_cache->insert(key, prefixes);
        return prefixes;
    }

    // Build full KV subject using cached prefix
    std::string kv_subject(string_view bucket, string_view key) {
        auto p = get(bucket);
        std::string result;
        result.reserve(p.kv_prefix.size() + key.size());
        result += p.kv_prefix;
        result.append(key.data(), key.size());
        return result;
    }

    void clear() {
        std::lock_guard<std::mutex> lock(m_mutex);
        m_cache = std::make_unique<cache_t>(m_max_entries);
    }

private:
    using cache_t = gtl::lru_cache<std::string, bucket_prefixes>;

    size_t m_max_entries;
    mutable std::mutex m_mutex;
    std::unique_ptr<cache_t> m_cache;
};

// ============================================================================
// Cross-strand argument capture
//
// Every public connection method that touches strand-bound state (m_subs,
// m_write_queue, the socket, ...) must run on m_strand. If called from
// another thread, it redirects there via asio::co_spawn(m_strand, ...) -
// but a view type (string_view/span) argument may point at caller-owned
// data, including a temporary that only lives for the current full
// expression, so it must never be captured directly into a coroutine that
// might resume on a different thread after the caller's expression has
// already completed. capture_arg() copies a view into storage the
// redirected coroutine can own; restore_arg() rebuilds the original view
// from that storage on the other side.
// ============================================================================

inline std::string capture_arg(string_view sv) {
    return std::string(sv);
}

inline optional<std::string> capture_arg(optional<string_view> sv) {
    return sv ? optional<std::string>(std::string(*sv)) : std::nullopt;
}

inline std::shared_ptr<std::vector<char>> capture_arg(std::span<const char> sp) {
    return std::make_shared<std::vector<char>>(sp.begin(), sp.end());
}

inline string_view restore_arg(const std::string& s) {
    return string_view(s);
}

inline optional<string_view> restore_arg(const optional<std::string>& s) {
    return s ? optional<string_view>(string_view(*s)) : std::nullopt;
}

inline std::span<const char> restore_arg(const std::shared_ptr<std::vector<char>>& v) {
    return std::span<const char>(v->data(), v->size());
}

// Generate unique inbox for request-reply
// Inbox subjects are "_INBOX.<22 random base62 chars>.<counter>": the random part is drawn once
// per process, so inboxes never repeat within a process (counter) and two clients practically
// never pick the same one. (They used to be the monotonic clock plus a counter starting at 0 in
// every process - nothing random - so two clients on one host could collide, and then each
// received the other's replies.)
inline std::string random_inbox_token() {
    static constexpr char chars[] =
        "0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz";
    std::random_device rd;
    std::mt19937_64 rng((static_cast<uint64_t>(rd()) << 32) ^ rd());
    std::string token;
    token.reserve(22);
    for (int i = 0; i < 22; ++i) token.push_back(chars[rng() % 62]);
    return token;
}

// One entry of the server pool (see connect_config::servers).
struct server_address {
    std::string host;
    uint16_t port = 4222;
    bool discovered = false; // learnt from INFO connect_urls rather than configured

    std::string to_string() const {
        return host.find(':') != std::string::npos ? fmt::format("[{}]:{}", host, port)
                                                   : fmt::format("{}:{}", host, port);
    }
};

// Parses "host", "host:port", "scheme://[user[:pass]@]host[:port][/...]" or "[v6]:port".
// Returns nullopt for an unparseable entry.
inline std::optional<server_address> parse_server_address(std::string_view url,
                                                          uint16_t default_port = 4222) {
    auto trim = [](std::string_view v) {
        while (!v.empty() && std::isspace(static_cast<unsigned char>(v.front()))) v.remove_prefix(1);
        while (!v.empty() && std::isspace(static_cast<unsigned char>(v.back()))) v.remove_suffix(1);
        return v;
    };
    url = trim(url);
    if (auto scheme = url.find("://"); scheme != std::string_view::npos) {
        url.remove_prefix(scheme + 3);
    }
    if (auto slash = url.find('/'); slash != std::string_view::npos) {
        url = url.substr(0, slash);
    }
    if (auto at = url.rfind('@'); at != std::string_view::npos) {
        url.remove_prefix(at + 1);
    }
    if (url.empty()) {
        return std::nullopt;
    }

    server_address out;
    out.port = default_port;
    std::string_view port_part;
    if (url.front() == '[') {
        const auto close = url.find(']');
        if (close == std::string_view::npos || close == 1) return std::nullopt;
        out.host = std::string(url.substr(1, close - 1));
        auto rest = url.substr(close + 1);
        if (!rest.empty()) {
            if (rest.front() != ':') return std::nullopt;
            port_part = rest.substr(1);
        }
    } else {
        const auto colon = url.find(':');
        if (colon != std::string_view::npos && url.find(':', colon + 1) != std::string_view::npos) {
            out.host = std::string(url); // bare IPv6 address, no port
        } else if (colon != std::string_view::npos) {
            out.host = std::string(url.substr(0, colon));
            port_part = url.substr(colon + 1);
        } else {
            out.host = std::string(url);
        }
    }
    if (out.host.empty()) {
        return std::nullopt;
    }
    if (!port_part.empty()) {
        unsigned port = 0;
        auto [ptr, ec] = std::from_chars(port_part.data(), port_part.data() + port_part.size(), port);
        if (ec != std::errc{} || ptr != port_part.data() + port_part.size() || port == 0 ||
            port > 65535) {
            return std::nullopt;
        }
        out.port = static_cast<uint16_t>(port);
    }
    return out;
}

inline std::string generate_inbox() {
    static const std::string prefix = "_INBOX." + random_inbox_token() + ".";
    static std::atomic<uint64_t> counter{0};
    return prefix + std::to_string(counter.fetch_add(1, std::memory_order_relaxed));
}

// Serialize headers to NATS format: "NATS/1.0\r\nKey: Value\r\n...\r\n"
inline std::string serialize_headers(const headers_t& headers) {
    std::string result(protocol::nats_hdr_line);
    for (const auto& [key, value] : headers) {
        result += key;
        result += ": ";
        result += value;
        result += "\r\n";
    }
    result += "\r\n";  // Empty line terminates headers
    return result;
}

// Serialize headers into existing buffer (avoids allocation)
inline void serialize_headers_to(std::string& out, const headers_t& headers) {
    out.clear();
    out += protocol::nats_hdr_line;
    for (const auto& [key, value] : headers) {
        out += key;
        out += ": ";
        out += value;
        out += "\r\n";
    }
    out += "\r\n";
}

// Byte length serialize_headers_to() would produce, without building the
// string - used where only the size is needed (e.g. a max_payload check
// ahead of the real serialize), so a header-bearing publish doesn't pay for
// building the wire buffer twice. Must stay in exact sync with
// serialize_headers_to()'s format.
inline std::size_t headers_wire_size(const headers_t& headers) {
    std::size_t size = protocol::nats_hdr_line.size();
    for (const auto& [key, value] : headers) {
        size += key.size() + 2 /* ": " */ + value.size() + 2 /* "\r\n" */;
    }
    size += 2;  // trailing "\r\n"
    return size;
}

// Splits a header block's first line, "NATS/1.0[ <code>[ <description>]]", into code and
// description (both empty for a plain "NATS/1.0"). NATS carries status - 404 No Messages,
// 408 Request Timeout, 503 No Responders, 100 Idle Heartbeat / FlowControl Request - only
// there, never as a header; the parsers below surface it as "Status" and "Description" entries
// (the convention other NATS clients use), ahead of the real headers.
inline std::pair<string_view, string_view> split_status_line(string_view line) {
    constexpr string_view version = "NATS/1.0";
    if (!line.starts_with(version)) {
        return {};
    }
    auto rest = line.substr(version.size());
    while (!rest.empty() && rest.front() == ' ') rest.remove_prefix(1);
    const auto space = rest.find(' ');
    auto code = rest.substr(0, space);
    string_view description;
    if (space != string_view::npos) {
        description = rest.substr(space + 1);
        while (!description.empty() && description.front() == ' ') description.remove_prefix(1);
        while (!description.empty() && description.back() == ' ') description.remove_suffix(1);
    }
    return {code, description};
}

// Status code of a parsed header block (see split_status_line), or 0 if it has none.
template <class Headers>
int status_code_of(const Headers& headers) {
    for (const auto& [key, value] : headers) {
        if (key == "Status") {
            int code = 0;
            const string_view v(value);
            std::from_chars(v.data(), v.data() + v.size(), code);
            return code;
        }
    }
    return 0;
}

template <class Headers>
string_view status_description_of(const Headers& headers) {
    for (const auto& [key, value] : headers) {
        if (key == "Description") {
            return string_view(value);
        }
    }
    return {};
}

// Parse headers from NATS format using StringZilla for SIMD-accelerated search
inline headers_t parse_headers(string_view data) {
    namespace sz = ashvardanian::stringzilla;
    headers_t headers;

    sz::string_view sz_data(data.data(), data.size());
    constexpr sz::string_view crlf("\r\n", 2);
    constexpr char colon = ':';

    auto pos = sz_data.find(crlf);
    if (pos == sz::string_view::npos) return headers;
    if (auto [code, description] = split_status_line(string_view(sz_data.data(), pos));
        !code.empty()) {
        headers.emplace_back("Status", std::string(code));
        if (!description.empty()) {
            headers.emplace_back("Description", std::string(description));
        }
    }
    sz_data = sz_data.substr(pos + 2);

    // Parse each header line until empty line
    while (!sz_data.empty() && sz_data != crlf) {
        pos = sz_data.find(crlf);
        if (pos == sz::string_view::npos) break;

        auto line = sz_data.substr(0, pos);
        sz_data = sz_data.substr(pos + 2);

        if (line.empty()) break;  // Empty line = end of headers

        auto colon_pos = line.find(colon);
        if (colon_pos != sz::string_view::npos) {
            auto key = line.substr(0, colon_pos);
            auto value = line.substr(colon_pos + 1);
            // Trim leading space from value
            if (!value.empty() && value[0] == ' ') {
                value = value.substr(1);
            }
            headers.emplace_back(std::string(key.data(), key.size()),
                                 std::string(value.data(), value.size()));
        }
    }
    return headers;
}

// Parse headers without copying using StringZilla - returns string_views into original data
// WARNING: Returned views are only valid as long as the input data is valid!
// This is the implementation function called by lazy_headers_view
inline headers_view_t parse_headers_view_impl(string_view data) {
    namespace sz = ashvardanian::stringzilla;
    headers_view_t headers;

    sz::string_view sz_data(data.data(), data.size());
    constexpr sz::string_view crlf("\r\n", 2);
    constexpr char colon = ':';

    auto pos = sz_data.find(crlf);
    if (pos == sz::string_view::npos) return headers;
    if (auto [code, description] = split_status_line(string_view(sz_data.data(), pos));
        !code.empty()) {
        headers.emplace_back(string_view("Status"), code);
        if (!description.empty()) {
            headers.emplace_back(string_view("Description"), description);
        }
    }
    sz_data = sz_data.substr(pos + 2);

    // Parse each header line until empty line
    while (!sz_data.empty() && sz_data != crlf) {
        pos = sz_data.find(crlf);
        if (pos == sz::string_view::npos) break;

        auto line = sz_data.substr(0, pos);
        sz_data = sz_data.substr(pos + 2);

        if (line.empty()) break;

        auto colon_pos = line.find(colon);
        if (colon_pos != sz::string_view::npos) {
            auto key = line.substr(0, colon_pos);
            auto value = line.substr(colon_pos + 1);
            if (!value.empty() && value[0] == ' ') {
                value = value.substr(1);
            }
            // Convert sz::string_view to std::string_view
            headers.emplace_back(string_view(key.data(), key.size()),
                                 string_view(value.data(), value.size()));
        }
    }
    return headers;
}

using asio::awaitable;
using asio::use_awaitable;
using asio::ip::tcp;
using string_view = std::string_view;
using raw_socket = asio::ip::tcp::socket;
using ssl_socket = asio::ssl::stream<asio::ip::tcp::socket>;

template <class Socket>
auto& get_lowest_layer(Socket& s) {
    if constexpr (requires { s.lowest_layer(); }) {
        return s.lowest_layer();
    } else {
        return s;
    }
}

template <typename T>
concept SslSocketType = std::same_as<T, ssl_socket>;

template <typename T>
concept RawSocketType = std::same_as<T, raw_socket>;

template <class Socket>
struct uni_socket {
    using socket_type = Socket;
    using endpoint_type = tcp::endpoint;
    using executor_type = typename Socket::executor_type;

    uni_socket(aio& io, ssl::context& ctx) requires SslSocketType<Socket> : m_socket(io, ctx) {}

    uni_socket(aio& io) requires RawSocketType<Socket> : m_socket(io) {}

    uni_socket(const uni_socket&) = delete;
    uni_socket& operator=(const uni_socket&) = delete;
    uni_socket(uni_socket&&) = default;
    uni_socket& operator=(uni_socket&&) = default;

    asio::awaitable<void> async_connect(const endpoint_type& endpoint);
    asio::awaitable<void> async_handshake();
    asio::awaitable<void> async_shutdown();

    template <class Buf, class Separator>
    asio::awaitable<void> async_read_until(Buf& buf, const Separator& separator) {
        co_await asio::async_read_until(m_socket, buf, separator);
    }

    // Reads one CRLF-terminated line from beneath any TLS layer - the server's INFO, which NATS
    // sends in plaintext before the client starts the TLS handshake.
    template <class Buf>
    asio::awaitable<void> async_read_until_raw(Buf& buf) {
        if constexpr (requires { m_socket.next_layer(); }) {
            co_await asio::async_read_until(m_socket.next_layer(), buf, std::string(protocol::crlf),
                                            asio::use_awaitable);
        } else {
            co_await asio::async_read_until(m_socket, buf, std::string(protocol::crlf),
                                            asio::use_awaitable);
        }
    }

    template <class Buf, class Transfer>
    asio::awaitable<void> async_read(Buf& buf, const Transfer& completion) {
        co_await asio::async_read(m_socket, buf, completion);
    }

    template <class Buf, class Transfer>
    asio::awaitable<void> async_write(const Buf& buf, const Transfer& completion) {
        co_await asio::async_write(m_socket, buf, completion);
    }

    template <typename MutableBufferSequence, typename CompletionToken>
    auto async_read_some(const MutableBufferSequence& buffers, CompletionToken&& token) {
        return m_socket.async_read_some(buffers, std::forward<CompletionToken>(token));
    }

    template <typename ConstBufferSequence, typename CompletionToken>
    auto async_write_some(const ConstBufferSequence& buffers, CompletionToken&& token) {
        return m_socket.async_write_some(buffers, std::forward<CompletionToken>(token));
    }

    void close(asio::error_code& ec);
    void close() {
        asio::error_code ec;
        close(ec);
    }

    bool is_open() const;

    void cancel(asio::error_code& ec) {
        lowest_layer().cancel(ec);
    }

    void cancel() {
        asio::error_code ec;
        cancel(ec);
    }

    bool is_connected() const {
        if (!is_open())
            return false;
        asio::error_code ec;
        lowest_layer().remote_endpoint(ec);
        return !ec;
    }

    void shutdown(asio::socket_base::shutdown_type what, asio::error_code& ec) {
        lowest_layer().shutdown(what, ec);
    }

    void shutdown(asio::socket_base::shutdown_type what) {
        asio::error_code ec;
        shutdown(what, ec);
        if (ec)
            throw asio::system_error(ec);
    }

    void bind(const endpoint_type& endpoint, asio::error_code& ec) {
        lowest_layer().bind(endpoint, ec);
    }

    void bind(const endpoint_type& endpoint) {
        asio::error_code ec;
        bind(endpoint, ec);
        if (ec)
            throw asio::system_error(ec);
    }

    void non_blocking(bool mode, asio::error_code& ec) {
        lowest_layer().non_blocking(mode, ec);
    }

    void non_blocking(bool mode) {
        asio::error_code ec;
        non_blocking(mode, ec);
        if (ec)
            throw asio::system_error(ec);
    }

    std::size_t available(asio::error_code& ec) const {
        return lowest_layer().available(ec);
    }

    std::size_t available() const {
        return lowest_layer().available();
    }

    auto native_handle() {
        return lowest_layer().native_handle();
    }

    endpoint_type remote_endpoint(asio::error_code& ec) const {
        return lowest_layer().remote_endpoint(ec);
    }

    endpoint_type remote_endpoint() const {
        return lowest_layer().remote_endpoint();
    }

    endpoint_type local_endpoint(asio::error_code& ec) const {
        return lowest_layer().local_endpoint(ec);
    }

    endpoint_type local_endpoint() const {
        return lowest_layer().local_endpoint();
    }

    template <typename Option>
    void set_option(const Option& option, asio::error_code& ec) {
        lowest_layer().set_option(option, ec);
    }

    template <typename Option>
    void set_option(const Option& option) {
        asio::error_code ec;
        set_option(option, ec);
        if (ec)
            throw asio::system_error(ec);
    }

    template <typename Option>
    void get_option(Option& option, asio::error_code& ec) const {
        lowest_layer().get_option(option, ec);
    }

    template <typename Option>
    void get_option(Option& option) const {
        lowest_layer().get_option(option);
    }

    Socket& socket() {
        return m_socket;
    }
    const Socket& socket() const {
        return m_socket;
    }

    auto& lowest_layer() {
        return get_lowest_layer(m_socket);
    }
    const auto& lowest_layer() const {
        return get_lowest_layer(m_socket);
    }

    executor_type get_executor() {
        return lowest_layer().get_executor();
    }

private:
    Socket m_socket;
};

// Specializations for raw_socket
template <>
inline void uni_socket<raw_socket>::close(asio::error_code& ec) {
    // asio's close(ec) also returns ec by value (deprecated transitional API); it's the same value already in ec.
    ec = m_socket.close(ec);
}

template <>
inline bool uni_socket<raw_socket>::is_open() const {
    return m_socket.is_open();
}

template <>
inline asio::awaitable<void> uni_socket<raw_socket>::async_handshake() {
    co_return; // No-op for raw socket
}

template <>
inline asio::awaitable<void> uni_socket<raw_socket>::async_shutdown() {
    co_return; // No-op for raw socket
}

template <>
inline asio::awaitable<void> uni_socket<raw_socket>::async_connect(const endpoint_type& endpoint) {
    co_await m_socket.async_connect(endpoint);
    co_return;
}

// Specializations for ssl_socket
template <>
inline void uni_socket<ssl_socket>::close(asio::error_code& ec) {
    // asio's close(ec) also returns ec by value (deprecated transitional API); it's the same value already in ec.
    ec = m_socket.lowest_layer().close(ec);
}

template <>
inline bool uni_socket<ssl_socket>::is_open() const {
    return m_socket.lowest_layer().is_open();
}

template <>
inline asio::awaitable<void> uni_socket<ssl_socket>::async_handshake() {
    co_await m_socket.async_handshake(ssl::stream_base::client);
    co_return;
}

template <>
inline asio::awaitable<void> uni_socket<ssl_socket>::async_shutdown() {
    co_await m_socket.async_shutdown();
    co_return;
}

template <>
inline asio::awaitable<void> uni_socket<ssl_socket>::async_connect(const endpoint_type& endpoint) {
    co_await m_socket.lowest_layer().async_connect(endpoint);
    co_return;
}

struct parser_observer {
    virtual ~parser_observer() = default;
    virtual asio::awaitable<void> on_ping() = 0;
    virtual asio::awaitable<void> on_pong() = 0;
    virtual asio::awaitable<void> on_ok() = 0;
    virtual asio::awaitable<void> on_error(string_view err) = 0;
    virtual asio::awaitable<void> on_info(string_view info) = 0;
    virtual asio::awaitable<void> on_message(string_view subject, string_view sid,
                                             optional<string_view> reply_to, std::size_t n) = 0;
    // HMSG: message with headers
    virtual asio::awaitable<void> on_hmessage(string_view subject, string_view sid,
                                              optional<string_view> reply_to,
                                              std::size_t header_len, std::size_t total_len) = 0;
    virtual asio::awaitable<void> consumed(std::size_t n) = 0;
};

struct protocol_parser {
    static asio::awaitable<status> parse_header(std::string& header, std::istream& is,
                                                parser_observer& observer,
                                                std::size_t max_payload = 0) {
        if (!std::getline(is, header)) {
            co_return status(error_code::protocol_error);
        }

        if (header.size() < 3) {
            co_return status(error_code::invalid_header);
        }

        if (header.back() != '\r') {
            co_return status(error_code::protocol_error);
        }

        header.pop_back();
        auto v = string_view(header);

        if (v.empty()) {
            co_return status(error_code::protocol_error);
        }

        switch (v[0]) {
            case 'H': // HMSG
                if (v.starts_with(protocol::op_hmsg) && v.size() > protocol::op_hmsg.size() && v[protocol::op_hmsg.size()] == ' ') {
                    auto info = v.substr(protocol::op_hmsg.size() + 1);
                    auto results = split_sv(info, protocol::delim);

                    // HMSG subject sid [reply] hdr_len total_len
                    if (results.size() < 4 || results.size() > 5) {
                        co_return status(error_code::invalid_message);
                    }

                    bool has_reply = results.size() == 5;
                    std::size_t hdr_idx = has_reply ? 3 : 2;
                    std::size_t total_idx = has_reply ? 4 : 3;
                    std::size_t hdr_len = 0, total_len = 0;

                    if (!parse_int(results[hdr_idx], hdr_len) ||
                        !parse_int(results[total_idx], total_len)) {
                        co_return status(error_code::parse_error);
                    }

                    if (hdr_len > total_len || !valid_wire_size(total_len, max_payload)) {
                        co_return status(error_code::invalid_message);
                    }

                    if (has_reply) {
                        co_await observer.on_hmessage(results[0], results[1], results[2], hdr_len, total_len);
                    } else {
                        co_await observer.on_hmessage(results[0], results[1], optional<string_view>(), hdr_len, total_len);
                    }

                    co_await observer.consumed(total_len + 2);
                    co_return status();
                }
                break;

            case 'M': // MSG
                if (v.starts_with(protocol::op_msg) && v.size() > protocol::op_msg.size() && v[protocol::op_msg.size()] == ' ') {
                    auto info = v.substr(protocol::op_msg.size() + 1);
                    auto results = split_sv(info, protocol::delim);

                    if (results.size() < 3 || results.size() > 4) {
                        co_return status(error_code::invalid_message);
                    }

                    bool reply_to = results.size() == 4;
                    std::size_t bytes_id = reply_to ? 3 : 2;
                    std::size_t bytes_n = 0;

                    if (!parse_int(results[bytes_id], bytes_n)) {
                        co_return status(error_code::parse_error);
                    }

                    if (!valid_wire_size(bytes_n, max_payload)) {
                        co_return status(error_code::invalid_message);
                    }

                    if (reply_to) {
                        co_await observer.on_message(results[0], results[1], results[2], bytes_n);
                    } else {
                        co_await observer.on_message(results[0], results[1],
                                                     optional<string_view>(), bytes_n);
                    }

                    co_await observer.consumed(bytes_n + 2);
                    co_return status();
                }
                break;

            case 'I': // INFO
                if (has_optional_argument(v, protocol::op_info)) {
                    auto info_msg = (v.size() > protocol::op_info.size()) ? v.substr(protocol::op_info.size() + 1) : string_view{};
                    co_await observer.on_info(info_msg);
                    co_return status();
                }
                break;

            case 'P': // PING, PONG
                if (v == protocol::op_ping) {
                    co_await observer.on_ping();
                    co_return status();
                } else if (v == protocol::op_pong) {
                    co_await observer.on_pong();
                    co_return status();
                }
                break;

            case '+': // +OK
                if (v == protocol::op_ok) {
                    co_await observer.on_ok();
                    co_return status();
                }
                break;

            case '-': // -ERR
                if (has_optional_argument(v, protocol::op_err)) {
                    auto err_msg = (v.size() > protocol::op_err.size()) ? v.substr(protocol::op_err.size() + 1) : string_view{};
                    co_await observer.on_error(err_msg);
                    co_return status();
                }
                break;
        }

        co_return status(error_code::invalid_message);
    }

private:
    static bool has_optional_argument(string_view value, string_view command) {
        return value == command ||
               (value.size() > command.size() && value.starts_with(command) &&
                value[command.size()] == ' ');
    }

    // The connection uses signed buffer-delta arithmetic and appends CRLF.
    static bool valid_wire_size(std::size_t payload_len, std::size_t max_payload) {
        constexpr std::size_t max_signed =
            static_cast<std::size_t>(std::numeric_limits<std::ptrdiff_t>::max());
        return (max_payload == 0 || payload_len <= max_payload) &&
               payload_len <= std::numeric_limits<std::size_t>::max() - 2 &&
               payload_len <= max_signed - 2;
    }

public:

    // SIMD-accelerated string splitting using StringZilla
    static std::vector<string_view> split_sv(string_view str, string_view delims = " ") {
        std::vector<string_view> output;
        output.reserve(4); // Typical NATS headers have 3-4 tokens

        namespace sz = ashvardanian::stringzilla;
        sz::string_view sz_str(str.data(), str.size());
        sz::string_view sz_delim(delims.data(), delims.size());

        // Use StringZilla's SIMD-accelerated split - returns iterable range
        for (auto part : sz_str.split(sz_delim)) {
            if (!part.empty()) {
                output.emplace_back(part.data(), part.size());
            }
        }

        return output;
    }
};

class subscription : public isubscription {
public:
    subscription(uint64_t sid, const on_message_cb& cb, std::string resubscribe_command,
                 uint32_t max_msgs = 0)
        : m_cancel(false), m_cb(cb), m_sid(sid),
          m_resubscribe_command(std::move(resubscribe_command)),
          m_max_messages(max_msgs), m_message_count(0) {}

    // Constructor with headers callback for JetStream messages
    subscription(uint64_t sid, const on_message_with_headers_cb& headers_cb,
                 std::string resubscribe_command, uint32_t max_msgs = 0)
        : m_cancel(false), m_headers_cb(headers_cb), m_sid(sid),
          m_resubscribe_command(std::move(resubscribe_command)),
          m_max_messages(max_msgs), m_message_count(0) {}

    // Constructor with zero-copy callback (references internal buffers)
    subscription(uint64_t sid, const on_message_zero_copy_cb& zero_copy_cb,
                 std::string resubscribe_command, uint32_t max_msgs = 0)
        : m_cancel(false), m_zero_copy_cb(zero_copy_cb), m_sid(sid),
          m_resubscribe_command(std::move(resubscribe_command)),
          m_max_messages(max_msgs), m_message_count(0) {}

    subscription(const subscription&) = delete;
    subscription& operator=(const subscription&) = delete;

    void cancel() noexcept override {
        m_cancel.store(true);
    }

    [[nodiscard]] uint64_t sid() noexcept override {
        return m_sid;
    }

    [[nodiscard]] uint32_t max_messages() const noexcept override {
        return m_max_messages;
    }

    [[nodiscard]] uint32_t message_count() const noexcept override {
        return m_message_count.load();
    }

    [[nodiscard]] bool is_cancelled() const noexcept {
        return m_cancel.load();
    }

    [[nodiscard]] const on_message_cb& callback() const noexcept {
        return m_cb;
    }

    [[nodiscard]] bool has_headers_callback() const noexcept {
        return m_headers_cb != nullptr;
    }

    [[nodiscard]] const on_message_with_headers_cb& headers_callback() const noexcept {
        return m_headers_cb;
    }

    [[nodiscard]] bool has_zero_copy_callback() const noexcept {
        return m_zero_copy_cb != nullptr;
    }

    [[nodiscard]] const on_message_zero_copy_cb& zero_copy_callback() const noexcept {
        return m_zero_copy_cb;
    }

    [[nodiscard]] const std::string& resubscribe_command() const noexcept {
        return m_resubscribe_command;
    }

    // Increment message count and return true if should auto-unsubscribe
    [[nodiscard]] bool increment_and_check() noexcept {
        if (m_max_messages == 0) {
            return false;  // Unlimited
        }
        uint32_t count = ++m_message_count;
        return count >= m_max_messages;
    }

private:
    std::atomic<bool> m_cancel;
    on_message_cb m_cb;
    on_message_with_headers_cb m_headers_cb;
    on_message_zero_copy_cb m_zero_copy_cb;
    uint64_t m_sid;
    std::string m_resubscribe_command;
    uint32_t m_max_messages;
    std::atomic<uint32_t> m_message_count;
};

using subscription_sptr = std::shared_ptr<subscription>;

// Forward declaration
template <class SocketType>
class connection;

// JetStream subscription implementation
template <class SocketType>
class js_subscription : public ijs_subscription {
public:
    js_subscription(connection<SocketType>* conn, const js_consumer_info& info,
                    isubscription_sptr underlying_sub)
        : m_conn(conn), m_info(info), m_underlying_sub(std::move(underlying_sub)),
          m_active(true) {}

    js_subscription(const js_subscription&) = delete;
    js_subscription& operator=(const js_subscription&) = delete;

    [[nodiscard]] const js_consumer_info& info() const noexcept override {
        return m_info;
    }

    void stop() noexcept override {
        m_active = false;
        if (m_underlying_sub) {
            m_underlying_sub->cancel();
        }
    }

    [[nodiscard]] bool is_active() const noexcept override {
        return m_active.load();
    }

    [[nodiscard]] asio::awaitable<status> ack(const js_message& msg) override {
        return send_ack(msg, "+ACK");
    }

    [[nodiscard]] asio::awaitable<status> ack(const js_message_view& msg) override {
        return send_ack(msg, "+ACK");
    }

    [[nodiscard]] asio::awaitable<status> ack_batch(
        const std::vector<js_message>& messages) override {
        return send_ack_batch(messages, "+ACK");
    }

    [[nodiscard]] asio::awaitable<status> nak(const js_message& msg,
                                               std::chrono::milliseconds delay) override {
        if (delay.count() > 0) {
            // NAK with delay in nanoseconds
            auto delay_ns = delay.count() * 1000000LL;
            return send_ack(msg, fmt::format("-NAK {{\"delay\":{}}}", delay_ns));
        }
        return send_ack(msg, "-NAK");
    }

    [[nodiscard]] asio::awaitable<status> nak(const js_message_view& msg,
                                               std::chrono::milliseconds delay) override {
        if (delay.count() > 0) {
            auto delay_ns = delay.count() * 1000000LL;
            return send_ack(msg, fmt::format("-NAK {{\"delay\":{}}}", delay_ns));
        }
        return send_ack(msg, "-NAK");
    }

    [[nodiscard]] asio::awaitable<status> in_progress(const js_message& msg) override {
        return send_ack(msg, "+WPI");  // Work in Progress
    }

    [[nodiscard]] asio::awaitable<status> in_progress(const js_message_view& msg) override {
        return send_ack(msg, "+WPI");
    }

    [[nodiscard]] asio::awaitable<status> term(const js_message& msg) override {
        return send_ack(msg, "+TERM");
    }

    [[nodiscard]] asio::awaitable<status> term(const js_message_view& msg) override {
        return send_ack(msg, "+TERM");
    }

private:
    // ack_body is taken by value (not string_view): callers such as nak() build it
    // from a temporary (fmt::format), which would otherwise dangle across the
    // coroutine's suspension points. Taking it by value moves it into the
    // coroutine frame, which stays alive for the coroutine's full lifetime.
    asio::awaitable<status> send_ack(const js_message& msg, std::string ack_body);
    // js_message_view's reply_to is a string_view into the connection's read
    // buffer, valid only until the delivering on_hmessage() call returns -
    // callers must co_await this (and so this whole ack) before returning
    // from their zero-copy callback, same contract as js_message_view itself.
    asio::awaitable<status> send_ack(const js_message_view& msg, std::string ack_body);
    asio::awaitable<status> send_ack_batch(const std::vector<js_message>& messages,
                                           std::string_view ack_body);

    connection<SocketType>* m_conn;
    js_consumer_info m_info;
    isubscription_sptr m_underlying_sub;
    std::atomic<bool> m_active;
};

template <class SocketType>
using js_subscription_sptr = std::shared_ptr<js_subscription<SocketType>>;

// KV watcher implementation
template <class SocketType>
class kv_watcher : public ikv_watcher {
public:
    kv_watcher(const std::string& bucket, const std::string& key_filter,
               isubscription_sptr underlying_sub)
        : m_bucket(bucket), m_key_filter(key_filter),
          m_underlying_sub(std::move(underlying_sub)), m_active(true) {}

    kv_watcher(const kv_watcher&) = delete;
    kv_watcher& operator=(const kv_watcher&) = delete;

    void stop() noexcept override {
        m_active = false;
        if (m_underlying_sub) {
            m_underlying_sub->cancel();
        }
    }

    [[nodiscard]] bool is_active() const noexcept override {
        return m_active.load();
    }

    [[nodiscard]] const std::string& bucket() const noexcept override {
        return m_bucket;
    }

    [[nodiscard]] const std::string& key_filter() const noexcept override {
        return m_key_filter;
    }

private:
    std::string m_bucket;
    std::string m_key_filter;
    isubscription_sptr m_underlying_sub;
    std::atomic<bool> m_active;
};

template <class SocketType>
using kv_watcher_sptr = std::shared_ptr<kv_watcher<SocketType>>;

// Validate KV key - returns error message if invalid, empty string if valid
inline std::string validate_kv_key(string_view key) {
    if (key.empty()) {
        return "key cannot be empty";
    }

    for (char c : key) {
        if (c == ' ' || c == '\t' || c == '\r' || c == '\n') {
            return fmt::format("key contains invalid whitespace character: '{}'", key);
        }
        if (c == '*') {
            return fmt::format("key contains invalid wildcard '*': '{}'", key);
        }
        if (c == '>') {
            return fmt::format("key contains invalid wildcard '>': '{}'", key);
        }
    }

    return {};  // Valid
}

// Validate a KV key *pattern* (for kv_keys' wildcard-listing overload) --
// same as validate_kv_key but `*`/`>` are legal here since they're the whole
// point: a caller passing a pattern wants NATS subject wildcard matching,
// not a literal key lookup.
inline std::string validate_kv_pattern(string_view pattern) {
    if (pattern.empty()) {
        return "pattern cannot be empty";
    }

    for (char c : pattern) {
        if (c == ' ' || c == '\t' || c == '\r' || c == '\n') {
            return fmt::format("pattern contains invalid whitespace character: '{}'", pattern);
        }
    }

    return {};  // Valid
}

// Validate KV bucket name
inline std::string validate_kv_bucket(string_view bucket) {
    if (bucket.empty()) {
        return "bucket name cannot be empty";
    }

    for (char c : bucket) {
        if (c == ' ' || c == '\t' || c == '\r' || c == '\n') {
            return fmt::format("bucket name contains invalid whitespace: '{}'", bucket);
        }
        if (c == '.' || c == '*' || c == '>') {
            return fmt::format("bucket name contains invalid character '{}': '{}'", c, bucket);
        }
    }

    return {};  // Valid
}

// Helper to parse KV entry from a message
inline kv_entry parse_kv_entry_from_message(const message& msg, string_view bucket) {
    kv_entry entry;
    entry.bucket = std::string(bucket);
    entry.value.assign(msg.payload.begin(), msg.payload.end());
    entry.op = kv_entry::operation::put;

    // Extract key from subject: $KV.{bucket}.{key}
    // Subject format: $KV.bucket.key or $KV.bucket.key.with.dots
    std::string prefix = subjects::kv_prefix(bucket);
    if (msg.subject.size() > prefix.size() && msg.subject.substr(0, prefix.size()) == prefix) {
        entry.key = msg.subject.substr(prefix.size());
    }

    // Revision/timestamp: nats-server does not attach Nats-Sequence/
    // Nats-Time-Stamp headers to ordinary consumer deliveries (only to
    // JetStream Direct Get responses, which kv_get_impl uses) - the reply-to
    // subject is the always-present carrier for a push-consumer delivery
    // like kv_watch's, so parse it from there first. See
    // parse_js_message_metadata's comment for the exact subject shape.
    if (msg.reply_to && msg.reply_to->rfind("$JS.ACK.", 0) == 0) {
        auto tokens = protocol_parser::split_sv(*msg.reply_to, ".");
        std::size_t base = 0;
        if (tokens.size() == 9) {
            base = 2;
        } else if (tokens.size() == 12) {
            base = 4;
        }
        if (base != 0) {
            parse_int(tokens[base + 3], entry.revision);
            uint64_t ts_ns = 0;
            if (parse_int(tokens[base + 5], ts_ns)) {
                entry.created = std::chrono::system_clock::time_point(
                    std::chrono::duration_cast<std::chrono::system_clock::duration>(std::chrono::nanoseconds(ts_ns)));
            }
        }
    }

    // KV-Operation is set by the publishing client at publish time, so
    // unlike Nats-Sequence/Nats-Time-Stamp it's part of the stored message
    // and does arrive in msg.headers on redelivery. Nats-Sequence/
    // Nats-Time-Stamp headers, if ever present (e.g. a future server version
    // or an intermediary that adds them), take precedence over the
    // subject-derived values above since they're the more explicit source.
    for (const auto& [key, value] : msg.headers) {
        if (key == "Nats-Sequence") {
            parse_int(value, entry.revision);
        } else if (key == "Nats-Time-Stamp") {
            entry.created = fast_parse_timestamp(value);
        } else if (key == "KV-Operation") {
            if (value == "DEL") {
                entry.op = kv_entry::operation::del;
            } else if (value == "PURGE") {
                entry.op = kv_entry::operation::purge;
            }
        }
    }

    return entry;
}

// Helper to parse JetStream message metadata from headers
inline js_message parse_js_message_metadata(const message& msg) {
    js_message js_msg;
    js_msg.msg = msg;

    // Primary metadata source: the JetStream ACK reply-to subject. nats-server
    // does not attach Nats-* metadata headers to ordinary consumer deliveries
    // (verified against nats-server 2.14.3: push-consumer messages arrive with
    // zero headers) - the reply-to subject is the actual, always-present carrier:
    //   no domain:   $JS.ACK.<stream>.<consumer>.<delivered>.<sseq>.<cseq>.<tm_ns>.<pending>
    //   with domain: $JS.ACK.<domain>.<accthash>.<stream>.<consumer>.<delivered>.<sseq>.<cseq>.<tm_ns>.<pending>.<token>
    // Stream/consumer/domain names can't contain '.', so this split is unambiguous.
    if (msg.reply_to && msg.reply_to->rfind("$JS.ACK.", 0) == 0) {
        auto tokens = protocol_parser::split_sv(*msg.reply_to, ".");
        std::size_t base = 0;
        if (tokens.size() == 9) {
            base = 2;
        } else if (tokens.size() == 12) {
            base = 4;
        }
        if (base != 0) {
            js_msg.stream = std::string(tokens[base]);
            js_msg.consumer = std::string(tokens[base + 1]);
            parse_int(tokens[base + 2], js_msg.num_delivered);
            parse_int(tokens[base + 3], js_msg.stream_sequence);
            parse_int(tokens[base + 4], js_msg.consumer_sequence);
            uint64_t ts_ns = 0;
            if (parse_int(tokens[base + 5], ts_ns)) {
                js_msg.timestamp = std::chrono::system_clock::time_point(
                    std::chrono::duration_cast<std::chrono::system_clock::duration>(
                        std::chrono::nanoseconds(ts_ns)));
            }
            parse_int(tokens[base + 6], js_msg.num_pending);
        }
    }

    // Nats-* headers, if ever present (e.g. a future server version or an
    // intermediary that adds them), take precedence over the subject-derived
    // values above since they're the more explicit source.
    for (const auto& [key, value] : msg.headers) {
        if (key == "Nats-Stream") {
            js_msg.stream = value;
        } else if (key == "Nats-Consumer") {
            js_msg.consumer = value;
        } else if (key == "Nats-Sequence") {
            // Format: "stream_seq consumer_seq"
            auto space_pos = value.find(' ');
            if (space_pos != std::string::npos) {
                parse_int(string_view(value.data(), space_pos), js_msg.stream_sequence);
                parse_int(string_view(value.data() + space_pos + 1, value.size() - space_pos - 1), js_msg.consumer_sequence);
            }
        } else if (key == "Nats-Num-Delivered") {
            parse_int(value, js_msg.num_delivered);
        } else if (key == "Nats-Num-Pending") {
            parse_int(value, js_msg.num_pending);
        } else if (key == "Nats-Time-Stamp") {
            js_msg.timestamp = fast_parse_timestamp(value);
        }
    }

    return js_msg;
}

// View-based counterpart of parse_js_message_metadata: same parsing logic,
// but stream/consumer become string_views (into the reply-to subject, or
// into the wire buffer for the Nats-* header fallback) instead of owned
// std::strings, and the header loop is skipped entirely via has_data() when
// there are no headers to look at (the common case - see the comment above).
inline js_message_view parse_js_message_metadata_view(const message_view& msg) {
    js_message_view js_msg;
    js_msg.msg = msg;

    if (msg.reply_to && msg.reply_to->rfind("$JS.ACK.", 0) == 0) {
        auto tokens = protocol_parser::split_sv(*msg.reply_to, ".");
        std::size_t base = 0;
        if (tokens.size() == 9) {
            base = 2;
        } else if (tokens.size() == 12) {
            base = 4;
        }
        if (base != 0) {
            js_msg.stream = tokens[base];
            js_msg.consumer = tokens[base + 1];
            parse_int(tokens[base + 2], js_msg.num_delivered);
            parse_int(tokens[base + 3], js_msg.stream_sequence);
            parse_int(tokens[base + 4], js_msg.consumer_sequence);
            uint64_t ts_ns = 0;
            if (parse_int(tokens[base + 5], ts_ns)) {
                js_msg.timestamp = std::chrono::system_clock::time_point(
                    std::chrono::duration_cast<std::chrono::system_clock::duration>(
                        std::chrono::nanoseconds(ts_ns)));
            }
            parse_int(tokens[base + 6], js_msg.num_pending);
        }
    }

    // Nats-* headers, if ever present, take precedence - see
    // parse_js_message_metadata's comment. has_data() avoids even the lazy
    // parse when there's nothing to look at.
    if (msg.headers.has_data()) {
        for (const auto& [key, value] : msg.headers) {
            if (key == "Nats-Stream") {
                js_msg.stream = value;
            } else if (key == "Nats-Consumer") {
                js_msg.consumer = value;
            } else if (key == "Nats-Sequence") {
                auto space_pos = value.find(' ');
                if (space_pos != string_view::npos) {
                    parse_int(value.substr(0, space_pos), js_msg.stream_sequence);
                    parse_int(value.substr(space_pos + 1), js_msg.consumer_sequence);
                }
            } else if (key == "Nats-Num-Delivered") {
                parse_int(value, js_msg.num_delivered);
            } else if (key == "Nats-Num-Pending") {
                parse_int(value, js_msg.num_pending);
            } else if (key == "Nats-Time-Stamp") {
                js_msg.timestamp = fast_parse_timestamp(value);
            }
        }
    }

    return js_msg;
}

// Helper to convert enum to string using magic_enum
// Strips trailing underscore for C++ keyword workarounds (explicit_, new_)
template<typename E>
inline std::string enum_to_nats_string(E value) {
    auto name = magic_enum::enum_name(value);
    std::string result(name);
    // Strip trailing underscore (used for C++ keywords like explicit_, new_)
    if (!result.empty() && result.back() == '_') {
        result.pop_back();
    }
    return result;
}

// Convenience aliases for JetStream enums
inline std::string js_ack_policy_to_string(js_ack_policy policy) {
    return enum_to_nats_string(policy);
}

inline std::string js_replay_policy_to_string(js_replay_policy policy) {
    return enum_to_nats_string(policy);
}

inline std::string js_deliver_policy_to_string(js_deliver_policy policy) {
    return enum_to_nats_string(policy);
}

template <class SocketType>
class connection : public iconnection, public parser_observer,
                   public std::enable_shared_from_this<connection<SocketType>> {
public:
    connection(aio& io, const on_connected_cb& connected_cb,
               const on_disconnected_cb& disconnected_cb, const on_error_cb& error_cb,
               const std::shared_ptr<ssl::context>& ctx)
        : m_sid(0), m_max_payload(0), m_io(io), m_strand(asio::make_strand(io)),
          m_reconnect_timer(io), m_ping_timer(io), m_flush_timer(io),
          m_is_connected(false), m_stop_flag(false),
          m_connected_cb(connected_cb), m_disconnected_cb(disconnected_cb), m_error_cb(error_cb),
          m_ssl_ctx(ctx), m_socket(io, *ctx.get()) {}

    connection(aio& io, const on_connected_cb& connected_cb,
               const on_disconnected_cb& disconnected_cb, const on_error_cb& error_cb)
        : m_sid(0), m_max_payload(0), m_io(io), m_strand(asio::make_strand(io)),
          m_reconnect_timer(io), m_ping_timer(io), m_flush_timer(io),
          m_is_connected(false), m_stop_flag(false),
          m_connected_cb(connected_cb), m_disconnected_cb(disconnected_cb), m_error_cb(error_cb),
          m_socket(io) {}

    connection(const connection&) = delete;
    connection& operator=(const connection&) = delete;

    virtual void start(const connect_config& conf) override {
        auto self = this->shared_from_this();
        asio::co_spawn(
            m_strand, [self, conf]() -> awaitable<void> { co_await self->run(conf); },
            asio::detached);
    }

    [[nodiscard]] virtual std::string connected_server() const override {
        std::lock_guard<std::mutex> lock(m_connected_server_mutex);
        return m_connected_server;
    }

    void add_server(server_address server) {
        for (const auto& known : m_servers) {
            if (known.host == server.host && known.port == server.port) {
                return;
            }
        }
        m_servers.push_back(std::move(server));
    }

    virtual void stop() noexcept override {
        m_stop_flag.store(true, std::memory_order_release);
        try {
            if (auto self = this->weak_from_this().lock()) {
                asio::dispatch(m_strand, [self] { self->stop_on_strand(); });
            }
        } catch (...) {
            // The stop flag is already visible; avoid throwing from noexcept shutdown.
        }
    }
    [[nodiscard]] virtual bool is_connected() noexcept override {
        return m_is_connected;
    }

    // Get connection statistics
    [[nodiscard]] virtual const connection_stats& stats() const noexcept override {
        return m_stats;
    }

    // Check if connection is draining
    [[nodiscard]] virtual bool is_draining() const noexcept override {
        return m_draining.load(std::memory_order_acquire);
    }

    // Get circuit breaker stats
    [[nodiscard]] virtual const circuit_breaker_stats& circuit_breaker() const noexcept override {
        return m_circuit_breaker.stats();
    }

    // Reset circuit breaker to closed state
    virtual void reset_circuit_breaker() noexcept override {
        m_circuit_breaker.reset();
    }

    // Graceful drain - stops accepting new operations, flushes pending writes
    virtual asio::awaitable<status> drain(
        std::chrono::milliseconds timeout = std::chrono::milliseconds(30000)) override {

        if (!m_strand.running_in_this_thread()) {
            auto self = this->shared_from_this();
            co_return co_await asio::co_spawn(
                m_strand,
                [self, timeout]() -> asio::awaitable<status> {
                    co_return co_await self->drain(timeout);
                },
                asio::use_awaitable);
        }

        if (!m_is_connected) {
            co_return status(error_code::not_connected);
        }

        // Mark as draining - new publishes will be rejected
        m_draining.store(true, std::memory_order_release);

        asio::steady_timer timer(co_await asio::this_coro::executor);
        auto deadline = std::chrono::steady_clock::now() + timeout;

        // 1. Flush any pending write queue data
        if (!m_write_queue.empty()) {
            auto flush_status = co_await flush();
            if (flush_status.failed()) {
                m_draining.store(false, std::memory_order_release);
                co_return flush_status;
            }
        }

        // 2. Wait for outstanding JetStream publish acknowledgments while the
        // ACK router subscription is still active.
        while (!m_js_ack_waiters.empty()) {
            auto now = std::chrono::steady_clock::now();
            if (now >= deadline) {
                m_draining.store(false, std::memory_order_release);
                co_return status(error_code::timeout, "drain timeout waiting for acknowledgments");
            }

            timer.expires_after(std::min(
                std::chrono::milliseconds(5),
                std::chrono::duration_cast<std::chrono::milliseconds>(deadline - now)));
            auto wait_ec_result = co_await timer.async_wait(asio::as_tuple(asio::use_awaitable));
            auto& [wait_ec] = wait_ec_result;
            if (wait_ec && wait_ec != asio::error::operation_aborted) {
                m_draining.store(false, std::memory_order_release);
                co_return status(wait_ec.message());
            }
        }

        // 3. Unsubscribe all subscriptions.
        std::vector<isubscription_sptr> subs_to_remove;
        {
            std::lock_guard<std::mutex> lock(m_subs_mutex);
            for (auto& [sid, sub] : m_subs) {
                subs_to_remove.push_back(sub);
            }
        }

        for (auto& sub : subs_to_remove) {
            auto now = std::chrono::steady_clock::now();
            if (now >= deadline) {
                m_draining.store(false, std::memory_order_release);
                co_return status(error_code::timeout, "drain timeout during unsubscribe");
            }
            auto unsubscribe_status = co_await unsubscribe_impl(sub);
            if (unsubscribe_status.failed()) {
                m_draining.store(false, std::memory_order_release);
                co_return unsubscribe_status;
            }
        }

        // 4. Final flush to ensure all unsubscribe commands are sent.
        if (!m_write_queue.empty()) {
            auto flush_status = co_await flush();
            if (flush_status.failed()) {
                m_draining.store(false, std::memory_order_release);
                co_return flush_status;
            }
        }

        // 5. Cancel pending I/O and close the socket before reporting success.
        stop_on_strand();

        m_draining.store(false, std::memory_order_release);
        co_return status();
    }

    virtual asio::awaitable<status> publish(string_view subject, std::span<const char> payload,
                                            optional<string_view> reply_to) override {
        if (!m_strand.running_in_this_thread()) {
            auto subject_copy = capture_arg(subject);
            auto payload_copy = capture_arg(payload);
            auto reply_to_copy = capture_arg(reply_to);

            co_return co_await asio::co_spawn(
                m_strand,
                [this, subject_copy = std::move(subject_copy), payload_copy,
                 reply_to_copy = std::move(reply_to_copy)]() -> asio::awaitable<status> {
                    co_return co_await publish(restore_arg(subject_copy), restore_arg(payload_copy),
                                                restore_arg(reply_to_copy));
                },
                asio::use_awaitable);
        }

        // Record start time for latency tracking
        auto start_time = std::chrono::steady_clock::now();

        // If not connected, try offline queue
        if (!m_is_connected) {
            if (m_offline_queue && m_offline_queue->enqueue(subject, payload, {}, reply_to)) {
                m_stats.offline_queued.fetch_add(1, std::memory_order_relaxed);
                co_return status();  // Queued for later delivery
            }
            m_stats.offline_dropped.fetch_add(1, std::memory_order_relaxed);
            co_return status(error_code::not_connected);
        }

        if (m_draining.load(std::memory_order_acquire)) {
            co_return status(error_code::connection_closed, "connection is draining");
        }

        // Check circuit breaker
        if (!m_circuit_breaker.allow_request()) {
            co_return status(error_code::operation_failed, "circuit breaker is open");
        }

        const auto max_payload = m_max_payload.load(std::memory_order_acquire);
        if (max_payload > 0 && payload.size() > max_payload) {
            co_return status(error_code::message_too_large);
        }

        // Publish with retry logic
        auto result = co_await publish_with_retry(subject, payload, reply_to);

        // Record latency
        auto end_time = std::chrono::steady_clock::now();
        auto latency_us = std::chrono::duration_cast<std::chrono::microseconds>(end_time - start_time).count();
        m_stats.record_latency(static_cast<uint64_t>(latency_us));

        co_return result;
    }

    // Internal publish implementation without retry/offline queue (for draining and internal use)
    asio::awaitable<status> publish_impl(string_view subject, std::span<const char> payload,
                                         optional<string_view> reply_to) {
        if (!m_is_connected) {
            co_return status(error_code::not_connected);
        }

        // Use pooled buffers to reduce allocations
        pooled_const_buffer_vector buffers(m_pools.buffer_vectors);
        pooled_string header(m_pools.strings);

        if (reply_to.has_value()) {
            *header = fmt::format(fmt::runtime(protocol::pub_fmt), subject, reply_to.value(), payload.size());
        } else {
            *header = fmt::format(fmt::runtime(protocol::pub_no_reply_fmt), subject, payload.size());
        }

        buffers->emplace_back(asio::buffer(header->data(), header->size()));
        buffers->emplace_back(asio::buffer(payload.data(), payload.size()));
        buffers->emplace_back(asio::buffer(protocol::crlf.data(), protocol::crlf.size()));

        size_t total_bytes = header->size() + payload.size() + protocol::crlf.size();

        auto write_status = co_await guarded_socket_write(*buffers, "publish");
        if (write_status.failed()) {
            record_write_failure(write_status);
            co_return write_status;
        }

        // Record success for circuit breaker
        m_circuit_breaker.record_success();

        // Update stats
        m_stats.msgs_sent.fetch_add(1, std::memory_order_relaxed);
        m_stats.bytes_sent.fetch_add(total_bytes, std::memory_order_relaxed);

        co_return status();
    }

    // Publish with exponential backoff retry
    asio::awaitable<status> publish_with_retry(string_view subject, std::span<const char> payload,
                                               optional<string_view> reply_to) {
        uint32_t attempts = 0;
        uint32_t delay_ms = m_publish_retry_initial_ms;

        while (true) {
            auto result = co_await publish_impl(subject, payload, reply_to);

            if (result.ok()) {
                co_return result;
            }

            // Don't retry if disabled or we've exhausted attempts
            if (m_publish_retry_max == 0 || attempts >= m_publish_retry_max) {
                if (attempts > 0) {
                    m_stats.publish_retry_failures.fetch_add(1, std::memory_order_relaxed);
                }
                co_return result;
            }

            // Don't retry for non-retryable errors
            if (result.code() == error_code::message_too_large ||
                result.code() == error_code::invalid_subject ||
                result.code() == error_code::permission_denied) {
                co_return result;
            }

            // Not connected - try offline queue instead of retrying
            if (result.code() == error_code::not_connected) {
                if (m_offline_queue && m_offline_queue->enqueue(subject, payload, {}, reply_to)) {
                    m_stats.offline_queued.fetch_add(1, std::memory_order_relaxed);
                    co_return status();
                }
                m_stats.offline_dropped.fetch_add(1, std::memory_order_relaxed);
                co_return result;
            }

            attempts++;
            m_stats.publish_retries.fetch_add(1, std::memory_order_relaxed);

            // Wait before retry with exponential backoff
            asio::steady_timer timer(co_await asio::this_coro::executor);
            timer.expires_after(std::chrono::milliseconds(delay_ms));
            co_await timer.async_wait(asio::use_awaitable);

            // Exponential backoff
            delay_ms = std::min(
                static_cast<uint32_t>(delay_ms * m_publish_retry_multiplier),
                m_publish_retry_max_ms);
        }
    }

    // Write pre-formatted NATS protocol data directly
    virtual asio::awaitable<status> write_raw(std::span<const char> data) override {
        if (!m_strand.running_in_this_thread()) {
            auto data_copy = capture_arg(data);
            co_return co_await asio::co_spawn(
                m_strand,
                [this, data_copy]() -> asio::awaitable<status> {
                    co_return co_await write_raw(restore_arg(data_copy));
                },
                asio::use_awaitable);
        }

        if (!m_is_connected) {
            co_return status(error_code::not_connected);
        }

        auto write_status =
            co_await guarded_socket_write(asio::buffer(data.data(), data.size()), "write_raw");
        if (write_status.failed()) {
            co_return write_status;
        }

        co_return status();
    }

    // Write multiple buffers using scatter-gather I/O (writev)
    virtual asio::awaitable<status> write_raw_iov(
        std::span<const std::span<const char>> buffers) override {
        if (!m_strand.running_in_this_thread()) {
            auto copied_buffers = std::make_shared<std::vector<std::string>>();
            copied_buffers->reserve(buffers.size());
            for (const auto& buf : buffers) {
                copied_buffers->emplace_back(buf.data(), buf.size());
            }

            co_return co_await asio::co_spawn(
                m_strand,
                [this, copied_buffers]() -> asio::awaitable<status> {
                    std::vector<std::span<const char>> spans;
                    spans.reserve(copied_buffers->size());
                    for (const auto& b : *copied_buffers) {
                        spans.emplace_back(b.data(), b.size());
                    }
                    co_return co_await write_raw_iov(spans);
                },
                asio::use_awaitable);
        }

        if (!m_is_connected) {
            co_return status(error_code::not_connected);
        }

        if (buffers.empty()) {
            co_return status();
        }

        // Convert spans to ASIO buffers for scatter-gather write
        std::vector<asio::const_buffer> asio_buffers;
        asio_buffers.reserve(buffers.size());
        for (const auto& buf : buffers) {
            asio_buffers.emplace_back(asio::buffer(buf.data(), buf.size()));
        }

        auto write_status = co_await guarded_socket_write(asio_buffers, "write_raw_iov");
        if (write_status.failed()) {
            co_return write_status;
        }

        co_return status();
    }

    // =========================================================================
    // Write Coalescing Implementation
    // =========================================================================

    // Queue a publish for batched sending (fire-and-forget)
    virtual status publish_queued(string_view subject, std::span<const char> payload,
                                  optional<string_view> reply_to = {}) override {
        if (!m_is_connected) {
            return status(error_code::not_connected);
        }

        if (m_draining.load(std::memory_order_acquire)) {
            return status(error_code::connection_closed, "connection is draining");
        }

        const auto max_payload = m_max_payload.load(std::memory_order_acquire);
        if (max_payload > 0 && payload.size() > max_payload) {
            return status(error_code::message_too_large);
        }

        // Format the complete NATS message with manual appends to avoid fmt overhead
        std::string msg;
        msg.reserve(subject.size() + payload.size() + (reply_to ? reply_to->size() : 0) + 32);
        msg.append("PUB ");
        msg.append(subject.data(), subject.size());
        msg.push_back(' ');
        if (reply_to.has_value() && !reply_to->empty()) {
            msg.append(reply_to->data(), reply_to->size());
            msg.push_back(' ');
        }

        char size_buf[32];
        auto [size_end, size_ec] =
            std::to_chars(size_buf, size_buf + sizeof(size_buf), payload.size());
        if (size_ec != std::errc{}) {
            return status(error_code::operation_failed, "failed to format payload size");
        }
        msg.append(size_buf, static_cast<std::size_t>(size_end - size_buf));
        msg.append("\r\n", 2);
        msg.append(payload.data(), payload.size());
        msg.append("\r\n", 2);

        // Enqueue the message
        if (!m_write_queue.enqueue(std::move(msg))) {
            return status(error_code::operation_failed, "write queue full");
        }

        // If buffer crossed high watermark, flush immediately instead of waiting
        // for timer tick. This is the fast path for high-throughput publishing.
        if (m_write_queue.should_flush() &&
            !m_flush_running.load(std::memory_order_acquire) &&
            !m_immediate_flush_running.exchange(true, std::memory_order_acq_rel)) {
            auto self = this->shared_from_this();
            asio::co_spawn(
                m_strand,
                [self]() -> asio::awaitable<void> {
                    (void)co_await self->flush();
                    self->m_immediate_flush_running.store(false, std::memory_order_release);
                    co_return;
                },
                asio::detached);
        }

        // Start auto-flush coroutine if not running and interval > 0
        if (m_write_queue.flush_interval().count() > 0 &&
            !m_flush_running.exchange(true, std::memory_order_acq_rel)) {
            auto self = this->shared_from_this();
            asio::co_spawn(
                m_strand,
                [self]() -> asio::awaitable<void> { co_await self->auto_flush_loop(); },
                asio::detached);
        }

        return status();
    }

    // Flush the write queue - sends all queued messages in a single write
    virtual asio::awaitable<status> flush() override {
        if (!m_strand.running_in_this_thread()) {
            co_return co_await asio::co_spawn(
                m_strand, [this]() -> asio::awaitable<status> { co_return co_await flush(); },
                asio::use_awaitable);
        }

        if (!m_is_connected) {
            co_return status(error_code::not_connected);
        }

        if (m_write_queue.empty()) {
            co_return status();
        }

        // Dequeue all pending messages
        std::string batch;
        batch.reserve(m_write_queue.pending_bytes() + 256);
        m_write_queue.dequeue_all(batch);

        if (batch.empty()) {
            co_return status();
        }

        // Write all messages in a single syscall
        co_return co_await guarded_socket_write(asio::buffer(batch), "flush");
    }

    // Configure write coalescing behavior
    virtual void set_write_coalescing(std::chrono::microseconds flush_interval,
                                      size_t max_pending_bytes) override {
        m_write_queue.set_flush_interval(flush_interval);
        m_write_queue.set_max_pending_bytes(max_pending_bytes);
    }

    // Get number of bytes currently queued for writing
    [[nodiscard]] virtual size_t pending_bytes() const noexcept override {
        return m_write_queue.pending_bytes();
    }

    // =========================================================================
    // Backpressure Implementation
    // =========================================================================

    // Check if backpressure is currently active
    [[nodiscard]] virtual bool is_backpressure_active() const noexcept override {
        return m_write_queue.pending_bytes() > m_backpressure_high_watermark;
    }

    // Wait until pending bytes drop below low watermark or timeout expires
    virtual asio::awaitable<status> wait_for_drain(
        std::chrono::milliseconds max_wait) override {
        if (!m_is_connected) {
            co_return status(error_code::not_connected);
        }

        // Already below low watermark - no need to wait
        if (m_write_queue.pending_bytes() <= m_backpressure_low_watermark) {
            co_return status();
        }

        auto deadline = std::chrono::steady_clock::now() + max_wait;
        asio::steady_timer timer(co_await asio::this_coro::executor);

        while (m_write_queue.pending_bytes() > m_backpressure_low_watermark) {
            auto now = std::chrono::steady_clock::now();
            if (now >= deadline) {
                co_return status(error_code::timeout, "backpressure drain timeout");
            }

            if (!m_is_connected) {
                co_return status(error_code::not_connected);
            }

            // Poll every 1ms
            timer.expires_after(std::chrono::milliseconds(1));
            co_await timer.async_wait(asio::use_awaitable);
        }

        co_return status();
    }

    // Publish with backpressure - waits for buffer space before publishing
    virtual asio::awaitable<status> publish_with_backpressure(
        string_view subject, std::span<const char> payload,
        optional<string_view> reply_to,
        std::chrono::milliseconds max_wait) override {

        // If above high watermark, wait for drain
        if (m_write_queue.pending_bytes() > m_backpressure_high_watermark) {
            auto drain_status = co_await wait_for_drain(max_wait);
            if (drain_status.failed()) {
                co_return drain_status;
            }
        }

        // Now publish normally
        co_return co_await publish(subject, payload, reply_to);
    }

    virtual asio::awaitable<status> unsubscribe(const isubscription_sptr& p) override {
        if (!m_strand.running_in_this_thread()) {
            auto sub = p;
            co_return co_await asio::co_spawn(
                m_strand,
                [this, sub]() -> asio::awaitable<status> { co_return co_await unsubscribe(sub); },
                asio::use_awaitable);
        }

        co_return co_await unsubscribe_impl(p);
    }

    virtual asio::awaitable<std::pair<isubscription_sptr, status>>
    subscribe(string_view subject, on_message_cb cb, subscribe_options opts = {}) override {
        if (!m_strand.running_in_this_thread()) {
            auto subject_copy = std::string(subject);
            auto cb_copy = std::move(cb);
            co_return co_await asio::co_spawn(
                m_strand,
                [this, subject_copy = std::move(subject_copy), cb = std::move(cb_copy),
                 opts]() mutable -> asio::awaitable<std::pair<isubscription_sptr, status>> {
                    co_return co_await subscribe(subject_copy, std::move(cb), opts);
                },
                asio::use_awaitable);
        }

        if (!m_is_connected) {
            co_return std::pair<isubscription_sptr, status>{isubscription_sptr(),
                                                            status(error_code::not_connected)};
        }

        auto sid = next_sid();
        std::string payload = opts.queue_group.has_value()
                                  ? fmt::format(fmt::runtime(protocol::sub_fmt), subject, opts.queue_group.value(), sid)
                                  : fmt::format(fmt::runtime(protocol::sub_fmt), subject, "", sid);

        auto write_status = co_await guarded_socket_write(asio::buffer(payload), "subscribe");
        if (write_status.failed()) {
            co_return std::pair<isubscription_sptr, status>{isubscription_sptr(),
                                                            write_status};
        }

        auto sub = std::make_shared<subscription>(sid, cb, payload, opts.max_messages);
        {
            std::lock_guard<std::mutex> lock(m_subs_mutex);
            m_subs.emplace(sid, sub);
        }

        co_return std::pair<isubscription_sptr, status>{sub, status()};
    }

    // Subscribe with headers callback (for JetStream HMSG messages)
    virtual asio::awaitable<std::pair<isubscription_sptr, status>>
    subscribe(string_view subject, on_message_with_headers_cb cb, subscribe_options opts = {}) override {
        if (!m_strand.running_in_this_thread()) {
            auto subject_copy = std::string(subject);
            auto cb_copy = std::move(cb);
            co_return co_await asio::co_spawn(
                m_strand,
                [this, subject_copy = std::move(subject_copy), cb = std::move(cb_copy),
                 opts]() mutable -> asio::awaitable<std::pair<isubscription_sptr, status>> {
                    co_return co_await subscribe(subject_copy, std::move(cb), opts);
                },
                asio::use_awaitable);
        }

        if (!m_is_connected) {
            co_return std::pair<isubscription_sptr, status>{isubscription_sptr(),
                                                            status(error_code::not_connected)};
        }

        auto sid = next_sid();
        std::string payload = opts.queue_group.has_value()
                                  ? fmt::format(fmt::runtime(protocol::sub_fmt), subject, opts.queue_group.value(), sid)
                                  : fmt::format(fmt::runtime(protocol::sub_fmt), subject, "", sid);

        auto write_status =
            co_await guarded_socket_write(asio::buffer(payload), "subscribe_headers");
        if (write_status.failed()) {
            co_return std::pair<isubscription_sptr, status>{isubscription_sptr(),
                                                            write_status};
        }

        auto sub = std::make_shared<subscription>(sid, cb, payload, opts.max_messages);
        {
            std::lock_guard<std::mutex> lock(m_subs_mutex);
            m_subs.emplace(sid, sub);
        }

        co_return std::pair<isubscription_sptr, status>{sub, status()};
    }

    // Zero-copy subscribe - callback receives references to internal buffers
    virtual asio::awaitable<std::pair<isubscription_sptr, status>>
    subscribe(string_view subject, on_message_zero_copy_cb cb, subscribe_options opts = {}) override {
        if (!m_strand.running_in_this_thread()) {
            auto subject_copy = std::string(subject);
            auto cb_copy = std::move(cb);
            co_return co_await asio::co_spawn(
                m_strand,
                [this, subject_copy = std::move(subject_copy), cb = std::move(cb_copy),
                 opts]() mutable -> asio::awaitable<std::pair<isubscription_sptr, status>> {
                    co_return co_await subscribe(subject_copy, std::move(cb), opts);
                },
                asio::use_awaitable);
        }

        if (!m_is_connected) {
            co_return std::pair<isubscription_sptr, status>{isubscription_sptr(),
                                                            status(error_code::not_connected)};
        }

        auto sid = next_sid();
        std::string payload = opts.queue_group.has_value()
                                  ? fmt::format(fmt::runtime(protocol::sub_fmt), subject, opts.queue_group.value(), sid)
                                  : fmt::format(fmt::runtime(protocol::sub_fmt), subject, "", sid);

        auto write_status =
            co_await guarded_socket_write(asio::buffer(payload), "subscribe_zero_copy");
        if (write_status.failed()) {
            co_return std::pair<isubscription_sptr, status>{isubscription_sptr(),
                                                            write_status};
        }

        auto sub = std::make_shared<subscription>(sid, cb, payload, opts.max_messages);
        {
            std::lock_guard<std::mutex> lock(m_subs_mutex);
            m_subs.emplace(sid, sub);
        }

        co_return std::pair<isubscription_sptr, status>{sub, status()};
    }

    // Publish with headers (HPUB)
    virtual asio::awaitable<status> publish(string_view subject, std::span<const char> payload,
                                            const headers_t& headers,
                                            optional<string_view> reply_to = {}) override {
        if (!m_strand.running_in_this_thread()) {
            auto subject_copy = capture_arg(subject);
            auto payload_copy = capture_arg(payload);
            auto headers_copy = headers;
            auto reply_to_copy = capture_arg(reply_to);

            co_return co_await asio::co_spawn(
                m_strand,
                [this, subject_copy = std::move(subject_copy), payload_copy,
                 headers_copy = std::move(headers_copy),
                 reply_to_copy = std::move(reply_to_copy)]() -> asio::awaitable<status> {
                    co_return co_await publish(restore_arg(subject_copy), restore_arg(payload_copy),
                                                headers_copy, restore_arg(reply_to_copy));
                },
                asio::use_awaitable);
        }

        // Record start time for latency tracking
        auto start_time = std::chrono::steady_clock::now();

        // If not connected, try offline queue
        if (!m_is_connected) {
            if (m_offline_queue && m_offline_queue->enqueue(subject, payload, headers, reply_to)) {
                m_stats.offline_queued.fetch_add(1, std::memory_order_relaxed);
                co_return status();  // Queued for later delivery
            }
            m_stats.offline_dropped.fetch_add(1, std::memory_order_relaxed);
            co_return status(error_code::not_connected);
        }

        if (m_draining.load(std::memory_order_acquire)) {
            co_return status(error_code::connection_closed, "connection is draining");
        }

        // Check circuit breaker
        if (!m_circuit_breaker.allow_request()) {
            co_return status(error_code::operation_failed, "circuit breaker is open");
        }

        // Check payload size early. publish_impl() (below, via
        // publish_with_retry_headers()) builds the real header buffer for
        // the wire write - sizing it here too, via serialize_headers_to(),
        // would serialize the same headers twice per publish for no reason;
        // headers_wire_size() gets the same length without building the
        // string.
        std::size_t total_len = headers_wire_size(headers) + payload.size();

        const auto max_payload = m_max_payload.load(std::memory_order_acquire);
        if (max_payload > 0 && total_len > max_payload) {
            co_return status(error_code::message_too_large);
        }

        // Publish with retry logic
        auto result = co_await publish_with_retry_headers(subject, payload, headers, reply_to);

        // Record latency
        auto end_time = std::chrono::steady_clock::now();
        auto latency_us = std::chrono::duration_cast<std::chrono::microseconds>(end_time - start_time).count();
        m_stats.record_latency(static_cast<uint64_t>(latency_us));

        co_return result;
    }

    // Internal publish with headers implementation without retry/offline queue
    asio::awaitable<status> publish_impl(string_view subject, std::span<const char> payload,
                                         const headers_t& headers,
                                         optional<string_view> reply_to) {
        if (!m_is_connected) {
            co_return status(error_code::not_connected);
        }

        // Use pooled buffers
        pooled_string hdr_data(m_pools.large_strings);
        serialize_headers_to(*hdr_data, headers);
        std::size_t hdr_len = hdr_data->size();
        std::size_t total_len = hdr_len + payload.size();

        const auto max_payload = m_max_payload.load(std::memory_order_acquire);
        if (max_payload > 0 && total_len > max_payload) {
            co_return status(error_code::message_too_large);
        }

        pooled_const_buffer_vector buffers(m_pools.buffer_vectors);
        pooled_string cmd(m_pools.strings);

        if (reply_to.has_value()) {
            *cmd = fmt::format(fmt::runtime(protocol::hpub_fmt), subject, reply_to.value(), hdr_len, total_len);
        } else {
            *cmd = fmt::format(fmt::runtime(protocol::hpub_no_reply_fmt), subject, hdr_len, total_len);
        }

        buffers->emplace_back(asio::buffer(cmd->data(), cmd->size()));
        buffers->emplace_back(asio::buffer(hdr_data->data(), hdr_data->size()));
        buffers->emplace_back(asio::buffer(payload.data(), payload.size()));
        buffers->emplace_back(asio::buffer(protocol::crlf.data(), protocol::crlf.size()));

        size_t bytes_sent = cmd->size() + hdr_data->size() + payload.size() + protocol::crlf.size();

        auto write_status = co_await guarded_socket_write(*buffers, "publish_headers");
        if (write_status.failed()) {
            record_write_failure(write_status);
            co_return write_status;
        }

        m_circuit_breaker.record_success();
        m_stats.msgs_sent.fetch_add(1, std::memory_order_relaxed);
        m_stats.bytes_sent.fetch_add(bytes_sent, std::memory_order_relaxed);

        co_return status();
    }

    // Publish with headers with exponential backoff retry
    asio::awaitable<status> publish_with_retry_headers(string_view subject, std::span<const char> payload,
                                                       const headers_t& headers,
                                                       optional<string_view> reply_to) {
        uint32_t attempts = 0;
        uint32_t delay_ms = m_publish_retry_initial_ms;

        while (true) {
            auto result = co_await publish_impl(subject, payload, headers, reply_to);

            if (result.ok()) {
                co_return result;
            }

            // Don't retry if disabled or we've exhausted attempts
            if (m_publish_retry_max == 0 || attempts >= m_publish_retry_max) {
                if (attempts > 0) {
                    m_stats.publish_retry_failures.fetch_add(1, std::memory_order_relaxed);
                }
                co_return result;
            }

            // Don't retry for non-retryable errors
            if (result.code() == error_code::message_too_large ||
                result.code() == error_code::invalid_subject ||
                result.code() == error_code::permission_denied) {
                co_return result;
            }

            // Not connected - try offline queue instead of retrying
            if (result.code() == error_code::not_connected) {
                if (m_offline_queue && m_offline_queue->enqueue(subject, payload, headers, reply_to)) {
                    m_stats.offline_queued.fetch_add(1, std::memory_order_relaxed);
                    co_return status();
                }
                m_stats.offline_dropped.fetch_add(1, std::memory_order_relaxed);
                co_return result;
            }

            attempts++;
            m_stats.publish_retries.fetch_add(1, std::memory_order_relaxed);

            // Wait before retry with exponential backoff
            asio::steady_timer timer(co_await asio::this_coro::executor);
            timer.expires_after(std::chrono::milliseconds(delay_ms));
            co_await timer.async_wait(asio::use_awaitable);

            // Exponential backoff
            delay_ms = std::min(
                static_cast<uint32_t>(delay_ms * m_publish_retry_multiplier),
                m_publish_retry_max_ms);
        }
    }

    // Request-reply pattern
    virtual asio::awaitable<std::pair<message, status>> request(
        string_view subject, std::span<const char> payload,
        std::chrono::milliseconds timeout) override {
        co_return co_await request_impl(subject, payload, {}, timeout);
    }

    // Request-reply with headers
    virtual asio::awaitable<std::pair<message, status>> request(
        string_view subject, std::span<const char> payload, const headers_t& headers,
        std::chrono::milliseconds timeout) override {
        co_return co_await request_impl(subject, payload, headers, timeout);
    }

    // JetStream publish
    virtual asio::awaitable<std::pair<js_pub_ack, status>> js_publish(
        string_view subject, std::span<const char> payload,
        std::chrono::milliseconds timeout, bool wait_for_ack) override {
        co_return co_await js_publish_impl(subject, payload, {}, timeout, wait_for_ack);
    }

    // JetStream publish with headers
    virtual asio::awaitable<std::pair<js_pub_ack, status>> js_publish(
        string_view subject, std::span<const char> payload, const headers_t& headers,
        std::chrono::milliseconds timeout, bool wait_for_ack) override {
        co_return co_await js_publish_impl(subject, payload, headers, timeout, wait_for_ack);
    }

    // JetStream fire-and-forget publish (no ack, no timeout)
    virtual asio::awaitable<status> js_publish_async(
        string_view subject, std::span<const char> payload) override {
        co_return co_await publish(subject, payload, std::nullopt);
    }

    // JetStream fire-and-forget publish with headers (no ack, no timeout)
    virtual asio::awaitable<status> js_publish_async(
        string_view subject, std::span<const char> payload, const headers_t& headers) override {
        co_return co_await publish(subject, payload, headers, std::nullopt);
    }

    // JetStream batch publish - publishes multiple messages and collects acks in parallel
    virtual asio::awaitable<js_batch_result> js_publish_batch(
        const std::vector<js_batch_message>& messages,
        std::chrono::milliseconds timeout) override {

        js_batch_result result;
        result.acks.resize(messages.size());
        result.errors.resize(messages.size());

        if (messages.empty()) {
            co_return result;
        }

        if (!m_is_connected) {
            for (size_t i = 0; i < messages.size(); ++i) {
                result.errors[i] = status(error_code::not_connected);
                result.error_count++;
            }
            co_return result;
        }

        // Shared state for collecting results
        struct batch_state {
            std::atomic<size_t> completed{0};
            std::vector<std::pair<js_pub_ack, status>> results;
            std::mutex mutex;
        };

        auto state = std::make_shared<batch_state>();
        state->results.resize(messages.size());

        // Launch all publishes concurrently
        std::vector<asio::awaitable<void>> tasks;
        tasks.reserve(messages.size());

        for (size_t i = 0; i < messages.size(); ++i) {
            auto self = this->shared_from_this();
            auto msg = messages[i];
            auto publish_task = [self, msg = std::move(msg), state, i,
                                 timeout]() -> asio::awaitable<void> {
                std::span<const char> payload_span(msg.payload.data(), msg.payload.size());

                auto ack_result = co_await self->js_publish_impl(
                    msg.subject, payload_span, msg.headers, timeout, true);
                auto& [ack, pub_status] = ack_result;

                {
                    std::lock_guard lock(state->mutex);
                    state->results[i] = {std::move(ack), std::move(pub_status)};
                }
                state->completed.fetch_add(1, std::memory_order_release);
                co_return;
            };

            asio::co_spawn(m_strand, publish_task(), asio::detached);
        }

        // Wait for all publishes to complete with timeout
        asio::steady_timer timer(co_await asio::this_coro::executor);
        auto deadline = std::chrono::steady_clock::now() + timeout;

        while (state->completed.load(std::memory_order_acquire) < messages.size()) {
            auto now = std::chrono::steady_clock::now();
            if (now >= deadline) {
                break;  // Timeout - return partial results
            }

            timer.expires_after(std::chrono::milliseconds(1));
            co_await timer.async_wait(asio::use_awaitable);
        }

        // Collect results
        {
            std::lock_guard lock(state->mutex);
            for (size_t i = 0; i < messages.size(); ++i) {
                auto& [ack, pub_status] = state->results[i];
                if (pub_status.ok()) {
                    result.acks[i] = std::move(ack);
                    result.success_count++;
                } else {
                    result.errors[i] = std::move(pub_status);
                    result.error_count++;
                }
            }
        }

        // Fill in timeout errors for incomplete publishes
        if (result.success_count + result.error_count < messages.size()) {
            for (size_t i = 0; i < messages.size(); ++i) {
                if (result.errors[i].ok() && result.acks[i].sequence == 0) {
                    result.errors[i] = status(error_code::timeout, "batch publish timeout");
                    result.error_count++;
                }
            }
        }

        co_return result;
    }

    // JetStream subscribe (push consumer)
    virtual asio::awaitable<std::pair<ijs_subscription_sptr, status>>
    js_subscribe(const js_consumer_config& config, on_js_message_cb cb) override {
        co_return co_await js_subscribe_impl(config, std::move(cb));
    }

    virtual asio::awaitable<std::pair<ijs_subscription_sptr, status>>
    js_subscribe(const js_consumer_config& config, on_js_message_zero_copy_cb cb) override {
        co_return co_await js_subscribe_impl(config, std::move(cb));
    }

    // JetStream fetch (pull consumer)
    virtual asio::awaitable<std::pair<std::vector<js_message>, status>>
    js_fetch(string_view stream, string_view consumer, uint32_t batch,
             std::chrono::milliseconds timeout) override {
        co_return co_await js_fetch_impl(stream, consumer, batch, timeout);
    }

    // Get consumer info
    virtual asio::awaitable<std::pair<nats_asio::js_consumer_info, status>>
    js_get_consumer_info(string_view stream, string_view consumer) override {
        co_return co_await js_consumer_info_impl(stream, consumer);
    }

    // Delete a consumer
    virtual asio::awaitable<status>
    js_delete_consumer(string_view stream, string_view consumer) override {
        co_return co_await js_delete_consumer_impl(stream, consumer);
    }

    // KV put
    virtual asio::awaitable<std::pair<uint64_t, status>>
    kv_put(string_view bucket, string_view key, std::span<const char> value,
           std::chrono::milliseconds timeout) override {
        co_return co_await kv_put_impl(bucket, key, value, timeout);
    }

    // KV get
    virtual asio::awaitable<std::pair<kv_entry, status>>
    kv_get(string_view bucket, string_view key,
           std::chrono::milliseconds timeout) override {
        co_return co_await kv_get_impl(bucket, key, timeout);
    }

    // KV delete
    virtual asio::awaitable<std::pair<uint64_t, status>>
    kv_delete(string_view bucket, string_view key,
              std::chrono::milliseconds timeout) override {
        co_return co_await kv_delete_impl(bucket, key, timeout);
    }

    // KV purge (delete and clear history)
    virtual asio::awaitable<std::pair<uint64_t, status>>
    kv_purge(string_view bucket, string_view key,
             std::chrono::milliseconds timeout) override {
        co_return co_await kv_purge_impl(bucket, key, timeout);
    }

    // KV create (only if key doesn't exist or was deleted)
    virtual asio::awaitable<std::pair<uint64_t, status>>
    kv_create(string_view bucket, string_view key, std::span<const char> value,
              std::chrono::milliseconds timeout) override {
        co_return co_await kv_create_impl(bucket, key, value, timeout);
    }

    // KV update (only if revision matches)
    virtual asio::awaitable<std::pair<uint64_t, status>>
    kv_update(string_view bucket, string_view key, std::span<const char> value,
              uint64_t revision, std::chrono::milliseconds timeout) override {
        co_return co_await kv_update_impl(bucket, key, value, revision, timeout);
    }

    // KV keys (list all keys in bucket)
    virtual asio::awaitable<std::pair<std::vector<std::string>, status>>
    kv_keys(string_view bucket, std::chrono::milliseconds timeout) override {
        co_return co_await kv_keys_impl(bucket, ">", timeout);
    }

    // KV keys matching a pattern (e.g. "alice.*", "alice.>")
    virtual asio::awaitable<std::pair<std::vector<std::string>, status>>
    kv_keys(string_view bucket, string_view key_pattern, std::chrono::milliseconds timeout) override {
        co_return co_await kv_keys_impl(bucket, key_pattern, timeout);
    }

    // KV history (get all revisions of a key)
    virtual asio::awaitable<std::pair<std::vector<kv_entry>, status>>
    kv_history(string_view bucket, string_view key, std::chrono::milliseconds timeout) override {
        co_return co_await kv_history_impl(bucket, key, timeout);
    }

    // KV revert (restore key to a previous revision)
    virtual asio::awaitable<std::pair<uint64_t, status>>
    kv_revert(string_view bucket, string_view key, uint64_t revision,
              std::chrono::milliseconds timeout) override {
        co_return co_await kv_revert_impl(bucket, key, revision, timeout);
    }

    // KV watch
    virtual asio::awaitable<std::pair<ikv_watcher_sptr, status>>
    kv_watch(string_view bucket, on_kv_entry_cb cb, string_view key) override {
        co_return co_await kv_watch_impl(bucket, std::move(cb), key);
    }

private:
    void stop_on_strand() noexcept {
        m_stop_flag.store(true, std::memory_order_release);
        m_is_connected.store(false, std::memory_order_release);
        asio::error_code ec;
        m_reconnect_timer.cancel(ec);
        m_ping_timer.cancel(ec);
        m_flush_timer.cancel(ec);
        m_socket.cancel(ec);
        m_socket.close(ec);

        // Every waiter is woken here and gives up (it sees m_stop_flag), so the queue is emptied
        // too. Leaving the entries in place made them stale: a woken waiter that queued itself
        // again sat behind its own dead entry, and the next hand-off popped the dead one - a lost
        // wake-up that left publishers suspended forever.
        for (auto& waiter : m_write_waiters) {
            if (waiter) {
                waiter->cancel(ec);
            }
        }
        m_write_waiters.clear();
    }

    // A write abandoned because its connection went away (connection_closed) says nothing about
    // the health of the next connection, so it doesn't count towards the circuit breaker.
    void record_write_failure(const status& s) {
        if (s.code() != error_code::connection_closed) {
            m_circuit_breaker.record_failure();
        }
    }

    // Hands the write lock to the next queued writer, if any (one at a time, to avoid a
    // thundering herd).
    void wake_next_writer() {
        while (!m_write_waiters.empty()) {
            auto waiter = m_write_waiters.front();
            m_write_waiters.pop_front();
            if (waiter) {
                waiter->cancel();
                return;
            }
        }
    }

    template <typename ConstBufferSequence>
    asio::awaitable<status> guarded_socket_write(const ConstBufferSequence& buffers,
                                                 string_view /*op_name*/) {
        if (!m_strand.running_in_this_thread()) {
            co_return status(error_code::operation_failed,
                             "guarded_socket_write must run on strand");
        }

        const uint64_t epoch = m_connection_epoch;
        while (m_write_in_progress) {
            ++m_write_contention_count;

            auto waiter = std::make_shared<asio::steady_timer>(co_await asio::this_coro::executor);
            waiter->expires_at((std::chrono::steady_clock::time_point::max)());
            m_write_waiters.push_back(waiter);

            auto wait_ec_result2 = co_await waiter->async_wait(asio::as_tuple(asio::use_awaitable));
            auto& [wait_ec] = wait_ec_result2;
            if (wait_ec && wait_ec != asio::error::operation_aborted) {
                wake_next_writer();
                co_return status(wait_ec.message());
            }
            // The connection this write was meant for is gone. Writing anyway would put it on
            // the next connection - possibly before that connection's CONNECT, or into a TLS
            // stream that hasn't finished its handshake. Pass the lock on and give up; callers
            // with retries (publish) try again on the new connection.
            if (m_stop_flag || m_connection_epoch != epoch) {
                wake_next_writer();
                co_return status(error_code::connection_closed,
                                 "connection lost while waiting to write");
            }
        }

        m_write_in_progress = true;

        auto ec_result =
            co_await asio::async_write(m_socket, buffers, asio::as_tuple(asio::use_awaitable));
        auto& [ec, bytes] = ec_result;

        m_write_in_progress = false;
        wake_next_writer();

        if (ec) {
            co_return status(ec.message());
        }

        m_write_ops.fetch_add(1, std::memory_order_relaxed);
        m_write_bytes.fetch_add(bytes, std::memory_order_relaxed);
        co_return status();
    }

    struct js_ack_wait_state {
        bool ready = false;
        js_pub_ack ack;
        status ack_status;
        std::shared_ptr<asio::steady_timer> wake_timer;
    };

    // Shared state for request-reply pattern
    struct request_state {
        std::atomic<bool> received{false};
        message response;
        // Set instead of response when the connection drops while the request is pending.
        std::optional<status> failure;
        std::shared_ptr<asio::steady_timer> wake_timer;
    };

    void fail_pending_requests(const status& s) {
        for (auto& [token, state] : m_request_waiters) {
            if (!state->received.exchange(true)) {
                state->failure = s;
                if (state->wake_timer) state->wake_timer->cancel();
            }
        }
        m_request_waiters.clear();
    }

    // One wildcard subscription, "<inbox base>.*", receives the replies to every request():
    // each request publishes with reply subject "<inbox base>.<token>" and is woken by the router
    // when that token's reply arrives. Requests used to subscribe a fresh inbox each (SUB + PUB +
    // UNSUB per request) and recycle inboxes through a pool - so a reply arriving after its
    // request had timed out reached whichever later request reused that inbox and was returned
    // as that request's answer. Tokens are never reused, so a late reply now finds no waiter and
    // is dropped. Same structure as ensure_js_ack_router(), but with a headers callback, since
    // request() returns the reply's headers.
    asio::awaitable<status> ensure_request_router() {
        while (m_request_router_setup_in_progress) {
            auto waiter = std::make_shared<asio::steady_timer>(co_await asio::this_coro::executor);
            waiter->expires_at((std::chrono::steady_clock::time_point::max)());
            m_request_router_waiters.push_back(waiter);
            auto wait_ec_result3 = co_await waiter->async_wait(asio::as_tuple(asio::use_awaitable));
            auto& [wait_ec] = wait_ec_result3;
            if (wait_ec && wait_ec != asio::error::operation_aborted) {
                co_return status(wait_ec.message());
            }
        }

        if (m_request_subscription && !m_request_inbox_base.empty()) {
            co_return status();
        }

        m_request_router_setup_in_progress = true;
        m_request_inbox_base = generate_inbox();
        std::string subject_filter = m_request_inbox_base;
        subject_filter += ".*";

        auto sub_result = co_await subscribe(
            subject_filter,
            [this](const message& msg) -> asio::awaitable<void> {
                const std::string_view prefix(m_request_inbox_base);
                const std::string_view subj(msg.subject);
                if (prefix.empty() || subj.size() <= prefix.size() + 1 ||
                    subj.substr(0, prefix.size()) != prefix || subj[prefix.size()] != '.') {
                    co_return;
                }
                uint64_t token = 0;
                if (!parse_int(subj.substr(prefix.size() + 1), token)) {
                    co_return;
                }
                auto it = m_request_waiters.find(token);
                if (it == m_request_waiters.end()) {
                    co_return; // late reply to a request that already gave up
                }
                auto state = it->second;
                m_request_waiters.erase(it);
                if (!state->received.exchange(true)) {
                    state->response = msg;
                    if (state->wake_timer) state->wake_timer->cancel();
                }
                co_return;
            });
        auto& [sub, sub_status] = sub_result;

        if (sub_status.failed()) {
            m_request_inbox_base.clear();
        } else {
            m_request_subscription = sub;
        }

        m_request_router_setup_in_progress = false;
        while (!m_request_router_waiters.empty()) {
            auto waiter = m_request_router_waiters.front();
            m_request_router_waiters.pop_front();
            if (waiter) waiter->cancel();
        }
        co_return sub_status;
    }

    status parse_js_pub_ack_payload(string_view payload_sv, js_pub_ack& ack) {
        fast_json parser;
        if (!parser.parse(payload_sv)) {
            return status(fmt::format("failed to parse pub ack: {}", parser.error()));
        }

        if (parser.contains("error")) {
            auto err_desc = parser.get_error_description();
            return status(err_desc.empty() ? "unknown JetStream error"
                                           : std::string(err_desc));
        }

        if (parser.contains("stream")) {
            ack.stream = std::string(parser.get_string("stream"));
        } else {
            ack.stream.clear();
        }
        ack.sequence = parser.get_uint("seq", 0);
        if (parser.contains("domain")) {
            ack.domain = std::string(parser.get_string("domain"));
        } else {
            ack.domain = std::nullopt;
        }
        ack.duplicate = parser.get_bool("duplicate", false);
        return status();
    }

    void fail_pending_js_ack_waiters(const status& s) {
        for (auto& [token, wait_state] : m_js_ack_waiters) {
            wait_state->ack_status = s;
            wait_state->ready = true;
            if (wait_state->wake_timer) {
                wait_state->wake_timer->cancel();
            }
        }
        m_js_ack_waiters.clear();
    }

    asio::awaitable<status> ensure_js_ack_router() {
        // If another coroutine on this strand is already (re)building the
        // router, wait for it rather than racing to reinitialize shared
        // state out from under it: subscribe() below has a co_await
        // suspension point, so two concurrent callers on the same strand
        // (e.g. from js_publish_impl invoked by different worker threads)
        // can interleave here even though the strand never runs them truly
        // in parallel. Without this, a second caller could see
        // m_js_ack_inbox_base already set by the first, clear/regenerate it,
        // and leave the first caller publishing with a reply-to subject that
        // no longer matches the subscription that ends up installed - its
        // JetStream ack is then never delivered anywhere, and it times out.
        while (m_js_ack_router_setup_in_progress) {
            auto waiter = std::make_shared<asio::steady_timer>(co_await asio::this_coro::executor);
            waiter->expires_at((std::chrono::steady_clock::time_point::max)());
            m_js_ack_router_waiters.push_back(waiter);
            auto wait_ec_result4 = co_await waiter->async_wait(asio::as_tuple(asio::use_awaitable));
            auto& [wait_ec] = wait_ec_result4;
            if (wait_ec && wait_ec != asio::error::operation_aborted) {
                co_return status(wait_ec.message());
            }
        }

        if (!m_js_ack_subscription && !m_js_ack_inbox_base.empty()) {
            m_js_ack_inbox_base.clear();
        }

        if (m_js_ack_subscription && !m_js_ack_inbox_base.empty()) {
            co_return status();
        }

        m_js_ack_router_setup_in_progress = true;
        m_js_ack_inbox_base = generate_inbox();
        std::string subject_filter = m_js_ack_inbox_base;
        subject_filter += ".*";

        auto sub_result2 = co_await subscribe(
            subject_filter,
            [this](string_view subj, optional<string_view> /*reply*/,
                   std::span<const char> data) -> asio::awaitable<void> {
                if (m_js_ack_inbox_base.empty()) {
                    co_return;
                }

                const std::string_view prefix(m_js_ack_inbox_base);
                if (subj.size() <= prefix.size() + 1 || subj.substr(0, prefix.size()) != prefix ||
                    subj[prefix.size()] != '.') {
                    co_return;
                }

                uint64_t token = 0;
                auto token_sv = subj.substr(prefix.size() + 1);
                if (!parse_int(token_sv, token)) {
                    co_return;
                }

                auto it = m_js_ack_waiters.find(token);
                if (it == m_js_ack_waiters.end()) {
                    co_return;
                }

                auto wait_state = it->second;
                m_js_ack_waiters.erase(it);

                js_pub_ack ack;
                if (data.empty()) {
                    // A real ack always has a JSON body; an empty reply is the server's
                    // "503 No Responders" status (this router takes no headers to check it):
                    // no stream captures the subject.
                    wait_state->ack_status =
                        status(error_code::no_responders, "no stream is bound to this subject");
                } else {
                    wait_state->ack_status = parse_js_pub_ack_payload(
                        string_view(data.data(), data.size()), ack);
                }
                if (wait_state->ack_status.ok()) {
                    wait_state->ack = std::move(ack);
                }
                wait_state->ready = true;
                if (wait_state->wake_timer) {
                    wait_state->wake_timer->cancel();
                }
                co_return;
            });
        auto& [sub, sub_status] = sub_result2;

        if (sub_status.failed()) {
            m_js_ack_inbox_base.clear();
        } else {
            m_js_ack_subscription = sub;
        }

        m_js_ack_router_setup_in_progress = false;
        while (!m_js_ack_router_waiters.empty()) {
            auto waiter = m_js_ack_router_waiters.front();
            m_js_ack_router_waiters.pop_front();
            if (waiter) {
                waiter->cancel();
            }
        }

        co_return sub_status;
    }

    // Request implementation
    asio::awaitable<std::pair<message, status>> request_impl(
        string_view subject, std::span<const char> payload,
        const headers_t& headers, std::chrono::milliseconds timeout) {

        // Every other public entry point (publish, subscribe, ...) redirects onto
        // m_strand before touching connection state; request_impl must too, since
        // it both mutates state->response from the strand-bound subscribe callback
        // and reads it back from this coroutine — without the redirect those two
        // sides could run on different threads with no ordering between them.
        if (!m_strand.running_in_this_thread()) {
            auto subject_copy = capture_arg(subject);
            auto payload_copy = capture_arg(payload);
            auto headers_copy = headers;

            co_return co_await asio::co_spawn(
                m_strand,
                [this, subject_copy = std::move(subject_copy), payload_copy,
                 headers_copy = std::move(headers_copy),
                 timeout]() -> asio::awaitable<std::pair<message, status>> {
                    co_return co_await request_impl(restore_arg(subject_copy),
                                                     restore_arg(payload_copy), headers_copy, timeout);
                },
                asio::use_awaitable);
        }

        if (!m_is_connected) {
            co_return std::pair<message, status>{{}, status(error_code::not_connected)};
        }

        auto router_status = co_await ensure_request_router();
        if (router_status.failed()) {
            co_return std::pair<message, status>{{}, router_status};
        }

        const uint64_t token = ++m_request_next_token;
        std::string reply_subject = m_request_inbox_base;
        reply_subject.push_back('.');
        reply_subject += std::to_string(token);

        // The timer exists before the publish, so a reply that arrives while the publish is
        // still completing cancels it and the wait below returns at once. (It used to be created
        // after the publish: such a reply was recorded, but the request still slept out its
        // whole timeout before returning it.)
        auto state = std::make_shared<request_state>();
        state->wake_timer = std::make_shared<asio::steady_timer>(co_await asio::this_coro::executor);
        state->wake_timer->expires_after(timeout);
        m_request_waiters.emplace(token, state);

        status pub_status;
        if (headers.empty()) {
            pub_status = co_await publish(subject, payload, optional<string_view>{reply_subject});
        } else {
            pub_status = co_await publish(subject, payload, headers, optional<string_view>{reply_subject});
        }
        if (pub_status.failed()) {
            m_request_waiters.erase(token);
            co_return std::pair<message, status>{{}, pub_status};
        }

        asio::error_code ec;
        if (!state->received.load()) {
            auto wait_ec_result5 = co_await state->wake_timer->async_wait(asio::as_tuple(asio::use_awaitable));
            auto& [wait_ec] = wait_ec_result5;
            ec = wait_ec;
        }

        if (!state->received.exchange(true)) {
            m_request_waiters.erase(token);
            if (ec && ec != asio::error::operation_aborted) {
                co_return std::pair<message, status>{{}, status(ec.message())};
            }
            co_return std::pair<message, status>{{}, status(error_code::request_timeout)};
        }
        if (state->failure) {
            co_return std::pair<message, status>{{}, *state->failure};
        }
        if (state->response.payload.empty() && status_code_of(state->response.headers) == 503) {
            co_return std::pair<message, status>{
                {}, status(error_code::no_responders,
                           fmt::format("no responders on subject '{}'", subject))};
        }
        co_return std::pair<message, status>{std::move(state->response), status()};
    }

    // JetStream publish implementation
    asio::awaitable<std::pair<js_pub_ack, status>> js_publish_impl(
        string_view subject, std::span<const char> payload,
        const headers_t& headers, std::chrono::milliseconds timeout, bool wait_for_ack) {

        // Fire-and-forget mode: queue writes for coalesced flushing to maximize throughput.
        // Headers are not supported by publish_queued(), so keep HPUB on the regular async path.
        if (!wait_for_ack && headers.empty()) {
            auto queued = publish_queued(subject, payload, optional<string_view>{});
            if (queued.ok()) {
                co_return std::pair<js_pub_ack, status>{{}, queued};
            }

            // Fallback to direct publish when queue is full or unavailable.
            auto direct = co_await publish(subject, payload, optional<string_view>{});
            co_return std::pair<js_pub_ack, status>{{}, direct};
        }

        if (!m_strand.running_in_this_thread()) {
            auto subject_copy = capture_arg(subject);
            auto payload_copy = capture_arg(payload);
            auto headers_copy = headers;

            co_return co_await asio::co_spawn(
                m_strand,
                [this, subject_copy = std::move(subject_copy), payload_copy,
                 headers_copy = std::move(headers_copy), timeout,
                 wait_for_ack]() -> asio::awaitable<std::pair<js_pub_ack, status>> {
                    co_return co_await js_publish_impl(
                        restore_arg(subject_copy), restore_arg(payload_copy), headers_copy,
                        timeout, wait_for_ack);
                },
                asio::use_awaitable);
        }

        // Fire-and-forget mode: just publish without waiting for reply
        if (!wait_for_ack) {
            status pub_status;
            if (headers.empty()) {
                pub_status = co_await publish(subject, payload, optional<string_view>{});
            } else {
                pub_status = co_await publish(subject, payload, headers, optional<string_view>{});
            }
            co_return std::pair<js_pub_ack, status>{{}, pub_status};
        }

        auto router_status = co_await ensure_js_ack_router();
        if (router_status.failed()) {
            co_return std::pair<js_pub_ack, status>{{}, router_status};
        }

        uint64_t token = ++m_js_ack_next_token;
        std::string reply_subject = m_js_ack_inbox_base;
        reply_subject.push_back('.');
        reply_subject += std::to_string(token);

        auto wait_state = std::make_shared<js_ack_wait_state>();
        m_js_ack_waiters.emplace(token, wait_state);

        status pub_status;
        if (headers.empty()) {
            pub_status = co_await publish(subject, payload, optional<string_view>{reply_subject});
        } else {
            pub_status = co_await publish(subject, payload, headers, optional<string_view>{reply_subject});
        }

        if (pub_status.failed()) {
            m_js_ack_waiters.erase(token);
            co_return std::pair<js_pub_ack, status>{{}, pub_status};
        }

        wait_state->wake_timer =
            std::make_shared<asio::steady_timer>(co_await asio::this_coro::executor);
        wait_state->wake_timer->expires_after(timeout);
        auto ec_result2 = co_await wait_state->wake_timer->async_wait(
            asio::as_tuple(asio::use_awaitable));
        auto& [ec] = ec_result2;

        if (!wait_state->ready) {
            auto it = m_js_ack_waiters.find(token);
            if (it != m_js_ack_waiters.end()) {
                m_js_ack_waiters.erase(token);
            }
            if (ec && ec != asio::error::operation_aborted) {
                co_return std::pair<js_pub_ack, status>{{}, status(ec.message())};
            }
            co_return std::pair<js_pub_ack, status>{
                {}, status(error_code::ack_timeout, "JetStream publish ack timeout")};
        }

        co_return std::pair<js_pub_ack, status>{std::move(wait_state->ack),
                                                std::move(wait_state->ack_status)};
    }

    // Create consumer via JetStream API
    asio::awaitable<std::pair<nats_asio::js_consumer_info, status>> create_consumer(
        const js_consumer_config& config, const std::string& deliver_subject) {

        using nlohmann::json;

        // Build consumer config JSON
        json consumer_config;
        consumer_config["deliver_subject"] = deliver_subject;
        consumer_config["ack_policy"] = js_ack_policy_to_string(config.ack);
        consumer_config["replay_policy"] = js_replay_policy_to_string(config.replay);
        consumer_config["deliver_policy"] = js_deliver_policy_to_string(config.deliver);
        consumer_config["ack_wait"] = config.ack_wait.count() * 1000000000LL;  // nanoseconds
        if (config.ack != js_ack_policy::none) {
            consumer_config["max_ack_pending"] = static_cast<int64_t>(config.max_ack_pending);
        }

        if (config.durable_name) {
            consumer_config["durable_name"] = *config.durable_name;
        }
        if (config.filter_subject) {
            consumer_config["filter_subject"] = *config.filter_subject;
        }
        if (config.deliver_group) {
            consumer_config["deliver_group"] = *config.deliver_group;
        }
        if (config.max_deliver > 0) {
            consumer_config["max_deliver"] = static_cast<int64_t>(config.max_deliver);
        }
        if (config.opt_start_seq) {
            consumer_config["opt_start_seq"] = static_cast<int64_t>(*config.opt_start_seq);
        }
        if (config.flow_control) {
            consumer_config["flow_control"] = true;
        }
        if (config.idle_heartbeat.count() > 0) {
            consumer_config["idle_heartbeat"] = config.idle_heartbeat.count() * 1000000LL;  // nanoseconds
        }

        json req;
        req["stream_name"] = config.stream;
        req["config"] = consumer_config;

        auto payload_str = req.dump();
        std::span<const char> payload(payload_str.data(), payload_str.size());

        // API subject depends on whether it's durable or ephemeral
        std::string api_subject;
        if (config.durable_name) {
            api_subject = subjects::js_consumer_durable_create(config.stream, *config.durable_name);
        } else {
            api_subject = subjects::js_consumer_create(config.stream);
        }

        auto response_result = co_await request_impl(api_subject, payload, {},
                                                            std::chrono::seconds(5));
        auto& [response, req_status] = response_result;

        if (req_status.failed()) {
            co_return std::pair<nats_asio::js_consumer_info, status>{{}, req_status};
        }

        // Parse response using simdjson
        nats_asio::js_consumer_info info;
        fast_json parser;
        string_view resp_sv(response.payload.data(), response.payload.size());

        if (!parser.parse(resp_sv)) {
            co_return std::pair<nats_asio::js_consumer_info, status>{
                {}, status(fmt::format("failed to parse consumer info: {}", parser.error()))};
        }

        if (parser.contains("error")) {
            auto err_desc = parser.get_error_description();
            auto err_code = parser.get_int("error", "err_code", 0);
            co_return std::pair<nats_asio::js_consumer_info, status>{
                {}, status(fmt::format("{} (code: {})",
                    err_desc.empty() ? "unknown JetStream error" : std::string(err_desc), err_code))};
        }

        auto stream_name = parser.get_string("stream_name");
        info.stream = stream_name.empty() ? config.stream : std::string(stream_name);
        auto name = parser.get_string("name");
        info.name = name.empty() ? config.durable_name.value_or("") : std::string(name);
        auto deliver_subj = parser.get_string("config", "deliver_subject");
        info.deliver_subject = deliver_subj.empty() ? deliver_subject : std::string(deliver_subj);
        info.delivered_stream_seq = parser.get_uint("delivered", "stream_seq", 0);
        info.delivered_consumer_seq = parser.get_uint("delivered", "consumer_seq", 0);
        info.num_pending = parser.get_uint("num_pending", 0);
        info.num_ack_pending = parser.get_uint("num_ack_pending", 0);
        info.num_redelivered = parser.get_uint("num_redelivered", 0);

        co_return std::pair<nats_asio::js_consumer_info, status>{std::move(info), status()};
    }

    // JetStream subscribe implementation (push consumer)
    asio::awaitable<std::pair<ijs_subscription_sptr, status>> js_subscribe_impl(
        const js_consumer_config& config, on_js_message_cb cb) {

        if (!m_is_connected) {
            co_return std::pair<ijs_subscription_sptr, status>{nullptr, status(error_code::not_connected)};
        }

        // Generate delivery subject if not provided
        std::string deliver_subject;
        if (config.deliver_subject) {
            deliver_subject = *config.deliver_subject;
        } else {
            deliver_subject = generate_inbox();
        }

        // Create or bind to consumer
        auto consumer_info_result = co_await create_consumer(config, deliver_subject);
        auto& [consumer_info, create_status] = consumer_info_result;
        if (create_status.failed()) {
            co_return std::pair<ijs_subscription_sptr, status>{nullptr, create_status};
        }

        // Create the JetStream subscription that will hold state
        auto js_sub = std::make_shared<js_subscription<SocketType>>(this, consumer_info, nullptr);

        // Subscribe to delivery subject using headers callback for HMSG
        on_message_with_headers_cb headers_callback =
            [js_sub, weak = this->weak_from_this(), cb = std::move(cb)](
                const message& msg) -> asio::awaitable<void> {
                if (!js_sub->is_active()) {
                    co_return;
                }

                // Status 100 is consumer control traffic, not a stream message: an idle heartbeat
                // (no reply subject) or a flow-control request, which the consumer stops
                // delivering until answered. Both used to reach the user callback as empty
                // messages, and flow control was never answered, stalling the consumer.
                if (msg.payload.empty() && status_code_of(msg.headers) == 100) {
                    if (msg.reply_to) {
                        if (auto self = weak.lock()) {
                            (void)co_await self->publish(*msg.reply_to, std::span<const char>{},
                                                         std::nullopt);
                        }
                    }
                    co_return;
                }

                // Parse JetStream metadata from headers
                auto js_msg = parse_js_message_metadata(msg);

                // Call user callback
                co_await cb(*js_sub, js_msg);
            };

        auto underlying_sub_result = co_await subscribe(
            deliver_subject,
            std::move(headers_callback),
            subscribe_options{
                .queue_group = config.deliver_group
                    ? optional<string_view>(*config.deliver_group)
                    : std::nullopt
            });
        auto& [underlying_sub, sub_status] = underlying_sub_result;

        if (sub_status.failed()) {
            co_return std::pair<ijs_subscription_sptr, status>{nullptr, sub_status};
        }

        // Update js_subscription with the underlying subscription
        js_sub = std::make_shared<js_subscription<SocketType>>(this, consumer_info, underlying_sub);

        co_return std::pair<ijs_subscription_sptr, status>{js_sub, status()};
    }

    // Zero-copy variant of js_subscribe_impl: identical structure, but
    // subscribes via on_message_zero_copy_cb (message_view) instead of
    // on_message_with_headers_cb (message), so no per-message subject/
    // payload/headers allocation - see js_message_view's own comment.
    asio::awaitable<std::pair<ijs_subscription_sptr, status>> js_subscribe_impl(
        const js_consumer_config& config, on_js_message_zero_copy_cb cb) {

        if (!m_is_connected) {
            co_return std::pair<ijs_subscription_sptr, status>{nullptr, status(error_code::not_connected)};
        }

        std::string deliver_subject;
        if (config.deliver_subject) {
            deliver_subject = *config.deliver_subject;
        } else {
            deliver_subject = generate_inbox();
        }

        auto consumer_info_result2 = co_await create_consumer(config, deliver_subject);
        auto& [consumer_info, create_status] = consumer_info_result2;
        if (create_status.failed()) {
            co_return std::pair<ijs_subscription_sptr, status>{nullptr, create_status};
        }

        auto js_sub = std::make_shared<js_subscription<SocketType>>(this, consumer_info, nullptr);

        on_message_zero_copy_cb zero_copy_callback =
            [js_sub, weak = this->weak_from_this(), cb = std::move(cb)](
                const message_view& msg) -> asio::awaitable<void> {
                if (!js_sub->is_active()) {
                    co_return;
                }

                // Heartbeat / flow-control request: see the owning js_subscribe_impl above.
                if (msg.payload.empty() && msg.headers.has_data() &&
                    status_code_of(msg.headers) == 100) {
                    if (msg.reply_to) {
                        if (auto self = weak.lock()) {
                            const std::string reply(*msg.reply_to); // the view dies at co_await
                            (void)co_await self->publish(reply, std::span<const char>{},
                                                         std::nullopt);
                        }
                    }
                    co_return;
                }

                auto js_msg = parse_js_message_metadata_view(msg);

                co_await cb(*js_sub, js_msg);
            };

        auto underlying_sub_result2 = co_await subscribe(
            deliver_subject,
            std::move(zero_copy_callback),
            subscribe_options{
                .queue_group = config.deliver_group
                    ? optional<string_view>(*config.deliver_group)
                    : std::nullopt
            });
        auto& [underlying_sub, sub_status] = underlying_sub_result2;

        if (sub_status.failed()) {
            co_return std::pair<ijs_subscription_sptr, status>{nullptr, sub_status};
        }

        js_sub = std::make_shared<js_subscription<SocketType>>(this, consumer_info, underlying_sub);

        co_return std::pair<ijs_subscription_sptr, status>{js_sub, status()};
    }

    // JetStream fetch implementation (pull consumer)
    asio::awaitable<std::pair<std::vector<js_message>, status>> js_fetch_impl(
        string_view stream, string_view consumer, uint32_t batch,
        std::chrono::milliseconds timeout) {

        if (!m_is_connected) {
            co_return std::pair<std::vector<js_message>, status>{{}, status(error_code::not_connected)};
        }

        using nlohmann::json;

        // Build fetch request
        json req;
        req["batch"] = batch;
        req["expires"] = timeout.count() * 1000000LL;  // nanoseconds

        auto payload_str = req.dump();
        std::span<const char> payload(payload_str.data(), payload_str.size());

        // Get inbox from pool for responses
        auto inbox = get_inbox();

        // Shared state for collecting messages
        struct fetch_state {
            std::atomic<uint32_t> received{0};
            std::atomic<bool> done{false};
            std::vector<js_message> messages;
            std::mutex mutex;
        };
        auto state = std::make_shared<fetch_state>();

        // Subscribe to inbox using headers callback for HMSG
        on_message_with_headers_cb headers_callback =
            [state, batch](const message& msg) -> asio::awaitable<void> {
                // A status message ends the batch - 404 No Messages, 408 Request Timeout, 409
                // (e.g. a leadership change) - except 100 Idle Heartbeat, which only says the
                // pull request is still alive.
                if (const int code = status_code_of(msg.headers); code != 0) {
                    if (code != 100) {
                        state->done.store(true);
                    }
                    co_return;
                }

                // Check for empty payload (also indicates end of batch)
                if (msg.payload.empty()) {
                    state->done.store(true);
                    co_return;
                }

                auto js_msg = parse_js_message_metadata(msg);

                {
                    std::lock_guard<std::mutex> lock(state->mutex);
                    state->messages.push_back(std::move(js_msg));
                }

                if (++state->received >= batch) {
                    state->done.store(true);
                }
                co_return;
            };

        auto sub_result3 = co_await subscribe(inbox, std::move(headers_callback));
        auto& [sub, sub_status] = sub_result3;

        if (sub_status.failed()) {
            return_inbox(std::move(inbox));
            co_return std::pair<std::vector<js_message>, status>{{}, sub_status};
        }

        // Send fetch request
        auto api_subject = subjects::js_consumer_fetch(stream, consumer);
        auto pub_status = co_await publish(api_subject, payload, inbox);

        if (pub_status.failed()) {
            co_await unsubscribe(sub);
            return_inbox(std::move(inbox));
            co_return std::pair<std::vector<js_message>, status>{{}, pub_status};
        }

        // Wait for messages with timeout
        asio::steady_timer timer(co_await asio::this_coro::executor);
        auto deadline = std::chrono::steady_clock::now() + timeout;

        while (!state->done.load()) {
            auto now = std::chrono::steady_clock::now();
            if (now >= deadline) {
                break;  // Timeout - return what we have
            }

            timer.expires_after(std::chrono::milliseconds(10));
            co_await timer.async_wait(asio::as_tuple(asio::use_awaitable));
        }

        co_await unsubscribe(sub);
        return_inbox(std::move(inbox));

        std::vector<js_message> result;
        {
            std::lock_guard<std::mutex> lock(state->mutex);
            result = std::move(state->messages);
        }

        co_return std::pair<std::vector<js_message>, status>{std::move(result), status()};
    }

    // Get consumer info implementation
    asio::awaitable<std::pair<nats_asio::js_consumer_info, status>> js_consumer_info_impl(
        string_view stream, string_view consumer) {

        if (!m_is_connected) {
            co_return std::pair<nats_asio::js_consumer_info, status>{{}, status(error_code::not_connected)};
        }

        auto api_subject = subjects::js_consumer_info(stream, consumer);
        auto response_result2 = co_await request_impl(api_subject, {}, {}, std::chrono::seconds(5));
        auto& [response, req_status] = response_result2;

        if (req_status.failed()) {
            co_return std::pair<nats_asio::js_consumer_info, status>{{}, req_status};
        }

        // Parse response using simdjson
        nats_asio::js_consumer_info info;
        fast_json parser;
        string_view resp_sv(response.payload.data(), response.payload.size());

        if (!parser.parse(resp_sv)) {
            co_return std::pair<nats_asio::js_consumer_info, status>{
                {}, status(fmt::format("failed to parse consumer info: {}", parser.error()))};
        }

        if (parser.contains("error")) {
            auto err_desc = parser.get_error_description();
            co_return std::pair<nats_asio::js_consumer_info, status>{
                {}, status(err_desc.empty() ? "unknown JetStream error" : std::string(err_desc))};
        }

        auto stream_name = parser.get_string("stream_name");
        info.stream = stream_name.empty() ? std::string(stream) : std::string(stream_name);
        auto name = parser.get_string("name");
        info.name = name.empty() ? std::string(consumer) : std::string(name);
        info.deliver_subject = std::string(parser.get_string("config", "deliver_subject"));
        info.delivered_stream_seq = parser.get_uint("delivered", "stream_seq", 0);
        info.delivered_consumer_seq = parser.get_uint("delivered", "consumer_seq", 0);
        info.num_pending = parser.get_uint("num_pending", 0);
        info.num_ack_pending = parser.get_uint("num_ack_pending", 0);
        info.num_redelivered = parser.get_uint("num_redelivered", 0);

        co_return std::pair<nats_asio::js_consumer_info, status>{std::move(info), status()};
    }

    // Delete consumer implementation
    asio::awaitable<status> js_delete_consumer_impl(string_view stream, string_view consumer) {
        if (!m_is_connected) {
            co_return status(error_code::not_connected);
        }

        auto api_subject = subjects::js_consumer_delete(stream, consumer);
        auto response_result3 = co_await request_impl(api_subject, {}, {}, std::chrono::seconds(5));
        auto& [response, req_status] = response_result3;

        if (req_status.failed()) {
            co_return req_status;
        }

        // Parse response using simdjson
        fast_json parser;
        string_view resp_sv(response.payload.data(), response.payload.size());

        if (!parser.parse(resp_sv)) {
            co_return status(fmt::format("failed to parse delete response: {}", parser.error()));
        }

        if (parser.contains("error")) {
            auto err_desc = parser.get_error_description();
            co_return status(err_desc.empty() ? "unknown JetStream error" : std::string(err_desc));
        }

        if (!parser.get_bool("success", false)) {
            co_return status(error_code::operation_failed, "consumer deletion failed");
        }

        co_return status();
    }

    // KV put implementation
    asio::awaitable<std::pair<uint64_t, status>> kv_put_impl(
        string_view bucket, string_view key, std::span<const char> value,
        std::chrono::milliseconds timeout) {

        // Validate bucket and key
        if (auto err = validate_kv_bucket(bucket); !err.empty()) {
            co_return std::pair<uint64_t, status>{0, status(err)};
        }
        if (auto err = validate_kv_key(key); !err.empty()) {
            co_return std::pair<uint64_t, status>{0, status(err)};
        }

        if (!m_is_connected) {
            co_return std::pair<uint64_t, status>{0, status(error_code::not_connected)};
        }

        // KV subject format: $KV.{bucket}.{key} (using cached prefix)
        std::string subject = m_kv_cache.kv_subject(bucket, key);

        // Use JetStream publish to get acknowledgment with sequence number
        auto ack_result2 = co_await js_publish_impl(subject, value, {}, timeout, true);
        auto& [ack, pub_status] = ack_result2;

        if (pub_status.failed()) {
            co_return std::pair<uint64_t, status>{0, pub_status};
        }

        co_return std::pair<uint64_t, status>{ack.sequence, status()};
    }

    // KV get implementation
    asio::awaitable<std::pair<kv_entry, status>> kv_get_impl(
        string_view bucket, string_view key,
        std::chrono::milliseconds timeout) {

        // Validate bucket and key
        if (auto err = validate_kv_bucket(bucket); !err.empty()) {
            co_return std::pair<kv_entry, status>{{}, status(err)};
        }
        if (auto err = validate_kv_key(key); !err.empty()) {
            co_return std::pair<kv_entry, status>{{}, status(err)};
        }

        if (!m_is_connected) {
            co_return std::pair<kv_entry, status>{{}, status(error_code::not_connected)};
        }

        using nlohmann::json;

        // Get cached prefixes for this bucket
        auto prefixes = m_kv_cache.get(bucket);

        // Request body with the subject (key)
        std::string kv_subject = m_kv_cache.kv_subject(bucket, key);
        json req;
        req["last_by_subj"] = kv_subject;

        auto payload_str = req.dump();
        std::span<const char> payload(payload_str.data(), payload_str.size());

        auto response_result4 = co_await request_impl(prefixes.direct_get, payload, {}, timeout);
        auto& [response, req_status] = response_result4;

        if (req_status.failed()) {
            co_return std::pair<kv_entry, status>{{}, req_status};
        }

        // Check for error status in headers
        bool has_sequence = false;
        for (const auto& [hdr_key, hdr_val] : response.headers) {
            if (hdr_key == "Status") {
                if (hdr_val == "404") {
                    co_return std::pair<kv_entry, status>{{}, status(error_code::key_not_found)};
                }
                co_return std::pair<kv_entry, status>{
                    {}, status(fmt::format("kv get failed: {} {}", hdr_val,
                                           status_description_of(response.headers)))};
            }
            if (hdr_key == "Nats-Sequence") {
                has_sequence = true;
            }
        }
        // last_by_subj on a subject that's never been published doesn't
        // always come back with a Status: 404 header - it can be a
        // genuinely empty reply (no payload, no headers at all; see the
        // same behavior in kv_history_impl's next_by_subj loop). Without a
        // Nats-Sequence header there's no real message to parse below.
        if (!has_sequence) {
            co_return std::pair<kv_entry, status>{{}, status(error_code::key_not_found)};
        }

        // Parse entry from response
        kv_entry entry;
        entry.bucket = std::string(bucket);
        entry.key = std::string(key);
        entry.value.assign(response.payload.begin(), response.payload.end());

        // Extract metadata from headers
        for (const auto& [hdr_key, hdr_val] : response.headers) {
            if (hdr_key == "Nats-Sequence") {
                parse_int(hdr_val, entry.revision);
            } else if (hdr_key == "Nats-Time-Stamp") {
                entry.created = fast_parse_timestamp(hdr_val);
            } else if (hdr_key == "KV-Operation") {
                if (hdr_val == "DEL") {
                    entry.op = kv_entry::operation::del;
                } else if (hdr_val == "PURGE") {
                    entry.op = kv_entry::operation::purge;
                }
            }
        }

        // If this is a delete marker, return not found
        if (entry.op != kv_entry::operation::put) {
            co_return std::pair<kv_entry, status>{{}, status(error_code::key_not_found)};
        }

        co_return std::pair<kv_entry, status>{std::move(entry), status()};
    }

    // KV delete implementation
    asio::awaitable<std::pair<uint64_t, status>> kv_delete_impl(
        string_view bucket, string_view key,
        std::chrono::milliseconds timeout) {

        // Validate bucket and key
        if (auto err = validate_kv_bucket(bucket); !err.empty()) {
            co_return std::pair<uint64_t, status>{0, status(err)};
        }
        if (auto err = validate_kv_key(key); !err.empty()) {
            co_return std::pair<uint64_t, status>{0, status(err)};
        }

        if (!m_is_connected) {
            co_return std::pair<uint64_t, status>{0, status(error_code::not_connected)};
        }

        // KV subject format: $KV.{bucket}.{key} (using cached prefix)
        std::string subject = m_kv_cache.kv_subject(bucket, key);

        // Publish empty payload with KV-Operation: DEL header
        headers_t headers = {{"KV-Operation", "DEL"}};
        std::span<const char> empty_payload;

        auto ack_result3 = co_await js_publish_impl(subject, empty_payload, headers, timeout, true);
        auto& [ack, pub_status] = ack_result3;

        if (pub_status.failed()) {
            co_return std::pair<uint64_t, status>{0, pub_status};
        }

        co_return std::pair<uint64_t, status>{ack.sequence, status()};
    }

    // KV purge implementation - deletes key and clears all history
    asio::awaitable<std::pair<uint64_t, status>> kv_purge_impl(
        string_view bucket, string_view key,
        std::chrono::milliseconds timeout) {

        // Validate bucket and key
        if (auto err = validate_kv_bucket(bucket); !err.empty()) {
            co_return std::pair<uint64_t, status>{0, status(err)};
        }
        if (auto err = validate_kv_key(key); !err.empty()) {
            co_return std::pair<uint64_t, status>{0, status(err)};
        }

        if (!m_is_connected) {
            co_return std::pair<uint64_t, status>{0, status(error_code::not_connected)};
        }

        // KV subject format: $KV.{bucket}.{key} (using cached prefix)
        std::string subject = m_kv_cache.kv_subject(bucket, key);

        // Publish empty payload with KV-Operation: PURGE and Nats-Rollup: sub headers
        // Nats-Rollup: sub tells the server to remove all previous messages for this subject
        headers_t headers = {
            {"KV-Operation", "PURGE"},
            {"Nats-Rollup", "sub"}
        };
        std::span<const char> empty_payload;

        auto ack_result4 = co_await js_publish_impl(subject, empty_payload, headers, timeout, true);
        auto& [ack, pub_status] = ack_result4;

        if (pub_status.failed()) {
            co_return std::pair<uint64_t, status>{0, pub_status};
        }

        co_return std::pair<uint64_t, status>{ack.sequence, status()};
    }

    // KV create implementation - creates only if key doesn't exist or was deleted
    asio::awaitable<std::pair<uint64_t, status>> kv_create_impl(
        string_view bucket, string_view key, std::span<const char> value,
        std::chrono::milliseconds timeout) {

        // Validate bucket and key
        if (auto err = validate_kv_bucket(bucket); !err.empty()) {
            co_return std::pair<uint64_t, status>{0, status(err)};
        }
        if (auto err = validate_kv_key(key); !err.empty()) {
            co_return std::pair<uint64_t, status>{0, status(err)};
        }

        if (!m_is_connected) {
            co_return std::pair<uint64_t, status>{0, status(error_code::not_connected)};
        }

        // KV subject format: $KV.{bucket}.{key} (using cached prefix)
        std::string subject = m_kv_cache.kv_subject(bucket, key);

        // Use Nats-Expected-Last-Subject-Sequence: 0 to ensure key doesn't exist
        headers_t headers = {{"Nats-Expected-Last-Subject-Sequence", "0"}};

        auto ack_result5 = co_await js_publish_impl(subject, value, headers, timeout, true);
        auto& [ack, pub_status] = ack_result5;

        if (pub_status.failed()) {
            // Check if it's a sequence mismatch error (key already exists)
            if (pub_status.error().find("wrong last sequence") != std::string::npos) {
                co_return std::pair<uint64_t, status>{0, status(error_code::already_exists)};
            }
            co_return std::pair<uint64_t, status>{0, pub_status};
        }

        co_return std::pair<uint64_t, status>{ack.sequence, status()};
    }

    // KV update implementation - updates only if revision matches
    asio::awaitable<std::pair<uint64_t, status>> kv_update_impl(
        string_view bucket, string_view key, std::span<const char> value,
        uint64_t revision, std::chrono::milliseconds timeout) {

        // Validate bucket and key
        if (auto err = validate_kv_bucket(bucket); !err.empty()) {
            co_return std::pair<uint64_t, status>{0, status(err)};
        }
        if (auto err = validate_kv_key(key); !err.empty()) {
            co_return std::pair<uint64_t, status>{0, status(err)};
        }

        if (revision == 0) {
            co_return std::pair<uint64_t, status>{0, status(error_code::invalid_argument, "revision must be > 0 for update, use create for new keys")};
        }

        if (!m_is_connected) {
            co_return std::pair<uint64_t, status>{0, status(error_code::not_connected)};
        }

        // KV subject format: $KV.{bucket}.{key} (using cached prefix)
        std::string subject = m_kv_cache.kv_subject(bucket, key);

        // Use Nats-Expected-Last-Subject-Sequence to ensure revision matches
        headers_t headers = {{"Nats-Expected-Last-Subject-Sequence", std::to_string(revision)}};

        auto ack_result6 = co_await js_publish_impl(subject, value, headers, timeout, true);
        auto& [ack, pub_status] = ack_result6;

        if (pub_status.failed()) {
            // Check if it's a sequence mismatch error
            if (pub_status.error().find("wrong last sequence") != std::string::npos) {
                co_return std::pair<uint64_t, status>{0, status(error_code::revision_mismatch)};
            }
            co_return std::pair<uint64_t, status>{0, pub_status};
        }

        co_return std::pair<uint64_t, status>{ack.sequence, status()};
    }

    // KV keys implementation - list keys in a bucket matching a pattern
    // ("*"/">" wildcards allowed; pass ">" to list every key in the bucket)
    asio::awaitable<std::pair<std::vector<std::string>, status>> kv_keys_impl(
        string_view bucket, string_view key_pattern, std::chrono::milliseconds timeout) {

        // Validate bucket
        if (auto err = validate_kv_bucket(bucket); !err.empty()) {
            co_return std::pair<std::vector<std::string>, status>{{}, status(err)};
        }
        if (auto err = validate_kv_pattern(key_pattern); !err.empty()) {
            co_return std::pair<std::vector<std::string>, status>{{}, status(err)};
        }

        if (!m_is_connected) {
            co_return std::pair<std::vector<std::string>, status>{{}, status(error_code::not_connected)};
        }

        // Get cached prefixes for this bucket
        auto prefixes = m_kv_cache.get(bucket);
        const auto& prefix = prefixes.kv_prefix;
        const std::string filter = m_kv_cache.kv_subject(bucket, key_pattern);

        // STREAM.INFO with subjects_filter returns the matching subjects one page at a time (the
        // server caps a page at 100,000 subjects) with the total and this page's offset, so keep
        // asking from the next offset until every subject has been seen. Stopping after the first
        // page silently dropped every key past the first 100,000.
        std::vector<std::string> keys;
        uint64_t offset = 0;
        for (;;) {
            nlohmann::json req;
            req["subjects_filter"] = filter;
            if (offset > 0) req["offset"] = offset;

            auto payload_str = req.dump();
            std::span<const char> payload(payload_str.data(), payload_str.size());

            auto response_result5 = co_await request_impl(prefixes.stream_info, payload, {}, timeout);
            auto& [response, req_status] = response_result5;

            if (req_status.failed()) {
                co_return std::pair<std::vector<std::string>, status>{{}, req_status};
            }

            fast_json parser;
            string_view resp_sv(response.payload.data(), response.payload.size());

            if (!parser.parse(resp_sv)) {
                co_return std::pair<std::vector<std::string>, status>{{}, status(fmt::format("failed to parse response: {}", parser.error()))};
            }

            if (parser.contains("error")) {
                auto err_desc = parser.get_error_description();
                co_return std::pair<std::vector<std::string>, status>{{}, status(err_desc.empty() ? "stream info failed" : std::string(err_desc))};
            }

            // Format: { "total": N, "offset": O, "limit": L,
            //           "state": { "subjects": { "$KV.bucket.key1": 1, ... } } }
            uint64_t page_count = 0;
            auto state = parser.doc()["state"];
            if (!state.error()) {
                auto subjects = state["subjects"];
                if (!subjects.error()) {
                    auto obj = subjects.get_object();
                    if (!obj.error()) {
                        for (auto [subject_key, count] : obj.value()) {
                            (void)count;
                            ++page_count;
                            std::string_view subject(subject_key);
                            // Strip the $KV.bucket. prefix to get the key name
                            if (subject.size() > prefix.size() && subject.substr(0, prefix.size()) == prefix) {
                                keys.emplace_back(subject.substr(prefix.size()));
                            }
                        }
                    }
                }
            }

            // A server too old to page reports no total: its one reply was everything.
            const uint64_t total = parser.get_uint("total", 0);
            offset += page_count;
            if (page_count == 0 || offset >= total) break;
        }

        co_return std::pair<std::vector<std::string>, status>{std::move(keys), status()};
    }

    // KV history implementation - get all revisions of a key
    asio::awaitable<std::pair<std::vector<kv_entry>, status>> kv_history_impl(
        string_view bucket, string_view key, std::chrono::milliseconds timeout) {

        // Validate bucket and key
        if (auto err = validate_kv_bucket(bucket); !err.empty()) {
            co_return std::pair<std::vector<kv_entry>, status>{{}, status(err)};
        }
        if (auto err = validate_kv_key(key); !err.empty()) {
            co_return std::pair<std::vector<kv_entry>, status>{{}, status(err)};
        }

        if (!m_is_connected) {
            co_return std::pair<std::vector<kv_entry>, status>{{}, status(error_code::not_connected)};
        }

        using nlohmann::json;

        // Get cached prefixes and build subject
        auto prefixes = m_kv_cache.get(bucket);
        std::string kv_subject = m_kv_cache.kv_subject(bucket, key);

        std::vector<kv_entry> history;
        uint64_t last_seq = 0;

        // Iterate through all messages for this subject
        while (true) {
            json req;
            if (last_seq == 0) {
                // Get first message by subject
                req["next_by_subj"] = kv_subject;
            } else {
                // Get next message after last_seq
                req["seq"] = last_seq + 1;
                req["next_by_subj"] = kv_subject;
            }

            auto payload_str = req.dump();
            std::span<const char> payload(payload_str.data(), payload_str.size());

            auto response_result6 = co_await request_impl(prefixes.direct_get, payload, {}, timeout);
            auto& [response, req_status] = response_result6;

            if (req_status.failed()) {
                // Check if it's "no message found" - that means we've reached the end
                if (req_status.error().find("no message") != std::string::npos) {
                    break;
                }
                co_return std::pair<std::vector<kv_entry>, status>{{}, req_status};
            }

            // Check for error in response headers (404 means no more messages)
            bool is_error = false;
            bool has_sequence = false;
            if (const int code = status_code_of(response.headers); code != 0 && code != 404) {
                // Any other status (503, 408, ...) is a failure, not the end of the history.
                co_return std::pair<std::vector<kv_entry>, status>{
                    {}, status(fmt::format("kv history failed: {} {}", code,
                                           status_description_of(response.headers)))};
            }
            for (const auto& [hdr_key, hdr_val] : response.headers) {
                if (hdr_key == "Status" && hdr_val.find("404") != std::string::npos) {
                    is_error = true;
                    break;
                }
                if (hdr_key == "Nats-Sequence") {
                    has_sequence = true;
                }
            }
            // The combination of next_by_subj + seq used once we're past the first
            // entry doesn't always come back with a Status: 404 header once exhausted -
            // it can be a genuinely empty reply (no payload, no headers at all). Without
            // a Nats-Sequence header there's nothing to advance last_seq with, so treat
            // that the same as an explicit 404 or the loop never terminates.
            if (is_error || !has_sequence) {
                break;  // No more messages
            }

            // Parse the response as a KV entry
            kv_entry entry;
            entry.bucket = std::string(bucket);
            entry.key = std::string(key);
            entry.value.assign(response.payload.begin(), response.payload.end());
            entry.op = kv_entry::operation::put;

            // Parse metadata from headers
            for (const auto& [hdr_key, hdr_val] : response.headers) {
                if (hdr_key == "Nats-Sequence") {
                    parse_int(hdr_val, entry.revision);
                    last_seq = entry.revision;
                } else if (hdr_key == "Nats-Time-Stamp") {
                    entry.created = fast_parse_timestamp(hdr_val);
                } else if (hdr_key == "KV-Operation") {
                    if (hdr_val == "DEL") {
                        entry.op = kv_entry::operation::del;
                    } else if (hdr_val == "PURGE") {
                        entry.op = kv_entry::operation::purge;
                    }
                }
            }

            history.push_back(std::move(entry));

            // Safety check to avoid infinite loop
            if (history.size() > 10000) {
                break;
            }
        }

        co_return std::pair<std::vector<kv_entry>, status>{std::move(history), status()};
    }

    // KV revert implementation - restore key to a previous revision
    asio::awaitable<std::pair<uint64_t, status>> kv_revert_impl(
        string_view bucket, string_view key, uint64_t revision,
        std::chrono::milliseconds timeout) {

        // Validate bucket and key
        if (auto err = validate_kv_bucket(bucket); !err.empty()) {
            co_return std::pair<uint64_t, status>{0, status(err)};
        }
        if (auto err = validate_kv_key(key); !err.empty()) {
            co_return std::pair<uint64_t, status>{0, status(err)};
        }

        if (revision == 0) {
            co_return std::pair<uint64_t, status>{0, status(error_code::invalid_argument, "revision must be > 0")};
        }

        if (!m_is_connected) {
            co_return std::pair<uint64_t, status>{0, status(error_code::not_connected)};
        }

        using nlohmann::json;

        // Get cached prefixes for this bucket
        auto prefixes = m_kv_cache.get(bucket);

        // Request the message at the specific sequence number
        json req;
        req["seq"] = revision;

        auto payload_str = req.dump();
        std::span<const char> payload(payload_str.data(), payload_str.size());

        auto response_result7 = co_await request_impl(prefixes.direct_get, payload, {}, timeout);
        auto& [response, req_status] = response_result7;

        if (req_status.failed()) {
            co_return std::pair<uint64_t, status>{0, status(fmt::format("failed to get revision {}: {}", revision, req_status.error()))};
        }

        // Check for error in response headers (404 means revision not found)
        for (const auto& [hdr_key, hdr_val] : response.headers) {
            if (hdr_key == "Status" && hdr_val.find("404") != std::string::npos) {
                co_return std::pair<uint64_t, status>{0, status(fmt::format("revision {} not found", revision))};
            }
        }

        // Verify this message is for the correct key. response.subject is the reply
        // inbox the direct-get response was delivered to, not the original message's
        // subject - that's carried in the Nats-Subject header instead.
        std::string expected_subject = m_kv_cache.kv_subject(bucket, key);
        std::string actual_subject;
        for (const auto& [hdr_key, hdr_val] : response.headers) {
            if (hdr_key == "Nats-Subject") {
                actual_subject = hdr_val;
                break;
            }
        }
        if (actual_subject != expected_subject) {
            co_return std::pair<uint64_t, status>{0, status(fmt::format("revision {} is not for key '{}'", revision, key))};
        }

        // Check if the revision was a delete/purge operation
        for (const auto& [hdr_key, hdr_val] : response.headers) {
            if (hdr_key == "KV-Operation") {
                if (hdr_val == "DEL" || hdr_val == "PURGE") {
                    co_return std::pair<uint64_t, status>{0, status(fmt::format("revision {} is a {} marker, cannot revert to it", revision, hdr_val))};
                }
            }
        }

        // Now put the value back as a new revision (reuse expected_subject)
        const std::string& subject = expected_subject;
        std::span<const char> value_span(response.payload.data(), response.payload.size());

        auto ack_result7 = co_await js_publish_impl(subject, value_span, {}, timeout, true);
        auto& [ack, pub_status] = ack_result7;

        if (pub_status.failed()) {
            co_return std::pair<uint64_t, status>{0, pub_status};
        }

        co_return std::pair<uint64_t, status>{ack.sequence, status()};
    }

    // KV watch implementation
    asio::awaitable<std::pair<ikv_watcher_sptr, status>> kv_watch_impl(
        string_view bucket, on_kv_entry_cb cb, string_view key) {

        // Validate bucket
        if (auto err = validate_kv_bucket(bucket); !err.empty()) {
            co_return std::pair<ikv_watcher_sptr, status>{nullptr, status(err)};
        }
        // Validate key if provided (empty key means watch all)
        if (!key.empty()) {
            if (auto err = validate_kv_key(key); !err.empty()) {
                co_return std::pair<ikv_watcher_sptr, status>{nullptr, status(err)};
            }
        }

        if (!m_is_connected) {
            co_return std::pair<ikv_watcher_sptr, status>{nullptr, status(error_code::not_connected)};
        }

        std::string bucket_str(bucket);
        std::string key_filter_str(key);

        // Get cached prefixes
        auto prefixes = m_kv_cache.get(bucket);

        // Build filter subject: $KV.{bucket}.{key} or $KV.{bucket}.> for all keys
        std::string filter_subject;
        if (key.empty()) {
            filter_subject = subjects::kv_wildcard(bucket);
        } else {
            filter_subject = m_kv_cache.kv_subject(bucket, key);
        }

        // KV stream name (from cache)
        const std::string& stream_name = prefixes.stream_name;

        // Generate delivery subject for push consumer
        std::string deliver_subject = generate_inbox();

        // Create ephemeral push consumer for watching
        js_consumer_config config;
        config.stream = stream_name;
        config.filter_subject = filter_subject;
        config.deliver_subject = deliver_subject;
        config.ack = js_ack_policy::none;  // No ack needed for watch
        config.deliver = js_deliver_policy::last_per_subject;  // Start from current state
        config.replay = js_replay_policy::instant;

        // Create the consumer
        auto consumer_info_result3 = co_await create_consumer(config, deliver_subject);
        auto& [consumer_info, create_status] = consumer_info_result3;
        if (create_status.failed()) {
            co_return std::pair<ikv_watcher_sptr, status>{nullptr, create_status};
        }

        // Subscribe to delivery subject using headers callback
        on_message_with_headers_cb headers_callback =
            [bucket_str, cb = std::move(cb)](const message& msg) -> asio::awaitable<void> {
                // Parse KV entry from message
                auto entry = parse_kv_entry_from_message(msg, bucket_str);
                // Call user callback
                co_await cb(entry);
            };

        auto underlying_sub_result3 = co_await subscribe(
            deliver_subject,
            std::move(headers_callback),
            subscribe_options{});
        auto& [underlying_sub, sub_status] = underlying_sub_result3;

        if (sub_status.failed()) {
            co_return std::pair<ikv_watcher_sptr, status>{nullptr, sub_status};
        }

        // Create the watcher
        auto watcher = std::make_shared<kv_watcher<SocketType>>(
            bucket_str, key_filter_str, underlying_sub);

        co_return std::pair<ikv_watcher_sptr, status>{watcher, status()};
    }

    awaitable<void> on_ping() override {
        (void)co_await guarded_socket_write(
            asio::buffer(protocol::pong.data(), protocol::pong.size()), "on_ping_pong");
        co_return;
    }

    awaitable<void> on_pong() override {
        // Reset outstanding pings - connection is alive
        m_pings_outstanding.store(0, std::memory_order_release);
        m_stats.pongs_received.fetch_add(1, std::memory_order_relaxed);
        co_return;
    }

    awaitable<void> on_ok() override {
        co_return;
    }

    awaitable<void> on_error(string_view err) override {
        if (m_error_cb) {
            co_await m_error_cb(*this, err);
        }
        co_return;
    }

    awaitable<void> on_info(string_view info) override {
        fast_json parser;
        if (parser.parse(info)) {
            if (parser.contains("max_payload")) {
                const auto current = m_max_payload.load(std::memory_order_relaxed);
                const auto advertised = parser.get_uint("max_payload", current);
                m_max_payload.store(static_cast<std::size_t>(advertised),
                                    std::memory_order_release);
            }
            if (m_discover_servers) {
                parser.for_each_string_in_array("connect_urls", [this](std::string_view url) {
                    if (auto server = parse_server_address(url)) {
                        server->discovered = true;
                        add_server(std::move(*server));
                    }
                });
            }
            // Lame duck mode: the server is shutting down gracefully and closes this connection
            // after its grace period (10 s by default). Nothing to do about it - the reconnect
            // that follows moves on to another server, and this one already refuses new clients -
            // but say so, so the application can tell why that disconnect happens. Once per
            // connection: the server's later INFO updates carry the flag again.
            if (parser.get_bool("ldm") && !m_lame_duck_reported) {
                m_lame_duck_reported = true;
                co_await on_error(fmt::format(
                    "server {} entered lame duck mode and will close this connection shortly",
                    connected_server()));
            }
        } else {
            std::string err_msg = fmt::format("failed to parse INFO from server: {}", parser.error());
            co_await on_error(err_msg);
        }
        co_return;
    }

    awaitable<void> on_message(string_view subject, string_view sid_str,
                               optional<string_view> reply_to, std::size_t n) override {
        // Signed arithmetic: result can be negative if buffer already has enough data
        auto bytes_to_transfer = static_cast<std::ptrdiff_t>(n + 2) - static_cast<std::ptrdiff_t>(m_buf.size());

        if (bytes_to_transfer > 0) {
            co_await asio::async_read(m_socket, m_buf,
                                      asio::transfer_at_least(static_cast<std::size_t>(bytes_to_transfer)),
                                      use_awaitable);
        }

        auto wire_data = m_buf.data();
        const auto* wire_ptr = static_cast<const char*>(wire_data.data());
        if (wire_ptr[n] != '\r' || wire_ptr[n + 1] != '\n') {
            m_protocol_error = true;
            co_return;
        }

        // Update stats
        m_stats.msgs_received.fetch_add(1, std::memory_order_relaxed);
        m_stats.bytes_received.fetch_add(n, std::memory_order_relaxed);

        std::size_t sid_u = 0;
        if (!parse_int(sid_str, sid_u)) {
            co_return;
        }

        subscription_sptr sub;
        {
            std::lock_guard<std::mutex> lock(m_subs_mutex);
            auto it = m_subs.find(sid_u);
            if (it == m_subs.end()) {
                co_return;
            }
            sub = it->second;  // Copy shared_ptr while holding lock
        }

        if (sub->is_cancelled()) {
            co_await unsubscribe_impl(sub);
            co_return;  // Don't deliver message to cancelled subscription
        }

        auto b = m_buf.data();
        std::span<const char> payload_span(static_cast<const char*>(b.data()), n);

        // Check callback type and dispatch appropriately
        if (sub->has_zero_copy_callback()) {
            // Zero-copy path for MSG (no headers)
            message_view msg_view;
            msg_view.subject = subject;
            if (reply_to) {
                msg_view.reply_to = *reply_to;
            }
            // No headers for regular MSG
            msg_view.payload = payload_span;

            co_await sub->zero_copy_callback()(msg_view);
        } else if (sub->has_headers_callback()) {
            message msg;
            msg.subject = std::string(subject);
            if (reply_to) msg.reply_to = std::string(*reply_to);
            msg.payload.assign(payload_span.begin(), payload_span.end());
            asio::co_spawn(
                m_strand,
                [sub, msg = std::move(msg)]() -> asio::awaitable<void> {
                    co_await sub->headers_callback()(msg);
                },
                asio::detached);
        } else {
            auto subject_copy = std::string(subject);
            auto reply_copy = reply_to
                ? optional<std::string>(std::string(*reply_to)) : std::nullopt;
            auto payload_copy =
                std::make_shared<std::vector<char>>(payload_span.begin(), payload_span.end());
            asio::co_spawn(
                m_strand,
                [sub, subject_copy = std::move(subject_copy),
                 reply_copy = std::move(reply_copy), payload_copy]() -> asio::awaitable<void> {
                    optional<string_view> reply_view = std::nullopt;
                    if (reply_copy) reply_view = string_view(*reply_copy);
                    co_await sub->callback()(
                        subject_copy, reply_view,
                        std::span<const char>(payload_copy->data(), payload_copy->size()));
                },
                asio::detached);
        }

        // Check for auto-unsubscribe after delivering message
        if (sub->increment_and_check()) {
            co_await unsubscribe_impl(sub);
        }
        co_return;
    }

    awaitable<void> on_hmessage(string_view subject, string_view sid_str,
                                optional<string_view> reply_to,
                                std::size_t header_len, std::size_t total_len) override {
        // Calculate payload length (total_len includes headers)
        std::size_t payload_len = total_len - header_len;

        // Ensure we have enough data in buffer
        auto bytes_to_transfer = static_cast<std::ptrdiff_t>(total_len + 2) - static_cast<std::ptrdiff_t>(m_buf.size());
        if (bytes_to_transfer > 0) {
            co_await asio::async_read(m_socket, m_buf,
                                      asio::transfer_at_least(static_cast<std::size_t>(bytes_to_transfer)),
                                      use_awaitable);
        }

        auto wire_data = m_buf.data();
        const auto* wire_ptr = static_cast<const char*>(wire_data.data());
        if (wire_ptr[total_len] != '\r' || wire_ptr[total_len + 1] != '\n') {
            m_protocol_error = true;
            co_return;
        }

        // Update stats
        m_stats.msgs_received.fetch_add(1, std::memory_order_relaxed);
        m_stats.bytes_received.fetch_add(total_len, std::memory_order_relaxed);

        std::size_t sid_u = 0;
        if (!parse_int(sid_str, sid_u)) {
            co_return;
        }

        subscription_sptr sub;
        {
            std::lock_guard<std::mutex> lock(m_subs_mutex);
            auto it = m_subs.find(sid_u);
            if (it == m_subs.end()) {
                co_return;
            }
            sub = it->second;  // Copy shared_ptr while holding lock
        }

        if (sub->is_cancelled()) {
            co_await unsubscribe_impl(sub);
            co_return;
        }

        // Extract headers and payload from buffer
        auto b = m_buf.data();
        const char* data_ptr = static_cast<const char*>(b.data());

        // Headers are from data_ptr[0] to data_ptr[header_len]
        // Payload is from data_ptr[header_len] to data_ptr[total_len]
        std::span<const char> headers_span(data_ptr, header_len);
        std::span<const char> payload_span(data_ptr + header_len, payload_len);

        // Check callback type and dispatch appropriately
        if (sub->has_zero_copy_callback()) {
            // Zero-copy path - no allocations, references internal buffers
            message_view msg_view;
            msg_view.subject = subject;
            if (reply_to) {
                msg_view.reply_to = *reply_to;
            }
            string_view headers_sv(headers_span.data(), headers_span.size());
            msg_view.headers = lazy_headers_view(headers_sv);  // Lazy parsing - only parsed when accessed
            msg_view.payload = payload_span;

            co_await sub->zero_copy_callback()(msg_view);
        } else if (sub->has_headers_callback()) {
            // Build full message with headers (copies data)
            message msg;
            msg.subject = std::string(subject);
            if (reply_to) {
                msg.reply_to = std::string(*reply_to);
            }
            // Convert span to string_view for parse_headers
            string_view headers_sv(headers_span.data(), headers_span.size());
            msg.headers = parse_headers(headers_sv);
            msg.payload.assign(payload_span.begin(), payload_span.end());

            asio::co_spawn(
                m_strand,
                [sub, msg = std::move(msg)]() -> asio::awaitable<void> {
                    co_await sub->headers_callback()(msg);
                },
                asio::detached);
        } else {
            // Fall back to a regular callback without exposing internal buffers.
            auto subject_copy = std::string(subject);
            auto reply_copy = reply_to
                ? optional<std::string>(std::string(*reply_to)) : std::nullopt;
            auto payload_copy =
                std::make_shared<std::vector<char>>(payload_span.begin(), payload_span.end());
            asio::co_spawn(
                m_strand,
                [sub, subject_copy = std::move(subject_copy),
                 reply_copy = std::move(reply_copy), payload_copy]() -> asio::awaitable<void> {
                    optional<string_view> reply_view = std::nullopt;
                    if (reply_copy) reply_view = string_view(*reply_copy);
                    co_await sub->callback()(
                        subject_copy, reply_view,
                        std::span<const char>(payload_copy->data(), payload_copy->size()));
                },
                asio::detached);
        }

        // Check for auto-unsubscribe after delivering message
        if (sub->increment_and_check()) {
            co_await unsubscribe_impl(sub);
        }
        co_return;
    }

    awaitable<void> consumed(std::size_t n) override {
        m_buf.consume(n);
        co_return;
    }

    awaitable<status> do_connect(const connect_config& conf, const server_address& server) {
        // Closing the socket when the deadline passes fails whichever step is pending.
        asio::steady_timer deadline(co_await asio::this_coro::executor);
        bool timed_out = false;
        if (conf.connect_timeout_ms > 0) {
            deadline.expires_after(std::chrono::milliseconds(conf.connect_timeout_ms));
            deadline.async_wait([this, &timed_out](const asio::error_code& ec) {
                if (!ec) {
                    timed_out = true;
                    asio::error_code ignored;
                    m_socket.cancel(ignored);
                    m_socket.close(ignored);
                }
            });
        }
        struct cancel_on_exit {
            asio::steady_timer& t;
            ~cancel_on_exit() { t.cancel(); }
        } cancel_deadline{deadline};

        try {
            tcp::resolver res(m_io);
            auto results =
                co_await res.async_resolve(server.host, std::to_string(server.port), use_awaitable);

            if constexpr (std::is_same_v<SocketType, ssl_socket>) {
                // Discovered servers are advertised by IP address; their certificates name the
                // cluster's host name, which is taken from the first configured server.
                co_await reset_tls_stream(server.discovered ? m_tls_name_for_discovered
                                                            : server.host);
            }

            // stop() closes the socket, but async_connect opens a closed socket again: a stop()
            // that arrived while this attempt was resolving would otherwise be overridden by a
            // fresh connection.
            if (m_stop_flag || timed_out) {
                co_return status(error_code::connection_closed, "connection stopped");
            }

            co_await asio::async_connect(m_socket.lowest_layer(), results, use_awaitable);

            // Disable Nagle's algorithm for lower latency
            m_socket.lowest_layer().set_option(asio::ip::tcp::no_delay(true));

#ifdef __linux__
            // Enable busy polling for lower latency (Linux only)
            // Spins for up to 50 microseconds before blocking
            int busy_poll_us = 50;
            ::setsockopt(m_socket.lowest_layer().native_handle(), SOL_SOCKET,
                        SO_BUSY_POLL, &busy_poll_us, sizeof(busy_poll_us));
#endif

            // Socket buffer tuning for throughput
            if (conf.send_buffer_size > 0) {
                m_socket.lowest_layer().set_option(
                    asio::socket_base::send_buffer_size(conf.send_buffer_size));
            }
            if (conf.recv_buffer_size > 0) {
                m_socket.lowest_layer().set_option(
                    asio::socket_base::receive_buffer_size(conf.recv_buffer_size));
            }

            // INFO comes before the TLS handshake, in plaintext: reading it through the TLS stream
            // (as this used to) fed it to OpenSSL as a handshake record, so no TLS connection
            // could ever be established.
            co_await m_socket.async_read_until_raw(m_buf);

            std::string header;
            std::istream is(&m_buf);
            auto s = co_await protocol_parser::parse_header(
                header, is, *this, m_max_incoming_bytes);
            if (s.failed()) {
                co_return s;
            }

            co_await m_socket.async_handshake();

            if (m_stop_flag) {
                co_return status(error_code::connection_closed, "connection stopped");
            }

            auto info = prepare_info(conf);
            auto write_status =
                co_await guarded_socket_write(asio::buffer(info), "connect_info");
            if (write_status.failed()) {
                co_return write_status;
            }

            // Connected only once the server answers the PING sent with CONNECT. Reporting the
            // connection as up as soon as CONNECT was written made a server that rejects the
            // client (bad credentials, ...) look like a connect followed by a disconnect, every
            // time: the connected callback ran, the client stayed on that server and never moved
            // on to the next one. The connect deadline above still bounds this wait.
            for (;;) {
                co_await asio::async_read_until(m_socket, m_buf, std::string(protocol::crlf),
                                                use_awaitable);
                std::string line;
                {
                    std::istream lines(&m_buf);
                    std::getline(lines, line);
                }
                if (!line.empty() && line.back() == '\r') line.pop_back();

                if (line == protocol::op_pong) {
                    break;
                }
                if (line.starts_with(protocol::op_err)) {
                    std::string_view reason(line);
                    reason.remove_prefix(protocol::op_err.size());
                    while (!reason.empty() && reason.front() == ' ') reason.remove_prefix(1);
                    co_return status(error_code::protocol_error,
                                     fmt::format("server rejected the connection: {}", reason));
                }
                if (line == protocol::op_ok) {
                    continue; // verbose mode acknowledging CONNECT
                }
                if (line == protocol::op_ping) {
                    co_await on_ping();
                    continue;
                }
                if (line.starts_with(protocol::op_info) &&
                    (line.size() == protocol::op_info.size() ||
                     line[protocol::op_info.size()] == ' ')) {
                    co_await on_info(line.size() > protocol::op_info.size()
                                         ? string_view(line).substr(protocol::op_info.size() + 1)
                                         : string_view{});
                    continue;
                }
                co_return status(error_code::protocol_error,
                                 fmt::format("unexpected reply to CONNECT: {}", line));
            }

            co_return status{};
        } catch (const std::system_error& e) {
            if (timed_out) {
                co_return status(error_code::connection_timeout, "connect timed out");
            }
            co_return status(e.what());
        }
    }

    // A TLS stream can't be reused once it has been shut down or failed - its OpenSSL state
    // belongs to the previous session, and reconnecting with it looped through "successful"
    // connects that failed on the first read (thousands per second). Every connection attempt
    // therefore gets a fresh stream, after any write still unwinding on the old one has finished
    // (its completion handler references that stream). The fresh stream sends SNI and checks the
    // server's certificate against `host` - previously any certificate the CA had signed was
    // accepted, whatever host it was issued for.
    asio::awaitable<void> reset_tls_stream(const std::string& host) {
        asio::steady_timer wait(co_await asio::this_coro::executor);
        for (int i = 0; i < 1000 && m_write_in_progress; ++i) {
            wait.expires_after(std::chrono::milliseconds(1));
            co_await wait.async_wait(asio::as_tuple(asio::use_awaitable));
        }
        // Retire the old stream through a temporary instead of assigning over it: asio's
        // ssl::detail::engine move-assignment (asio 1.32) overwrites its SSL and BIO handles
        // without freeing them, so assigning straight over m_socket leaked the previous
        // connection's whole OpenSSL state on every reconnect. Moving out first lets the
        // temporary's destructor free them; the assignment then overwrites an empty engine.
        { auto retired = std::move(m_socket); }
        m_socket = uni_socket<SocketType>(m_io, *m_ssl_ctx);
        auto& stream = m_socket.socket();
        asio::error_code ec;
        const auto address = asio::ip::make_address(host, ec);
        if (ec) {
            // SNI carries host names only, never IP literals.
            SSL_set_tlsext_host_name(stream.native_handle(), host.c_str());
        }
        stream.set_verify_callback(asio::ssl::host_name_verification(host));
    }

    asio::awaitable<void> run(const connect_config& conf) {
        std::string header;
        uint32_t retry_delay_ms = conf.retry_initial_delay_ms;
        uint32_t retry_count = 0;

        m_max_incoming_bytes = conf.max_incoming_bytes;

        // Store ping configuration
        m_ping_interval_ms = conf.ping_interval_ms;
        m_ping_timeout_ms = conf.ping_timeout_ms;
        m_max_pings_outstanding = conf.max_pings_outstanding;

        // Initialize circuit breaker
        m_circuit_breaker.configure(conf.circuit_breaker_threshold,
                                    conf.circuit_breaker_timeout_ms,
                                    conf.circuit_breaker_half_open_max);


        // Store compression settings
        m_compression_threshold = conf.compression_threshold;
        m_compression_level = conf.compression_level;

        // Store publish retry settings
        m_publish_retry_max = conf.publish_retry_max;
        m_publish_retry_initial_ms = conf.publish_retry_initial_ms;
        m_publish_retry_max_ms = conf.publish_retry_max_ms;
        m_publish_retry_multiplier = conf.publish_retry_multiplier;

        // Initialize offline queue if enabled
        if (conf.offline_queue_max_size > 0) {
            m_offline_queue = std::make_unique<offline_queue>(
                conf.offline_queue_max_size, conf.offline_queue_max_bytes);
        }

        // Store backpressure settings
        m_backpressure_high_watermark = conf.backpressure_high_watermark;
        m_backpressure_low_watermark = conf.backpressure_low_watermark;
        m_backpressure_max_wait_ms = conf.backpressure_max_wait_ms;

        // Random number generator for jitter
        std::random_device rd;
        std::mt19937 rng(rd());

        // Server pool: address/port first, then `servers`; discovery may add more (on_info).
        m_servers.clear();
        m_server_index = 0;
        m_discover_servers = conf.discover_servers;
        if (!conf.address.empty()) {
            add_server(server_address{conf.address, conf.port, false});
        }
        for (const auto& url : conf.servers) {
            if (auto server = parse_server_address(url)) {
                add_server(std::move(*server));
            } else if (m_error_cb) {
                co_await m_error_cb(*this, fmt::format("ignoring invalid server address '{}'", url));
            }
        }
        if (m_servers.empty()) {
            if (m_error_cb) {
                co_await m_error_cb(*this, "no server address configured");
            }
            co_return;
        }
        m_tls_name_for_discovered = m_servers.front().host;
        std::size_t failed_in_round = 0;

        for (;;) {
            if (m_stop_flag) {
                co_return;
            }

            if (!m_is_connected) {
                const server_address server = m_servers[m_server_index % m_servers.size()];
                auto s = co_await do_connect(conf, server);
                if (s.failed() && !m_stop_flag && m_error_cb) {
                    // Failed attempts were retried silently: a rejected TLS certificate, an auth
                    // error or an unreachable server left the caller with no hint why it never
                    // connected. Backoff bounds how often this fires.
                    co_await m_error_cb(*this, fmt::format("connecting to {} failed: {}",
                                                           server.to_string(), s.error()));
                }
                if (s.failed()) {
                    // Move on to the next server straight away; back off only once every server
                    // in the pool has failed in a row.
                    m_server_index = (m_server_index + 1) % m_servers.size();
                    if (++failed_in_round < m_servers.size()) {
                        continue;
                    }
                    failed_in_round = 0;
                    // Check max attempts (0 = unlimited)
                    if (conf.retry_max_attempts > 0 && retry_count >= conf.retry_max_attempts) {
                        if (m_error_cb) {
                            co_await m_error_cb(*this, "max reconnection attempts reached");
                        }
                        co_return;
                    }

                    // Apply jitter to delay: delay * (1 ± jitter_factor)
                    uint32_t actual_delay = retry_delay_ms;
                    if (conf.retry_jitter_factor > 0.0f) {
                        float jitter_range = retry_delay_ms * conf.retry_jitter_factor;
                        std::uniform_real_distribution<float> dist(-jitter_range, jitter_range);
                        actual_delay = static_cast<uint32_t>(
                            std::max(1.0f, retry_delay_ms + dist(rng)));
                    }

                    m_reconnect_timer.expires_after(std::chrono::milliseconds(actual_delay));
                    auto wait_ec_result6 = co_await m_reconnect_timer.async_wait(
                        asio::as_tuple(asio::use_awaitable));
                    auto& [wait_ec] = wait_ec_result6;
                    if (m_stop_flag || wait_ec == asio::error::operation_aborted) {
                        co_return;
                    }

                    // Exponential backoff: double delay, cap at max
                    retry_delay_ms = std::min(retry_delay_ms * 2, conf.retry_max_delay_ms);
                    retry_count++;
                    continue;
                }

                // Reset backoff on successful connection
                retry_delay_ms = conf.retry_initial_delay_ms;
                retry_count = 0;
                failed_in_round = 0;
                {
                    std::lock_guard<std::mutex> lock(m_connected_server_mutex);
                    m_connected_server = server.to_string();
                }
                m_lame_duck_reported = false;

                // Update stats for reconnection
                if (m_stats.reconnect_count.load(std::memory_order_relaxed) > 0 ||
                    m_stats.connected_at.load(std::memory_order_acquire) !=
                        std::chrono::steady_clock::time_point{}) {
                    m_stats.reconnect_count.fetch_add(1, std::memory_order_relaxed);
                }
                m_stats.connected_at.store(std::chrono::steady_clock::now(),
                                           std::memory_order_release);
                m_pings_outstanding.store(0, std::memory_order_release);

                // Write failures from the connection that just went away - the in-flight writes
                // of a dropped socket easily reach the threshold - would otherwise keep the
                // breaker open, rejecting every publish, request and KV call on this healthy new
                // connection for circuit_breaker_timeout_ms (30 s by default).
                m_circuit_breaker.reset();

                m_is_connected = true;

                // Server-side subscriptions do not survive a TCP reconnect.
                // Replay every still-active local subscription before invoking
                // the connected callback so the connection is fully usable.
                auto resubscribe_status = co_await restore_subscriptions();
                if (resubscribe_status.failed()) {
                    m_is_connected = false;
                    ++m_connection_epoch;
                    asio::error_code ec;
                    m_socket.close(ec);
                    if (m_error_cb) {
                        co_await m_error_cb(*this, fmt::format(
                            "failed to restore subscriptions: {}",
                            resubscribe_status.error()));
                    }
                    continue;
                }

                // Start ping loop if configured
                if (m_ping_interval_ms > 0 &&
                    !m_ping_loop_running.exchange(true, std::memory_order_acq_rel)) {
                    auto self = this->shared_from_this();
                    asio::co_spawn(
                        m_strand,
                        [self]() -> asio::awaitable<void> { co_await self->ping_loop(); },
                        asio::detached);
                }

                // Drain offline queue if we have queued messages
                if (m_offline_queue && !m_offline_queue->empty()) {
                    co_await drain_offline_queue();
                }

                if (m_connected_cb) {
                    auto self = this->shared_from_this();
                    asio::co_spawn(
                        m_strand,
                        [self]() -> asio::awaitable<void> {
                            co_await self->m_connected_cb(*self);
                        },
                        asio::detached);
                }
            }

            bool should_disconnect = false;
            std::string disconnect_reason;
            try {
                co_await asio::async_read_until(m_socket, m_buf, std::string(protocol::crlf), asio::use_awaitable);

                std::istream is(&m_buf);
                m_protocol_error = false;
                auto s = co_await protocol_parser::parse_header(
                    header, is, *this, m_max_incoming_bytes);
                if (s.failed() || m_protocol_error) {
                    if (m_error_cb) {
                        auto message = s.failed()
                            ? fmt::format("protocol parse failed: {}", s.error())
                            : std::string("invalid message payload terminator");
                        co_await m_error_cb(*this, message);
                    }
                    should_disconnect = true;
                }
            } catch (const std::system_error& e) {
                should_disconnect = true;
                // operation_aborted: this side closed the socket on purpose (stop(), or the ping
                // loop, which reports its own reason).
                if (e.code() != asio::error::operation_aborted) {
                    disconnect_reason = e.code() == asio::error::eof ? "closed by the server"
                                                                     : e.code().message();
                }
            }

            if (should_disconnect && !disconnect_reason.empty() && !m_stop_flag && m_error_cb) {
                // The disconnected callback carries no reason; report it here.
                co_await m_error_cb(*this, fmt::format("connection lost: {}", disconnect_reason));
            }

            if (should_disconnect) {
                fail_pending_js_ack_waiters(
                    status(error_code::connection_closed, "connection disconnected"));
                if (m_js_ack_subscription) {
                    m_js_ack_subscription->cancel();
                    std::lock_guard<std::mutex> lock(m_subs_mutex);
                    m_subs.erase(m_js_ack_subscription->sid());
                }
                m_js_ack_subscription.reset();
                m_js_ack_inbox_base.clear();

                // Same for request(): fail what is pending now rather than letting each one wait
                // out its timeout, and rebuild the router (new inbox) on the next request.
                fail_pending_requests(
                    status(error_code::connection_closed, "connection disconnected"));
                if (m_request_subscription) {
                    m_request_subscription->cancel();
                    std::lock_guard<std::mutex> lock(m_subs_mutex);
                    m_subs.erase(m_request_subscription->sid());
                }
                m_request_subscription.reset();
                m_request_inbox_base.clear();

                m_is_connected = false;
                ++m_connection_epoch; // queued writes for this connection give up
                asio::error_code ec;
                m_socket.close(ec);
                m_buf.consume(m_buf.size());
                {
                    std::lock_guard<std::mutex> lock(m_connected_server_mutex);
                    m_connected_server.clear();
                }
                // Try another server first: the one just lost may be down for good.
                if (!m_servers.empty()) {
                    m_server_index = (m_server_index + 1) % m_servers.size();
                }

                if (m_disconnected_cb) {
                    co_await m_disconnected_cb(*this);
                }
            }
        }
        co_return;
    }

    awaitable<status> unsubscribe_impl(const isubscription_sptr& p) {
        auto sid = p->sid();

        {
            std::lock_guard<std::mutex> lock(m_subs_mutex);
            auto it = m_subs.find(sid);

            if (it == m_subs.end()) {
                co_return status(fmt::format("subscription not found {}", sid));
            }
            m_subs.erase(it);
        }

        std::string unsub_payload(fmt::format(fmt::runtime(protocol::unsub_fmt), sid));
        co_return co_await guarded_socket_write(asio::buffer(unsub_payload), "unsubscribe");
    }

    // Background coroutine for automatic write queue flushing
    asio::awaitable<void> auto_flush_loop() {
        while (m_is_connected && !m_stop_flag) {
            auto interval = m_write_queue.flush_interval();
            if (interval.count() == 0) {
                // Auto-flush disabled, stop the loop
                break;
            }

            // Wait for flush interval or until threshold exceeded
            m_flush_timer.expires_after(interval);
            auto ec_result3 = co_await m_flush_timer.async_wait(asio::as_tuple(asio::use_awaitable));
            auto& [ec] = ec_result3;

            if (ec || !m_is_connected || m_stop_flag) {
                break;
            }

            // Flush only when no other write is currently active.
            if (!m_write_queue.empty() && !m_write_in_progress) {
                co_await flush();
            }

            // If queue is empty and no new data, we can stop the loop
            // It will be restarted when new data is queued
            if (m_write_queue.empty()) {
                break;
            }
        }

        m_flush_running.store(false, std::memory_order_release);
        co_return;
    }

    asio::awaitable<status> restore_subscriptions() {
        std::vector<std::string> commands;
        {
            std::lock_guard<std::mutex> lock(m_subs_mutex);
            commands.reserve(m_subs.size());
            for (const auto& [sid, sub] : m_subs) {
                (void)sid;
                if (!sub->is_cancelled()) {
                    commands.push_back(sub->resubscribe_command());
                }
            }
        }

        for (const auto& command : commands) {
            auto write_status = co_await guarded_socket_write(
                asio::buffer(command), "resubscribe");
            if (write_status.failed()) co_return write_status;
        }
        co_return status{};
    }

    // Drain offline queue after reconnection
    asio::awaitable<void> drain_offline_queue() {
        if (!m_offline_queue) {
            co_return;
        }

        auto messages = m_offline_queue->drain();
        if (messages.empty()) {
            co_return;
        }

        size_t drained = 0;
        for (auto& msg : messages) {
            if (!m_is_connected || m_stop_flag) {
                // Connection lost, re-queue remaining messages
                for (size_t i = drained; i < messages.size(); ++i) {
                    m_offline_queue->enqueue(
                        messages[i].subject,
                        std::span<const char>(messages[i].payload.data(), messages[i].payload.size()),
                        messages[i].headers,
                        messages[i].reply_to ? optional<string_view>(*messages[i].reply_to) : std::nullopt);
                }
                break;
            }

            std::span<const char> payload_span(msg.payload.data(), msg.payload.size());
            status pub_status;
            if (msg.headers.empty()) {
                pub_status = co_await publish_impl(msg.subject, payload_span,
                    msg.reply_to ? optional<string_view>(*msg.reply_to) : std::nullopt);
            } else {
                pub_status = co_await publish_impl(msg.subject, payload_span, msg.headers,
                    msg.reply_to ? optional<string_view>(*msg.reply_to) : std::nullopt);
            }

            if (pub_status.ok()) {
                drained++;
                m_stats.offline_drained.fetch_add(1, std::memory_order_relaxed);
            } else {
                // Re-queue failed message (will be at back of queue)
                m_offline_queue->enqueue(msg.subject, payload_span, msg.headers,
                    msg.reply_to ? optional<string_view>(*msg.reply_to) : std::nullopt);
            }
        }

        co_return;
    }

    // Background coroutine for ping/pong keep-alive
    asio::awaitable<void> ping_loop() {
        while (m_is_connected && !m_stop_flag && !m_draining.load(std::memory_order_acquire)) {
            if (m_ping_interval_ms == 0) {
                // Ping disabled, stop the loop
                break;
            }

            // Wait for ping interval
            m_ping_timer.expires_after(std::chrono::milliseconds(m_ping_interval_ms));
            auto ec_result4 = co_await m_ping_timer.async_wait(asio::as_tuple(asio::use_awaitable));
            auto& [ec] = ec_result4;

            if (ec || !m_is_connected || m_stop_flag || m_draining.load(std::memory_order_acquire)) {
                break;
            }

            // Check for too many outstanding pings
            uint32_t outstanding = m_pings_outstanding.load(std::memory_order_acquire);
            if (outstanding >= m_max_pings_outstanding) {
                // Connection appears dead - too many unanswered pings
                if (m_error_cb) {
                    co_await m_error_cb(*this, fmt::format(
                        "connection timeout: {} pings without response", outstanding));
                }
                // Drop this connection and let run()'s read loop take its normal disconnect path,
                // which reconnects. (This used to call stop_on_strand(), which also set the
                // permanent stop flag: a connection that went stale - a hung server, a NAT entry
                // timing out - was then never reconnected at all.)
                asio::error_code ec;
                m_socket.cancel(ec);
                m_socket.close(ec);
                break;
            }

            // Send PING
            auto ping_status =
                co_await guarded_socket_write(asio::buffer("PING\r\n", 6), "ping_loop");
            if (ping_status.failed()) {
                // Connection error - will be handled by main read loop
                break;
            }
            m_pings_outstanding.fetch_add(1, std::memory_order_acq_rel);
            m_stats.pings_sent.fetch_add(1, std::memory_order_relaxed);
        }

        m_ping_loop_running.store(false, std::memory_order_release);
        co_return;
    }

    std::string prepare_info(const connect_config& o) {
        constexpr auto name = "nats_asio";
        constexpr auto lang = "cpp";
        constexpr auto version = "0.0.1";
        using nlohmann::json;
        json j = {
            {"verbose", o.verbose}, {"pedantic", o.pedantic}, {"name", name},
            {"lang", lang},         {"version", version},
            {"headers", true},      {"protocol", 1},
            // The server answers a request nobody is subscribed to with an immediate
            // "503 No Responders" status message; without this, such a request just timed out.
            {"no_responders", true},
        };

        if (o.user.has_value()) {
            j["user"] = o.user.value();
        }

        if (o.password.has_value()) {
            j["pass"] = o.password.value();
        }

        if (o.token.has_value()) {
            j["auth_token"] = o.token.value();
        }

        auto info = j.dump();
        auto connect_data = fmt::format(fmt::runtime(protocol::connect_fmt), info);
        return connect_data;
    }

    uint64_t next_sid() {
        return m_sid++;
    }

    // Get inbox string - uses pool if available, otherwise generates new
    // Always a fresh inbox. Inboxes were recycled through a pool, so a reply arriving after its
    // request (or a js_fetch) had given up was delivered to whichever later caller reused that
    // inbox. A new name costs a string concatenation.
    std::string get_inbox() {
        return generate_inbox();
    }

    void return_inbox(std::string&& /*inbox*/) {}

    std::atomic<uint64_t> m_sid;
    std::atomic<std::size_t> m_max_payload;
    aio& m_io;
    asio::strand<aio::executor_type> m_strand;
    asio::steady_timer m_reconnect_timer;
    asio::steady_timer m_ping_timer;
    asio::steady_timer m_flush_timer;

    std::atomic<bool> m_is_connected;
    std::atomic<bool> m_stop_flag;
    std::atomic<bool> m_draining{false};
    bool m_protocol_error{false};

    mutable std::mutex m_subs_mutex;
    std::unordered_map<uint64_t, subscription_sptr> m_subs;

    // Persistent JetStream publish ACK router (reply subject wildcard + token correlation)
    isubscription_sptr m_js_ack_subscription;
    std::string m_js_ack_inbox_base;
    uint64_t m_js_ack_next_token{0};
    std::unordered_map<uint64_t, std::shared_ptr<js_ack_wait_state>> m_js_ack_waiters;
    // request() reply routing - see ensure_request_router().
    isubscription_sptr m_request_subscription;
    std::string m_request_inbox_base;
    uint64_t m_request_next_token{0};
    std::unordered_map<uint64_t, std::shared_ptr<request_state>> m_request_waiters;
    bool m_request_router_setup_in_progress{false};
    std::deque<std::shared_ptr<asio::steady_timer>> m_request_router_waiters;
    bool m_js_ack_router_setup_in_progress{false};
    std::deque<std::shared_ptr<asio::steady_timer>> m_js_ack_router_waiters;

    on_connected_cb m_connected_cb;
    on_disconnected_cb m_disconnected_cb;
    on_error_cb m_error_cb;

    asio::streambuf m_buf;
    // See connect_config::max_incoming_bytes. Set by run() before the first read.
    std::size_t m_max_incoming_bytes = 64 * 1024 * 1024;

    // Buffer pools for reduced allocations in hot paths
    mutable buffer_pools m_pools;

    // Write coalescing queue
    write_queue m_write_queue;
    std::atomic<bool> m_flush_running{false};
    std::atomic<bool> m_immediate_flush_running{false};
    bool m_write_in_progress{false};
    uint64_t m_write_contention_count{0};
    std::atomic<uint64_t> m_write_ops{0};
    std::atomic<uint64_t> m_write_bytes{0};
    std::deque<std::shared_ptr<asio::steady_timer>> m_write_waiters;
    // Bumped on every disconnect (strand only); see guarded_socket_write.
    uint64_t m_connection_epoch{0};
    // Server pool (strand only) - see connect_config::servers / discover_servers.
    std::vector<server_address> m_servers;
    std::size_t m_server_index{0};
    bool m_lame_duck_reported{false}; // on_info reported this connection's server's lame duck mode
    bool m_discover_servers{true};
    std::string m_tls_name_for_discovered;
    mutable std::mutex m_connected_server_mutex;
    std::string m_connected_server;

    // KV prefix cache for efficient subject building
    mutable kv_prefix_cache m_kv_cache;

    // Connection statistics
    mutable connection_stats m_stats;

    // Ping/pong state
    std::atomic<uint32_t> m_pings_outstanding{0};
    std::atomic<bool> m_ping_loop_running{false};
    uint32_t m_ping_interval_ms{0};
    uint32_t m_ping_timeout_ms{0};
    uint32_t m_max_pings_outstanding{0};

    // Inbox pool for request-reply pattern
    std::unique_ptr<inbox_pool> m_inbox_pool;

    // Circuit breaker for publish operations
    circuit_breaker_impl m_circuit_breaker;

    // Compression settings
    uint32_t m_compression_threshold{0};
    int m_compression_level{3};

    // Publish retry settings
    uint32_t m_publish_retry_max{0};
    uint32_t m_publish_retry_initial_ms{100};
    uint32_t m_publish_retry_max_ms{5000};
    float m_publish_retry_multiplier{2.0f};

    // Offline message queue
    std::unique_ptr<offline_queue> m_offline_queue;

    // Backpressure settings
    uint32_t m_backpressure_high_watermark{1048576};
    uint32_t m_backpressure_low_watermark{262144};
    uint32_t m_backpressure_max_wait_ms{5000};

    std::shared_ptr<ssl::context> m_ssl_ctx;
    uni_socket<SocketType> m_socket;
};

// Implementation of js_subscription::send_ack (needs connection class to be complete)
template <class SocketType>
asio::awaitable<status> js_subscription<SocketType>::send_ack(
    const js_message& msg, std::string ack_body) {

    if (!m_active.load()) {
        co_return status(error_code::invalid_argument, "subscription is not active");
    }

    if (!msg.msg.reply_to) {
        co_return status(error_code::invalid_argument, "message has no reply subject for acknowledgment");
    }

    std::span<const char> payload(ack_body.data(), ack_body.size());
    co_return co_await m_conn->publish(*msg.msg.reply_to, payload, std::nullopt);
}

template <class SocketType>
asio::awaitable<status> js_subscription<SocketType>::send_ack(
    const js_message_view& msg, std::string ack_body) {

    if (!m_active.load()) {
        co_return status(error_code::invalid_argument, "subscription is not active");
    }

    if (!msg.msg.reply_to) {
        co_return status(error_code::invalid_argument, "message has no reply subject for acknowledgment");
    }

    std::span<const char> payload(ack_body.data(), ack_body.size());
    co_return co_await m_conn->publish(*msg.msg.reply_to, payload, std::nullopt);
}

// Batch ack implementation - sends all acks in a single write
template <class SocketType>
asio::awaitable<status> js_subscription<SocketType>::send_ack_batch(
    const std::vector<js_message>& messages, std::string_view ack_body) {

    if (!m_active.load()) {
        co_return status(error_code::invalid_argument, "subscription is not active");
    }

    if (messages.empty()) {
        co_return status();
    }

    // Build batch of PUB commands: "PUB reply_to len\r\nack_body\r\n" for each message
    std::string batch;
    // Estimate size: each ack is roughly "PUB <reply_to> <len>\r\n<ack_body>\r\n"
    // reply_to is typically ~60 chars, overhead ~20 chars
    batch.reserve(messages.size() * (80 + ack_body.size()));

    size_t acked_count = 0;
    for (const auto& msg : messages) {
        if (!msg.msg.reply_to) {
            continue;  // Skip messages without reply subject
        }
        // Format: PUB <reply_to> <payload_len>\r\n<payload>\r\n
        batch += fmt::format("PUB {} {}\r\n", *msg.msg.reply_to, ack_body.size());
        batch += ack_body;
        batch += "\r\n";
        ++acked_count;
    }

    if (acked_count == 0) {
        co_return status(error_code::invalid_argument, "no messages had reply subjects for acknowledgment");
    }

    // Send all acks in a single write
    std::span<const char> batch_span(batch.data(), batch.size());
    co_return co_await m_conn->write_raw(batch_span);
}

inline void load_certificates(const ssl_config& conf, ssl::context& ctx) {
    // (This used to pass ssl::context::tls_client - a method, not an option - to set_options(),
    // setting whatever option bits that enum value happened to equal.)
    ctx.set_options(ssl::context::default_workarounds | ssl::context::no_sslv2 |
                    ssl::context::no_sslv3 | ssl::context::no_tlsv1 | ssl::context::no_tlsv1_1);

    if (conf.verify) {
        ctx.set_verify_mode(ssl::verify_peer);
        if (conf.ca.empty()) {
            ctx.set_default_verify_paths(); // no CA given: trust the system store
        }
    } else {
        ctx.set_verify_mode(ssl::verify_none);
    }

    if (!conf.cert.empty()) {
        ctx.use_certificate(asio::buffer(conf.cert.data(), conf.cert.size()),
                            ssl::context::file_format::pem);
    }

    if (!conf.ca.empty()) {
        ctx.add_certificate_authority(asio::buffer(conf.ca.data(), conf.ca.size()));
    }

    if (!conf.key.empty()) {
        ctx.use_private_key(asio::buffer(conf.key.data(), conf.key.size()),
                            ssl::context::file_format::pem);
    }
}

inline iconnection_sptr create_connection(aio& io, const on_connected_cb& connected_cb,
                                          const on_disconnected_cb& disconnected_cb,
                                          const on_error_cb& error_cb,
                                          optional<ssl_config> ssl_conf) {
    if (ssl_conf.has_value()) {
        // tls_client negotiates TLS 1.2 or 1.3 (older versions are disabled in load_certificates);
        // tlsv12_client pinned 1.2.
        auto ssl_ctx = std::make_shared<ssl::context>(ssl::context::tls_client);
        load_certificates(ssl_conf.value(), *ssl_ctx);
        return std::make_shared<connection<ssl_socket>>(io, connected_cb, disconnected_cb, error_cb,
                                                        ssl_ctx);
    } else {
        return std::make_shared<connection<raw_socket>>(io, connected_cb, disconnected_cb,
                                                        error_cb);
    }
}

// Simplified connection factory - creates connection and starts it
inline iconnection_sptr connect(aio& io, string_view address, uint16_t port) {
    // No-op callbacks for simplified usage
    auto noop_connected = [](iconnection&) -> asio::awaitable<void> { co_return; };
    auto noop_disconnected = [](iconnection&) -> asio::awaitable<void> { co_return; };
    auto noop_error = [](iconnection&, string_view) -> asio::awaitable<void> { co_return; };

    auto conn = create_connection(io, noop_connected, noop_disconnected, noop_error, std::nullopt);

    connect_config conf;
    conf.address = std::string(address);
    conf.port = port;
    conn->start(conf);

    return conn;
}

// Simplified connection factory with SSL
inline iconnection_sptr connect(aio& io, string_view address, uint16_t port, ssl_config ssl_conf) {
    auto noop_connected = [](iconnection&) -> asio::awaitable<void> { co_return; };
    auto noop_disconnected = [](iconnection&) -> asio::awaitable<void> { co_return; };
    auto noop_error = [](iconnection&, string_view) -> asio::awaitable<void> { co_return; };

    auto conn = create_connection(io, noop_connected, noop_disconnected, noop_error, ssl_conf);

    connect_config conf;
    conf.address = std::string(address);
    conf.port = port;
    conn->start(conf);

    return conn;
}

} // namespace nats_asio
