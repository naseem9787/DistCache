#include "metrics.hpp"

#include <algorithm>
#include <cmath>
#include <cstdio>
#include <memory>
#include <mutex>
#include <vector>

namespace metrics {

namespace {

constexpr size_t kOps = static_cast<size_t>(Op::kCount);
const char* const kOpNames[kOps] = {"get", "set", "del", "exists", "incr", "expire", "ttl", "ratelimit", "ping", "other"};

// One writer (the owning thread), any number of readers.
struct Histogram {
    std::array<std::atomic<uint64_t>, kBuckets> n{};
    void record(uint64_t v) {
        auto& b = n[bucket_index(v)];
        b.store(b.load(std::memory_order_relaxed) + 1, std::memory_order_relaxed);
    }
    void add_to(Counts& out) const {
        for (size_t i = 0; i < kBuckets; ++i) out[i] += n[i].load(std::memory_order_relaxed);
    }
};

struct alignas(64) Slot {
    Histogram exec;
    Histogram ack_wait;
    std::array<std::atomic<uint64_t>, kOps> calls{};
};

struct Registry {
    std::mutex mu;
    std::vector<std::unique_ptr<Slot>> slots;  // never shrinks: counts survive their thread
    std::vector<Slot*> idle;                   // slots of finished threads, reused by new ones
};

// Leaked on purpose: thread_local destructors may run after static destructors at exit.
Registry& registry() {
    static Registry* r = new Registry;
    return *r;
}

struct Lease {
    Slot* slot;
    Lease() {
        Registry& r = registry();
        std::lock_guard<std::mutex> g(r.mu);
        if (r.idle.empty()) {
            r.slots.push_back(std::make_unique<Slot>());
            slot = r.slots.back().get();
        } else {
            slot = r.idle.back();
            r.idle.pop_back();
        }
    }
    ~Lease() {
        Registry& r = registry();
        std::lock_guard<std::mutex> g(r.mu);
        r.idle.push_back(slot);
    }
};

Slot& local() {
    thread_local Lease lease;
    return *lease.slot;
}

// Connection events are rare compared with requests, so plain shared atomics are fine.
std::atomic<uint64_t> g_connected{0}, g_connections_total{0}, g_output_limit{0};

}  // namespace

size_t bucket_index(uint64_t v) {
    if (v < (1u << kSubBits)) return static_cast<size_t>(v);        // 0..15: exact
    const int exp = std::min(63 - __builtin_clzll(v), kMaxExp);     // highest set bit
    if (v >= (uint64_t{1} << (kMaxExp + 1))) return kBuckets - 1;
    const size_t sub = (v >> (exp - kSubBits)) & ((1u << kSubBits) - 1);  // next 4 bits
    return (static_cast<size_t>(exp - kSubBits + 1) << kSubBits) + sub;
}

uint64_t bucket_upper(size_t index) {
    if (index < (1u << kSubBits)) return index;
    const int shift = static_cast<int>(index >> kSubBits) - 1;
    const uint64_t sub = index & ((1u << kSubBits) - 1);
    return (((uint64_t{1} << kSubBits) + sub + 1) << shift) - 1;
}

uint64_t percentile(const Counts& counts, double q) {
    uint64_t total = 0;
    for (uint64_t c : counts) total += c;
    if (total == 0) return 0;
    const uint64_t rank = std::max<uint64_t>(1, static_cast<uint64_t>(std::ceil(q * static_cast<double>(total))));
    uint64_t seen = 0;
    for (size_t i = 0; i < kBuckets; ++i) {
        seen += counts[i];
        if (seen >= rank) return bucket_upper(i);
    }
    return bucket_upper(kBuckets - 1);
}

void record_command(Op op, uint64_t nanos) {
    Slot& s = local();
    auto& c = s.calls[static_cast<size_t>(op)];
    c.store(c.load(std::memory_order_relaxed) + 1, std::memory_order_relaxed);
    if (op != Op::Other) s.exec.record(nanos);  // see metrics.hpp: data commands only
}

void record_ack_wait(uint64_t nanos) { local().ack_wait.record(nanos); }

void connection_opened() {
    g_connected.fetch_add(1, std::memory_order_relaxed);
    g_connections_total.fetch_add(1, std::memory_order_relaxed);
}
void connection_closed() { g_connected.fetch_sub(1, std::memory_order_relaxed); }
void output_limit_disconnect() { g_output_limit.fetch_add(1, std::memory_order_relaxed); }

std::string info() {
    Counts exec{}, wait{};
    std::array<uint64_t, kOps> calls{};
    {
        Registry& r = registry();
        std::lock_guard<std::mutex> g(r.mu);
        for (const auto& s : r.slots) {
            s->exec.add_to(exec);
            s->ack_wait.add_to(wait);
            for (size_t i = 0; i < kOps; ++i) calls[i] += s->calls[i].load(std::memory_order_relaxed);
        }
    }
    auto line = [](const std::string& name, uint64_t v) { return name + ":" + std::to_string(v) + "\r\n"; };
    auto usec = [](const std::string& name, uint64_t nanos) {
        char buf[48];
        std::snprintf(buf, sizeof buf, "%.3f", static_cast<double>(nanos) / 1000.0);
        return name + ":" + buf + "\r\n";
    };

    uint64_t total = 0, waits = 0, samples = 0;
    for (uint64_t c : calls) total += c;
    for (uint64_t c : wait) waits += c;
    for (uint64_t c : exec) samples += c;

    std::string out = "# Clients\r\n" + line("connected_clients", g_connected.load()) +
                      line("total_connections_received", g_connections_total.load()) +
                      line("output_limit_disconnections", g_output_limit.load()) +
                      "# Commandstats\r\n" + line("total_commands_processed", total);
    for (size_t i = 0; i < kOps; ++i) out += line(std::string("calls_") + kOpNames[i], calls[i]);
    out += "# Latency\r\n" + line("exec_samples", samples) + usec("exec_p50_usec", percentile(exec, 0.50)) + usec("exec_p99_usec", percentile(exec, 0.99)) +
           usec("exec_p999_usec", percentile(exec, 0.999)) + line("ack_wait_count", waits) +
           usec("ack_wait_p50_usec", percentile(wait, 0.50)) + usec("ack_wait_p99_usec", percentile(wait, 0.99));
    return out;
}

}  // namespace metrics
