#pragma once
// Process-wide server metrics, shown by INFO.
//
// LATENCY HISTOGRAM. Percentiles need a distribution, and keeping every sample is out of the
// question at millions of requests per second. So values are counted in LOG-LINEAR buckets, the
// idea behind HdrHistogram: each power of two is cut into 16 equal sub-buckets. Any value is then
// known to within 1/16 (6.25 %) whether it is 40 ns or 4 s, in a fixed ~600 counters.
//
// NO SHARED HOT COUNTERS. If every worker incremented the same atomics, the cache line holding them
// would bounce between cores on every request. Instead each thread owns a private slot that only it
// writes (a relaxed load + store, not even an atomic read-modify-write), and INFO adds the slots up
// when asked. The totals are therefore not a point-in-time snapshot, which is fine for monitoring.
//
// WHAT IS MEASURED, exactly:
//   exec      time inside execute() for DATA commands: the command's own work, lock waits included.
//             It does NOT include queueing in the socket, parsing, or sending: this is service
//             time, not the response time a client sees. Control and admin commands (ROLE, LEASE,
//             REPLICAOF, INFO, SAVE, KEYS, ...) are counted but left out of the percentiles: on a
//             replica, which serves little else, one slow REPLICAOF would BE the p99.
//   ack_wait  how long a reply was held back for fsync (fsync=always) or replica acks (sync N).
#include <array>
#include <atomic>
#include <cstddef>
#include <cstdint>
#include <string>

namespace metrics {

constexpr int kSubBits = 4;                           // 16 sub-buckets per power of two
constexpr int kMaxExp = 39;                           // values up to 2^40 ns (18 minutes)
constexpr size_t kBuckets = (kMaxExp - kSubBits + 2) << kSubBits;

size_t bucket_index(uint64_t value);
uint64_t bucket_upper(size_t index);                  // largest value that lands in this bucket

using Counts = std::array<uint64_t, kBuckets>;
// Smallest bucket bound with at least `q` (0..1] of the samples at or below it; 0 if empty.
uint64_t percentile(const Counts& counts, double q);

enum class Op { Get, Set, Del, Exists, Incr, Expire, Ttl, RateLimit, Ping, Other, kCount };

void record_command(Op op, uint64_t nanos);
void record_ack_wait(uint64_t nanos);
void connection_opened();
void connection_closed();
void output_limit_disconnect();

std::string info();                                   // the INFO sections, CRLF terminated

}  // namespace metrics
