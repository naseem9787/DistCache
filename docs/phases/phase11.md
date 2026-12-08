# Phase 11: usable primitives, visibility, and testing against the outside world

Version 1.1.0. The system could store and fail over, but you could not build a counter or a lock on it, could
not see what it was doing, and every test had been written by the same person who wrote the code.

## Added

| | what | where |
|---|---|---|
| counters | `INCR DECR INCRBY DECRBY`, `EXISTS` | `src/commands.cpp` |
| conditional writes | `SET ... NX \| XX \| IFEQ v`, `KEEPTTL`, `DELIFEQ` | `src/commands.cpp`, `Engine::update` |
| metrics | per-command counters, execution and ack-wait latency histograms, connection counters in `INFO` | `src/metrics.*` |
| back-pressure | a connection with more than `--max-output-mb` (256) unread reply bytes is closed | `src/server.cpp` |
| dashboard | live cluster page, Prometheus `/metrics`, an optional write load that checks for lost writes | `tools/dashboard.py` |
| fuzzing | two libFuzzer targets, run in CI under ASan + UBSan | `fuzz/` |
| differential test | the same random commands to DistCache and real Redis, run in CI | `tools/diff_redis.py` |

## Decisions worth explaining

**Replicate results, not commands.** `INCR` is logged as `SET key <result> [PXAT deadline]`. A log record can
then be applied twice (recovery, resync, retried stream) without counting twice, and the replica needs no
arithmetic. The price: the record carries the whole value.

**One primitive for all read-modify-write.** `Engine::update(key, fn)` already existed for the rate limiter. It
gained "keep the TTL" and "delete", which is all that `INCR`, conditional `SET` and `DELIFEQ` need. No new
locking, no new replication path.

**The router must not treat `SET NX` like `SET`.** During a migration a blind `SET` deletes the old owner's
copy first and writes to the new owner. Applied to `SET NX` that deletes a held lock and grants it again.
Commands that look at the existing value are now sent to whichever node currently holds the key, and if either
node cannot answer, the command fails instead of guessing. `RouterPrimitives...` holds a migration open and
checks every such command; with the naive version it fails with the lock stolen.

**Metrics must not add contention.** Each thread writes its own histogram (a relaxed load and store, no
read-modify-write); `INFO` merges them. Buckets are log-linear (16 per power of two), so any value is known to
within 6.25 % in about 600 counters.

## Found while building this

1. **The latency metric was lying.** The dashboard showed replicas with a p99 of 67-100 ms. A replica serves
   almost no data commands, so a few slow control commands (`REPLICAOF` joins a thread) were the p99. Control
   and admin commands are now counted but excluded from the percentiles.
2. **A replica attached makes each write about 20x more expensive to execute** (0.6 us to 14.8 us): the writer
   pays to wake the sleeping sender thread, inside the shard lock. An obvious fix gave +27 % to +72 %
   throughput and was rejected because it multiplied replica lag
   ([data](../benchmarks/phase11/replication-wake.txt)).
3. **`TTL` could answer "no expiry" for an expiring key** if the deadline passed between the engine's two clock
   reads. Found by reading, reproduced with a clock that advances on every call.
4. **A 12-byte request could make the parser allocate about 32 MB** (`*1048576`), because it reserved the
   claimed argument count before the arguments had arrived. Found by reading; the reservation is now bounded by
   the bytes present.
5. **No limit on a slow reader's reply buffer**: one connection could grow the server without bound.
6. **Numbers such as `007` were accepted as arguments** where Redis rejects them.
7. **Sync replication does not make reads safe**, and this had not been written down: another client can read a
   value before any replica has it. Not changed, documented as limitation 17 in the
   [failure model](../design/failure-model.md).
8. **`SET k v NX NX` was a syntax error here and is not in Redis.** Found by the differential test on its first
   run in CI: Redis lets an option repeat and takes the last expiry. Fixed, with a test.

Test results under Release, ASan + UBSan and TSan: [data](../benchmarks/phase11/sanitizers.txt).

## Cost

Metrics and the limit check: 2.4 % (pipeline 1) and 3.9 % (pipeline 16) lower throughput than the previous
build ([data](../benchmarks/phase11/metrics-overhead.txt)).

## Not done

No authentication or TLS; no fencing tokens ([why `INCR` is not one](../design/locks.md)); no `MGET`/`MSET`
(across shards they cannot be atomic, and pretending would be worse than not having them); no lists, sets or
hashes; `IFEQ`/`DELIFEQ` are not compared against Redis (they are not in Redis 7).
