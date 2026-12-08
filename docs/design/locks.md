# Locks and counters

## The primitives

All are single-key, run in one critical section of the key's shard, and are logged and replicated as their
**result** (`SET` or `DEL` with an absolute deadline), never as the command.

| command | meaning |
|---|---|
| `SET k v NX PX ms` | store only if the key does not exist |
| `SET k v XX` | store only if it does |
| `SET k v IFEQ old PX ms` | store only if the current value is `old` |
| `SET k v KEEPTTL` | replace the value, keep the deadline |
| `DELIFEQ k v` | delete only if the current value is `v` |
| `INCR DECR INCRBY DECRBY k` | atomic counter; keeps the TTL; refuses non-canonical integers and overflow |

`IFEQ` and `DELIFEQ` follow the names Valkey uses; they are not in Redis 7.

## A lock

```
token = a random string unique to this attempt
acquire:  SET lock:x <token> NX PX 30000        -> OK, or nil if somebody holds it
renew:    SET lock:x <token> IFEQ <token> PX 30000   (every ~10 s while working)
release:  DELIFEQ lock:x <token>
```

Why each part is there:

* **`PX`**: a holder that crashes must not keep the lock forever.
* **A unique token**: without it, a slow holder whose lock expired would release the *next* holder's lock.
* **Compare and write in one step**: `GET`, compare, `DEL` from the client has a gap in which the lock can expire
  and be taken by somebody else.

## What this lock does NOT guarantee

**It is a lease, not mutual exclusion.** A holder can pause (garbage collection, swapping, a network stall)
for longer than the TTL, wake up, and carry on while a second client holds the lock:

```
client A:  acquire ....[ paused 40 s ]........................ writes to the database  <- A thinks it holds the lock
server:            lock expires (30 s)
client B:                              acquire, writes to the database                 <- B really holds it
```

No cache can prevent this, because the cache is not involved in A's late write. The known fix is a **fencing
token**: the lock service hands out a number that only grows, and the protected resource rejects a number older
than one it has already seen.

**`INCR` after acquiring is not a fencing token.** It looks like one and is wrong, because acquire and
increment are two operations:

```
A: SET lock NX      -> OK
A: (pauses; lock expires)
B: SET lock NX      -> OK
B: INCR fence       -> 1      B holds the lock, with token 1
A: INCR fence       -> 2      A does not hold it, and now has the HIGHER token
```

A correct token must be issued in the same atomic step as the lock. DistCache does not provide one.

**Failover.** With `--repl-sync N` an acknowledged acquire is on N replicas before the client sees `OK`, so a
failover keeps it. With asynchronous replication (the default) a primary can die after answering `OK` and
before the replica got the record: the new primary then grants the same lock again.

**Use it for** reducing duplicate work (only one worker rebuilds a report, most of the time). **Do not use it
for** correctness that must never be violated; use the database's own transactions or a consensus service.

## Retries

`SET NX` and `INCR` are not safe to retry blindly after a lost connection: the first attempt may have been
applied. For a lock, `GET` the key and compare with your token. For a counter the ambiguity cannot be resolved
from the value alone; that needs a per-request id, which DistCache does not implement.
