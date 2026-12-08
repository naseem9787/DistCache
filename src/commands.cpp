#include "commands.hpp"

#include <algorithm>
#include <cctype>
#include <charconv>
#include <optional>

#include "diag.hpp"
#include <chrono>
#include <unistd.h>

#include "glob.hpp"
#include "metrics.hpp"
#include "version.hpp"
#include "rate_limiter.hpp"
#include "resp.hpp"

namespace {

// Largest TTL we accept (~31 years in ms). Keeps now()+ttl far from int64 overflow.
constexpr int64_t kMaxTtlMs = 1'000'000'000'000LL;

const auto g_started = std::chrono::steady_clock::now();

std::string upper(std::string s) {
    std::transform(s.begin(), s.end(), s.begin(), [](unsigned char c) { return std::toupper(c); });
    return s;
}

// Replication gates on these two lists: a write command missing here would be accepted by a
// replica (tests/test_primitives.cpp checks every one of them).
bool is_write_command(const std::string& c) {
    return c == "SET" || c == "DEL" || c == "EXPIRE" || c == "PEXPIRE" || c == "PERSIST" || c == "RL.ACQUIRE" ||
           c == "INCR" || c == "DECR" || c == "INCRBY" || c == "DECRBY" || c == "DELIFEQ";
}
bool is_read_command(const std::string& c) {
    return c == "GET" || c == "EXISTS" || c == "TTL" || c == "PTTL" || c == "DBSIZE" || c == "KEYS" || c == "RL.PEEK";
}

std::string wrong_args(const std::string& cmd) {
    return resp_error("ERR wrong number of arguments for '" + cmd + "' command");
}

// Only the canonical spelling is a number, as in Redis: "007", "-0", "+1" and " 1" are not.
bool parse_i64(const std::string& s, int64_t& out) {
    auto [p, ec] = std::from_chars(s.data(), s.data() + s.size(), out);
    if (ec != std::errc() || p != s.data() + s.size()) return false;
    const size_t first_digit = s[0] == '-' ? 1 : 0;
    return s[first_digit] != '0' || s.size() == 1;  // a leading zero is only allowed in "0" itself
}

// Converts "<n>" in seconds or milliseconds to ms, rejecting junk and huge values.
// Returns an error reply on failure, empty string on success.
std::string parse_ttl(const std::string& text, bool seconds, int64_t& ms) {
    int64_t n;
    if (!parse_i64(text, n)) return resp_error("ERR value is not an integer or out of range");
    if (n > kMaxTtlMs / (seconds ? 1000 : 1) || n < -kMaxTtlMs) return resp_error("ERR invalid expire time");
    ms = seconds ? n * 1000 : n;
    return "";
}

// SET key value [NX | XX | IFEQ expected] [EX seconds | PX milliseconds | KEEPTTL]
// As in Redis, an option may be repeated (the last EX/PX value is the one that counts) but two
// options that contradict each other are a syntax error.
std::string cmd_set(Engine& store, const std::vector<std::string>& args) {
    if (args.size() < 3) return wrong_args("set");
    enum class Cond { Always, IfMissing, IfPresent, IfEqual };
    Cond cond = Cond::Always;
    const std::string* expected = nullptr;
    const std::string* ttl_text = nullptr;
    bool ttl_in_seconds = false;
    bool keep_ttl = false;
    for (size_t i = 3; i < args.size(); ++i) {
        const std::string opt = upper(args[i]);
        if (opt == "NX" || opt == "XX") {
            const Cond wanted = opt == "NX" ? Cond::IfMissing : Cond::IfPresent;
            if (cond != Cond::Always && cond != wanted) return resp_error("ERR syntax error");
            cond = wanted;
        } else if (opt == "IFEQ") {
            if (cond != Cond::Always || i + 1 >= args.size()) return resp_error("ERR syntax error");
            cond = Cond::IfEqual;
            expected = &args[++i];
        } else if (opt == "KEEPTTL") {
            if (ttl_text) return resp_error("ERR syntax error");
            keep_ttl = true;
        } else if (opt == "EX" || opt == "PX") {
            const bool seconds = opt == "EX";
            if (keep_ttl || (ttl_text && seconds != ttl_in_seconds) || i + 1 >= args.size())
                return resp_error("ERR syntax error");
            ttl_in_seconds = seconds;
            ttl_text = &args[++i];
        } else {
            return resp_error("ERR syntax error");
        }
    }
    std::optional<int64_t> ttl_ms;
    if (ttl_text) {
        int64_t ms = 0;
        std::string err = parse_ttl(*ttl_text, ttl_in_seconds, ms);
        if (!err.empty()) return err;
        if (ms <= 0) return resp_error("ERR invalid expire time in 'set' command");
        ttl_ms = ms;
    }
    if (cond == Cond::Always && !keep_ttl) {  // plain SET: nothing to read first
        store.set(args[1], args[2], ttl_ms);
        return resp_simple("OK");
    }
    bool stored = false;
    store.update(args[1], [&](const std::optional<std::string>& current) -> std::optional<EngineWrite> {
        if (cond == Cond::IfMissing && current) return std::nullopt;
        if (cond == Cond::IfPresent && !current) return std::nullopt;
        if (cond == Cond::IfEqual && (!current || *current != *expected)) return std::nullopt;
        stored = true;
        return EngineWrite{args[2], ttl_ms, keep_ttl, false};
    });
    return stored ? resp_simple("OK") : resp_null();
}

// INCR / DECR / INCRBY / DECRBY. The read, the addition and the write happen in one critical
// section, so concurrent increments are never lost. What is logged and replicated is the RESULT
// (a SET), never "add 1": applying a record twice must not count twice.
std::string cmd_incr(Engine& store, const std::string& key, int64_t delta) {
    std::string reply;
    store.update(key, [&](const std::optional<std::string>& current) -> std::optional<EngineWrite> {
        int64_t value = 0;
        if (current && !parse_i64(*current, value)) {
            reply = resp_error("ERR value is not an integer or out of range");
            return std::nullopt;
        }
        if (__builtin_add_overflow(value, delta, &value)) {
            reply = resp_error("ERR increment or decrement would overflow");
            return std::nullopt;
        }
        reply = resp_integer(value);
        return EngineWrite{std::to_string(value), std::nullopt, true, false};  // an INCR keeps the TTL
    });
    return reply;
}

// DELIFEQ key value: delete only if the key still holds `value`. This is how a lock is released
// safely: "GET, compare, DEL" from the client can delete a lock someone else acquired in between.
std::string cmd_delifeq(Engine& store, const std::vector<std::string>& args) {
    if (args.size() != 3) return wrong_args("delifeq");
    bool deleted = false;
    store.update(args[1], [&](const std::optional<std::string>& current) -> std::optional<EngineWrite> {
        if (!current || *current != args[2]) return std::nullopt;
        deleted = true;
        return EngineWrite{std::string(), std::nullopt, false, true};
    });
    return resp_integer(deleted ? 1 : 0);
}

// EXPIRE key seconds / PEXPIRE key milliseconds
std::string cmd_expire(Engine& store, const std::vector<std::string>& args, bool seconds) {
    if (args.size() != 3) return wrong_args(seconds ? "expire" : "pexpire");
    int64_t ms = 0;
    std::string err = parse_ttl(args[2], seconds, ms);
    if (!err.empty()) return err;
    return resp_integer(store.expire(args[1], ms) ? 1 : 0);
}

// TTL key (seconds) / PTTL key (milliseconds): -2 no key, -1 no expiry.
std::string cmd_ttl(Engine& store, const std::vector<std::string>& args, bool seconds) {
    if (args.size() != 2) return wrong_args(seconds ? "ttl" : "pttl");
    int64_t ms = store.ttl_ms(args[1]);
    if (ms < 0) return resp_integer(ms);
    return resp_integer(seconds ? (ms + 500) / 1000 : ms);  // seconds are rounded, like Redis
}

// Which counter a command belongs to (INFO "Commandstats").
metrics::Op op_of(const std::string& c) {
    using metrics::Op;
    if (c == "GET") return Op::Get;
    if (c == "SET") return Op::Set;
    if (c == "DEL" || c == "DELIFEQ") return Op::Del;
    if (c == "EXISTS") return Op::Exists;
    if (c == "INCR" || c == "DECR" || c == "INCRBY" || c == "DECRBY") return Op::Incr;
    if (c == "EXPIRE" || c == "PEXPIRE" || c == "PERSIST") return Op::Expire;
    if (c == "TTL" || c == "PTTL") return Op::Ttl;
    if (c == "RL.ACQUIRE" || c == "RL.PEEK") return Op::RateLimit;
    if (c == "PING") return Op::Ping;
    return Op::Other;
}

// `cmd` is args[0] upper-cased.
std::string dispatch(Engine& store, const std::string& cmd, const std::vector<std::string>& args, CommandHooks* hooks) {

    if (hooks && hooks->gates_commands()) {  // replication: READONLY on replicas, LOADING while syncing
        std::string why;
        if (is_write_command(cmd)) {
            if (!hooks->write_allowed(&why)) return resp_error(why);
        } else if (is_read_command(cmd)) {
            if (!hooks->read_allowed(&why)) return resp_error(why);
        }
    }

    if (cmd == "PING") {
        if (args.size() == 1) return resp_simple("PONG");
        if (args.size() == 2) return resp_bulk(args[1]);
        return wrong_args("ping");
    }
    if (cmd == "ECHO") {
        return args.size() == 2 ? resp_bulk(args[1]) : wrong_args("echo");
    }
    if (cmd == "SET") return cmd_set(store, args);
    if (cmd == "GET") {
        if (args.size() != 2) return wrong_args("get");
        auto v = store.get(args[1]);
        return v ? resp_bulk(*v) : resp_null();
    }
    if (cmd == "DEL") {
        if (args.size() < 2) return wrong_args("del");
        long long removed = 0;
        for (size_t i = 1; i < args.size(); ++i) removed += store.del(args[i]) ? 1 : 0;
        return resp_integer(removed);
    }
    if (cmd == "INCR" || cmd == "DECR") {
        if (args.size() != 2) return wrong_args(cmd == "INCR" ? "incr" : "decr");
        return cmd_incr(store, args[1], cmd == "INCR" ? 1 : -1);
    }
    if (cmd == "INCRBY" || cmd == "DECRBY") {
        const bool by = cmd == "INCRBY";
        if (args.size() != 3) return wrong_args(by ? "incrby" : "decrby");
        int64_t n;
        if (!parse_i64(args[2], n)) return resp_error("ERR value is not an integer or out of range");
        if (!by && n == INT64_MIN) return resp_error("ERR decrement would overflow");
        return cmd_incr(store, args[1], by ? n : -n);
    }
    if (cmd == "DELIFEQ") return cmd_delifeq(store, args);
    if (cmd == "EXISTS") {  // counts the keys that exist; a key named twice counts twice, like Redis
        if (args.size() < 2) return wrong_args("exists");
        long long found = 0;
        for (size_t i = 1; i < args.size(); ++i) found += store.ttl_ms(args[i]) != -2 ? 1 : 0;
        return resp_integer(found);
    }
    if (cmd == "RL.ACQUIRE") return ratelimit::run(store, args, true);
    if (cmd == "RL.PEEK") return ratelimit::run(store, args, false);
    if (cmd == "EXPIRE") return cmd_expire(store, args, true);
    if (cmd == "PEXPIRE") return cmd_expire(store, args, false);
    if (cmd == "TTL") return cmd_ttl(store, args, true);
    if (cmd == "PTTL") return cmd_ttl(store, args, false);
    if (cmd == "PERSIST") {
        if (args.size() != 2) return wrong_args("persist");
        return resp_integer(store.persist(args[1]) ? 1 : 0);
    }
    if (cmd == "DBSIZE") {
        return resp_integer(static_cast<long long>(store.size()));
    }
    if (cmd == "KEYS") {
        // O(number of keys) and it builds the whole reply in memory: an administrative command
        // (the router uses it to find the keys to migrate), not something for the request path.
        // The engine copies one shard at a time, so it never holds more than one shard's lock.
        if (args.size() != 2) return wrong_args("keys");
        std::vector<std::string> keys;
        store.for_each([&](const std::string& k, const std::string&, int64_t) {
            if (glob_match(args[1], k)) keys.push_back(k);
        });
        std::string out = "*" + std::to_string(keys.size()) + "\r\n";
        for (const auto& k : keys) out += resp_bulk(k);
        return out;
    }
    if (cmd == "INFO") {
        const auto rl = ratelimit::counters();
        const auto up = std::chrono::duration_cast<std::chrono::seconds>(std::chrono::steady_clock::now() - g_started).count();
        return resp_bulk(std::string("# Server\r\ndistcache_version:" DISTCACHE_VERSION "\r\nprocess_id:") + std::to_string(getpid()) +
                         "\r\nuptime_seconds:" + std::to_string(up) + "\r\n# Concurrency\r\nmode:" + store.mode() +
                         "\r\nshards:" + std::to_string(store.shards()) +
                         "\r\n# Stats\r\nkeys:" + std::to_string(store.size()) +
                         "\r\nmax_keys:" + std::to_string(store.max_keys()) +
                         "\r\nevicted_keys:" + std::to_string(store.evicted_keys()) +
                         "\r\nexpired_keys:" + std::to_string(store.expired_keys()) +
                         "\r\nrl_allowed:" + std::to_string(rl.allowed) + "\r\nrl_denied:" + std::to_string(rl.denied) +
                         "\r\nrl_errors:" + std::to_string(rl.errors) + "\r\n" + metrics::info() +
                         (hooks ? hooks->info() : std::string("# Persistence\r\nenabled:no\r\n")) +
#ifdef DISTCACHE_DIAGNOSTICS
                         diag::report()
#else
                         std::string()
#endif
                         );
    }
    if (cmd == "SAVE") {
        if (args.size() != 1) return wrong_args("save");
        if (!hooks) return resp_error("ERR persistence is not enabled (start with --dir)");
        std::string err;
        return hooks->save(&err) ? resp_simple("OK") : resp_error("ERR " + err);
    }
    if (hooks) {  // node control commands (ROLE / LEASE / PROMOTE / REPLICAOF) when replication is enabled
        bool handled = false;
        std::string r = hooks->control(args, &handled);
        if (handled) return r;
    }
    if (cmd == "COMMAND") {
        return "*0\r\n";  // redis-cli asks for this on startup; an empty list is fine
    }
    return resp_error("ERR unknown command '" + args[0] + "'");
}

}  // namespace

std::string execute(Engine& store, const std::vector<std::string>& args, CommandHooks* hooks) {
    if (args.empty()) return "";  // blank line: nothing to say
    const std::string cmd = upper(args[0]);
    const auto start = std::chrono::steady_clock::now();
    std::string reply = dispatch(store, cmd, args, hooks);
    const auto took = std::chrono::steady_clock::now() - start;
    metrics::record_command(op_of(cmd), static_cast<uint64_t>(std::chrono::duration_cast<std::chrono::nanoseconds>(took).count()));
    return reply;
}
