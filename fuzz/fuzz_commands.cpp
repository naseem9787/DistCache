// Fuzz target for command execution AND the replication invariant.
//
// The write-ahead log and replicas never see commands, only the engine's stream of mutations
// (MutationObserver). So that stream must describe every change completely: here a second store is
// fed nothing but the stream, and after any sequence of commands it must hold exactly the same
// keys, values and deadlines as the first. The primary has a tiny capacity so evictions happen; the
// shadow, like a real replica, never evicts by itself.
//
// Input: a byte giving how far the clock moves between commands, then commands (inline or RESP).
#include <cstdint>
#include <cstdlib>
#include <map>
#include <string>
#include <string_view>
#include <utility>

#include "commands.hpp"
#include "resp.hpp"
#include "store.hpp"

#define REQUIRE(x) do { if (!(x)) std::abort(); } while (0)

namespace {

struct Shadow final : MutationObserver {
    Store& s;
    explicit Shadow(Store& store) : s(store) {}
    void on_set(const std::string& k, const std::string& v, std::optional<int64_t> ttl) override { s.set(k, v, ttl); }
    void on_del(const std::string& k) override { s.del(k); }
    void on_expire(const std::string& k, int64_t ttl) override { s.expire(k, ttl); }
    void on_persist(const std::string& k) override { s.persist(k); }
    void on_flush() override { s.clear(); }
};

std::map<std::string, std::pair<std::string, int64_t>> dump(const Store& s) {
    std::map<std::string, std::pair<std::string, int64_t>> d;
    s.for_each([&](const std::string& k, const std::string& v, int64_t ttl) { d[k] = {v, ttl}; });
    return d;
}

}  // namespace

extern "C" int LLVMFuzzerTestOneInput(const uint8_t* data, size_t size) {
    if (size == 0) return 0;
    int64_t now = 1'000'000;
    const int64_t step = data[0];
    Store primary([&] { return now; }, 4);
    Store replica([&] { return now; });
    Shadow shadow(replica);
    primary.set_observer(&shadow);

    std::string_view buf(reinterpret_cast<const char*>(data) + 1, size - 1);
    while (!buf.empty()) {
        const ParseResult r = parse_command(buf);
        if (r.status != ParseStatus::Ok) break;
        const std::string reply = execute(primary, r.args);
        REQUIRE(r.args.empty() || (reply.size() >= 3 && reply.substr(reply.size() - 2) == "\r\n"));
        REQUIRE(primary.consistent());
        REQUIRE(replica.consistent());
        now += step;
        buf.remove_prefix(r.consumed);
    }
    REQUIRE(dump(primary) == dump(replica));
    return 0;
}
