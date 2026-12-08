// Atomic single-key primitives: counters (INCR family), conditional SET (NX / XX / IFEQ / KEEPTTL),
// compare-and-delete (DELIFEQ), the lock built from them, and how the router runs them while a
// key is in the middle of moving between nodes.
#include <gtest/gtest.h>

#include <atomic>
#include <memory>
#include <string>
#include <thread>
#include <vector>

#include "commands.hpp"
#include "router.hpp"
#include "server.hpp"
#include "store.hpp"
#include "synced_store.hpp"
#include "test_client.hpp"

namespace {

std::string run(Engine& s, std::vector<std::string> args) { return execute(s, args); }

struct FakeClock {
    int64_t t = 1000;
    Store::Clock fn() { return [this] { return t; }; }
};

const std::string kNil = "$-1\r\n";
const std::string kOk = "+OK\r\n";
std::string bulk(const std::string& v) { return "$" + std::to_string(v.size()) + "\r\n" + v + "\r\n"; }
bool is_error(const std::string& r) { return !r.empty() && r[0] == '-'; }

}  // namespace

// ---- counters ---------------------------------------------------------------------------------

TEST(Counters, IncrAndDecrStartFromZeroAndAddAndSubtract) {
    Store s;
    EXPECT_EQ(run(s, {"INCR", "n"}), ":1\r\n");
    EXPECT_EQ(run(s, {"INCR", "n"}), ":2\r\n");
    EXPECT_EQ(run(s, {"INCRBY", "n", "40"}), ":42\r\n");
    EXPECT_EQ(run(s, {"DECR", "n"}), ":41\r\n");
    EXPECT_EQ(run(s, {"DECRBY", "n", "50"}), ":-9\r\n");
    EXPECT_EQ(run(s, {"INCRBY", "n", "-1"}), ":-10\r\n");
    EXPECT_EQ(run(s, {"GET", "n"}), bulk("-10"));
}

TEST(Counters, OnlyTheCanonicalSpellingOfAnIntegerIsANumberAndAFailureChangesNothing) {
    Store s;
    for (const char* v : {"abc", "007", "+1", " 1", "1 ", "-0", "1.5", "", "9223372036854775808"}) {
        run(s, {"SET", "k", v});
        EXPECT_TRUE(is_error(run(s, {"INCR", "k"}))) << "'" << v << "'";
        EXPECT_EQ(run(s, {"GET", "k"}), bulk(v)) << "'" << v << "'";
    }
}

TEST(Counters, NumbersInArgumentsMustBeCanonicalToo) {
    Store s;
    for (const char* n : {"007", "-0", "+1", "01"}) {
        EXPECT_TRUE(is_error(run(s, {"INCRBY", "k", n}))) << n;
        EXPECT_TRUE(is_error(run(s, {"SET", "k", "v", "EX", n}))) << n;
    }
    EXPECT_EQ(s.size(), 0u);
    EXPECT_EQ(run(s, {"INCRBY", "k", "0"}), ":0\r\n");
}

TEST(Counters, OverflowIsAnErrorNotAWrapAround) {
    Store s;
    run(s, {"SET", "k", "9223372036854775807"});
    EXPECT_TRUE(is_error(run(s, {"INCR", "k"})));
    EXPECT_EQ(run(s, {"GET", "k"}), bulk("9223372036854775807"));
    run(s, {"SET", "k", "-9223372036854775808"});
    EXPECT_TRUE(is_error(run(s, {"DECR", "k"})));
    EXPECT_TRUE(is_error(run(s, {"DECRBY", "k", "-9223372036854775808"})));  // -INT64_MIN does not exist
    EXPECT_EQ(run(s, {"GET", "k"}), bulk("-9223372036854775808"));
}

TEST(Counters, IncrKeepsTheTtlSoAFixedWindowCounterStillExpires) {
    FakeClock c;
    Store s(c.fn());
    EXPECT_EQ(run(s, {"INCR", "window"}), ":1\r\n");
    EXPECT_EQ(run(s, {"PEXPIRE", "window", "1000"}), ":1\r\n");
    c.t += 600;
    EXPECT_EQ(run(s, {"INCR", "window"}), ":2\r\n");
    EXPECT_EQ(run(s, {"PTTL", "window"}), ":400\r\n");  // not cleared, not restarted
    c.t += 400;
    EXPECT_EQ(run(s, {"INCR", "window"}), ":1\r\n");    // a new window
    EXPECT_EQ(run(s, {"PTTL", "window"}), ":-1\r\n");
    EXPECT_TRUE(s.consistent());
}

TEST(Counters, ArgumentErrors) {
    Store s;
    for (const auto& c : std::vector<std::vector<std::string>>{
             {"INCR"}, {"INCR", "a", "b"}, {"INCRBY", "a"}, {"INCRBY", "a", "x"}, {"DECRBY", "a", "1", "2"},
             {"DELIFEQ", "a"}, {"EXISTS"}})
        EXPECT_TRUE(is_error(run(s, c))) << c[0] << " with " << c.size() - 1 << " args";
    EXPECT_EQ(s.size(), 0u);
}

TEST(Counters, ConcurrentIncrementsAreNeverLost) {
    ShardedStore s(8);
    constexpr int kThreads = 8, kEach = 5000;
    std::vector<std::thread> ts;
    for (int t = 0; t < kThreads; ++t)
        ts.emplace_back([&] { for (int i = 0; i < kEach; ++i) execute(s, {"INCR", "hot"}); });
    for (auto& t : ts) t.join();
    EXPECT_EQ(run(s, {"GET", "hot"}), bulk(std::to_string(kThreads * kEach)));
}

// ---- conditional SET and compare-and-delete ----------------------------------------------------

TEST(ConditionalSet, NxXxAndIfeq) {
    Store s;
    EXPECT_EQ(run(s, {"SET", "k", "a", "XX"}), kNil);        // nothing to replace
    EXPECT_EQ(run(s, {"SET", "k", "a", "IFEQ", "a"}), kNil);  // missing is not equal to anything
    EXPECT_EQ(run(s, {"GET", "k"}), kNil);
    EXPECT_EQ(run(s, {"SET", "k", "a", "NX"}), kOk);
    EXPECT_EQ(run(s, {"SET", "k", "b", "nx"}), kNil);
    EXPECT_EQ(run(s, {"GET", "k"}), bulk("a"));
    EXPECT_EQ(run(s, {"SET", "k", "b", "XX"}), kOk);
    EXPECT_EQ(run(s, {"SET", "k", "c", "IFEQ", "a"}), kNil);
    EXPECT_EQ(run(s, {"SET", "k", "c", "IFEQ", "b"}), kOk);
    EXPECT_EQ(run(s, {"GET", "k"}), bulk("c"));
}

TEST(ConditionalSet, KeepTtlKeepsItAndAPlainSetClearsIt) {
    FakeClock c;
    Store s(c.fn());
    run(s, {"SET", "k", "a", "PX", "5000"});
    c.t += 1000;
    EXPECT_EQ(run(s, {"SET", "k", "b", "KEEPTTL"}), kOk);
    EXPECT_EQ(run(s, {"PTTL", "k"}), ":4000\r\n");
    EXPECT_EQ(run(s, {"SET", "k", "c"}), kOk);
    EXPECT_EQ(run(s, {"PTTL", "k"}), ":-1\r\n");
    EXPECT_EQ(run(s, {"SET", "fresh", "v", "KEEPTTL"}), kOk);  // no TTL to keep
    EXPECT_EQ(run(s, {"PTTL", "fresh"}), ":-1\r\n");
    EXPECT_TRUE(s.consistent());
}

TEST(ConditionalSet, ContradictoryOptionsAreSyntaxErrors) {
    Store s;
    for (const auto& c : std::vector<std::vector<std::string>>{
             {"SET", "k", "v", "NX", "XX"}, {"SET", "k", "v", "NX", "IFEQ", "a"}, {"SET", "k", "v", "IFEQ"},
             {"SET", "k", "v", "KEEPTTL", "EX", "1"}, {"SET", "k", "v", "EX", "1", "KEEPTTL"},
             {"SET", "k", "v", "EX", "1", "PX", "1"}, {"SET", "k", "v", "BOGUS"}})
        EXPECT_TRUE(is_error(run(s, c)));
    EXPECT_EQ(s.size(), 0u);
}

// Found by the differential test: Redis accepts a repeated option, this server rejected it.
TEST(ConditionalSet, ARepeatedOptionIsAllowedAndTheLastExpiryCounts) {
    FakeClock c;
    Store s(c.fn());
    EXPECT_EQ(run(s, {"SET", "k", "a", "NX", "nx"}), kOk);
    EXPECT_EQ(run(s, {"SET", "k", "b", "XX", "XX"}), kOk);
    EXPECT_EQ(run(s, {"SET", "k", "c", "PX", "1000", "PX", "5000"}), kOk);
    EXPECT_EQ(run(s, {"PTTL", "k"}), ":5000\r\n");
    EXPECT_EQ(run(s, {"SET", "k", "d", "KEEPTTL", "KEEPTTL"}), kOk);
    EXPECT_EQ(run(s, {"PTTL", "k"}), ":5000\r\n");
    EXPECT_EQ(run(s, {"SET", "k", "e", "EX", "junk", "EX", "2"}), kOk);  // only the last value is read
    EXPECT_EQ(run(s, {"PTTL", "k"}), ":2000\r\n");
    EXPECT_TRUE(is_error(run(s, {"SET", "k", "f", "EX", "2", "EX", "junk"})));
    EXPECT_EQ(run(s, {"GET", "k"}), bulk("e"));
}

// The whole life of a lock: acquire, contend, renew, release, expiry, and the stale holder.
TEST(Lock, AcquireRenewReleaseAndAStaleHolderCannotTouchTheNewOwnersLock) {
    FakeClock c;
    Store s(c.fn());
    EXPECT_EQ(run(s, {"SET", "lock", "alice", "NX", "PX", "1000"}), kOk);
    EXPECT_EQ(run(s, {"SET", "lock", "bob", "NX", "PX", "1000"}), kNil);
    EXPECT_EQ(run(s, {"DELIFEQ", "lock", "bob"}), ":0\r\n");  // not Bob's to release

    c.t += 800;
    EXPECT_EQ(run(s, {"SET", "lock", "alice", "IFEQ", "alice", "PX", "1000"}), kOk);  // heartbeat
    EXPECT_EQ(run(s, {"PTTL", "lock"}), ":1000\r\n");

    c.t += 1000;  // Alice stalls (GC pause, partition) and the lock expires
    EXPECT_EQ(run(s, {"SET", "lock", "bob", "NX", "PX", "1000"}), kOk);
    EXPECT_EQ(run(s, {"SET", "lock", "alice", "IFEQ", "alice", "PX", "1000"}), kNil);  // cannot renew
    EXPECT_EQ(run(s, {"DELIFEQ", "lock", "alice"}), ":0\r\n");                          // cannot release
    EXPECT_EQ(run(s, {"GET", "lock"}), bulk("bob"));
    EXPECT_EQ(run(s, {"DELIFEQ", "lock", "bob"}), ":1\r\n");
    EXPECT_EQ(run(s, {"EXISTS", "lock"}), ":0\r\n");
    EXPECT_TRUE(s.consistent());
}

TEST(Lock, ExactlyOneOfManyConcurrentClientsAcquiresIt) {
    ShardedStore s(8);
    for (int round = 0; round < 200; ++round) {
        const std::string key = "lock:" + std::to_string(round);
        std::atomic<int> winners{0};
        std::vector<std::thread> ts;
        for (int t = 0; t < 6; ++t)
            ts.emplace_back([&, t] {
                if (execute(s, {"SET", key, std::to_string(t), "NX"}) == kOk) ++winners;
            });
        for (auto& t : ts) t.join();
        ASSERT_EQ(winners.load(), 1) << key;
    }
}

TEST(Exists, CountsEveryNameItIsGiven) {
    Store s;
    run(s, {"SET", "a", "1"});
    run(s, {"SET", "b", "1"});
    EXPECT_EQ(run(s, {"EXISTS", "a"}), ":1\r\n");
    EXPECT_EQ(run(s, {"EXISTS", "a", "b", "a", "zz"}), ":3\r\n");
}

// The engine reads its clock twice in ttl_ms(): once to see whether the key is still alive and once
// to compute what is left. If the deadline passes between the two, the answer must not look like
// "no expiry" (-1) or "no key" (-2).
TEST(Ttl, ADeadlinePassingBetweenTheTwoClockReadsIsNotReportedAsNoExpiry) {
    int64_t t = 1000;
    int step = 0;
    Store s([&] { return t += step; });
    s.set("k", "v", 10);  // deadline 1010
    t = 1008;
    step = 1;             // the liveness check reads 1009, the subtraction reads 1010 or later
    EXPECT_GE(s.ttl_ms("k"), 0);
    t = 1007;
    step = 2;             // 1009, then 1011: the difference would be -1
    s.set("k2", "v", 10);
    const int64_t deadline = t + 10;
    t = deadline - 3;
    EXPECT_GE(s.ttl_ms("k2"), 0);
}

// ---- through the router, while the key is between two nodes ------------------------------------

namespace {

struct RNode {
    std::unique_ptr<ShardedStore> engine = std::make_unique<ShardedStore>(8);
    std::unique_ptr<Server> server;
    int port = 0;
    void start() {
        server = std::make_unique<Server>(*engine, ServerOptions{port, 2});
        std::string err;
        ASSERT_TRUE(server->start(&err)) << err;
        port = server->port();
    }
};

}  // namespace

// A migration is left half done (the source was unreachable when it ran), then the source comes
// back: the keys are still on the OLD owner while the ring already points at the NEW one. Every
// command that looks at the existing value must act on the old copy. A router that treated
// SET ... NX like a blind SET would delete the old copy first and hand out a lock that is held.
TEST(RouterPrimitives, ReadModifyWriteCommandsActOnTheNodeThatStillHoldsTheKey) {
    RNode a, b, c;
    a.start();
    b.start();
    c.start();
    RouterOptions ro;
    ro.port = 0;
    ro.io_timeout_ms = 2000;
    Router router({{"a", "127.0.0.1", a.port, 1, {}}, {"b", "127.0.0.1", b.port, 1, {}}}, ro);
    ASSERT_TRUE(router.start(nullptr));

    std::vector<std::string> candidates;
    for (int i = 0; i < 400; ++i) {
        const std::string k = "k" + std::to_string(i);
        if (router.owner_of(k) == "b") candidates.push_back(k);
    }
    {
        Client cl(router.port());
        for (const auto& k : candidates) ASSERT_EQ(cl.cmd({"SET", k, "10", "EX", "600"}), "+OK");
    }
    b.server->stop();  // the source is down while the keys should be moving
    {
        Client cl(router.port());
        const std::string r = cl.cmd({"RING", "ADD", "c", "127.0.0.1", std::to_string(c.port), "MIGRATE"});
        ASSERT_NE(r.find("PENDING"), std::string::npos) << r;
    }
    b.start();  // same port, same data
    std::vector<std::string> moving;
    for (const auto& k : candidates)
        if (router.owner_of(k) == "c") moving.push_back(k);
    ASSERT_GE(moving.size(), 9u);

    Client cl(router.port()), on_b(b.port), on_c(c.port);
    EXPECT_EQ(cl.cmd({"SET", moving[0], "thief", "NX"}), "(nil)");
    EXPECT_EQ(cl.cmd({"GET", moving[0]}), "10");
    EXPECT_EQ(cl.cmd({"INCR", moving[1]}), ":11");
    EXPECT_EQ(cl.cmd({"DECRBY", moving[1], "4"}), ":7");
    EXPECT_EQ(on_c.cmd({"GET", moving[1]}), "(nil)");  // not restarted on the new owner
    EXPECT_EQ(on_b.cmd({"GET", moving[1]}), "7");
    EXPECT_EQ(cl.cmd({"DELIFEQ", moving[2], "wrong"}), ":0");
    EXPECT_EQ(cl.cmd({"DELIFEQ", moving[2], "10"}), ":1");
    EXPECT_EQ(cl.cmd({"EXISTS", moving[2]}), ":0");
    EXPECT_EQ(cl.cmd({"SET", moving[3], "11", "IFEQ", "10"}), "+OK");
    EXPECT_EQ(cl.cmd({"GET", moving[3]}), "11");
    EXPECT_EQ(cl.cmd({"SET", moving[4], "12", "XX"}), "+OK");
    EXPECT_EQ(cl.cmd({"GET", moving[4]}), "12");
    EXPECT_EQ(cl.cmd({"SET", moving[5], "13", "KEEPTTL"}), "+OK");
    EXPECT_EQ(cl.cmd({"GET", moving[5]}), "13");
    EXPECT_GT(std::stoll(cl.cmd({"TTL", moving[5]}).substr(1)), 500);
    EXPECT_EQ(cl.cmd({"SET", moving[6], "blind"}), "+OK");  // a blind SET moves the key at once
    EXPECT_EQ(on_c.cmd({"GET", moving[6]}), "blind");
    EXPECT_EQ(on_b.cmd({"GET", moving[6]}), "(nil)");
    EXPECT_EQ(cl.cmd({"EXISTS", moving[7], moving[8], "nowhere"}), ":2");
    const std::string fresh = "never-written";
    EXPECT_EQ(cl.cmd({"INCR", fresh}), ":1");

    const std::string r = cl.cmd({"RING", "RESUME"});
    ASSERT_NE(r.find("errors=0"), std::string::npos) << r;
    EXPECT_EQ(cl.cmd({"GET", moving[1]}), "7");
    EXPECT_EQ(on_c.cmd({"GET", moving[1]}), "7");
    EXPECT_EQ(on_c.cmd({"GET", moving[3]}), "11");
    EXPECT_EQ(cl.cmd({"EXISTS", moving[2]}), ":0");  // the deleted key stayed deleted
    router.stop();
}
