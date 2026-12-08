// Latency histograms, INFO counters, and the output-buffer limit that protects the server from a
// client that stops reading. The metrics are process-wide, so tests compare before and after.
#include <gtest/gtest.h>

#include <stdlib.h>

#include <chrono>
#include <cstdlib>
#include <filesystem>
#include <string>
#include <thread>
#include <vector>

#include "commands.hpp"
#include "metrics.hpp"
#include "persistence.hpp"
#include "resp.hpp"
#include "server.hpp"
#include "synced_store.hpp"
#include "test_client.hpp"

namespace {

double field(const std::string& info, const std::string& name) {
    const size_t p = info.find("\n" + name + ":");
    return p == std::string::npos ? -1 : std::atof(info.c_str() + p + name.size() + 2);
}

bool wait_for(const std::function<bool()>& pred) {
    for (int i = 0; i < 1000; ++i) {
        if (pred()) return true;
        std::this_thread::sleep_for(std::chrono::milliseconds(5));
    }
    return false;
}

}  // namespace

TEST(Histogram, EveryValueLandsInABucketWithinOneSixteenthOfIt) {
    std::vector<uint64_t> values;
    for (uint64_t v = 0; v < 5000; ++v) values.push_back(v);
    for (int e = 12; e < 40; ++e)
        for (uint64_t off : {-1LL, 0LL, 1LL, 12345LL}) values.push_back((uint64_t{1} << e) + off);
    for (uint64_t v : values) {
        const size_t i = metrics::bucket_index(v);
        ASSERT_LT(i, metrics::kBuckets) << v;
        const uint64_t upper = metrics::bucket_upper(i);
        ASSERT_GE(upper, v) << v;
        ASSERT_LE(upper - v, v / 16) << v;          // the promised precision
        if (i > 0) { ASSERT_LT(metrics::bucket_upper(i - 1), v) << v; }  // and it is the first such bucket
    }
    EXPECT_EQ(metrics::bucket_index(~uint64_t{0}), metrics::kBuckets - 1);  // absurd values do not overflow
}

TEST(Histogram, Percentiles) {
    metrics::Counts c{};
    EXPECT_EQ(metrics::percentile(c, 0.5), 0u);
    for (int i = 0; i < 99; ++i) ++c[metrics::bucket_index(10)];
    ++c[metrics::bucket_index(1'000'000)];
    EXPECT_EQ(metrics::percentile(c, 0.50), 10u);
    EXPECT_EQ(metrics::percentile(c, 0.99), 10u);          // 99 of 100 samples are 10
    EXPECT_GE(metrics::percentile(c, 0.999), 1'000'000u);  // the one slow request is visible here
}

TEST(Metrics, CommandCountsFromManyThreadsAddUpExactly) {
    ShardedStore s(8);
    const double before = field(execute(s, {"INFO"}), "calls_incr");
    constexpr int kThreads = 6, kEach = 2000;
    std::vector<std::thread> ts;
    for (int t = 0; t < kThreads; ++t)
        ts.emplace_back([&] { for (int i = 0; i < kEach; ++i) execute(s, {"INCR", "n"}); });
    for (auto& t : ts) t.join();
    const std::string info = execute(s, {"INFO"});
    EXPECT_EQ(field(info, "calls_incr") - before, kThreads * kEach);  // threads have exited: counts remain
    EXPECT_GT(field(info, "exec_p50_usec"), 0);
    EXPECT_GE(field(info, "exec_p99_usec"), field(info, "exec_p50_usec"));
    EXPECT_GE(field(info, "exec_p999_usec"), field(info, "exec_p99_usec"));
}

TEST(Metrics, AdminAndControlCommandsAreCountedButLeftOutOfTheLatencyPercentiles) {
    ShardedStore s(4);
    const std::string i1 = execute(s, {"INFO"});
    for (int i = 0; i < 5; ++i) execute(s, {"DBSIZE"});
    const std::string i2 = execute(s, {"INFO"});
    EXPECT_GE(field(i2, "calls_other") - field(i1, "calls_other"), 5);
    EXPECT_EQ(field(i2, "exec_samples"), field(i1, "exec_samples"));
    execute(s, {"SET", "k", "v"});
    execute(s, {"GET", "k"});
    EXPECT_EQ(field(execute(s, {"INFO"}), "exec_samples"), field(i2, "exec_samples") + 2);
}

TEST(Metrics, ConnectionsAreCounted) {
    ShardedStore s(4);
    Server server(s, ServerOptions{0, 2});
    ASSERT_TRUE(server.start(nullptr));
    Client a(server.port());
    const std::string i1 = a.cmd({"INFO"});
    {
        Client b(server.port());
        ASSERT_EQ(b.cmd({"PING"}), "+PONG");
        const std::string i2 = a.cmd({"INFO"});
        EXPECT_EQ(field(i2, "connected_clients"), field(i1, "connected_clients") + 1);
        EXPECT_EQ(field(i2, "total_connections_received"), field(i1, "total_connections_received") + 1);
    }
    EXPECT_TRUE(wait_for([&] { return field(a.cmd({"INFO"}), "connected_clients") == field(i1, "connected_clients"); }));
    server.stop();
}

TEST(Metrics, RepliesHeldForFsyncShowUpInTheAckWaitHistogram) {
    char dir[] = "/tmp/distcache-mtest-XXXXXX";
    ASSERT_NE(mkdtemp(dir), nullptr);
    {
        ShardedStore s(4);
        PersistenceOptions po;
        po.dir = dir;
        po.fsync = FsyncPolicy::Always;
        Persistence p(s, po);
        RecoveryStats rs;
        std::string err;
        ASSERT_TRUE(p.open(&rs, &err)) << err;
        Server server(s, ServerOptions{0, 1, &p});
        ASSERT_TRUE(server.start(&err)) << err;
        Client c(server.port());
        const double before = field(c.cmd({"INFO"}), "ack_wait_count");
        for (int i = 0; i < 20; ++i) ASSERT_EQ(c.cmd({"SET", "k", "v"}), "+OK");
        const std::string info = c.cmd({"INFO"});
        EXPECT_EQ(field(info, "ack_wait_count") - before, 20);
        EXPECT_GT(field(info, "ack_wait_p99_usec"), 0);
        server.stop();
        p.close();
    }
    std::filesystem::remove_all(dir);
}

// ---- backpressure -------------------------------------------------------------------------------

TEST(OutputLimit, AClientThatPipelinesFarMoreThanItReadsIsDisconnectedAndOthersCarryOn) {
    ShardedStore s(4);
    ServerOptions o{0, 2};
    o.max_output_bytes = 1u << 20;
    Server server(s, o);
    ASSERT_TRUE(server.start(nullptr));
    s.set("big", std::string(100'000, 'x'));
    Client good(server.port()), greedy(server.port());
    const double before = field(good.cmd({"INFO"}), "output_limit_disconnections");

    std::string batch;
    for (int i = 0; i < 200; ++i) batch += Client::encode({"GET", "big"});  // 20 MB of replies, 5 kB of requests
    greedy.send_raw(batch);
    EXPECT_TRUE(wait_for([&] { return field(good.cmd({"INFO"}), "output_limit_disconnections") == before + 1; }));
    int got = 0;
    while (greedy.read_reply() != "<closed>") ++got;
    EXPECT_LT(got, 200);
    EXPECT_EQ(good.cmd({"GET", "big"}).size(), 100'000u);
    server.stop();
}

TEST(OutputLimit, ASingleReplyBiggerThanTheLimitStillReachesAClientThatReads) {
    ShardedStore s(4);
    ServerOptions o{0, 1};
    o.max_output_bytes = 64 * 1024;
    Server server(s, o);
    ASSERT_TRUE(server.start(nullptr));
    s.set("huge", std::string(2'000'000, 'y'));
    Client c(server.port());
    EXPECT_EQ(c.cmd({"GET", "huge"}).size(), 2'000'000u);
    EXPECT_EQ(c.cmd({"PING"}), "+PONG");
    server.stop();
}

// ---- parser limits --------------------------------------------------------------------------------

TEST(RespLimits, AClaimedArgumentCountIsNotTrustedBeforeTheArgumentsArrive) {
    EXPECT_EQ(parse_command("*1048576\r\n").status, ParseStatus::Incomplete);
    EXPECT_EQ(parse_command("*1048576\r\n$1\r\na\r\n").status, ParseStatus::Incomplete);
    EXPECT_EQ(parse_command("*1048577\r\n").status, ParseStatus::Error);
    EXPECT_EQ(parse_command("*1\r\n$536870913\r\n").status, ParseStatus::Error);
    EXPECT_EQ(parse_command("*1\r\n$536870912\r\n").status, ParseStatus::Incomplete);
}
