// A small random mutator so the fuzz targets also run without clang/libFuzzer. It has no coverage
// feedback, so it is far weaker; CI uses the real libFuzzer.
//
//   fuzz_commands [iterations] [seed]
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <random>
#include <string>
#include <vector>

extern "C" int LLVMFuzzerTestOneInput(const uint8_t* data, size_t size);

int main(int argc, char** argv) {
    const long iterations = argc > 1 ? std::atol(argv[1]) : 200000;
    std::mt19937_64 rng(argc > 2 ? std::strtoull(argv[2], nullptr, 10) : 1);
    const std::vector<std::string> tokens = {
        "SET", "GET", "DEL", "INCR", "DECR", "INCRBY", "DECRBY", "DELIFEQ", "EXISTS", "EXPIRE", "PEXPIRE",
        "PERSIST", "TTL", "PTTL", "DBSIZE", "KEYS", "RL.ACQUIRE", "RL.PEEK", "NX", "XX", "IFEQ", "KEEPTTL",
        "EX", "PX", "a", "b", "c", "d", "e", "f", "*", "0", "1", "-1", "10", "100", "007",
        "9223372036854775807", "-9223372036854775808", "99999999999999999999", "abc", ""};
    const std::vector<std::string> raw = {"*", "$", "\r\n", "\r", "\n", "*3\r\n", "$3\r\n", "$-1\r\n", "*-1\r\n", " "};
    auto pick = [&](const std::vector<std::string>& v) -> const std::string& { return v[rng() % v.size()]; };

    for (long i = 0; i < iterations; ++i) {
        std::string in(1, static_cast<char>(rng() % 256));
        const size_t commands = 1 + rng() % 24;
        for (size_t c = 0; c < commands; ++c) {
            std::vector<std::string> args;
            const size_t n = 1 + rng() % 7;
            args.push_back(tokens[rng() % 18]);  // mostly a real command first
            for (size_t a = 1; a < n; ++a) args.push_back(pick(tokens));
            if (rng() % 2) {
                for (const auto& a : args) in += (a.empty() ? "x" : a) + " ";
                in += "\r\n";
            } else {
                in += "*" + std::to_string(args.size()) + "\r\n";
                for (const auto& a : args) in += "$" + std::to_string(a.size()) + "\r\n" + a + "\r\n";
            }
        }
        for (size_t m = rng() % 4 == 0 ? 1 + rng() % 6 : 0; m > 0 && in.size() > 1; --m) {  // some are damaged
            const size_t at = 1 + rng() % (in.size() - 1);
            switch (rng() % 4) {
                case 0: in[at] = static_cast<char>(rng() % 256); break;
                case 1: in.insert(at, pick(raw)); break;
                case 2: in.erase(at, 1 + rng() % 8); break;
                default: in.resize(at); break;
            }
        }
        LLVMFuzzerTestOneInput(reinterpret_cast<const uint8_t*>(in.data()), in.size());
    }
    std::printf("%ld inputs, no failure\n", iterations);
    return 0;
}
