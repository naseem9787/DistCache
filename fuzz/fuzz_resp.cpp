// Fuzz target for the protocol parser: the first code that touches bytes from the network.
// Built with libFuzzer under clang, or with fuzz/standalone_driver.cpp under gcc.
//
// Not just "does not crash": the parser must also keep these promises.
//   1. A successful parse consumes at least one byte and never more than it was given.
//   2. Re-encoding the arguments and parsing again gives the same arguments back.
//   3. A command that was only partly received is "incomplete", never accepted or rejected.
#include <cstdint>
#include <cstdlib>
#include <string>
#include <string_view>

#include "resp.hpp"

#define REQUIRE(x) do { if (!(x)) std::abort(); } while (0)

extern "C" int LLVMFuzzerTestOneInput(const uint8_t* data, size_t size) {
    const std::string_view buf(reinterpret_cast<const char*>(data), size);
    size_t offset = 0;
    while (offset < buf.size()) {
        const std::string_view rest = buf.substr(offset);
        const ParseResult r = parse_command(rest);
        if (r.status != ParseStatus::Ok) break;
        REQUIRE(r.consumed > 0 && r.consumed <= rest.size());
        if (!r.args.empty()) {
            const std::string encoded = resp_command(r.args);
            const ParseResult again = parse_command(encoded);
            REQUIRE(again.status == ParseStatus::Ok && again.args == r.args && again.consumed == encoded.size());
        }
        REQUIRE(parse_command(rest.substr(0, r.consumed - 1)).status == ParseStatus::Incomplete);
        REQUIRE(parse_command(rest.substr(0, r.consumed / 2)).status == ParseStatus::Incomplete);
        offset += r.consumed;
    }
    return 0;
}
