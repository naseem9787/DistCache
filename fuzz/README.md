# Fuzzing

| target | feeds | checks |
|---|---|---|
| `fuzz_resp` | raw bytes into the protocol parser | no crash or sanitizer report; consumed length in range; re-encode/re-parse gives the same arguments; a partial command is "incomplete" |
| `fuzz_commands` | command sequences into the engine | engine structures stay consistent; **a second store fed only the mutation stream (what the WAL and replicas see) ends up identical** |

With clang (coverage guided, what CI runs):

```bash
CXX=clang++ cmake -S . -B build-fuzz -DDISTCACHE_FUZZ=ON \
  -DCMAKE_CXX_FLAGS="-g -fsanitize=fuzzer-no-link,address,undefined -fno-sanitize-recover=all" \
  -DCMAKE_EXE_LINKER_FLAGS="-fsanitize=address,undefined"
cmake --build build-fuzz -j2 --target fuzz_resp fuzz_commands
./build-fuzz/fuzz_commands -max_total_time=60
```

Without clang (random inputs, no coverage feedback, much weaker):

```bash
cmake -S . -B build-fuzz -DDISTCACHE_FUZZ=ON \
  -DCMAKE_CXX_FLAGS="-g -fsanitize=address,undefined -fno-sanitize-recover=all" \
  -DCMAKE_EXE_LINKER_FLAGS="-fsanitize=address,undefined"
cmake --build build-fuzz -j2 --target fuzz_resp fuzz_commands
./build-fuzz/fuzz_commands 500000
```
