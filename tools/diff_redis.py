#!/usr/bin/env python3
"""Differential test: send the same random commands to DistCache and to a real Redis and compare.

Instead of me writing down what each command should return (and repeating my own misunderstanding in
both the code and the test), real Redis is the specification. A small keyspace and a few awkward
values make the commands collide often.

    redis-server --port 6390 --save "" &
    ./build/distcache --port 6380 &
    python3 tools/diff_redis.py --distcache 127.0.0.1:6380 --redis 127.0.0.1:6390

Not compared, on purpose: error message text (only "both failed"), DistCache-only commands
(DELIFEQ, SET IFEQ, RL.*), and short TTLs (expiry timing is not deterministic across two servers).
"""
import argparse
import random
import socket
import sys


class Conn:
    def __init__(self, address):
        host, port = address.rsplit(":", 1)
        self.sock = socket.create_connection((host, int(port)), timeout=5)
        self.buf = b""

    def call(self, args):
        out = b"*%d\r\n" % len(args)
        for a in args:
            data = a.encode()
            out += b"$%d\r\n%s\r\n" % (len(data), data)
        self.sock.sendall(out)
        return self._reply()

    def _fill(self):
        chunk = self.sock.recv(65536)
        if not chunk:
            raise ConnectionError("server closed the connection")
        self.buf += chunk

    def _line(self):
        while b"\r\n" not in self.buf:
            self._fill()
        line, self.buf = self.buf.split(b"\r\n", 1)
        return line

    def _reply(self):
        line = self._line()
        kind, rest = line[:1], line[1:]
        if kind == b"+":
            return ("status", rest.decode())
        if kind == b"-":
            return ("error", rest.decode())
        if kind == b":":
            return ("int", int(rest))
        if kind == b"$":
            n = int(rest)
            if n < 0:
                return ("nil", None)
            while len(self.buf) < n + 2:
                self._fill()
            data, self.buf = self.buf[:n], self.buf[n + 2:]
            return ("bulk", data)
        if kind == b"*":
            return ("array", [self._reply() for _ in range(int(rest))])
        raise ValueError("unexpected reply: %r" % line)


KEYS = ["a", "b", "c", "d", "e"]
VALUES = ["1", "abc", "007", "-0", "-5", "", "10", "9223372036854775807", "-9223372036854775808", "x y"]
NUMBERS = ["1", "5", "-3", "0", "007", "abc", "9223372036854775807", "-9223372036854775808", "1.5"]
TTLS = ["1000", "100000", "0", "-1", "007", "abc"]


def random_command(rng):
    k = rng.choice(KEYS)
    kind = rng.choice(["SET"] * 6 + ["GET"] * 4 + ["INCR", "DECR", "INCRBY", "INCRBY", "DECRBY", "DECRBY", "DEL", "EXISTS",
                                                  "EXPIRE", "PEXPIRE", "TTL", "TTL", "PTTL", "PERSIST", "DBSIZE", "bad"])
    if kind == "SET":
        cmd = ["SET", k, rng.choice(VALUES)]
        if rng.random() < 0.3:
            cmd.append(rng.choice(["NX", "XX", "nx"]))
        r = rng.random()
        if r < 0.15:
            cmd += ["EX", rng.choice(TTLS)]
        elif r < 0.25:
            cmd += ["PX", rng.choice(["1000000", "500000", "0"])]
        elif r < 0.4:
            cmd.append("KEEPTTL")
        if rng.random() < 0.03:
            cmd.append(rng.choice(["NX", "XX", "BOGUS", "EX"]))
        return cmd
    if kind in ("INCRBY", "DECRBY"):
        return [kind, k, rng.choice(NUMBERS)]
    if kind in ("DEL", "EXISTS"):
        return [kind] + [rng.choice(KEYS) for _ in range(rng.randint(1, 3))]
    if kind == "EXPIRE":
        return [kind, k, rng.choice(TTLS)]
    if kind == "PEXPIRE":
        return [kind, k, rng.choice(["1000000", "500000", "0", "-1"])]
    if kind == "DBSIZE":
        return [kind]
    if kind == "bad":  # wrong number of arguments
        return rng.choice([["GET"], ["SET", k], ["INCR"], ["INCR", k, k], ["INCRBY", k], ["EXPIRE", k], ["TTL"], ["EXISTS"]])
    return [kind, k]


def same(cmd, ours, theirs):
    if ours[0] != theirs[0]:
        return False
    if ours[0] == "error":
        return True
    name = cmd[0].upper()
    if name in ("TTL", "PTTL") and ours[1] >= 0 and theirs[1] >= 0:
        return abs(ours[1] - theirs[1]) <= (2 if name == "TTL" else 2000)
    return ours == theirs


def main():
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    ap.add_argument("--distcache", default="127.0.0.1:6380")
    ap.add_argument("--redis", default="127.0.0.1:6390")
    ap.add_argument("--rounds", type=int, default=200)
    ap.add_argument("--steps", type=int, default=200, help="commands per round")
    ap.add_argument("--seed", type=int, default=1)
    args = ap.parse_args()

    ours, theirs = Conn(args.distcache), Conn(args.redis)
    rng = random.Random(args.seed)
    total = 0
    for round_ in range(args.rounds):
        for conn in (ours, theirs):
            conn.call(["DEL"] + KEYS)
        history = []
        for _ in range(args.steps):
            cmd = random_command(rng)
            a, b = ours.call(cmd), theirs.call(cmd)
            history.append(cmd)
            total += 1
            if not same(cmd, a, b):
                print("MISMATCH (seed %d, round %d)" % (args.seed, round_))
                for past in history[-12:]:
                    print("   ", " ".join(repr(x) if " " in x or not x else x for x in past))
                print("  distcache:", a)
                print("  redis    :", b)
                return 1
    print("%d commands, every reply matched (seed %d)" % (total, args.seed))
    return 0


if __name__ == "__main__":
    sys.exit(main())
