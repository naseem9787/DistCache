#!/usr/bin/env python3
"""A live view of a local DistCache cluster, for demos and debugging. Standard library only.

    scripts/cluster.sh up
    python3 tools/dashboard.py --load          # then open http://127.0.0.1:8080
    scripts/cluster.sh kill a1                 # in another terminal: watch the failover

It only READS the cluster (INFO on every node, SHARD STATUS on the router), except with --load, which
writes through the router and checks the one promise that matters: no acknowledged write disappears.
  /          the page          /api/state   the same data as JSON          /metrics   Prometheus format
"""
import argparse
import json
import socket
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

DEFAULT_NODES = ",".join("%s%d=127.0.0.1:%d" % (shard, i, base + i) for shard, base in (("a", 7100), ("b", 7200)) for i in (1, 2, 3))


class Resp:
    """One blocking connection; reconnects on the next call after any failure."""

    def __init__(self, address, timeout=0.5):
        host, port = address.rsplit(":", 1)
        self.address, self.timeout, self.sock, self.buf = (host, int(port)), timeout, None, b""

    def call(self, *args):
        try:
            if self.sock is None:
                self.sock, self.buf = socket.create_connection(self.address, timeout=self.timeout), b""
            out = b"*%d\r\n" % len(args)
            for a in args:
                data = str(a).encode()
                out += b"$%d\r\n%s\r\n" % (len(data), data)
            self.sock.sendall(out)
            return self._reply()
        except (OSError, ValueError):
            self.close()
            return None  # unreachable, or the outcome is unknown

    def close(self):
        if self.sock:
            self.sock.close()
        self.sock = None

    def _until(self, n):
        while len(self.buf) < n:
            chunk = self.sock.recv(65536)
            if not chunk:
                raise OSError("closed")
            self.buf += chunk

    def _line(self):
        while b"\r\n" not in self.buf:
            self._until(len(self.buf) + 1)
        line, self.buf = self.buf.split(b"\r\n", 1)
        return line

    def _reply(self):
        line = self._line()
        kind, rest = line[:1], line[1:].decode(errors="replace")
        if kind == b"+":
            return rest
        if kind == b"-":
            return Error(rest)
        if kind == b":":
            return int(rest)
        if kind == b"$":
            n = int(rest)
            if n < 0:
                return NIL
            self._until(n + 2)
            data, self.buf = self.buf[:n], self.buf[n + 2:]
            return data.decode(errors="replace")
        if kind == b"*":
            return [self._reply() for _ in range(int(rest))]
        raise ValueError(line)


class Error(str):
    pass


NIL = object()


def parse_info(text):
    return dict(line.split(":", 1) for line in text.splitlines() if ":" in line and not line.startswith("#"))


class Monitor(threading.Thread):
    def __init__(self, nodes, router, interval):
        super().__init__(daemon=True)
        self.nodes = {name: Resp(addr) for name, addr in nodes}
        self.addresses = dict(nodes)
        self.router = Resp(router) if router else None
        self.interval = interval
        self.lock = threading.Lock()
        self.state = {"nodes": [], "shards": [], "events": [], "load": None}
        self.previous = {}  # node -> (time, total commands, role)

    def run(self):
        while True:
            nodes = [self.look(name) for name in self.nodes]
            shards = self.shards()
            with self.lock:
                self.state["nodes"], self.state["shards"] = nodes, shards
            time.sleep(self.interval)

    def look(self, name):
        reply = self.nodes[name].call("INFO")
        now = time.time()
        old = self.previous.get(name)
        if not isinstance(reply, str) or isinstance(reply, Error):
            node = {"name": name, "address": self.addresses[name], "role": "down"}
        else:
            i = parse_info(reply)
            total = int(i.get("total_commands_processed", 0))
            rate = max(0.0, (total - old[1]) / (now - old[0])) if old and old[2] != "down" else 0.0
            role = {"master": "primary", "slave": "replica"}.get(i.get("role"), "standalone")
            node = {
                "name": name, "address": self.addresses[name], "role": role, "epoch": int(i.get("epoch", 0)),
                "keys": int(i.get("keys", 0)), "offset": int(i.get("repl_offset", 0)), "lag": int(i.get("lag_records", 0)),
                "link": i.get("replica_state", ""), "clients": int(i.get("connected_clients", 0)), "commands": total,
                "ops_per_sec": round(rate), "exec_p99_usec": float(i.get("exec_p99_usec", 0)),
                "ack_wait_p99_usec": float(i.get("ack_wait_p99_usec", 0)), "evicted": int(i.get("evicted_keys", 0)),
            }
        if old and old[2] != node["role"]:
            self.event("%s: %s → %s" % (name, old[2], node["role"]))
        self.previous[name] = (now, node.get("commands", 0), node["role"])
        return node

    def shards(self):
        reply = self.router.call("SHARD", "STATUS") if self.router else None
        if not isinstance(reply, str) or isinstance(reply, Error):
            return []
        shards = []
        for line in reply.splitlines():
            fields = dict(part.split("=", 1) for part in line.split() if "=" in part)
            if line.startswith("shard:"):
                shards.append({"name": line.split()[0][6:], "state": fields.get("state"), "epoch": fields.get("epoch"),
                               "failovers": fields.get("failovers"), "members": []})
            elif line.strip().startswith("member:") and shards:
                shards[-1]["members"].append(line.split()[1])
        return shards

    def event(self, text):
        with self.lock:
            self.state["events"] = ([time.strftime("%H:%M:%S  ") + text] + self.state["events"])[:30]

    def snapshot(self):
        with self.lock:
            return json.loads(json.dumps(self.state))


class Load(threading.Thread):
    """INCRs a few counters through the router and keeps score.

    An INCR that was answered is "acknowledged". One that got an error or no answer may or may not
    have been applied ("unknown"). So the counters must add up to at least `acknowledged` (nothing
    acknowledged was lost) and at most `acknowledged + unknown`. One thread writes and checks, so
    the check never races with its own writes.
    """
    COUNTERS = 16

    def __init__(self, router, monitor, rate):
        super().__init__(daemon=True)
        self.conn = Resp(router, timeout=3.0)
        self.monitor = monitor
        self.pause = 1.0 / rate
        self.acked = self.unknown = self.lost = 0

    def run(self):
        keys = ["demo:counter:%d" % i for i in range(self.COUNTERS)]
        for key in keys:
            while not isinstance(self.conn.call("DEL", key), int):
                time.sleep(0.5)
        i, next_check = 0, time.time() + 1
        while True:
            reply = self.conn.call("INCR", keys[i % len(keys)])
            if isinstance(reply, int):
                self.acked += 1
            else:
                self.unknown += 1
                time.sleep(0.1)
            i += 1
            if time.time() >= next_check:
                self.check(keys)
                next_check = time.time() + 1
            time.sleep(self.pause)

    def check(self, keys):
        total = 0
        for key in keys:
            value = self.conn.call("GET", key)
            if value is NIL:
                value = "0"
            if not isinstance(value, str) or isinstance(value, Error):
                return  # a shard is unavailable right now: nothing can be concluded
            total += int(value)
        missing = max(0, self.acked - total)
        if missing > self.lost:
            self.monitor.event("LOST %d acknowledged writes" % (missing - self.lost))
        self.lost = max(self.lost, missing)
        with self.monitor.lock:
            self.monitor.state["load"] = {"acknowledged": self.acked, "unknown": self.unknown, "stored": total, "lost": self.lost}


METRICS = [("up", None), ("keys", "keys"), ("repl_offset", "offset"), ("repl_lag_records", "lag"), ("connected_clients", "clients"),
           ("commands_total", "commands"), ("evicted_keys_total", "evicted"), ("exec_p99_microseconds", "exec_p99_usec"),
           ("ack_wait_p99_microseconds", "ack_wait_p99_usec")]


def prometheus(state):
    lines = []
    for metric, field in METRICS:
        lines.append("# TYPE distcache_%s %s" % (metric, "counter" if metric.endswith("_total") else "gauge"))
        for n in state["nodes"]:
            up = n["role"] != "down"
            if field is None:
                lines.append('distcache_up{node="%s"} %d' % (n["name"], up))
            elif up:
                lines.append('distcache_%s{node="%s",role="%s"} %s' % (metric, n["name"], n["role"], n[field]))
    return "\n".join(lines) + "\n"


PAGE = """<!doctype html><meta charset="utf-8"><title>DistCache cluster</title>
<style>
 :root{--bg:#0f1420;--card:#18202f;--line:#2a3448;--text:#e6ebf5;--dim:#8b96ad;--ok:#3ecf8e;--blue:#5aa9ff;--bad:#ff6b6b;--warn:#f5b84b}
 body{margin:0;padding:24px;background:var(--bg);color:var(--text);font:14px system-ui,sans-serif}
 h1{font-size:20px;margin:0 0 4px} h2{font-size:15px;margin:22px 0 10px} .dim{color:var(--dim)}
 .grid{display:grid;grid-template-columns:repeat(3,minmax(190px,1fr));gap:12px}
 .node{background:var(--card);border:1px solid var(--line);border-top:3px solid var(--blue);border-radius:8px;padding:12px}
 .node.primary{border-top-color:var(--ok)} .node.down{border-top-color:var(--bad);opacity:.65}
 .role{float:right;font-size:12px;text-transform:uppercase;color:var(--dim)}
 table{width:100%;border-collapse:collapse;margin-top:8px} td{padding:2px 0;color:var(--dim)} td+td{text-align:right;color:var(--text);font-variant-numeric:tabular-nums}
 .tiles{display:flex;gap:12px;flex-wrap:wrap} .tile{background:var(--card);border:1px solid var(--line);border-radius:8px;padding:10px 18px}
 .tile b{display:block;font-size:24px;font-variant-numeric:tabular-nums} .ok{color:var(--ok)} .bad{color:var(--bad)} .warn{color:var(--warn)}
 pre{background:var(--card);border:1px solid var(--line);border-radius:8px;padding:12px;min-height:60px;white-space:pre-wrap}
</style>
<h1>DistCache cluster</h1><div class="dim" id="status">connecting&hellip;</div>
<div id="load"></div><div id="shards"></div>
<h2>Role changes seen by this page</h2><pre id="events"></pre>
<script>
const esc = s => String(s).replace(/[&<>"]/g, c => ({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;'}[c]));
const row = (k, v) => `<tr><td>${k}</td><td>${esc(v)}</td></tr>`;
function node(n) {
  const rows = n.role === 'down' ? row('address', n.address) :
    row('epoch', n.epoch) + row('keys', n.keys.toLocaleString()) + row('replication offset', n.offset.toLocaleString()) +
    (n.role === 'replica' ? row('lag (records)', n.lag) + row('link', n.link) : '') +
    row('commands/s', n.ops_per_sec.toLocaleString()) + row('exec p99', n.exec_p99_usec ? n.exec_p99_usec.toFixed(1) + ' \\u00b5s' : '-') +
    (n.ack_wait_p99_usec ? row('ack wait p99', (n.ack_wait_p99_usec / 1000).toFixed(2) + ' ms') : '');
  return `<div class="node ${n.role}"><span class="role">${n.role}</span><b>${esc(n.name)}</b><table>${rows}</table></div>`;
}
function tile(label, value, cls) { return `<div class="tile"><span class="dim">${label}</span><b class="${cls||''}">${value.toLocaleString()}</b></div>`; }
async function tick() {
  try {
    const s = await (await fetch('/api/state')).json();
    const up = s.nodes.filter(n => n.role !== 'down').length;
    document.getElementById('status').textContent = `${up} of ${s.nodes.length} nodes up`;
    const l = s.load;
    document.getElementById('load').innerHTML = !l ? '' : '<h2>Write load through the router (INCR)</h2><div class="tiles">' +
      tile('acknowledged', l.acknowledged) + tile('stored in the cluster', l.stored) +
      tile('unknown outcome', l.unknown, l.unknown ? 'warn' : '') + tile('acknowledged and lost', l.lost, l.lost ? 'bad' : 'ok') + '</div>';
    const names = s.shards.length ? s.shards : [{name: '', members: s.nodes.map(n => n.address)}];
    document.getElementById('shards').innerHTML = names.map(sh => {
      const members = s.nodes.filter(n => sh.members.includes(n.address));
      const head = sh.name ? `Shard ${esc(sh.name)} <span class="${sh.state === 'healthy' ? 'ok' : 'warn'}">${esc(sh.state)}</span>
        <span class="dim">epoch ${esc(sh.epoch)} &middot; failovers ${esc(sh.failovers)}</span>` : 'Nodes';
      return `<h2>${head}</h2><div class="grid">${members.map(node).join('')}</div>`;
    }).join('');
    document.getElementById('events').textContent = s.events.join('\\n') || 'none yet';
  } catch (e) { document.getElementById('status').textContent = 'dashboard server is not answering'; }
  setTimeout(tick, 500);
}
tick();
</script>
"""


def handler(monitor):
    class Handler(BaseHTTPRequestHandler):
        def do_GET(self):
            if self.path == "/":
                body, kind = PAGE, "text/html; charset=utf-8"
            elif self.path == "/api/state":
                body, kind = json.dumps(monitor.snapshot()), "application/json"
            elif self.path == "/metrics":
                body, kind = prometheus(monitor.snapshot()), "text/plain; version=0.0.4"
            else:
                self.send_error(404)
                return
            data = body.encode()
            self.send_response(200)
            self.send_header("Content-Type", kind)
            self.send_header("Content-Length", str(len(data)))
            self.send_header("Cache-Control", "no-store")
            self.end_headers()
            self.wfile.write(data)

        def log_message(self, *args):
            pass

    return Handler


def main():
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    ap.add_argument("--nodes", default=DEFAULT_NODES, help="name=host:port,... (default: scripts/cluster.sh)")
    ap.add_argument("--router", default="127.0.0.1:7000", help="empty string for a node without a router")
    ap.add_argument("--port", type=int, default=8080, help="HTTP port (loopback only)")
    ap.add_argument("--interval", type=float, default=0.5)
    ap.add_argument("--load", action="store_true", help="write INCRs through the router and check none is lost")
    ap.add_argument("--rate", type=float, default=200, help="--load target operations per second")
    args = ap.parse_args()

    nodes = [tuple(item.split("=", 1)) for item in args.nodes.split(",") if item]
    monitor = Monitor(nodes, args.router, args.interval)
    monitor.start()
    if args.load:
        if not args.router:
            ap.error("--load needs --router")
        Load(args.router, monitor, args.rate).start()
    server = ThreadingHTTPServer(("127.0.0.1", args.port), handler(monitor))
    print("dashboard: http://127.0.0.1:%d   (Ctrl-C to stop)" % args.port, flush=True)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass


if __name__ == "__main__":
    main()
