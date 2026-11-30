"""open-daytona gateway: one HTTP endpoint (bearer token) in front of every node daemon (sbxd).

usage: python3 -I gateway.py [--bind 127.0.0.1] [--port 8790] [--token-file ~/.config/open-daytona/token]
                             [--backends host:port,host:lo-hi,...] [--registry-dir DIR] [--log FILE]

Where the daemons are: --backends (SBX_GW_BACKENDS) lists fixed addresses, a port range standing for one address per
port (e.g. 127.0.0.1:9100-9115 for the ends of reverse tunnels, docs/relay.md); --registry-dir (SBX_GW_REGISTRY)
names a directory of <job>.json pilot entries ({"ip", "port", ...}, written by slurm/pilot.sh) on a filesystem the
gateway can read, used when the gateway reaches the nodes directly. Both are re-read every cycle. Every 3 s the gateway
reads /v1/health on each address; a node is live while its last answer is under 15 s old. Same API as a daemon (see
docs/api.md):
  POST /v1/sandboxes          placed on the live node with the lowest load = max(share of its memory charged,
                              share of 4 x its cores requested), preferring one that already has the image built while
                              its load is under 0.8; a node's 503 (no capacity) moves the create to the next node;
                              all full -> 503.
                              A `request_id` is sticky to the node it was first sent to, so a retried create returns
                              the same sandbox.
  /v1/sandboxes/<id>/...      forwarded to the node named by the id's prefix (j<job>), results as the node gave them
                              (an exec's `cause` included); unknown node -> 410 with lost_cause "platform"; a node
                              that does not answer -> retryable 503 with cause "platform".
  GET  /v1/sandboxes, DELETE /v1/sandboxes?label=k=v   fanned out to every live node.
  GET  /v1/health             the nodes, their capacity and totals, and the admission queue.

CPU admission (admission.py, --cores-per-sandbox, default 0.8; 0 = off): at most floor(live cores / that) sandboxes run;
further creates wait in a FIFO queue. A /v1 create blocks while queued (body `queue_timeout_sec`, else --queue-timeout,
then 503); the Daytona layers answer at once with a queued/creating sandbox that the SDK polls.
  POST /v1/prebuild           {path}: every live node makes the images of that task list present (ImageCache.prebuild);
                              a node is not given creates while it is warming or draining.
  /api/..., /api/v2/...       the Daytona-SDK compatibility layers for SDK 0.x (daytona_compat.py: DAYTONA_API_URL=
                              http://<gateway>/api) and 2.x (daytona_v2.py: DAYTONA_V2_API_URL=http://<gateway>/api/v2);
                              docs/daytona-compat.md. --no-daytona-api turns them off.
Python 3.9+, standard library only.
"""
import argparse, collections, glob, hashlib, hmac, http.client, http.server, json, os, queue, socketserver, sys, \
    threading, time, traceback, urllib.parse

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import daytona_compat  # noqa: E402
import daytona_v2  # noqa: E402
import admission  # noqa: E402

# Slow-node grace. A node whose daemon stops answering health is slow, not gone: its requests are still forwarded, and
# a forward that fails comes back as a retryable 503. It is gone (requests get 410, its sandboxes lost) only after
# GONE_SEC without a health answer, or REFUSED_GONE_SEC of refused connections (its daemon or tunnel is down: the pilot
# ended). With a 120 s cutoff, three overloaded daemons in a 1,536-sandbox replay took ~610 episodes with them.
HEALTH_TIMEOUT = float(os.environ.get("SBX_GW_HEALTH_TIMEOUT", "20"))
GONE_SEC = float(os.environ.get("SBX_GW_GONE_SEC", "600"))
REFUSED_GONE_SEC = float(os.environ.get("SBX_GW_REFUSED_GONE_SEC", "90"))
GB = 1 << 30
CPU_OVERSUB = 4  # requested cores per physical core at which a node counts as CPU-full (idle-heavy rollouts)


IMAGE_FORMAT = 1  # must equal sbxd/sbxd.py IMAGE_FORMAT
CONTEXT_UMASK = 0o002  # must equal sbxd/sbxd.py CONTEXT_UMASK


def image_key(spec, arch="amd64"):
    """Must equal sbxd/sbxd.py image_key (the gateway prefers nodes whose /v1/health lists the key); `arch` is the
    node's image platform from its /v1/health."""
    key = {"image": spec.get("image") or "", "dockerfile": spec.get("dockerfile") or "",
           "build_context": spec.get("build_context") or {}, "format": IMAGE_FORMAT}
    if spec.get("build_context"):
        key["context_umask"] = CONTEXT_UMASK
    if arch != "amd64":
        key["arch"] = arch
    return hashlib.sha256(json.dumps(key, sort_keys=True).encode()).hexdigest()[:32]


def parse_backends(spec):
    """'h:p,h:lo-hi' -> [(h, p), ...]."""
    out = []
    for item in (spec or "").split(","):
        item = item.strip()
        if not item:
            continue
        host, _, ports = item.rpartition(":")
        lo, _, hi = ports.partition("-")
        out += [(host, p) for p in range(int(lo), int(hi or lo) + 1)]
    return out


class Log:
    def __init__(self, path):
        self.f = open(path, "a", buffering=1) if path else sys.stderr
        self.lock = threading.Lock()

    def __call__(self, msg, **kv):
        with self.lock:
            self.f.write("[%s] %s %s\n" % (time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()), msg,
                                           " ".join("%s=%s" % (k, json.dumps(v)) for k, v in kv.items())))


LOG = Log(None)


class Pool:
    """Keep-alive HTTP connections per daemon address (host, port)."""

    def __init__(self):
        self.idle = collections.defaultdict(queue.LifoQueue)

    def request(self, addr, method, path, body, headers, timeout):
        try:
            conn = self.idle[addr].get_nowait()
            conn.timeout = timeout
            if conn.sock is not None:
                conn.sock.settimeout(timeout)
            fresh = False
        except queue.Empty:
            conn = http.client.HTTPConnection(addr[0], addr[1], timeout=timeout)
            fresh = True
        try:
            conn.request(method, path, body=body, headers=headers)
            r = conn.getresponse()
            data = r.read()
        except (http.client.HTTPException, OSError):
            conn.close()
            if fresh:
                raise
            # a pooled connection the far end closed: one retry on a fresh connection (requests are idempotent:
            # creates carry a request_id, execs an exec_id)
            conn = http.client.HTTPConnection(addr[0], addr[1], timeout=timeout)
            conn.request(method, path, body=body, headers=headers)
            r = conn.getresponse()
            data = r.read()
        if r.getheader("Connection", "").lower() == "close" or r.version < 11:
            conn.close()
        else:
            self.idle[addr].put(conn)
        return r.status, r.getheader("Content-Type", "application/json"), data


class Gateway:
    def __init__(self, a):
        self.a = a
        self.token = open(os.path.expanduser(a.token_file)).read().strip()
        self.nodes = {}  # key -> {"addr", "health", "at"}
        self.lock = threading.Lock()
        self.sticky = collections.OrderedDict()  # request_id -> node key
        self.pool = Pool()
        self.counters = collections.Counter()
        self.adm = admission.Admission(self, a.cores_per_sandbox, a.queue_timeout, a.queue_retry_grace)

    def log(self, msg, **kv):
        LOG(msg, **kv)

    def auth_headers(self, extra=None):
        h = {"Authorization": "Bearer " + self.token}
        h.update(extra or {})
        return h

    def probe(self, addr, out):
        """One address's health, in its own thread: a slow daemon must not hold up the others' probes."""
        try:
            st, _, data = self.pool.request(addr, "GET", "/v1/health", None, self.auth_headers(), HEALTH_TIMEOUT)
            out[addr] = ("ok", json.loads(data)) if st == 200 else ("error", None)
        except ConnectionRefusedError:
            out[addr] = ("refused", None)
        except Exception:
            out[addr] = ("error", None)

    def addresses(self):
        """Every daemon address to probe this cycle: --backends plus the registry's pilot entries."""
        addrs = list(parse_backends(self.a.backends))
        if self.a.registry_dir:
            for p in glob.glob(os.path.join(self.a.registry_dir, "*.json")):
                try:
                    e = json.load(open(p))
                    addrs.append((str(e["ip"]), int(e["port"])))
                except (OSError, ValueError, KeyError, TypeError):
                    continue
        return list(dict.fromkeys(addrs))

    def discover(self):
        inflight = {}
        refused_since = {}
        while True:
            t = time.time()
            res = {}
            for addr in self.addresses():
                th = inflight.get(addr)
                if th is not None and th.is_alive():  # still waiting on that daemon: no second probe
                    continue
                th = threading.Thread(target=self.probe, args=(addr, res), daemon=True)
                th.start()
                inflight[addr] = th
            for th in list(inflight.values()):
                th.join(max(0.0, 3 - (time.time() - t)))
            with self.lock:
                for addr, (state, h) in list(res.items()):
                    if state == "ok":
                        refused_since.pop(addr, None)
                        k = h["key"]
                        if k not in self.nodes:
                            LOG("node_up", key=k, addr="%s:%d" % addr, node=h["node"])
                        elif self.nodes[k].get("slow"):
                            LOG("node_recovered", key=k, silent_secs=round(time.time() - self.nodes[k]["at"], 1))
                        self.nodes[k] = {"addr": addr, "health": h, "at": time.time()}
                    elif state == "refused":
                        refused_since.setdefault(addr, time.time())
                    else:
                        refused_since.pop(addr, None)
                for k in list(self.nodes):
                    n = self.nodes[k]
                    silent = time.time() - n["at"]
                    refused = time.time() - refused_since.get(n["addr"], time.time())
                    if silent > GONE_SEC or (refused > REFUSED_GONE_SEC and silent > REFUSED_GONE_SEC):
                        LOG("node_gone", key=k, silent_secs=round(silent, 1), refused_secs=round(refused, 1))
                        self.nodes.pop(k)
                    elif silent > 15 and not n.get("slow"):
                        n["slow"] = True
                        LOG("node_slow", key=k, silent_secs=round(silent, 1))
                live = [v for v in self.nodes.values() if time.time() - v["at"] < 15]
                complete = all(v["at"] >= t for v in live)  # every live node answered in this round
                used = sum(int(v["health"].get("n_sandboxes") or 0) + int(v["health"].get("starting") or 0)
                           - int(v["health"].get("n_stopped") or 0) for v in live)
            if complete:
                self.adm.reconcile(used, t)
            time.sleep(max(0.5, 3 - (time.time() - t)))

    def live(self):
        with self.lock:
            return {k: v for k, v in self.nodes.items() if time.time() - v["at"] < 15}

    def forward(self, key, method, path, body, timeout, ctype=None):
        with self.lock:
            n = self.nodes.get(key)
        if n is None:  # the node stopped answering (pilot ended, node died): a platform loss of all its sandboxes
            msg = "sandbox node %s is gone" % key
            return 410, "application/json", json.dumps({"error": msg, "lost": msg, "lost_cause": "platform",
                                                        "last_exec": None}).encode()
        h = self.auth_headers({"Content-Type": ctype} if ctype else None)
        try:
            out = self.pool.request(n["addr"], method, path, body, h, timeout)
            if out[0] == 200 and self.adm.enabled:
                self._count(method, path, out[2])
            return out
        except Exception as e:  # slow or briefly unreachable: the client retries (requests are idempotent)
            self.counters["node_unreachable"] += 1
            return 503, "application/json", json.dumps({"error": "node %s slow or unreachable: %r" % (key, e),
                                                         "retryable": True, "cause": "platform"}).encode()

    def _count(self, method, path, data):
        """Keep admission's running count in step with deletes, stops and starts that went through."""
        parts = [p for p in urllib.parse.urlparse(path).path.split("/") if p]
        if parts[:2] != ["v1", "sandboxes"]:
            return
        try:
            res = json.loads(data)
        except ValueError:
            return
        if method == "DELETE" and len(parts) == 3 and res.get("deleted") and not res.get("stopped"):
            self.adm.freed()
        elif method == "DELETE" and len(parts) == 2:  # by label: corrected by the next health round
            self.adm._changed(0)
        elif method == "POST" and parts[3:] == ["stop"]:
            self.adm.freed()
        elif method == "POST" and parts[3:] == ["start"]:
            self.adm.taken()

    def admit_create(self, body_bytes):
        """A /v1 create through admission: queue it, block until it is created (or fails), or until its queue
        timeout (body `queue_timeout_sec`, else --queue-timeout) -> 503."""
        if not self.adm.enabled:
            return self.create(body_bytes)
        spec = json.loads(body_bytes or b"{}")
        qt = spec.pop("queue_timeout_sec", None)
        e = self.adm.submit(spec, timeout=float(qt) if qt is not None else None, park=True)
        ev = e.ev  # a retry that resumes a parked entry gives it a new event; this request waits on its own
        ev.wait()
        if e.state == "done":
            return 200, "application/json", json.dumps(dict(e.sandbox, admission_wait_secs=e.wait_secs())).encode()
        if e.state in ("expired", "parked", "queued", "creating"):  # queue timeout; parked: a retry resumes the place
            msg = (e.error or (503, "queued without a free slot"))[1]
            return 503, "application/json", json.dumps({"error": msg, "queue_timeout": True,
                                                         "retryable": True}).encode()
        status, msg = e.error or (503, "create cancelled")
        return status, "application/json", json.dumps({"error": msg}).encode()

    def create(self, body_bytes):
        t_in = time.time()
        out = self._create(body_bytes)
        LOG("create", t_in=round(t_in, 3), secs=round(time.time() - t_in, 3), status=out[0], bytes=len(body_bytes or b""))
        return out

    def _create(self, body_bytes):
        body = json.loads(body_bytes or b"{}")
        rid = body.get("request_id")
        live = self.live()
        if rid and rid in self.sticky and self.sticky[rid] in live:
            order = [self.sticky[rid]]
        else:
            keys = {}

            def score(item):
                # load = the larger of the memory share in use and the share of (cores x CPU_OVERSUB) requested;
                # a node that already holds the image wins while its load stays under 0.8
                k, v = item
                h = v["health"]
                arch = h.get("arch") or "amd64"
                if arch not in keys:
                    keys[arch] = image_key(body, arch)
                cached = keys[arch] in set(h.get("images") or ())
                mem_load = 1.0 - h["free_bytes"] / max(1, h["mem_alloc_bytes"])
                cpu_load = h.get("cpu_requested", 0) / max(1.0, h["n_cpus"] * CPU_OVERSUB)
                load = max(mem_load, cpu_load)
                full = h["n_sandboxes"] + h.get("starting", 0) >= h.get("max_sandboxes", 10 ** 9) \
                    or h["free_bytes"] < 0 or bool(h.get("warming")) or bool(h.get("draining"))
                return (not full, cached and load < 0.8, -load)
            order = [k for k, _ in sorted(live.items(), key=score, reverse=True)]
        if not order:
            return 503, "application/json", json.dumps({"error": "no live sandbox nodes"}).encode()
        last = None
        for k in order:
            if rid:
                self.sticky[rid] = k
                while len(self.sticky) > 100000:
                    self.sticky.popitem(last=False)
            # account the create against the node before it is forwarded, not after it succeeds: creates in a burst run
            # concurrently, and counting only finished ones sent every one of them to the same best node (533 of 1,536
            # once landed on one 64-core node, whose ~2,000 concurrent execs then lost outputs). Undone on failure.
            cpu = int(body.get("cpu") or 1)

            def charge(sign):
                with self.lock:
                    if k in self.nodes:
                        h = self.nodes[k]["health"]
                        h["free_bytes"] -= sign * (512 << 20)
                        h["n_sandboxes"] += sign
                        h["cpu_requested"] = h.get("cpu_requested", 0) + sign * cpu
            charge(1)
            st, ct, data = self.forward(k, "POST", "/v1/sandboxes", body_bytes, 3600, "application/json")
            if st == 200:
                self.counters["created"] += 1
                return st, ct, data
            charge(-1)
            last = (st, ct, data)
            if rid and st >= 400:
                # a failed attempt does not pin the request: its retry may go to another node (pinning exists so an
                # in-flight or finished create is never made twice). Pinned retries once kept one bad node's creates
                # failing on it for an hour.
                self.sticky.pop(rid, None)
            if st not in (503, 502):
                return st, ct, data
        self.counters["create_no_capacity"] += 1
        return last

    def fanout(self, method, path):
        out, errors = [], {}
        for k, v in self.live().items():
            st, _, data = self.forward(k, method, path, None, 120)
            if st == 200:
                out.append(json.loads(data))
            else:
                errors[k] = st
        return out, errors


GW = None


class Handler(http.server.BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"
    # headers and body go out in two writes; with Nagle on, the body waits for the delayed ACK of the headers (~40 ms
    # per response, measured as the p90 of every exec's transport time before this was set)
    disable_nagle_algorithm = True

    def log_message(self, fmt, *a):
        pass

    def _send(self, code, data, ctype="application/json"):
        if not isinstance(data, bytes):
            data = json.dumps(data).encode()
        self.send_response(code)
        self.send_header("Content-Type", ctype)
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def _dispatch(self, method):
        try:
            n = int(self.headers.get("Content-Length") or 0)
            body = self.rfile.read(n) if n else None
            h = self.headers.get("Authorization", "")
            if not (h.startswith("Bearer ") and hmac.compare_digest(h[7:].strip().encode(), GW.token.encode())):
                GW.counters["unauthorized"] += 1
                return self._send(401, {"error": "unauthorized"})
            u = urllib.parse.urlparse(self.path)
            parts = [p for p in u.path.split("/") if p]
            if parts[:1] == ["api"] and not GW.a.no_daytona_api:  # Daytona-SDK compatibility layers
                layer = daytona_v2 if parts[1:2] == ["v2"] else daytona_compat
                st, ct, data, hdrs = layer.handle(GW, method, self.path, self.headers, body, GW.a.public_url)
                if hdrs.get("upgrade"):  # a WebSocket the layer serves on this connection itself
                    return hdrs["upgrade"](self)
                if st == 501:
                    GW.counters["daytona_unsupported"] += 1
                    LOG("daytona_unsupported", method=method, path=u.path)
                return self._send(st, data, ct)
            if parts == ["v1", "health"]:
                live = GW.live()
                tot = collections.Counter()
                for v in live.values():
                    for f in ("n_sandboxes", "charged_bytes", "free_bytes", "mem_alloc_bytes", "n_cpus"):
                        tot[f] += v["health"].get(f) or 0
                return self._send(200, {"nodes": {k: dict(v["health"], addr="%s:%d" % v["addr"],
                                                          age=round(time.time() - v["at"], 1))
                                                  for k, v in live.items()},
                                        "totals": dict(tot), "counters": dict(GW.counters),
                                        "admission": GW.adm.stats() if GW.adm.enabled else None})
            if parts == ["v1", "sandboxes"] and method == "POST":
                st, ct, data = GW.admit_create(body)
                return self._send(st, data, ct)
            if parts == ["v1", "prebuild"] and method == "POST":
                out = {}
                for k in GW.live():
                    st, _, data = GW.forward(k, "POST", "/v1/prebuild", body, 60, "application/json")
                    out[k] = {"status": st, "body": json.loads(data or b"{}")}
                return self._send(200, out)
            if parts == ["v1", "sandboxes"] and method in ("GET", "DELETE"):
                out, errors = GW.fanout(method, self.path)
                key = "sandboxes" if method == "GET" else "deleted"
                return self._send(200, {key: [x for o in out for x in o.get(key, [])], "node_errors": errors})
            if len(parts) >= 3 and parts[:2] == ["v1", "sandboxes"]:
                node_key = parts[2].split("-")[0]
                timeout = 120
                if parts[3:4] == ["exec"]:
                    timeout = 90
                elif parts[3:4] == ["file"]:
                    timeout = 330
                st, ct, data = GW.forward(node_key, method, self.path, body, timeout,
                                          self.headers.get("Content-Type"))
                return self._send(st, data, ct)
            return self._send(404, {"error": "no such path"})
        except Exception as e:
            LOG("http_error", path=self.path, error=traceback.format_exc()[-800:])
            return self._send(500, {"error": repr(e)})

    def do_GET(self):
        self._dispatch("GET")

    def do_POST(self):
        self._dispatch("POST")

    def do_PUT(self):
        self._dispatch("PUT")

    def do_DELETE(self):
        self._dispatch("DELETE")

    def do_PATCH(self):  # the Daytona v2 layer's lifecycle-policy update
        self._dispatch("PATCH")


class ThreadingServer(socketserver.ThreadingMixIn, http.server.HTTPServer):
    daemon_threads = True
    allow_reuse_address = True
    request_queue_size = 1024


def main():
    global GW, LOG
    ap = argparse.ArgumentParser()
    ap.add_argument("--bind", default=os.environ.get("SBX_GW_BIND", "127.0.0.1"),
                    help="address to listen on; the token travels in plain HTTP, so keep it on a trusted network")
    ap.add_argument("--port", type=int, default=int(os.environ.get("SBX_GW_PORT", "8790")))
    ap.add_argument("--token-file", default=os.environ.get("SBX_TOKEN_FILE", "~/.config/open-daytona/token"))
    ap.add_argument("--backends", default=os.environ.get("SBX_GW_BACKENDS", ""),
                    help="daemon addresses: host:port or host:lo-hi (one per port), comma-separated")
    ap.add_argument("--registry-dir", default=os.environ.get("SBX_GW_REGISTRY", ""),
                    help="directory of pilot entries <job>.json with ip and port (slurm/pilot.sh writes them)")
    ap.add_argument("--public-url", default=os.environ.get("SBX_GW_PUBLIC_URL", ""),
                    help="base URL clients use to reach this gateway, for the Daytona layer's toolbox URLs "
                         "(default: http://<Host header of the request>)")
    ap.add_argument("--no-daytona-api", action="store_true", help="turn off the Daytona-SDK layer under /api")
    ap.add_argument("--cores-per-sandbox", type=float,
                    default=float(os.environ.get("SBX_GW_CORES_PER_SANDBOX", "0.8")),
                    help="CPU admission: run at most floor(live cores / this) sandboxes and queue other creates; 0 = off")
    ap.add_argument("--queue-timeout", type=float, default=float(os.environ.get("SBX_GW_QUEUE_TIMEOUT", "3000")),
                    help="seconds a create may wait in the admission queue unless the request sets its own")
    ap.add_argument("--queue-retry-grace", type=float, default=float(os.environ.get("SBX_GW_QUEUE_RETRY_GRACE", "120")),
                    help="seconds a /v1 create that hit its queue timeout keeps its queue place for a retry with the "
                         "same request_id; 0 drops it at once")
    ap.add_argument("--log", default=None)
    a = ap.parse_args()
    if not a.backends and not a.registry_dir:
        raise SystemExit("give --backends and/or --registry-dir: the gateway needs to know where daemons are")
    import resource  # the soft open-file limit is often 1024; hundreds of sandboxes need more
    soft, hard = resource.getrlimit(resource.RLIMIT_NOFILE)
    resource.setrlimit(resource.RLIMIT_NOFILE, (hard, hard))
    LOG = Log(a.log)
    GW = Gateway(a)
    threading.Thread(target=GW.discover, daemon=True).start()

    def status():
        while True:
            time.sleep(60)
            live = GW.live()
            with GW.lock:
                slow = {k: round(time.time() - v["at"], 1) for k, v in GW.nodes.items() if k not in live}
            LOG("status", nodes={k: {"n": v["health"]["n_sandboxes"], "free_gb": round(v["health"]["free_bytes"] / GB, 1)}
                                 for k, v in live.items()}, slow=slow, counters=dict(GW.counters))
    threading.Thread(target=status, daemon=True).start()
    LOG("start", bind=a.bind, port=a.port)
    ThreadingServer((a.bind, a.port), Handler).serve_forever()


if __name__ == "__main__":
    main()
