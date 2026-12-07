"""open-daytona gateway: one HTTP endpoint (bearer token) in front of every node daemon (sbxd).

usage: python3 -I gateway.py [--bind 127.0.0.1] [--port 8790] [--token-file ~/.config/open-daytona/token]
                             [--backends host:port,host:lo-hi,...] [--registry-dir DIR] [--log FILE]

Where the daemons are: --backends (SBX_GW_BACKENDS) lists fixed addresses, a port range standing for one address per
port (e.g. 127.0.0.1:9100-9115 for the ends of reverse tunnels, docs/relay.md); --registry-dir (SBX_GW_REGISTRY)
names a directory of <job>.json pilot entries ({"ip", "port", ...}, written by slurm/pilot.sh) on a filesystem the
gateway can read, used when the gateway reaches the nodes directly. Both are re-read every cycle. An entry with
"drain": true (slurm/autoscale.py sets it before it ends a pilot) keeps its node's sandboxes served but gives it no
new creates. Every 3 s the gateway reads /v1/health on each address; a node is live while its last answer is under
15 s old. Same API as a daemon (see docs/api.md):
  POST /v1/sandboxes          placed on the live node with the lowest load = max(share of its memory charged,
                              share of 4 x its cores requested), preferring one that already has the image built while
                              its load is under 0.8; a node's 503 (no capacity) moves the create to the next node;
                              all full -> 503. A create with gpu=N goes only to a node with N free GPUs of a type in
                              its gpu_type (none now -> 503, so admission keeps it queued; none in the pool that ever
                              could -> 422); a create without GPUs prefers nodes that have none. A create with
                              docker=true goes only to a node whose health reports docker (sbxd --net-mode private)
                              with docker_disk_max_gb >= its docker_disk_gb (none live -> 422), and of those to one
                              with that much docker_disk_avail_gb now (none -> 503, so admission keeps it queued).
                              Types and combinations sbxd always refuses (admission.check_create) get 400 before any
                              queue.
                              A `request_id` is sticky to the node it was first sent to, so a retried create returns
                              the same sandbox.
  /v1/sandboxes/<id>/...      forwarded to the node named by the id's prefix (j<job>); unknown node -> 410.
  GET  /v1/sandboxes, DELETE /v1/sandboxes?label=k=v   fanned out to every live node.
  GET  /v1/health             the nodes, their capacity and totals, the admission queue, and the liveness of the
                              gateway's background threads (Threads).

CPU admission (admission.py, --cores-per-sandbox, default 0.8; 0 = off): at most floor(live cores / that) sandboxes run;
further creates wait in a FIFO queue. A /v1 create blocks while queued (body `queue_timeout_sec`, else --queue-timeout,
then 503); the Daytona layers answer at once with a queued/creating sandbox that the SDK polls.
  POST /v1/prebuild           {path}: every live node makes the images of that task list present (ImageCache.prebuild);
                              a node is not given creates while it is warming or draining.
  /api/object-storage/s3/...  where the Daytona SDK 0.x uploads build contexts (an Image with local files); kept
                              under --context-dir (daytona_compat.s3_handle)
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


def image_key(spec, arch="amd64", env_outside=False, extra=None):
    """Must equal sbxd/sbxd.py image_key (the gateway prefers nodes whose /v1/health lists the key); `arch` is the
    node's image platform, `env_outside` its --clean-rootfs and `extra` its --image-key-extra (image_key_extra), all
    from its /v1/health."""
    key = {"image": spec.get("image") or "", "dockerfile": spec.get("dockerfile") or "",
           "build_context": spec.get("build_context") or {}, "format": IMAGE_FORMAT}
    if spec.get("build_context"):
        key["context_umask"] = CONTEXT_UMASK
    if arch != "amd64":
        key["arch"] = arch
    if env_outside:
        key["env_outside"] = True
    for k, v in (extra or {}).items():  # as sbxd/sbxd.py apply_key_extra
        if k != "with_context":
            key[k] = v
    if spec.get("build_context"):
        key.update((extra or {}).get("with_context") or {})
    return hashlib.sha256(json.dumps(key, sort_keys=True).encode()).hexdigest()[:32]


def docker_gb(spec):
    """The /var/lib/docker cap a docker create asks for: docker_disk_gb, else disk_gb, else sbxd's default of 10."""
    return int(spec.get("docker_disk_gb") or spec.get("disk_gb") or 10)


def gpu_types(types):
    """A create's gpu_type (a name, a list of names, or None) -> upper-case names; [] means any type."""
    if not types:
        return []
    if isinstance(types, str):
        types = [types]
    return [str(t).strip().upper() for t in types if str(t).strip()]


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
    """The gateway's log: one line per event, appended with one write() of its own (unbuffered, so a line that fails is
    gone instead of sitting in a buffer that grows while the disk stays full). A failed write (ENOSPC or EDQUOT on a
    full or over-quota log filesystem, EIO) is dropped and counted, never raised: the health poller, the admission
    dispatcher and the status thread all log, and a raise here ends the thread that logged. The first line that lands
    after drops is `log_dropped lines=N`. -> whether the line was written."""

    def __init__(self, path):
        self.fd = os.open(path, os.O_WRONLY | os.O_APPEND | os.O_CREAT, 0o644) if path else 2
        self.lock = threading.Lock()
        self.dropped = 0

    def _write(self, data):
        os.write(self.fd, data)

    def __call__(self, msg, **kv):
        ts = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
        try:
            line = "[%s] %s %s\n" % (ts, msg, " ".join("%s=%s" % (k, json.dumps(v)) for k, v in kv.items()))
        except Exception:
            line = "[%s] %s (fields not loggable)\n" % (ts, msg)
        with self.lock:
            try:
                if self.dropped:
                    self._write(("[%s] log_dropped lines=%d\n" % (ts, self.dropped)).encode())
                    self.dropped = 0
                self._write(line.encode("utf-8", "replace"))
                return True
            except Exception:
                self.dropped += 1
                return False


LOG = Log(None)


class Threads:
    """The gateway's long-lived background threads (discover: the health poller; admission: the queue's dispatcher;
    status), each started by start(), which runs it again if it ever returns or raises (`thread_died`, logged and
    printed to stderr, then restarted after a backoff of up to 60 s). Inside each loop, error() records a failed step
    and logs it at most once a minute per (thread, step), with the count of the ones not logged; done() marks an
    iteration finished, and clean when nothing in it failed. /v1/health reports each one (report()), so a dead or stuck
    thread is visible: its `alive`, the age of its last finished and last clean iteration, its errors, and `stale` when
    its last iteration is older than max(5 periods, 120 s). Same as sbxd/sbxd.py Threads. trial.py runs its
    own (program "front"), logging to its own log: `log` is a callable looked up at each line, since the log is
    opened after the module loads."""
    LOG_EVERY = 60

    def __init__(self, program="gateway", log=None):
        self.program, self.log = program, log
        self.lock = threading.Lock()
        self.st = {}
        self.logged = {}  # (thread, step) -> [time last logged, errors since not logged]

    def _log(self, msg, **kv):
        return (self.log or LOG)(msg, **kv)

    def start(self, name, fn, period=None):
        self.st[name] = {"period": period, "started": time.time(), "last_loop": None, "last_ok": None, "errors": 0,
                         "consecutive_errors": 0, "last_error": None, "last_error_t": None, "restarts": 0,
                         "thread": None}
        t = threading.Thread(target=self._supervise, args=(name, fn), name=name, daemon=True)
        self.st[name]["thread"] = t
        t.start()
        return t

    def _supervise(self, name, fn):
        s = self.st[name]
        while True:
            try:
                fn()
                why = "returned"
            except Exception:
                why = traceback.format_exc()[-800:]
            s["restarts"] += 1
            s["last_error"], s["last_error_t"] = "thread died: " + why[-300:], time.time()
            wait = min(60, 2 ** min(s["restarts"], 6))
            self._log("thread_died", thread=name, restarts=s["restarts"], restart_in_secs=wait, error=why)
            try:
                sys.stderr.write("%s: background thread %s died (restart %d in %d s): %s\n"
                                 % (self.program, name, s["restarts"], wait, why))
                sys.stderr.flush()
            except Exception:
                pass
            time.sleep(wait)

    def error(self, name, step, **kv):
        """Call from an except block: records the exception and logs `<name>_error` at most once a minute per step (a
        line the log could not write does not count, so the first one that lands comes as soon as the disk has room)."""
        err = traceback.format_exc()[-600:]
        t = time.time()
        with self.lock:
            s = self.st.get(name)
            if s is not None:
                s["errors"] += 1
                s["last_error"], s["last_error_t"] = ("%s: %s" % (step, err.strip().splitlines()[-1]))[:300], t
            rec = self.logged.setdefault((name, step), [0.0, 0])
            if t - rec[0] < self.LOG_EVERY:
                rec[1] += 1
                return
            suppressed, rec[0], rec[1] = rec[1], t, 0
        if self._log(name + "_error", step=step, suppressed=suppressed, error=err, **kv) is False:
            with self.lock:
                rec[0], rec[1] = 0.0, rec[1] + suppressed + 1

    def guard(self, name, step, fn, *args, **kv):
        """fn(*args); on an exception, error() and go on. -> whether it ran clean."""
        try:
            fn(*args)
            return True
        except Exception:
            self.error(name, step, **kv)
            return False

    def done(self, name, clean=True):
        s = self.st.get(name)
        if s is None:
            return
        s["last_loop"] = time.time()
        if clean:
            s["last_ok"], s["consecutive_errors"] = s["last_loop"], 0
        else:
            s["consecutive_errors"] += 1

    def report(self):
        t = time.time()
        age = lambda v: round(t - v, 1) if v else None  # noqa: E731
        out = {}
        for name, s in list(self.st.items()):
            last = s["last_loop"] or s["started"]
            out[name] = dict(alive=s["thread"].is_alive() if s["thread"] else False, period_secs=s["period"],
                             last_loop_age_secs=age(s["last_loop"]), last_ok_age_secs=age(s["last_ok"]),
                             errors=s["errors"], consecutive_errors=s["consecutive_errors"],
                             last_error=s["last_error"], last_error_age_secs=age(s["last_error_t"]),
                             restarts=s["restarts"],
                             stale=bool(s["period"]) and t - last > max(5 * s["period"], 120))
        return out


THREADS = Threads()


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
        self.nodes = {}  # key -> {"addr", "health", "at", "drain"}
        self.drained = set()  # addresses whose registry entry says "drain": no new creates
        self.lock = threading.Lock()
        self.sticky = collections.OrderedDict()  # request_id -> node key
        self.pool = Pool()
        self.counters = collections.Counter()
        self.adm = admission.Admission(self, a.cores_per_sandbox, a.queue_timeout, a.queue_retry_grace)

    def log(self, msg, **kv):
        LOG(msg, **kv)

    @property
    def threads(self):  # for admission.py, which starts its dispatcher under the same supervisor
        return THREADS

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
        drained = set()
        if self.a.registry_dir:
            for p in glob.glob(os.path.join(self.a.registry_dir, "*.json")):
                try:
                    e = json.load(open(p))
                    addrs.append((str(e["ip"]), int(e["port"])))
                    if e.get("drain"):
                        drained.add(addrs[-1])
                except (OSError, ValueError, KeyError, TypeError):
                    continue
        self.drained = drained
        return list(dict.fromkeys(addrs))

    DISCOVER_SEC = 3

    def discover(self):
        """Thread (THREADS "discover"), every DISCOVER_SEC: one probe round (discover_round), then the admission
        count's correction from it. A failed round (a probe thread that cannot start, a malformed health answer) is
        logged at most once a minute and the next round runs on time: a node unprobed for 15 s stops getting creates,
        so this thread does not back off."""
        inflight = {}
        refused_since = {}
        while True:
            t = time.time()
            clean = True
            try:
                complete, used = self.discover_round(t, inflight, refused_since)
                if complete:
                    self.adm.reconcile(used, t)
            except Exception:
                clean = False
                THREADS.error("discover", "round")
            THREADS.done("discover", clean)
            time.sleep(max(0.5, self.DISCOVER_SEC - (time.time() - t)))

    def discover_round(self, t, inflight, refused_since):
        """Probe every address (one thread each, none while the last probe of it is still waiting), update the node
        table from the answers that came within the round. -> (every live node answered this round, sandboxes used)."""
        res = {}
        for addr in self.addresses():
            th = inflight.get(addr)
            if th is not None and th.is_alive():  # still waiting on that daemon: no second probe
                continue
            th = threading.Thread(target=self.probe, args=(addr, res), daemon=True)
            th.start()
            inflight[addr] = th
        for th in list(inflight.values()):
            th.join(max(0.0, self.DISCOVER_SEC - (time.time() - t)))
        with self.lock:
            for addr, (state, h) in list(res.items()):
                try:
                    self.take_answer(addr, state, h, refused_since)
                except Exception:  # one daemon's malformed answer must not cost the others theirs
                    THREADS.error("discover", "answer", addr="%s:%d" % addr)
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
        return complete, used

    def take_answer(self, addr, state, h, refused_since):
        """One probe's answer into the node table (under self.lock)."""
        if state == "ok":
            refused_since.pop(addr, None)
            k = h["key"]
            if k not in self.nodes:
                LOG("node_up", key=k, addr="%s:%d" % addr, node=h["node"])
            elif self.nodes[k].get("slow"):
                LOG("node_recovered", key=k, silent_secs=round(time.time() - self.nodes[k]["at"], 1))
            drain = addr in self.drained
            if k in self.nodes and bool(self.nodes[k].get("drain")) != drain:
                LOG("node_drain" if drain else "node_undrain", key=k)
            self.nodes[k] = {"addr": addr, "health": h, "at": time.time(), "drain": drain}
        elif state == "refused":
            refused_since.setdefault(addr, time.time())
        else:
            refused_since.pop(addr, None)

    STATUS_SEC = 60

    def status_loop(self):
        """Thread (THREADS "status"): the `status` line every STATUS_SEC; a failed one is logged as a step error."""
        while True:
            time.sleep(self.STATUS_SEC)
            THREADS.done("status", THREADS.guard("status", "status", self.log_status))

    def log_status(self):
        live = self.live()
        with self.lock:
            slow = {k: round(time.time() - v["at"], 1) for k, v in self.nodes.items() if k not in live}
        LOG("status", nodes={k: {"n": v["health"]["n_sandboxes"], "free_gb": round(v["health"]["free_bytes"] / GB, 1)}
                             for k, v in live.items()}, slow=slow, counters=dict(self.counters))

    def live(self):
        with self.lock:
            return {k: v for k, v in self.nodes.items() if time.time() - v["at"] < 15}

    def forward(self, key, method, path, body, timeout, ctype=None):
        with self.lock:
            n = self.nodes.get(key)
        if n is None:
            return 410, "application/json", json.dumps({"error": "sandbox node %s is gone" % key}).encode()
        h = self.auth_headers({"Content-Type": ctype} if ctype else None)
        try:
            out = self.pool.request(n["addr"], method, path, body, h, timeout)
            if out[0] == 200 and self.adm.enabled:
                self._count(method, path, out[2])
            return out
        except Exception as e:  # slow or briefly unreachable: the client retries (requests are idempotent)
            self.counters["node_unreachable"] += 1
            return 503, "application/json", json.dumps({"error": "node %s slow or unreachable: %r" % (key, e),
                                                         "retryable": True}).encode()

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
        err = admission.check_create(json.loads(body_bytes or b"{}"))
        out = (400, "application/json", json.dumps({"error": err}).encode()) if err else self._create(body_bytes)
        LOG("create", t_in=round(t_in, 3), secs=round(time.time() - t_in, 3), status=out[0], bytes=len(body_bytes or b""))
        return out

    @staticmethod
    def gpu_fit(h, n, want):
        """For a node's health h: 2 = it has n free GPUs of a wanted type now, 1 = it could later, 0 = never."""
        if int(h.get("gpus") or 0) < n or (want and str(h.get("gpu_type") or "").upper() not in want):
            return 0
        return 2 if int(h.get("gpus_free") or 0) >= n else 1

    @staticmethod
    def _node_full(h):
        return (h.get("n_sandboxes", 0) + h.get("starting", 0) >= h.get("max_sandboxes", 10 ** 9)
                or h.get("free_bytes", 0) < 0 or bool(h.get("warming")) or bool(h.get("draining")))

    @staticmethod
    def docker_fit(h, gb):
        """For a node's health h and a docker create of gb GiB of /var/lib/docker: 2 = it has the room now, 1 = it
        could later, 0 = never (not a docker node, or its disk too small)."""
        if not h.get("docker") or float(h.get("docker_disk_max_gb") or 0) < gb:
            return 0
        return 2 if float(h.get("docker_disk_avail_gb") or 0) >= gb and not Gateway._node_full(h) else 1

    def fits_now(self, spec):
        """Whether a create of this spec can be sent to the nodes now: a create without GPUs or docker always; with
        them, when some live node has the GPUs free / the /var/lib/docker room now, or when no live node ever could (the
        create then gets its 422 at once). Admission passes over a create that has to wait, so it does not hold up the
        creates queued behind it."""
        nodes = [v["health"] for v in self.live().values() if not v.get("drain")]
        n = int(spec.get("gpu") or 0)
        if n > 0:
            want = gpu_types(spec.get("gpu_type"))
            fit = [self.gpu_fit(h, n, want) for h in nodes]
            if 1 in fit and 2 not in fit:
                return False
        if spec.get("docker"):
            fit = [self.docker_fit(h, docker_gb(spec)) for h in nodes]
            if 1 in fit and 2 not in fit:
                return False
        return True

    def _create(self, body_bytes):
        body = json.loads(body_bytes or b"{}")
        rid = body.get("request_id")
        live = self.live()
        ngpu = int(body.get("gpu") or 0)
        dgb = docker_gb(body) if body.get("docker") else 0
        if rid and rid in self.sticky and self.sticky[rid] in live:
            order = [self.sticky[rid]]
        else:
            if body.get("docker"):
                # only daemons that report docker mode (an older daemon would ignore the field and start a plain sandbox)
                # and whose disk could hold the /var/lib/docker asked for; of those, the ones with that room now
                fit = {k: self.docker_fit(v["health"], dgb) for k, v in live.items()}
                if not any(fit.values()):
                    return 422, "application/json", json.dumps({"error": "docker=true, docker_disk_gb %d: no live node runs "
                                                                         "docker mode (sbxd --net-mode private) with that "
                                                                         "much disk" % dgb}).encode()
                live = {k: v for k, v in live.items() if fit[k] == 2}
                if not live:
                    return 503, "application/json", json.dumps({"error": "docker=true: no node has %d GB for /var/lib/docker "
                                                                         "now" % dgb, "retryable": True}).encode()
            if ngpu > 0:
                want = gpu_types(body.get("gpu_type"))
                fit = {k: self.gpu_fit(v["health"], ngpu, want) for k, v in live.items()}
                if not any(fit.values()):
                    have = sorted({"%sx%s" % (v["health"].get("gpus") or 0, v["health"].get("gpu_type") or "-")
                                   for v in live.values()})
                    return 422, "application/json", json.dumps({"error": "no node in the pool has %d %s GPUs (nodes: %s)" % (
                        ngpu, "/".join(want) or "", ", ".join(have) or "none")}).encode()
                live = {k: v for k, v in live.items() if fit[k] == 2}
                if not live:
                    return 503, "application/json", json.dumps({"error": "no node has %d free GPUs of a type asked now" % ngpu,
                                                                 "retryable": True}).encode()
            keys = {}

            def score(item):
                # load = the larger of the memory share in use and the share of (cores x CPU_OVERSUB) requested;
                # a node that already holds the image wins while its load stays under 0.8
                k, v = item
                h = v["health"]
                arch = (h.get("arch") or "amd64", bool(h.get("env_outside")),
                        json.dumps(h.get("image_key_extra") or {}, sort_keys=True))
                if arch not in keys:
                    keys[arch] = image_key(body, arch[0], arch[1], h.get("image_key_extra"))
                cached = keys[arch] in set(h.get("images") or ())
                mem_load = 1.0 - h["free_bytes"] / max(1, h["mem_alloc_bytes"])
                cpu_load = h.get("cpu_requested", 0) / max(1.0, h["n_cpus"] * CPU_OVERSUB)
                load = max(mem_load, cpu_load)
                full = self._node_full(h)
                # a create without GPUs leaves the GPU nodes' cores to the GPU sandboxes when it can
                spare = ngpu > 0 or not int(h.get("gpus") or 0)
                return (not full, spare, cached and load < 0.8, -load)
            # a drained node is never tried: its daemon would accept the create
            order = [k for k, _ in sorted(live.items(), key=score, reverse=True) if not live[k].get("drain")]
        if not order:
            return 503, "application/json", json.dumps({"error": "no live sandbox node takes creates"}).encode()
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
                        h["gpus_free"] = int(h.get("gpus_free") or 0) - sign * ngpu
                        if dgb:
                            h["docker_disk_avail_gb"] = max(0.0, float(h.get("docker_disk_avail_gb") or 0) - sign * dgb)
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

    def _send(self, code, data, ctype="application/json", headers=None):
        if not isinstance(data, bytes):
            data = json.dumps(data).encode()
        headers = dict(headers or {})
        self.send_response(code)
        self.send_header("Content-Type", ctype)
        self.send_header("Content-Length", headers.pop("Content-Length", str(len(data))))  # a HEAD names the object's
        for k, v in headers.items():
            self.send_header(k, v)
        self.end_headers()
        if self.command != "HEAD":
            self.wfile.write(data)

    def _dispatch(self, method):
        try:
            n = int(self.headers.get("Content-Length") or 0)
            body = self.rfile.read(n) if n else None
            u = urllib.parse.urlparse(self.path)
            parts = [p for p in u.path.split("/") if p]
            if parts[:3] == ["api", "object-storage", "s3"] and not GW.a.no_daytona_api:
                # the S3 endpoint the SDK uploads build contexts to: it signs with AWS SigV4 and sends the session
                # token push-access gave it, not the bearer token (daytona_compat.s3_handle)
                if not daytona_compat.s3_authorized(GW, self.headers):
                    GW.counters["unauthorized"] += 1
                    return self._send(403, b"<Error><Code>AccessDenied</Code></Error>", "application/xml")
                st, ct, data, hdrs = daytona_compat.s3_handle(GW, method, self.path, self.headers, body)
                return self._send(st, data, ct, hdrs.get("headers"))
            h = self.headers.get("Authorization", "")
            if not (h.startswith("Bearer ") and hmac.compare_digest(h[7:].strip().encode(), GW.token.encode())):
                GW.counters["unauthorized"] += 1
                return self._send(401, {"error": "unauthorized"})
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
                    for f in ("n_sandboxes", "charged_bytes", "free_bytes", "mem_alloc_bytes", "n_cpus", "gpus",
                              "gpus_free"):
                        tot[f] += v["health"].get(f) or 0
                return self._send(200, {"nodes": {k: dict(v["health"], addr="%s:%d" % v["addr"],
                                                          age=round(time.time() - v["at"], 1), drain=v.get("drain", False))
                                                  for k, v in live.items()},
                                        "totals": dict(tot), "counters": dict(GW.counters),
                                        "admission": GW.adm.stats() if GW.adm.enabled else None,
                                        "threads": THREADS.report()})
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

    def do_HEAD(self):  # the S3 endpoint's object lookups
        self._dispatch("HEAD")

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
    ap.add_argument("--context-dir", default=os.environ.get("SBX_GW_CONTEXT_DIR", "~/.cache/open-daytona/contexts"),
                    help="where build contexts the Daytona SDK uploads (Images with local files) are kept")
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
    THREADS.start("discover", GW.discover, period=Gateway.DISCOVER_SEC)
    THREADS.start("status", GW.status_loop, period=Gateway.STATUS_SEC)
    LOG("start", bind=a.bind, port=a.port)
    ThreadingServer((a.bind, a.port), Handler).serve_forever()


if __name__ == "__main__":
    main()
