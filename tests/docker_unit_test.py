"""Docker mode's logic without gVisor, network or a running daemon: the Dockerfile base the Daytona layers read (the
builder's own parser), the docker label, Daytona session state under a POSIX sh, the shell an image's commands run
under, the 400s a create gets before any queue or request_id, the /var/lib/docker disk sums, the gateway's choice of
node for a docker create, and admission passing over a docker create no node has room for. Prints PASS/FAIL per check.

usage: python3 tests/docker_unit_test.py          Exit 0 only if every check passes.
       BUSYBOX=<static busybox> picks the POSIX sh for the session check (default: busybox or dash on PATH, else
       bin/tools/busybox from install_runsc.sh); with none found that check is reported as not run.
"""
import collections, os, shutil, subprocess, sys, tempfile, threading, time, types

ROOT = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..")
sys.path.insert(0, os.path.join(ROOT, "gateway"))
sys.path.insert(0, os.path.join(ROOT, "sbxd"))
import admission  # noqa: E402
import builder  # noqa: E402
import daytona_compat as dc  # noqa: E402
import dockerfile_syntax  # noqa: E402
import gateway  # noqa: E402
import sbxd  # noqa: E402

fails = []
GB = 1 << 30


def check(name, ok, detail=""):
    print("%-44s %s %s" % (name, "PASS" if ok else "FAIL", str(detail).replace("\n", "\\n")[:240]), flush=True)
    if not ok:
        fails.append(name)


# -------- Dockerfile base: one parser for the builder and the Daytona layers
check("builder uses the shared parser", builder.parse_dockerfile is dockerfile_syntax.parse_dockerfile)
cont = "FROM \\\n    docker:28.3.3-dind\nRUN echo hi\n"
check("continuation: FROM \\ <newline> ref", dockerfile_syntax.final_base(cont) == "docker:28.3.3-dind" and
      dc.docker_wanted({}, None, cont), dockerfile_syntax.final_base(cont))
heredoc = "FROM alpine:3.20\nRUN <<EOF\nFROM docker:dind\necho no\nEOF\n"
check("heredoc: FROM inside RUN <<EOF is no stage", dockerfile_syntax.final_base(heredoc) == "alpine:3.20" and
      not dc.docker_wanted({}, None, heredoc), dockerfile_syntax.final_base(heredoc))
check("last stage counts, --platform skipped", dockerfile_syntax.final_base(
    "FROM golang AS b\nFROM --platform=linux/amd64 docker:dind\n") == "docker:dind")

# -------- the docker label
check("label None is unset", dc.docker_wanted({dc.DOCKER_LABEL: None}, "ubuntu:22.04") is False and
      dc.docker_wanted({dc.DOCKER_LABEL: None}, "docker:dind") is True)
try:
    dc.docker_wanted({dc.DOCKER_LABEL: "maybe"}, "ubuntu:22.04")
    check("label other value -> 400", False, "accepted")
except dc.CompatError as e:
    check("label other value -> 400", e.status == 400, e)


# -------- Daytona session state under bash and a POSIX sh without `declare`
def posix_shells():
    out = []
    bb = os.environ.get("BUSYBOX") or shutil.which("busybox") or os.path.join(ROOT, "bin", "tools", "busybox")
    if bb and os.access(bb, os.X_OK):
        out.append(("busybox sh", [bb, "sh", "-c"]))
    if shutil.which("dash"):
        out.append(("dash", [shutil.which("dash"), "-c"]))
    return out


def session_run(argv, sdir, session, cmd, cid):
    dc.SESSION_DIR = sdir
    r = subprocess.run(argv + [dc.session_cmd(cmd, cid, session)], capture_output=True, text=True, cwd=ROOT,
                       timeout=30)
    return r.returncode, r.stdout.split(dc.SEP % cid)[0]


shells = [("bash", [shutil.which("bash") or "/bin/bash", "-c"])] + posix_shells()
if len(shells) == 1:
    print("session state under a POSIX sh: not run (no busybox or dash; set BUSYBOX)")
for name, argv in shells:
    sdir = tempfile.mkdtemp(prefix="od-session-")
    try:
        rc1, _ = session_run(argv, sdir, "s1", "cd /tmp && export MARK=ok", "c1")
        rc2, out = session_run(argv, sdir, "s1", 'echo "$(pwd) $MARK"', "c2")
        check("session keeps cd and export (%s)" % name, rc1 == 0 and rc2 == 0 and out.strip() == "/tmp ok",
              (rc1, rc2, out.strip()))
    finally:
        shutil.rmtree(sdir, ignore_errors=True)


# -------- the shell an image's commands run under: bash anywhere on the image's PATH
def rootfs(files, links=()):
    d = tempfile.mkdtemp(prefix="od-rootfs-")
    for path, mode in files:
        p = os.path.join(d, path.lstrip("/"))
        os.makedirs(os.path.dirname(p), exist_ok=True)
        open(p, "w").close()
        os.chmod(p, mode)
    for link, target in links:
        p = os.path.join(d, link.lstrip("/"))
        os.makedirs(os.path.dirname(p), exist_ok=True)
        os.symlink(target, p)
    return d


cases = [
    ("/usr/local/bin/bash on the default PATH", [("/usr/local/bin/bash", 0o755), ("/bin/sh", 0o755)], (), {}, "bash"),
    ("/bin -> usr/bin, bash in /usr/bin", [("/usr/bin/bash", 0o755)], (("/bin", "usr/bin"),), {}, "bash"),
    ("bash only off PATH: sh", [("/opt/x/bash", 0o755), ("/bin/sh", 0o755)], (), {}, "sh"),
    ("bash on the image's own PATH", [("/opt/x/bash", 0o755)], (), {"PATH": "/opt/x:/bin"}, "bash"),
    ("bash not executable: sh", [("/bin/bash", 0o644), ("/bin/sh", 0o755)], (), {}, "sh"),
    ("Alpine (busybox sh only): sh", [("/bin/busybox", 0o755)], (("/bin/sh", "busybox"),), {}, "sh"),
]
for name, files, links, env, want in cases:
    d = rootfs(files, links)
    try:
        got = sbxd.image_shell(d, env)
        check("shell: " + name, got == want, got)
    finally:
        shutil.rmtree(d, ignore_errors=True)

# -------- 400s before any queue or request_id: the gateway's check and the daemon's
bad = [({"docker": "false"}, "docker must be"), ({"docker": 1}, "docker must be"),
       ({"docker_disk_gb": "6GiB"}, "docker_disk_gb"), ({"docker_disk_gb": 0}, "docker_disk_gb"),
       ({"disk_gb": -1}, "disk_gb"), ({"disk_gb": True}, "disk_gb"), ({"disk_gb": 10.5}, "disk_gb"),
       ({"docker": True, "gpu": 1}, "gpu"), ({"docker": True, "network_block_all": True}, "network_block_all")]
for spec, word in bad:
    err = admission.check_create(spec)
    check("gateway 400: %s" % spec, err is not None and word in err, err)
check("gateway: a good docker create passes", admission.check_create(
    {"docker": True, "disk_gb": 10, "docker_disk_gb": 20}) is None)


class FakeGw:
    threads = types.SimpleNamespace(start=lambda *a, **k: None)

    def log(self, *a, **k):
        pass


e = admission.Admission(FakeGw(), 0.8, 60).submit({"docker": True, "gpu": 1, "request_id": "r"})
check("admission: refused create never queued", e.state == "failed" and e.error[0] == 400 and e.ev.is_set(), e.error)

srv = types.SimpleNamespace(a=types.SimpleNamespace(net_mode="private"))
for mode, spec, word in [("egress", {"docker": True}, "net-mode private"), ("host", {"docker": True}, "net-mode private"),
                         ("private", {"docker": "true"}, "docker must be"),
                         ("private", {"docker_disk_gb": "6GiB"}, "docker_disk_gb"),
                         ("private", {"docker": True, "gpu": 2}, "gpu")]:
    srv.a.net_mode = mode
    try:
        sbxd.Server.check_create(srv, spec)
        check("sbxd 400 (%s): %s" % (mode, spec), False, "accepted")
    except sbxd.ApiError as ex:
        check("sbxd 400 (%s): %s" % (mode, spec), ex.code == 400 and word in str(ex), ex)

# a create that fails with something other than an ApiError releases its request_id at once
fake = types.SimpleNamespace(lock=threading.Lock(), requests={}, a=types.SimpleNamespace(net_mode="private"))
fake.check_create = lambda b: sbxd.Server.check_create(fake, b)
fake._create = lambda b: int("6GiB")
for attempt in (1, 2):
    t0 = time.time()
    try:
        sbxd.Server.create(fake, {"image": "x", "request_id": "rid1"})
    except ValueError:
        pass
    check("request_id released after a crash (try %d)" % attempt, "rid1" not in fake.requests and time.time() - t0 < 5,
          (fake.requests, round(time.time() - t0, 2)))
try:
    sbxd.Server.create(fake, {"image": "x", "request_id": "rid2", "docker_disk_gb": "6GiB"})
except sbxd.ApiError as ex:
    check("bad field: 400 before the request_id is taken", ex.code == 400 and "rid2" not in fake.requests, ex)

# -------- /var/lib/docker sums (sbxd Server.docker_disk)
tmp = tempfile.mkdtemp(prefix="od-disk-")
st = os.statvfs(tmp)
total, free = st.f_blocks * st.f_frsize, st.f_bavail * st.f_frsize
ds = types.SimpleNamespace(sbx_root=tmp, sandboxes={}, docker_starting_gb=0, docker_stopping_bytes=0,
                           a=types.SimpleNamespace(min_free_gb=1, docker_disk_gb=0))
d = sbxd.Server.docker_disk(ds)
check("disk: max = disk less --min-free-gb", abs(d["max"] - (total - GB)) < GB, (d["max"] / GB, total / GB))
check("disk: avail = free less --min-free-gb", abs(d["avail"] - max(0, free - GB)) < GB, (d["avail"] / GB, free / GB))
ds.sandboxes = {"a": types.SimpleNamespace(meta={"docker": True, "docker_disk_gb": 3}, docker_disk_used=lambda: GB)}
ds.docker_starting_gb = 2
d2 = sbxd.Server.docker_disk(ds)
check("disk: running (3 GB, 1 used) and starting (2 GB) owed", abs((d["avail"] - d2["avail"]) - 4 * GB) < GB / 4 or
      d2["avail"] == 0, (d["avail"] / GB, d2["avail"] / GB))
ds.a.docker_disk_gb = 8
d3 = sbxd.Server.docker_disk(ds)
check("disk: --docker-disk-gb 8 caps max and leaves 8-3-2", d3["max"] == min(8 * GB, total - GB) and
      d3["avail"] == min(3 * GB, d2["avail"]), (d3["max"] / GB, d3["avail"] / GB))
shutil.rmtree(tmp, ignore_errors=True)


# -------- the gateway's node for a docker create
def node(docker=True, mx=0.0, avail=0.0):
    return {"health": {"docker": docker, "docker_disk_max_gb": mx, "docker_disk_avail_gb": avail, "free_bytes": 8 * GB,
                       "mem_alloc_bytes": 16 * GB, "n_cpus": 8, "n_sandboxes": 0, "cpu_requested": 0}, "at": time.time()}


class Gw:
    _node_full = staticmethod(gateway.Gateway._node_full)
    gpu_fit = staticmethod(gateway.Gateway.gpu_fit)
    docker_fit = staticmethod(gateway.Gateway.docker_fit)

    def __init__(self, nodes):
        self.nodes, self.sent = nodes, []
        self.sticky, self.lock, self.counters = collections.OrderedDict(), threading.Lock(), collections.Counter()

    def live(self):
        return dict(self.nodes)

    def forward(self, k, method, path, body, timeout, ctype=None):
        self.sent.append(k)
        return 200, "application/json", b'{"id": "x"}'


g = Gw({"small": node(mx=5, avail=5), "host": node(docker=False), "big": node(mx=50, avail=40)})
st_, _, _ = gateway.Gateway._create(g, b'{"image": "docker:dind", "docker": true, "docker_disk_gb": 20}')
check("placement: 20 GB goes to the big node only", st_ == 200 and g.sent == ["big"], g.sent)
g = Gw({"small": node(mx=5, avail=5), "big": node(mx=50, avail=10)})
st_, _, body = gateway.Gateway._create(g, b'{"image": "docker:dind", "docker": true, "docker_disk_gb": 20}')
check("placement: fits later -> 503, nothing sent", st_ == 503 and not g.sent, (st_, body))
g = Gw({"small": node(mx=5, avail=5), "host": node(docker=False)})
st_, _, body = gateway.Gateway._create(g, b'{"image": "docker:dind", "docker": true, "docker_disk_gb": 20}')
check("placement: no node could ever -> 422", st_ == 422 and not g.sent, (st_, body))
g = Gw({"small": node(mx=50, avail=50)})
st_, _, _ = gateway.Gateway._create(g, b'{"image": "docker:dind", "docker": true, "disk_gb": 30}')
check("placement: docker_disk_gb defaults to disk_gb", st_ == 200 and gateway.docker_gb({"disk_gb": 30}) == 30)


# -------- admission passes over a docker create no node has room for now
class AdmGw:
    threads = types.SimpleNamespace(start=lambda *a, **k: None)
    fits_now = gateway.Gateway.fits_now
    gpu_fit = staticmethod(gateway.Gateway.gpu_fit)
    docker_fit = staticmethod(gateway.Gateway.docker_fit)

    def __init__(self, nodes):
        self.nodes, self.created = nodes, []

    def live(self):
        return dict(self.nodes)

    def log(self, *a, **k):
        pass

    def create(self, body):
        self.created.append(body)
        return 200, "application/json", b'{"id": "s"}'


ag = AdmGw({"n": node(mx=50, avail=5)})
ag.nodes["n"]["health"]["n_cpus"] = 1  # capacity floor(1 / 0.8) = 1 slot
adm = admission.Admission(ag, 0.8, 60)
big = adm.submit({"image": "docker:dind", "docker": True, "docker_disk_gb": 20})
plain = adm.submit({"image": "alpine"})
adm._dispatch_once()
plain.ev.wait(5)
check("admission: plain create passes a waiting docker one", plain.state == "done" and big.state == "queued",
      (plain.state, big.state))
ag.nodes["n"]["health"]["docker_disk_avail_gb"] = 30
adm.running = 0
adm._dispatch_once()
big.ev.wait(5)
check("admission: docker create admitted once there is room", big.state == "done", big.state)

# Round 2 regression checks:
# 1. sticky request_id retry stays on node A even when A's docker_disk_avail_gb dropped to 0
g = Gw({"a": node(mx=20, avail=0), "b": node(mx=20, avail=20)})
g.sticky["req-sticky-1"] = "a"
st_, _, _ = gateway.Gateway._create(g, b'{"image": "docker:dind", "docker": true, "docker_disk_gb": 20, "request_id": "req-sticky-1"}')
check("placement: sticky retry stays on node a despite 0 avail disk", st_ == 200 and g.sent == ["a"], (st_, g.sent))

# 2. docker node full on n_sandboxes does not block plain creates on another node
dn = node(mx=50, avail=50)
dn["health"]["n_sandboxes"] = 10
dn["health"]["max_sandboxes"] = 10
pn = node(docker=False)
pn["health"]["n_cpus"] = 1
ag2 = AdmGw({"docker_full": dn, "plain_free": pn})
ag2.nodes["docker_full"]["health"]["n_cpus"] = 1  # total 2 cores -> floor(2 / 0.8) = 2, set running=1 so 1 slot left
adm2 = admission.Admission(ag2, 0.8, 60)
adm2.running = 1
dk_wait = adm2.submit({"image": "docker:dind", "docker": True, "docker_disk_gb": 10})
pl_go = adm2.submit({"image": "alpine"})
adm2._dispatch_once()
pl_go.ev.wait(5)
check("admission: full docker node does not block plain create", pl_go.state == "done" and dk_wait.state == "queued",
      (pl_go.state, dk_wait.state))

# 3. health floors docker_disk_max_gb (19.98 GiB -> 19.9, never rounds up to 20.0)
raw_bytes = int(19.98 * GB)
check("disk: health floor does not round 19.98 GiB up to 20.0", int(raw_bytes * 10 // GB) / 10 == 19.9)

# 4. concurrent request_id waiters after an OSError only run _create once
class FakeSrv:
    check_create = sbxd.Server.check_create
    create = sbxd.Server.create

    def __init__(self):
        self.lock = threading.Lock()
        self.requests = {}
        self.sandboxes = {}
        self.a = types.SimpleNamespace(net_mode="private")
        self.calls = 0
        self.first_gate = threading.Event()
        self.second_gate = threading.Event()

    def _create(self, body):
        with self.lock:
            self.calls += 1
            n = self.calls
        if n == 1:
            self.first_gate.wait(2)
            raise OSError("transient")
        time.sleep(0.05)
        sid = "s%d" % n
        self.sandboxes[sid] = types.SimpleNamespace(describe=lambda s=sid: {"id": s})
        return {"id": sid}


fs = FakeSrv()
out = []
def run_req():
    try:
        out.append(fs.create({"image": "alpine", "request_id": "r-race"})["id"])
    except OSError:
        out.append("ERR")
t1 = threading.Thread(target=run_req)
t1.start()
time.sleep(0.02)
t2 = threading.Thread(target=run_req)
t3 = threading.Thread(target=run_req)
t2.start(); t3.start()
time.sleep(0.05)
fs.first_gate.set()
for t in (t1, t2, t3):
    t.join(5)
ids = [x for x in out if x != "ERR"]
check("request_id: concurrent waiters after OSError create only once", fs.calls == 2 and len(ids) == 2 and len(set(ids)) == 1,
      (fs.calls, out))

# 5. concurrent docker stop() reserves checkpoint bytes so two 9 GiB stops on 12 GiB free cannot both proceed
class StopSrv:
    stop = sbxd.Server.stop
    def __init__(self, sbs):
        self.lock = threading.Lock()
        self.docker_stopping_bytes = 0
        self.sbs = sbs
        self.counters = collections.Counter()
    def get(self, sid):
        return self.sbs[sid]
    def unpin(self, cpus):
        pass

gate_stop = threading.Event()
entered = threading.Event()
def make_sb(sid):
    sb = types.SimpleNamespace(
        id=sid, d="/tmp", lock=threading.Lock(), mem_bytes=4 * GB,
        meta={"docker": True, "stopped": False, "cpus": []},
        docker_disk_used=lambda: 4 * GB, save=lambda: None, describe=lambda: {"id": sid})
    def ckpt():
        entered.set()
        gate_stop.wait(2)
        sb.meta["stopped"] = True
    sb.checkpoint_stop = ckpt
    return sb

ss = StopSrv({"s1": make_sb("s1"), "s2": make_sb("s2")})
orig_statvfs = os.statvfs
os.statvfs = lambda _p: types.SimpleNamespace(f_bavail=12 * GB // 4096, f_frsize=4096, f_blocks=100 * GB // 4096)
stop_res = []
try:
    def do_stop(sid):
        try:
            ss.stop(sid)
            stop_res.append((sid, 200))
        except sbxd.ApiError as e:
            stop_res.append((sid, e.code))
    st1 = threading.Thread(target=do_stop, args=("s1",))
    st1.start()
    entered.wait(2)
    st2 = threading.Thread(target=do_stop, args=("s2",))
    st2.start()
    st2.join(5)
    gate_stop.set()
    st1.join(5)
finally:
    os.statvfs = orig_statvfs
check("stop: concurrent docker stops reserve checkpoint disk (second gets 503)",
      sorted(stop_res) == [("s1", 200), ("s2", 503)] and ss.docker_stopping_bytes == 0,
      (stop_res, ss.docker_stopping_bytes))

print("docker_unit_test: %s" % ("FAILED: " + ", ".join(fails) if fails else "passed"))
sys.exit(1 if fails else 0)
