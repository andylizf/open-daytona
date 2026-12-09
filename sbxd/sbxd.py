"""sbxd: the sandbox daemon of one node (typically one per Slurm pilot job). Rootless gVisor sandboxes behind an HTTP
API. No real root, no subuid range and no delegated cgroup are needed.

usage: python3 -I sbxd.py --port P --job-dir DIR --images-dir DIR --runsc PATH --token-file F --mem-gb N [--reserve-gb N]
                          [--log FILE] [--max-sandboxes N] [--shared-cache DIR] ...   (--help lists every flag)

API (every request carries `Authorization: Bearer <token>`; JSON unless noted):
  GET    /v1/health                         node, job, capacity (memory as the host is charged for it), counts
  POST   /v1/sandboxes                      {image|dockerfile(+build_context), cpu, memory, disk_gb, labels,
                                             network_block_all, idle_ttl_sec, ttl_sec, request_id, workdir,
                                             gpu, gpu_type, shm_mb, docker, docker_disk_gb}
                                            -> {id, workdir, image_key, build_secs, start_secs, cached}
  GET    /v1/sandboxes[?label=k=v]          list
  DELETE /v1/sandboxes?label=k=v            delete every sandbox carrying that label
  GET    /v1/sandboxes/<id>                 one sandbox (state, memory)
  DELETE /v1/sandboxes/<id>
  POST   /v1/sandboxes/<id>/exec            {cmd, user, env, timeout, exec_id, wait} -> {done, rc, output_b64, secs}
  GET    /v1/sandboxes/<id>/exec/<exec_id>?wait=S   long-poll the same command
  PUT    /v1/sandboxes/<id>/file?path=P&user=U      body = file bytes
  GET    /v1/sandboxes/<id>/file?path=P             body = file bytes, 404 if unreadable
  POST   /v1/sandboxes/<id>/heartbeat
  POST   /v1/sandboxes/<id>/stop            checkpoint it and end its processes; its files are kept
  POST   /v1/sandboxes/<id>/start           restore a stopped sandbox
  GET    /v1/stats                          per-sandbox memory, time-averaged and peak
  POST   /v1/prebuild                       {path}: make the images of a task list present (see ImageCache.prebuild)

How a sandbox runs: `runsc --ignore-cgroups --network=sandbox --network-proxy-path=<sock dir>/<cid>.sock
--overlay2=root:dir=<sbx>/upper,size=<layer>m` (the daemon runs as root of a user namespace, `unshare -Ur`; see
Sandbox.start_network for the private network: each sandbox has its own gVisor netstack, loopback and port space, and
reaches out through a netgofer in the node's network namespace; network_block_all gives --network=none; --net-mode
egress reaches only the hosts of --egress-allow, through egressproxy.py (docs/design.md, "Network"); --net-mode
host gives `runsc --rootless --network=host`) on an OCI bundle whose root is the cached image rootfs (shared read-only lower; every write lands in the sandbox's own
disk-backed filestore under <sbx>/upper, which holds disk_gb for the sandbox plus the image's files that start copies up
and the file API's reserve (disk_meta, fill_reserve), so a full disk is ENOSPC inside that sandbox only). Docker's
default capability set; the host's resolv.conf bound in (--net-mode egress: one naming no host nameserver or search
domain), and a per-sandbox /etc/hosts (10.88.0.2 and the hostname, a UUID). The image has a placeholder in /tmp so runsc keeps /tmp
on the overlay instead of mounting a sentry-memory tmpfs there.
No per-sandbox cgroups exist (none are delegated on a typical cluster, hence --ignore-cgroups). CPU: the sandbox sees
--visible-cpus CPUs and runs on max(cpu, --min-cores) of the job's cores, the least-used ones at that moment
(Sandbox.start / narrow_cpus); cores are shared between sandboxes and nothing caps a sandbox below them, so `cpu` is a
floor, not a quota. /sys/fs/cgroup shows the cgroup v2 cpu.max (`cpu` x 100000 per 100000) and cpu.weight a hosted
sandbox shows, read-only (Sandbox.cgroup_files), so thread pools size themselves from `cpu`; nothing enforces it. Memory: memenforce.py kills the largest process of a sandbox past its declared memory (rc 137; the
sandbox survives). Admission control refuses a create when the
memory the job is charged for (max of: the sum over sandboxes of the sentry memory file's committed bytes plus the
runsc processes' anonymous RSS, and the job cgroup's non-file memory) plus a reserve would exceed the job's
allocation.
GPUs (gpu.py): a create with gpu=N gets N of this daemon's GPUs to itself (the device nodes it can open: in a Slurm
job, its allocation) and runs under `runsc --nvproxy`, with the host driver's libraries bound in; gpu_type, a type
name or list of them, must include this node's type (--gpu-type, else from nvidia-smi). A GPU sandbox cannot be
stopped (gVisor's checkpoint does not cover nvproxy). /dev/shm is 64 MiB as Docker gives it, or shm_mb.
An exec is `runsc exec` of `timeout -s TERM -k 10s <t>s [env K=V..] [runuser -u <user> --] bash -c <reader>` (sh where
the image has no bash) with the command text on stdin (never in an argv, so a `pkill -f` in it cannot match its own
shell); rc 124 = timed out.
docker=true (--net-mode private only): Docker-in-Docker. The sandbox gets every capability (inside the
sentry; nothing on the host gains any), the sentry's own cgroupfs at /sys/fs/cgroup, `runsc --net-raw
--allow-packet-socket-write`, and /var/lib/docker on a tmpfs whose memory is a file under <sbx>/varlib (disk, not the
sandbox's memory; capped at docker_disk_gb). The image's own `dockerd-entrypoint.sh dockerd` then runs unchanged: it
picks legacy iptables, the one gVisor implements, and dockerd sets up its own NAT and ip_forward (docs/design.md,
"Docker-in-Docker").
Python 3.9+, standard library only (3.11+ recommended, see SBX_PYTHON in main).
"""
import argparse, base64, select, collections, hmac, http.server, json, os, re, shutil, signal, socket, socketserver, \
    subprocess, sys, threading, time, traceback, urllib.parse, uuid

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import builder  # noqa: E402
import gpu  # noqa: E402

GB = 1 << 30
OUTPUT_HEAD = 4 << 20
OUTPUT_TAIL = 4 << 20
KILL_GRACE = 10
# `runsc checkpoint` fails with this after a completed save when the sandbox's process does not exit within its 2 min
# wait (gVisor runsc/sandbox/sandbox.go, Checkpoint): the checkpoint is whole and the sandbox already ended.
CKPT_SAVED_EXIT_WAIT = re.compile(r'waiting for checkpointed sandbox "[^"]*" to exit')
DOCKER_CAPS = ["CAP_CHOWN", "CAP_DAC_OVERRIDE", "CAP_FSETID", "CAP_FOWNER", "CAP_MKNOD", "CAP_NET_RAW",
               "CAP_SETGID", "CAP_SETUID", "CAP_SETFCAP", "CAP_SETPCAP", "CAP_NET_BIND_SERVICE", "CAP_SYS_CHROOT",
               "CAP_KILL", "CAP_AUDIT_WRITE"]
# docker=true: every capability, as `docker run --privileged` gives. They hold inside the sentry only.
ALL_CAPS = DOCKER_CAPS + ["CAP_DAC_READ_SEARCH", "CAP_LINUX_IMMUTABLE", "CAP_NET_BROADCAST", "CAP_NET_ADMIN",
                          "CAP_IPC_LOCK", "CAP_IPC_OWNER", "CAP_SYS_MODULE", "CAP_SYS_RAWIO", "CAP_SYS_PTRACE",
                          "CAP_SYS_PACCT", "CAP_SYS_ADMIN", "CAP_SYS_BOOT", "CAP_SYS_NICE", "CAP_SYS_RESOURCE",
                          "CAP_SYS_TIME", "CAP_SYS_TTY_CONFIG", "CAP_LEASE", "CAP_AUDIT_CONTROL", "CAP_MAC_OVERRIDE",
                          "CAP_MAC_ADMIN", "CAP_SYSLOG", "CAP_WAKE_ALARM", "CAP_BLOCK_SUSPEND", "CAP_AUDIT_READ",
                          "CAP_PERFMON", "CAP_BPF", "CAP_CHECKPOINT_RESTORE"]
TMP_PLACEHOLDER = ".sbx-keep"
# --disk-reserve-mb: a file this size in the sandbox's layer, on top of disk_gb, that a file API write deletes when it
# meets ENOSPC (Sandbox.put_file)
DISK_RESERVE_PATH = "/var/lib/sbxd/disk-reserve"
# --net-mode egress default allowlist: package indexes and code/model hosts
DEFAULT_EGRESS_ALLOW = ",".join([
    "pypi.org", "files.pythonhosted.org", "deb.debian.org", "security.debian.org", "archive.ubuntu.com",
    "security.ubuntu.com", "ports.ubuntu.com", "registry.npmjs.org", "github.com", "codeload.github.com",
    "objects.githubusercontent.com", "huggingface.co", "cdn-lfs.huggingface.co", "*.cdn-lfs.huggingface.co",
    "cdn-lfs.hf.co", "*.hf.co"])
# --net-mode egress: the one address a sandbox's network reaches (netproxy.py's relay to egressproxy.py). Outside the
# sandbox's own 10.88.0.0/24: gVisor answers connections to an address on that subnet itself (refused), never the
# netgofer.
EGRESS_ADDR = "10.89.0.1:3128"
# --net-mode egress: the resolv.conf of sandboxes and build sandboxes. No DNS has a route out of an egress sandbox (the
# proxy resolves the names it is asked for), so none of the node's nameservers or search domains are shown: a name
# looked up without the proxy fails at once on the sandbox's own loopback.
EGRESS_RESOLV_CONF = ("# No DNS in this sandbox: http_proxy and https_proxy name the egress proxy, which resolves the hosts "
                      "it allows.\nnameserver 127.0.0.1\noptions timeout:1 attempts:1\n")


def die_with_parent():
    """preexec_fn: SIGKILL this child when the daemon exits (PR_SET_PDEATHSIG), so no helper outlives it."""
    import ctypes
    ctypes.CDLL(None).prctl(1, signal.SIGKILL)


def egress_env():
    """Proxy variables for an egress-mode sandbox or build step: pip, apt, npm, git, curl and requests honour them."""
    url = "http://" + EGRESS_ADDR
    return {"http_proxy": url, "https_proxy": url, "HTTP_PROXY": url, "HTTPS_PROXY": url,
            "no_proxy": "localhost,127.0.0.1,::1", "NO_PROXY": "localhost,127.0.0.1,::1"}


class ApiError(Exception):
    def __init__(self, code, msg):
        Exception.__init__(self, msg)
        self.code = code


def now():
    return time.time()


# ---------------------------------------------------------------- logging

class Log:
    """The daemon's log: one line per event, appended with one write() of its own (unbuffered, so a line that fails is
    gone instead of sitting in a buffer that grows while the disk stays full). A failed write (ENOSPC or EDQUOT on a
    full or over-quota log filesystem, EIO) is dropped and counted, never raised: every background thread logs, and a
    raise here once ended the reaper of every daemon whose log filesystem was over quota for two minutes. The first
    line that lands after drops is `log_dropped lines=N`. -> whether the line was written."""

    def __init__(self, path):
        self.fd = os.open(path, os.O_WRONLY | os.O_APPEND | os.O_CREAT, 0o644) if path else 2
        self.lock = threading.Lock()
        self.dropped = 0

    def _write(self, data):
        os.write(self.fd, data)

    def __call__(self, msg, **kv):
        ts = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
        try:
            line = "[%s] %s %s" % (ts, msg, " ".join("%s=%s" % (k, json.dumps(v) if isinstance(v, (dict, list)) or
                                                                (isinstance(v, str) and " " in v) else v)
                                                     for k, v in kv.items()))
        except Exception:
            line = "[%s] %s (fields not loggable)" % (ts, msg)
        with self.lock:
            try:
                if self.dropped:
                    self._write(("[%s] log_dropped lines=%d\n" % (ts, self.dropped)).encode())
                    self.dropped = 0
                self._write((line.rstrip() + "\n").encode("utf-8", "replace"))
                return True
            except Exception:
                self.dropped += 1
                return False


LOG = Log(None)


class Threads:
    """The daemon's long-lived background threads (reaper, sampler, publisher, enforcer, egress), each started by
    start(), which runs it again if it ever returns or raises (`thread_died`, logged and printed to stderr, then
    restarted after a backoff of up to 60 s). Inside each loop, error() records a failed step and logs it at most once a
    minute per (thread, step), with the count of the ones not logged; done() marks an iteration finished, and clean
    when nothing in it failed. /v1/health reports each one (report()), so a dead or stuck thread is visible: its
    `alive`, the age of its last finished and last clean iteration, its errors, and `stale` when its last iteration is
    older than max(5 periods, 120 s). A thread with no period (enforcer, egress: they wait on their child process)
    reports its child instead."""
    LOG_EVERY = 60

    def __init__(self):
        self.lock = threading.Lock()
        self.st = {}
        self.logged = {}  # (thread, step) -> [time last logged, errors since not logged]

    def start(self, name, fn, period=None):
        self.st[name] = {"period": period, "started": now(), "last_loop": None, "last_ok": None, "errors": 0,
                         "consecutive_errors": 0, "last_error": None, "last_error_t": None, "restarts": 0,
                         "info": {}, "thread": None}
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
            s["last_error"], s["last_error_t"] = "thread died: " + why[-300:], now()
            wait = min(60, 2 ** min(s["restarts"], 6))
            LOG("thread_died", thread=name, restarts=s["restarts"], restart_in_secs=wait, error=why)
            try:
                sys.stderr.write("sbxd: background thread %s died (restart %d in %d s): %s\n"
                                 % (name, s["restarts"], wait, why))
                sys.stderr.flush()
            except Exception:
                pass
            time.sleep(wait)

    def error(self, name, step, **kv):
        """Call from an except block: records the exception and logs `<name>_error` at most once a minute per step (a
        line the log could not write does not count, so the first one that lands comes as soon as the disk has room)."""
        err = traceback.format_exc()[-600:]
        t = now()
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
        if LOG(name + "_error", step=step, suppressed=suppressed, error=err, **kv) is False:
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
        s["last_loop"] = now()
        if clean:
            s["last_ok"], s["consecutive_errors"] = s["last_loop"], 0
        else:
            s["consecutive_errors"] += 1

    def backoff(self, name, cap=30):
        """Extra seconds to wait after consecutive failed iterations: 1, 2, 4 ... up to cap."""
        s = self.st.get(name)
        c = s["consecutive_errors"] if s else 0
        return min(cap, 2 ** (c - 1)) if c else 0

    def note(self, name, **info):
        s = self.st.get(name)
        if s is not None:
            s["info"] = info

    def report(self):
        t = now()
        age = lambda v: round(t - v, 1) if v else None  # noqa: E731
        out = {}
        for name, s in list(self.st.items()):
            last = s["last_loop"] or s["started"]
            out[name] = dict(alive=s["thread"].is_alive() if s["thread"] else False, period_secs=s["period"],
                             last_loop_age_secs=age(s["last_loop"]), last_ok_age_secs=age(s["last_ok"]),
                             errors=s["errors"], consecutive_errors=s["consecutive_errors"],
                             last_error=s["last_error"], last_error_age_secs=age(s["last_error_t"]),
                             restarts=s["restarts"],
                             stale=bool(s["period"]) and t - last > max(5 * s["period"], 120), **s["info"])
        return out


THREADS = Threads()


# ---------------------------------------------------------------- image cache

IMAGE_FORMAT = 1  # part of every image key: bump it to rebuild all images after a change to how images are made


# Mode bits of a COPYed build-context file: the context carries no modes, and hosted sandbox images hold COPYed
# context files as 0664 and directories as 0775, so the context is written with 0o666 / 0o777 & ~CONTEXT_UMASK. The
# daemon's own umask (022) gave 0644, and a task whose logrotate config logrotate refuses as group-writable then
# passed here only. Part of the image key, so images built with other modes are rebuilt.
CONTEXT_UMASK = 0o002

# --image-key-extra: fields merged into every image key (a JSON object; the fields under "with_context" only into the
# keys of images with a build context). A field already in the key, such as "format", takes the given value. It lets a
# node keep using an image cache whose keys were made with other fields (images built the same way under an older
# key scheme) instead of rebuilding every image. The gateway reads it from /v1/health to compute the same keys.
IMAGE_KEY_EXTRA = {}


def apply_key_extra(key, extra, has_context):
    """Merge `extra` (--image-key-extra) into the image key dict `key`, in place."""
    for k, v in (extra or {}).items():
        if k != "with_context":
            key[k] = v
    if has_context:
        key.update((extra or {}).get("with_context") or {})


def image_key(spec):
    key = {"image": spec.get("image") or "", "dockerfile": spec.get("dockerfile") or "",
           "build_context": spec.get("build_context") or {}, "format": IMAGE_FORMAT}
    if spec.get("build_context"):
        key["context_umask"] = CONTEXT_UMASK
    if builder.ARCH != "amd64":  # amd64 stays out of the key; other platforms get their own images
        key["arch"] = builder.ARCH
    if builder.ENV_OUTSIDE:  # --clean-rootfs images differ (no /.singularity.d); other keys stay as they were
        key["env_outside"] = True
    apply_key_extra(key, IMAGE_KEY_EXTRA, bool(spec.get("build_context")))
    body = json.dumps(key, sort_keys=True)
    import hashlib
    return hashlib.sha256(body.encode()).hexdigest()[:32]


class ImageCache:
    """images/<key>/{rootfs/, meta.json, owners.json, build.log, users/} on node-local disk, shared read-only by every
    sandbox on the node; users/<job>-<sbx> markers keep a used image from GC.

    Shared cache: an image is built once for the whole pool. A builder claims it with <shared>/<key>.building
    (O_EXCL on a shared filesystem every node mounts; a claim older than 2 h is stale), builds it, and exports it as
    <shared>/<key>.tar.lz4; a node without the image imports that (measured: 0.4-5 s for 138 MB-2.2 GB images that
    took 22-270 s to build). Lookup order: local, shared archive, another node's build in progress (waited for, up
    to 2 h), build here.

    The shared archives are capped at shared_cap_gb (shared scratch is usually a common resource): past the cap the
    least recently used go first, by <key>.used (touched on every local hit, import and export; the archive's own
    mtime for one never stamped). Never evicted: a key a live sandbox uses on any node (each daemon lists its keys in
    <shared>/inuse/<job>.json; a list counts while its job is alive, see job_alive), a key with a .building claim, a key
    used in the last 10 min (an import stamps before it reads)."""

    def __init__(self, root, job_tag, max_builds=12, min_free_gb=120, shared=None, shared_cap_gb=150):
        self.root = root
        self.job_tag = job_tag
        os.makedirs(root, exist_ok=True)
        self.sem = threading.BoundedSemaphore(max_builds)
        self.locks = collections.defaultdict(threading.Lock)
        self.min_free_gb = min_free_gb
        self.shared = shared
        self.shared_cap_gb = shared_cap_gb
        self.live_keys = lambda: set()  # the Server sets it: image keys of this node's live sandboxes
        self.evict_lock = threading.Lock()
        self.inuse_dirty = threading.Event()
        if shared:
            os.makedirs(os.path.join(shared, "inuse"), exist_ok=True)
        self.stats = collections.Counter()

    # shared cap -----------------------------------------------------
    def _stamp(self, key):
        if self.shared:
            try:
                p = os.path.join(self.shared, key + ".used")
                open(p, "a").close()
                os.utime(p)
            except OSError:
                pass

    def publish_soon(self):
        """Have the in-use list republished within a second, by one thread, instead of an NFS write per create (3 s
        of a create in a 400-create burst, measured). Safe for eviction meanwhile: get() stamps the image, and an image used in
        the last 10 minutes is never evicted."""
        self.inuse_dirty.set()

    def publisher(self):
        """Thread (THREADS "publisher"): publish_inuse once a second at most while creates mark it dirty; wakes at least
        once a minute so /v1/health shows it alive."""
        while True:
            clean = True
            if self.inuse_dirty.wait(60):
                self.inuse_dirty.clear()
                clean = THREADS.guard("publisher", "publish_inuse", self.publish_inuse)
            THREADS.done("publisher", clean)
            time.sleep(1 + THREADS.backoff("publisher"))

    def publish_inuse(self):
        """<shared>/inuse/<job>.json: the keys this node's live sandboxes use, refreshed by the reaper every minute."""
        if not self.shared:
            return
        p = os.path.join(self.shared, "inuse", self.job_tag + ".json")
        tmp = "%s.tmp-%s" % (p, uuid.uuid4().hex[:8])  # creates and the reaper publish concurrently
        try:
            with open(tmp, "w") as f:
                json.dump({"t": now(), "keys": sorted(self.live_keys())}, f)
            os.rename(tmp, p)
        except OSError as e:
            LOG("inuse_publish_failed", err=str(e)[:200])

    def _protected(self):
        keep = set()
        d = os.path.join(self.shared, "inuse")
        for fn in os.listdir(d):
            if not fn.endswith(".json"):
                continue
            job = fn[:-5]
            try:
                rec = json.load(open(os.path.join(d, fn)))
            except (OSError, ValueError):
                continue
            if job != self.job_tag and now() - rec.get("t", 0) > 300:
                alive = job_alive(job)
                if alive is False or (alive is None and now() - rec.get("t", 0) > 3600):
                    try:  # its job has ended (or, outside Slurm, its daemon stopped publishing an hour ago)
                        os.unlink(os.path.join(d, fn))
                    except OSError:
                        pass
                    continue
            keep.update(rec.get("keys", []))
        for fn in os.listdir(self.shared):
            if fn.endswith(".building"):
                keep.add(fn[:-9])
        return keep | self.live_keys()

    def enforce_cap(self):
        """Delete least recently used shared archives until they fit in shared_cap_gb (see the class docstring)."""
        if not self.shared or not self.shared_cap_gb or self.shared_cap_gb <= 0:
            return
        if not self.evict_lock.acquire(blocking=False):
            return
        try:
            arch = {}
            for fn in os.listdir(self.shared):
                if fn.endswith(".tar.lz4"):
                    p = os.path.join(self.shared, fn)
                    try:
                        st = os.stat(p)
                    except OSError:
                        continue
                    k = fn[:-8]
                    try:
                        used = os.path.getmtime(os.path.join(self.shared, k + ".used"))
                    except OSError:
                        used = st.st_mtime
                    arch[k] = (used, st.st_size)
            total = sum(sz for _, sz in arch.values())
            cap = self.shared_cap_gb * GB
            if total <= cap:
                return
            keep = self._protected()
            for k, (used, sz) in sorted(arch.items(), key=lambda kv: kv[1][0]):
                if total <= cap:
                    break
                if k in keep or now() - used < 600:
                    continue
                try:
                    os.unlink(os.path.join(self.shared, k + ".tar.lz4"))
                except OSError:
                    continue
                try:
                    os.unlink(os.path.join(self.shared, k + ".used"))
                except OSError:
                    pass
                total -= sz
                self.stats["evicted"] += 1
                LOG("image_evict", key=k, bytes=sz, idle_h=round((now() - used) / 3600, 1),
                    total_gb=round(total / GB, 1), cap_gb=self.shared_cap_gb)
            if total > cap:
                LOG("image_cap_over", total_gb=round(total / GB, 1), cap_gb=self.shared_cap_gb,
                    note="what is left is in use or used in the last 10 min")
        except Exception as e:
            LOG("image_evict_error", err=str(e)[:300])
        finally:
            self.evict_lock.release()

    # shared archive -------------------------------------------------
    def _archive(self, key):
        return os.path.join(self.shared, key + ".tar.lz4") if self.shared else None

    def _claim(self, key):
        """True if this node now owns building `key` for the pool."""
        if not self.shared:
            return True
        p = os.path.join(self.shared, key + ".building")
        for _ in range(2):
            try:
                fd = os.open(p, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o644)
                os.write(fd, ("%s %s %d\n" % (socket.gethostname(), self.job_tag, int(now()))).encode())
                os.close(fd)
                return True
            except FileExistsError:
                if self._claim_stale(p):
                    try:
                        os.unlink(p)
                    except OSError:
                        pass
                    continue
                return False
        return False

    def _claim_stale(self, p):
        """A claim is stale when its builder's job is known to have ended (job_alive), or it is over 2 h old."""
        try:
            host, job, t = open(p).read().split()[:3]
            if now() - float(t) > 7200:
                return True
            if job == self.job_tag:
                return False
            return job_alive(job) is False
        except (OSError, ValueError):
            return False

    def release_own_claims(self):
        """At start: claims this job's earlier daemon held (builds a restart cut short) go, so nobody waits on them."""
        if not self.shared:
            return
        for fn in os.listdir(self.shared):
            if fn.endswith(".building"):
                p = os.path.join(self.shared, fn)
                try:
                    if open(p).read().split()[1] == self.job_tag:
                        os.unlink(p)
                        LOG("claim_released", key=fn[:-9])
                except (OSError, IndexError):
                    pass

    def _release(self, key):
        if self.shared:
            try:
                os.unlink(os.path.join(self.shared, key + ".building"))
            except OSError:
                pass

    def _import(self, key):
        """Unpack the shared archive of `key` into the local cache. -> meta or None."""
        a = self._archive(key)
        if not a or not os.path.exists(a):
            return None
        self._stamp(key)  # before reading: an archive used in the last 10 min is never evicted
        t0 = now()
        tmp = os.path.join(self.root, key + ".import-%d-%s" % (os.getpid(), uuid.uuid4().hex[:6]))
        os.makedirs(tmp)
        r = subprocess.run("lz4 -dc -q %s | tar -C %s --no-same-owner -xf -" % (builder.shlex.quote(a),
                                                                              builder.shlex.quote(tmp)),
                           shell=True, stderr=subprocess.PIPE, timeout=3600)
        src = os.path.join(tmp, key)
        if r.returncode != 0 or not os.path.exists(os.path.join(src, "meta.json")):
            LOG("image_import_failed", key=key, err=r.stderr[-300:].decode("utf-8", "replace"))
            rmtree(tmp)
            return None
        os.makedirs(os.path.join(src, "users"), exist_ok=True)
        os.rename(src, os.path.join(self.root, key))
        rmtree(tmp)
        self.stats["imported"] += 1
        LOG("image_import", key=key, secs=round(now() - t0, 1))
        return json.load(open(os.path.join(self.root, key, "meta.json")))

    def _export(self, key):
        a = self._archive(key)
        if not a:
            return
        t0 = now()
        tmp = a + ".tmp-%s" % uuid.uuid4().hex[:6]
        r = subprocess.run("tar -C %s --exclude=%s/users -cf - %s | lz4 -1 -q > %s" % (
            builder.shlex.quote(self.root), key, key, builder.shlex.quote(tmp)), shell=True,
            stderr=subprocess.PIPE, timeout=3600)
        if r.returncode == 0:
            os.rename(tmp, a)
            self._stamp(key)
            self.stats["exported"] += 1
            LOG("image_export", key=key, secs=round(now() - t0, 1), bytes=os.path.getsize(a))
            threading.Thread(target=self.enforce_cap, daemon=True).start()
        else:
            LOG("image_export_failed", key=key, err=r.stderr[-300:].decode("utf-8", "replace"))
            try:
                os.unlink(tmp)
            except OSError:
                pass

    def get(self, spec):
        """-> (key, meta, built_now). Raises ApiError(422) on a build failure (deterministic: the build log says why)."""
        key = image_key(spec)
        d = os.path.join(self.root, key)
        meta_p = os.path.join(d, "meta.json")
        if os.path.exists(meta_p):
            return key, self._touch(d, meta_p), False
        import fcntl
        with self.locks[key]:
            os.makedirs(self.root, exist_ok=True)
            with open(os.path.join(self.root, key + ".lock"), "w") as lf:
                fcntl.flock(lf, fcntl.LOCK_EX)
                if os.path.exists(meta_p):
                    return key, self._touch(d, meta_p), False
                fail_p = os.path.join(self.root, key + ".failed.json")
                if os.path.exists(fail_p) and now() - os.path.getmtime(fail_p) < 600:
                    raise ApiError(422, "image build failed (cached for 10 min): " + json.load(open(fail_p))["error"])
                t_wait = now()
                while True:
                    meta = self._import(key)
                    if meta:
                        return key, meta, False
                    if self._claim(key):
                        break
                    if now() - t_wait > 7200:
                        raise ApiError(503, "image %s: another node's build has not finished in 2 h" % key)
                    time.sleep(5)  # another node is building it: its archive will appear
                try:
                    meta = self._import(key)  # it may have appeared between the last look and the claim
                    if meta:
                        return key, meta, False
                    self.prefetch_base(spec)
                    with self.sem:
                        self.gc()
                        meta = self._build(key, spec)
                    if not meta.get("ok"):
                        json.dump({"error": meta.get("error", "?")}, open(fail_p, "w"))
                        raise ApiError(422, "image build failed: " + str(meta.get("error"))[-2000:])
                    self.stats["built"] += 1
                    self._export(key)
                finally:
                    self._release(key)
                return key, meta, True

    def prebuild(self, path, workers):
        """Make every image named in `path` (a jsonl of task rows/specs, each with image/dockerfile/build_context at
        top level or under "metadata", or a directory of such *.json files) present here, before creates are taken.
        Order is shuffled per job, so pilots starting together claim different images and import each other's."""
        specs = []
        files = [os.path.join(path, f) for f in sorted(os.listdir(path)) if f.endswith(".json")] \
            if os.path.isdir(path) else [path]
        for fn in files:
            with open(fn) as f:
                for line in (f if fn.endswith(".jsonl") else [f.read()]):
                    if not line.strip():
                        continue
                    d = json.loads(line)
                    m = d.get("metadata") if isinstance(d.get("metadata"), dict) else d
                    if m.get("image") or m.get("dockerfile"):
                        specs.append({"image": m.get("image") or None, "dockerfile": m.get("dockerfile"),
                                      "build_context": m.get("build_context") or {}})
        uniq = {}
        for sp in specs:
            uniq.setdefault(image_key(sp), sp)
        todo = list(uniq.items())
        import random
        random.Random(self.job_tag).shuffle(todo)
        st = {"total": len(todo), "done": 0, "failed": 0, "local": 0, "imported": 0, "built": 0, "t0": now()}
        SRV.warming = st
        LOG("prebuild_start", file=path, rows=len(specs), images=len(todo))
        lock = threading.Lock()

        def work():
            while True:
                with lock:
                    if not todo:
                        return
                    key, sp = todo.pop()
                before = dict(self.stats)
                try:
                    _, _, built = self.get(sp)
                    kind = "built" if built else ("imported" if self.stats["imported"] > before.get("imported", 0)
                                                  else "local")
                    a = self._archive(key)
                    if kind == "local" and a and not os.path.exists(a) and self._claim(key):
                        try:  # built here before the shared cache existed: export it for the other nodes
                            self._export(key)
                        finally:
                            self._release(key)
                except Exception as e:
                    kind = "failed"
                    LOG("prebuild_failed", key=key, error=str(e)[:300])
                with lock:
                    st["done"] += 1
                    st[kind] += 1
        ts = [threading.Thread(target=work, daemon=True) for _ in range(workers)]
        for t in ts:
            t.start()
        for t in ts:
            t.join()
        st["secs"] = round(now() - st["t0"], 1)
        LOG("prebuild_done", **{k: v for k, v in st.items() if k != "t0"})
        SRV.prebuilt = st
        if st["failed"] > 0.1 * max(1, st["total"]):
            # a node that cannot make its images (full disk, broken tools) stays out of placement: the gateway skips
            # warming nodes. A few genuinely broken images (well under 10%) do not bench a node.
            st["unhealthy"] = "prebuild failed %d of %d images" % (st["failed"], st["total"])
            LOG("node_unhealthy", reason=st["unhealthy"])
            SRV.warming = st
        else:
            SRV.warming = None

    def _touch(self, d, meta_p):
        try:
            os.utime(meta_p)
        except OSError:
            pass
        self._stamp(os.path.basename(d))
        return json.load(open(meta_p))

    def _build(self, key, spec):
        t0 = now()
        work = os.path.join(self.root, key + ".tmp-%d-%s" % (os.getpid(), uuid.uuid4().hex[:6]))
        rootfs = os.path.join(work, "rootfs")
        ctx = os.path.join(work, "ctx")
        os.makedirs(work)
        blog = os.path.join(work, "build.log")
        try:
            dockerfile = spec.get("dockerfile") or ("FROM %s\n" % spec["image"])
            builder.materialize_context(ctx, spec.get("build_context"), umask=CONTEXT_UMASK)
            rec = build_image(work, rootfs, dockerfile, ctx, blog, self.root)
        except Exception:
            rec = {"ok": False, "error": "builder crashed: %s" % traceback.format_exc()[-1500:]}
        LOG("image_build", key=key, ok=rec.get("ok"), secs=round(now() - t0, 1),
            error=(rec.get("error") or "")[:300])
        if not rec.get("ok"):
            try:
                shutil.copy(blog, os.path.join(self.root, key + ".failed-build.log"))
            except OSError:
                pass
            rmtree(work)
            return rec
        # /tmp placeholder: runsc mounts a sentry-memory tmpfs on /tmp only when the image's /tmp is empty
        tmpd = builder.inroot(rootfs, "/tmp")
        os.makedirs(tmpd, exist_ok=True)
        os.chmod(tmpd, 0o1777)
        open(os.path.join(tmpd, TMP_PLACEHOLDER), "w").close()
        env_img = builder.image_env(rootfs)
        owners = rec.get("owners") or {}
        with open(os.path.join(work, "owners.json"), "w") as f:
            json.dump(sorted([u, g, md, p] for p, (u, g, md) in owners.items()), f)
        meta = {"ok": True, "key": key, "image": spec.get("image"), "env": env_img, "workdir": rec.get("workdir") or "/",
                "user": rec.get("user"), "build_secs": round(now() - t0, 2), "built_at": now(),
                "rootfs_bytes": du(rootfs), "image_config": rec.get("image_config"), "build_path": rec.get("path"),
                "owners_n": len(owners), "owners_note": rec.get("owners_note"),
                "owners_file_bytes": rec.get("owners_file_bytes")}
        rmtree(ctx)
        os.makedirs(os.path.join(work, "users"), exist_ok=True)
        json.dump(meta, open(os.path.join(work, "meta.json"), "w"))
        final = os.path.join(self.root, key)
        os.rename(work, final)
        return meta

    def prefetch_base(self, spec):
        """A Dockerfile's FROM image, made present in this cache as an image of its own (from the shared cache when
        it is there, so a node without internet access builds on it) before the build that needs it takes a build
        slot; build_image then starts from a copy of it instead of pulling it again. A failure is left to
        build_image, which pulls the base itself."""
        if not spec.get("dockerfile"):
            return
        steps = builder.parse_dockerfile(spec["dockerfile"])
        froms = [r for i, r in steps if i == "FROM"]
        if len(froms) != 1 or steps[0][0] != "FROM" or "$" in froms[0]:
            return
        try:
            self.get({"image": froms[0].split()[0]})
        except ApiError as e:
            LOG("base_prefetch_failed", image=froms[0][:200], error=str(e)[:300])

    def cached_base(self, ref):
        """-> (key, meta) of `ref` as an image in this cache, or (None, None)."""
        key = image_key({"image": ref})
        meta_p = os.path.join(self.root, key, "meta.json")
        if not os.path.exists(meta_p):
            return None, None
        return key, self._touch(os.path.join(self.root, key), meta_p)

    def rootfs(self, key):
        return os.path.join(self.root, key, "rootfs")

    def owners(self, key):
        try:
            return json.load(open(os.path.join(self.root, key, "owners.json")))
        except (OSError, ValueError):
            return []

    def mark(self, key, sbx_id, on):
        p = os.path.join(self.root, key, "users", "%s-%s" % (self.job_tag, sbx_id))
        try:
            if on:
                open(p, "w").close()
            else:
                os.unlink(p)
        except OSError:
            pass

    cap_gb = 0  # --images-cap-gb: size cap of this node's images (0: none)

    def gc(self):
        """Delete least-recently-used images no live sandbox uses while the disk has less than min_free_gb free, or
        while this node's images take more than cap_gb (a meta's rootfs_bytes; du for one that lacks it)."""
        def free_gb():
            st = os.statvfs(self.root)
            return st.f_bavail * st.f_frsize / GB
        sizes = {}
        if self.cap_gb > 0:
            for k in os.listdir(self.root):
                mp = os.path.join(self.root, k, "meta.json")
                if os.path.exists(mp):
                    try:
                        sizes[os.path.join(self.root, k)] = json.load(open(mp)).get("rootfs_bytes") or \
                            du(os.path.join(self.root, k))
                    except (OSError, ValueError):
                        pass

        def ok():
            return free_gb() >= self.min_free_gb and (self.cap_gb <= 0 or sum(sizes.values()) <= self.cap_gb * GB)
        if ok():
            return
        jobs_alive = {n for n in os.listdir(os.path.dirname(self.root)) if n.startswith("job-")}
        cands = []
        for k in os.listdir(self.root):
            d = os.path.join(self.root, k)
            mp = os.path.join(d, "meta.json")
            if not os.path.exists(mp):
                continue
            users = [u for u in os.listdir(os.path.join(d, "users")) if ("job-" + u.split("-")[0]) in jobs_alive]
            if users:
                continue
            cands.append((os.path.getmtime(mp), d))
        for _, d in sorted(cands):
            if ok():
                break
            sizes.pop(d, None)
            LOG("image_gc", dir=d)
            os.rename(d, d + ".gc")
            rmtree(d + ".gc")


def job_alive(job):
    """True / False if Slurm knows whether job `job` is still queued or running; None when that cannot be told (no
    squeue, a job tag that is not a Slurm job id, squeue failing). Callers fall back to timestamps on None."""
    if not str(job).isdigit() or not shutil.which("squeue"):
        return None
    try:
        q = subprocess.run(["squeue", "-h", "-j", str(job), "-o", "%i"], stdout=subprocess.PIPE,
                           stderr=subprocess.DEVNULL, timeout=30)
    except (OSError, subprocess.TimeoutExpired):
        return None
    if q.returncode != 0:
        return None
    return bool(q.stdout.strip())


def pick_resolv_conf(path):
    """The resolv.conf sandboxes get: `path` if given, else the host's, unless every nameserver in it is on loopback
    (a local stub such as systemd-resolved's 127.0.0.53, which a sandbox cannot reach: its loopback is its own and the
    netgofer excludes the node's), in which case systemd-resolved's upstream list."""
    if path:
        return path
    try:
        ns = [ln.split()[1] for ln in open("/etc/resolv.conf") if ln.startswith("nameserver") and len(ln.split()) > 1]
    except OSError:
        ns = []
    upstream = "/run/systemd/resolve/resolv.conf"
    if ns and all(n.startswith("127.") or n == "::1" for n in ns) and os.path.exists(upstream):
        return upstream
    return "/etc/resolv.conf"


def du(path):
    try:
        out = subprocess.run(["du", "-sb", path], stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, timeout=600)
        return int(out.stdout.split()[0])
    except Exception:
        return None


def rmtree(p):
    shutil.rmtree(p, ignore_errors=True)
    if os.path.exists(p):  # fakeroot-built trees can hold dirs without the write bit
        # directories only: removing an entry needs write permission on its directory, never on the file itself
        subprocess.run(["find", p, "-type", "d", "-exec", "chmod", "u+rwx", "{}", "+"], stderr=subprocess.DEVNULL)
        shutil.rmtree(p, ignore_errors=True)


# ---------------------------------------------------------------- process / memory views

def proc_cmdlines():
    out = {}
    for d in os.listdir("/proc"):
        if not d.isdigit():
            continue
        try:
            with open("/proc/%s/cmdline" % d, "rb") as f:
                out[int(d)] = f.read().replace(b"\0", b" ").decode("utf-8", "replace")
        except OSError:
            pass
    return out


def rss_anon_kb(pid):
    try:
        with open("/proc/%d/status" % pid) as f:
            for line in f:
                if line.startswith("RssAnon:"):
                    return int(line.split()[1])
    except OSError:
        pass
    return 0


def start_dir(img, dockerfile, rootfs):
    """Where a command starts when the create names no workdir, as in a hosted sandbox (Daytona): the image's WORKDIR
    when the image config or the Dockerfile sets one, else the home of the image's USER (root's: /root), so a shell
    prompt shows `~` as it does there. Recorded hosted rollouts agree on both cases (35 with a WORKDIR started there,
    22 without one in ~). A home that is not a directory in the image gives /, which runsc exec --cwd needs."""
    wd = img.get("workdir") or "/"
    if wd != "/" or (img.get("image_config") or {}).get("WorkingDir") or \
            re.search(r"(?im)^\s*WORKDIR\s", dockerfile or ""):
        return wd
    user = str(img.get("user") or "root").split(":")[0]
    home = "/root" if user in ("root", "0") else None
    try:
        for line in open(builder.inroot(rootfs, "/etc/passwd")):
            f = line.rstrip("\n").split(":")
            if len(f) >= 6 and user in (f[0], f[2]):
                home = f[5] or home
                break
    except OSError:
        pass
    return home if home and os.path.isdir(builder.inroot(rootfs, home)) else "/"


def job_cgroup_dir():
    try:
        for line in open("/proc/self/cgroup"):
            if line.startswith("0::"):
                path = line.strip()[3:]
                m = re.match(r"(.*/job_\d+)", path)
                return "/sys/fs/cgroup" + (m.group(1) if m else path)
    except OSError:
        pass
    return None


def cgroup_nonfile_bytes(cg):
    """memory.current less the page cache (active+inactive file): what the job holds that reclaim cannot drop."""
    if not cg:
        return None
    try:
        cur = int(open(os.path.join(cg, "memory.current")).read())
        st = dict(l.split() for l in open(os.path.join(cg, "memory.stat")))
        return cur - int(st.get("active_file", 0)) - int(st.get("inactive_file", 0))
    except (OSError, ValueError):
        return None


# ---------------------------------------------------------------- output capture

class Capture:
    """Head and tail of a byte stream: the whole thing up to HEAD+TAIL bytes, else head, one marker line, tail."""

    def __init__(self):
        self.head = bytearray()
        self.tail = collections.deque()
        self.tail_len = 0
        self.dropped = 0
        self.lock = threading.Lock()

    def add(self, b):
        with self.lock:
            room = OUTPUT_HEAD - len(self.head)
            if room > 0:
                self.head += b[:room]
                b = b[room:]
            if b:
                self.tail.append(b)
                self.tail_len += len(b)
                while self.tail_len > OUTPUT_TAIL and self.tail:
                    over = self.tail_len - OUTPUT_TAIL
                    first = self.tail[0]
                    if len(first) <= over:
                        self.tail.popleft()
                        self.tail_len -= len(first)
                        self.dropped += len(first)
                    else:
                        self.tail[0] = first[over:]
                        self.tail_len -= over
                        self.dropped += over

    def value(self):
        with self.lock:
            mid = b"\n[sbx: command output truncated]\n" if self.dropped else b""
            return bytes(self.head) + mid + b"".join(self.tail)


def pump(stream, cap, done_ev, lock):
    """Read until EOF. After `done_ev` (the command returned) keep reading and discarding, so a daemon the command left
    behind holding stdout never gets SIGPIPE on its next write. Every read and the close happen under `lock` (shared
    with drain()): a chunk is never read here and then left out of the capture, and drain() never touches the fd
    number after it is closed, when another thread's new pipe may already reuse it (a drain racing this close once
    read a concurrent create's netproxy READY line, and that create waited forever)."""
    with lock:
        if stream.closed:
            return
        fd = stream.fileno()
        os.set_blocking(fd, False)
    poller = select.poll()  # not select(): past FD_SETSIZE (1024 fds, reached at a few hundred sandboxes) it raises
    poller.register(fd, select.POLLIN | select.POLLHUP | select.POLLERR)
    try:
        while True:
            poller.poll(1000)  # fd stays open: only this thread closes it
            with lock:
                try:
                    b = os.read(fd, 65536)
                except BlockingIOError:
                    continue
                if not b:
                    break
                if not done_ev.is_set():
                    cap.add(b)
    except (OSError, ValueError):
        pass
    finally:
        with lock:
            try:
                stream.close()
            except OSError:
                pass


def drain(stream, cap, lock):
    """Everything already in the pipe, read now in the caller's thread, without waiting for EOF: once the command has
    exited its output is all in the pipe, and a background process holding stdout must not stall the exec. (A reader
    thread given a fixed time to finish lost whole outputs when a daemon ran ~2,000 execs at once: a thread starved of
    the GIL for longer than any wait.)"""
    with lock:
        if stream.closed:  # pump reached EOF and already captured everything
            return
        fd = stream.fileno()
        os.set_blocking(fd, False)  # also here: pump's thread may not have run yet
        # bounded: a process the command left behind can write as fast as this reads, and the pipe then never runs
        # dry; what the command itself wrote is in the pipe already, well within this
        budget = 4 * (OUTPUT_HEAD + OUTPUT_TAIL) + (1 << 20)
        while budget > 0:
            try:
                b = os.read(fd, 65536)
            except (BlockingIOError, OSError):
                return
            if not b:
                return
            budget -= len(b)
            cap.add(b)


# ---------------------------------------------------------------- sandbox

class ExecState:
    __slots__ = ("exec_id", "ev", "result", "started", "fetched_at")

    def __init__(self, exec_id):
        self.exec_id, self.ev, self.result, self.started, self.fetched_at = exec_id, threading.Event(), None, now(), None


class Sandbox:
    def __init__(self, d, meta):
        self.d = d
        self.meta = meta
        self.id = meta["id"]
        self.cid = "s" + self.id.split("-")[-1]
        self.state_dir = os.path.join(d, "state")
        self.lock = threading.Lock()
        self.execs = collections.OrderedDict()
        self.running_execs = 0
        self.last_active = now()
        self.lost = None
        self.deleted = False
        self.sentry_pid = None
        self.memfd = None
        self.mem_bytes = 0
        self.mem_peak = 0
        self.mem_integral = 0.0
        self.mem_t0 = None
        self.mem_last_t = None
        self.oom_kills = 0
        self.hard_kills = 0
        # the Popen objects of the network holder and netproxy, which run as long as the sandbox: held here and waited
        # for in destroy(). A Popen dropped while its process runs goes on subprocess's module list, which every later
        # Popen() polls, one waitpid each, under a lock: with 300 sandboxes that was 600 polls per exec and most of the
        # daemon's time at ~200 exec/s (measured with py-spy).
        self.helpers = []
        self.phases = {}  # seconds per step of start(), for the create-path timing
        self.mem_enforced = 0  # what the memory limit last compared: committed gVisor memory files, bytes
        self.mem_enforced_peak = 0

    def R(self, *a):
        m = self.meta
        if m.get("network_block_all"):
            net = ["--network=none"]
        elif m.get("net_mode", "host") in ("private", "egress"):
            net = ["--network=sandbox", "--netgofer=off", "--network-proxy-path=" + self.np_sock()]
        else:
            net = ["--network=host"]
        # private mode: the daemon is root of a user namespace (unshare -Ur), so runsc runs without --rootless
        rootless = ["--rootless"] if m.get("net_mode", "host") == "host" else []
        # <job dir>/runsc_debug present: runsc writes its debug logs into the sandbox's directory (for diagnosis)
        debug = (["--debug", "--debug-log=" + os.path.join(self.d, "runsc-%COMMAND%.log")]
                 if os.path.exists(os.path.join(SRV.job_dir, "runsc_debug")) else [])
        # every sandbox's runsc run writes Go panics and runtime messages to its own file (kept by copy_traces.sh), so a
        # sandbox that dies says why without full debug logs
        panic = ["--panic-log=" + os.path.join(self.d, "runsc-panic.log")] if a and a[0] == "run" else []
        nv = ["--nvproxy"] + SRV.nvproxy_flags if m.get("gpus") else []
        # docker=true: inner dockerd's bridges send gratuitous ARP/NA over packet sockets ("failed to advertise
        # addresses" without it). What they write reaches only this sandbox's own netstack: the netgofer forwards TCP
        # and UDP flows from host sockets and drops every other frame (docs/design.md, "Docker-in-Docker").
        dk = ["--net-raw", "--allow-packet-socket-write"] if m.get("docker") else []
        plat = platform_flags(SRV.a.platform, bool(m.get("gpus")))
        # the sentry's own memory limit (patches/memory-admission.patch), fixed at boot; memenforce.py keeps it in step
        # with <job dir>/mem_limit afterwards
        admit = (["--memory-admission-limit=%d" % SRV.admission_bytes(m["memory"])]
                 if SRV.admission and a and a[0] == "run" else [])
        return [SRV.runsc] + rootless + debug + panic + nv + plat + admit + dk + ["--ignore-cgroups"] + net + [
                "--overlay2=root:dir=%s,size=%dm" % (os.path.join(self.d, "upper"), layer_mb(m)),
                "--root=" + self.state_dir] + list(a)

    def start_network(self):
        """Private network (net_mode "private"): a holder process in a new network namespace with a dummy eth0
        (10.88.0.2/24, default via 10.88.0.1) that only describes the sandbox's interface; runsc copies it into the
        sandbox's own gVisor netstack (its own loopback and port space) and connects that link to its socket (np_sock), where
        netproxy.py, in the node's network namespace, hands the connection to runsc-netgofer, which makes the
        sandbox's outbound TCP/UDP connections from host sockets (loopback of the node excluded). Needs no root,
        no /dev/net/tun (often absent on cluster nodes) and no slirp."""
        m = self.meta
        setup = ("ip link set lo up && ip link add eth0 type dummy && ip addr add 10.88.0.2/24 dev eth0 && "
                 "ip link set eth0 up && ip route add default via 10.88.0.1 && exec sleep 2147483647")
        h = subprocess.Popen(["unshare", "-n", "sh", "-c", setup], stdin=subprocess.DEVNULL,
                             stdout=open(os.path.join(self.d, "holder.out"), "wb"), stderr=subprocess.STDOUT,
                             start_new_session=True)
        m["holder_pid"] = h.pid
        self.helpers.append(h)
        t0 = now()
        while now() - t0 < 10:
            try:
                if open("/proc/%d/comm" % h.pid).read().strip() == "sleep":
                    break
            except OSError:
                pass
            if h.poll() is not None:
                raise ApiError(500, "network holder failed: %s" % open(os.path.join(self.d, "holder.out")).read()[-500:])
            time.sleep(0.02)
        argv = ["/usr/bin/python3", "-I", os.path.join(os.path.dirname(os.path.abspath(__file__)), "netproxy.py"),
                self.np_sock(), SRV.netgofer, self.cid]
        if m.get("net_mode") == "egress":
            # the netgofer runs in a namespace whose one route leads to EGRESS_ADDR, the relay netproxy.py sets up
            # to the node's egress proxy (egressproxy.py); see netproxy.py
            argv = ["unshare", "-n"] + argv + ["--egress-relay", SRV.egress_sock, EGRESS_ADDR]
        np = subprocess.Popen(argv,
                              stdin=subprocess.DEVNULL, stdout=subprocess.PIPE,
                              stderr=open(os.path.join(self.d, "netproxy.err"), "wb"), start_new_session=True)
        line = np.stdout.readline()
        np.stdout.close()
        if b"READY" not in line:
            raise ApiError(500, "netproxy failed: %s" % open(os.path.join(self.d, "netproxy.err")).read()[-500:])
        m["netproxy_pid"] = np.pid
        self.helpers.append(np)
        self.write_hosts("10.88.0.2")
        return "/proc/%d/ns/net" % h.pid

    def write_hosts(self, addr):
        """The sandbox's own /etc/hosts: localhost, and its hostname at `addr`."""
        with open(os.path.join(self.d, "hosts"), "w") as f:
            f.write("127.0.0.1\tlocalhost\n::1\tlocalhost ip6-localhost ip6-loopback\n%s\t%s\n" % (addr, self.hostname()))

    def np_sock(self):
        """The network-proxy socket: in the daemon's short socket dir, since a Unix socket path is limited to 107 bytes
        and a sandbox's own directory (deep under --images-dir for build sandboxes) can be longer."""
        return os.path.join(SRV.sock_dir, self.cid + ".sock")

    def hostname(self):
        """A UUID, as hosted sandboxes commonly use: an agent's shell prompt shows the hostname on every command line,
        so its length is part of what the model reads (a short fixed name made every observation measurably shorter
        than on a hosted backend, which changes when an agent runs out of context). Fixed per sandbox."""
        if "hostname" not in self.meta:
            self.meta["hostname"] = str(uuid.uuid5(uuid.NAMESPACE_URL, "open-daytona:" + self.id))
        return self.meta["hostname"]

    def helper_pids(self):
        return [p for p in (self.meta.get("holder_pid"), self.meta.get("netproxy_pid")) if p]

    def write_enforce_spec(self):
        """What memenforce.py needs to hold this sandbox to its declared memory (written at start and adoption)."""
        spec = {"id": self.id, "memory_gb": self.meta["memory"], "state_dir": self.state_dir, "runsc": self.R(),
                "cid": self.cid}
        tmp = os.path.join(self.d, "enforce.json.tmp")
        json.dump(spec, open(tmp, "w"))
        os.rename(tmp, os.path.join(self.d, "enforce.json"))

    def read_enforce_state(self):
        try:
            st = json.load(open(os.path.join(self.d, "enforce_state.json")))
            self.mem_enforced = st.get("mem_enforced_bytes", 0)
            self.mem_enforced_peak = st.get("mem_enforced_peak_bytes", 0)
            self.oom_kills = st.get("oom_kills", 0) + st.get("hard_kills", 0) + st.get("sandbox_kills", 0)
            self.hard_kills = st.get("hard_kills", 0)
            sk = st.get("sandbox_kill")
            if sk and not self.lost:  # memenforce.py's last resort: it SIGKILLed the whole sandbox from the host
                self.lost = "cause oom: the memory limit killed the whole sandbox at %s MB (limit %s MB): %s" % (
                    sk.get("used_mb"), sk.get("limit_mb"), sk.get("why"))
                LOG("sandbox_lost", id=self.id, cause="oom", sandbox_kill=sk)
        except (OSError, ValueError):
            pass

    def describe(self):
        self.read_enforce_state()
        m = self.meta
        return {"id": self.id, "image_key": m["image_key"], "image": m.get("image"), "labels": m.get("labels") or {},
                "cpu": m["cpu"], "memory_gb": m["memory"], "disk_gb": m["disk_gb"], "cpus": m.get("cpus"),
                "gpu": len(m.get("gpus") or []), "gpu_type": m.get("gpu_type") if m.get("gpus") else None,
                "docker": bool(m.get("docker")), "docker_disk_gb": m.get("docker_disk_gb") if m.get("docker") else None,
                "docker_disk_used_bytes": self.docker_disk_used() if m.get("docker") else None,
                "created": m["created"], "last_active": self.last_active, "workdir": m["workdir"],
                "lost": self.lost, "stopped": bool(m.get("stopped")), "running_execs": self.running_execs,
                "oom_kills": self.oom_kills,
                "hard_kills": self.hard_kills,
                "mem_enforced_bytes": self.mem_enforced, "mem_enforced_peak_bytes": self.mem_enforced_peak,
                "mem_bytes": self.mem_bytes, "mem_peak_bytes": self.mem_peak,
                "mem_avg_bytes": (self.mem_integral / (self.mem_last_t - self.mem_t0))
                if self.mem_t0 and self.mem_last_t and self.mem_last_t > self.mem_t0 else self.mem_bytes}

    def save(self):
        tmp = os.path.join(self.d, "meta.json.tmp")
        try:
            json.dump(dict(self.meta, last_active=self.last_active), open(tmp, "w"))
            os.rename(tmp, os.path.join(self.d, "meta.json"))
        except FileNotFoundError:
            if os.path.isdir(self.d):
                raise
            # deleted meanwhile (the reaper's periodic save racing an API delete): nothing left to record


    def start(self):
        m = self.meta
        bundle = os.path.join(self.d, "bundle")
        os.makedirs(bundle, exist_ok=True)
        os.makedirs(self.state_dir, exist_ok=True)
        os.makedirs(os.path.join(self.d, "upper"), exist_ok=True)
        c = json.loads(json.dumps(SRV.spec_template))
        c["root"] = {"path": m.get("rootfs") or SRV.images.rootfs(m["image_key"]), "readonly": False}
        c["hostname"] = self.hostname()
        p = c["process"]
        p["terminal"], p["cwd"] = False, "/"
        p["args"] = ["/bin/sh", "-c", "while :; do sleep 3600; done"]
        p["env"] = ["%s=%s" % kv for kv in m["env"].items()]
        p["capabilities"] = {k: list(DOCKER_CAPS) for k in ("bounding", "effective", "permitted")}
        hosts = "/etc/hosts"
        if m.get("net_mode") in ("private", "egress") and not m.get("network_block_all"):
            t_net = now()
            nspath = self.start_network()
            self.phases["network"] = round(now() - t_net, 3)
            for n in c["linux"]["namespaces"]:
                if n["type"] == "network":
                    n["path"] = nspath
            hosts = os.path.join(self.d, "hosts")
        else:
            c["linux"]["namespaces"] = [n for n in c["linux"]["namespaces"] if n["type"] != "network"]
            if m.get("net_mode") == "egress":  # network_block_all: still none of the node's own names
                self.write_hosts("127.0.1.1")
                hosts = os.path.join(self.d, "hosts")
        c["mounts"] = [x for x in c["mounts"] if x["destination"] not in ("/etc/resolv.conf", "/etc/hosts")]
        # /dev/shm as Docker gives it: a 64 MiB tmpfs of its own (writes past it fail), or shm_mb (Docker's
        # --shm-size; PyTorch data loaders need more). runsc's default spec has none, so /dev/shm would be part of
        # /dev's unbounded tmpfs.
        c["mounts"].append({"destination": "/dev/shm", "type": "tmpfs", "source": "shm",
                            "options": ["nosuid", "noexec", "nodev", "mode=1777",
                                        "size=%dk" % (int(m.get("shm_mb") or 64) * 1024)]})
        if m.get("gpus"):
            root = c["root"]["path"]
            gpu.add_to_spec(c, m["gpus"], SRV.gpu_ctl, SRV.gpu_libs, SRV.gpu_tools,
                            gpu.lib_dir(lambda p: os.path.isdir(builder.inroot(root, p))))
        for dst, src in (("/etc/resolv.conf", SRV.resolv_conf), ("/etc/hosts", hosts)):
            c["mounts"].append({"destination": dst, "type": "bind", "source": src, "options": ["rbind", "ro"]})
        for dst, src, ro in m.get("extra_mounts") or ():
            c["mounts"].append({"destination": dst, "type": "bind", "source": src,
                                "options": ["rbind", "ro" if ro else "rw"]})
        if m.get("docker"):
            self.docker_spec(c)
        elif m.get("image_key"):  # task sandboxes; image-build sandboxes have none
            c["mounts"] = [x for x in c["mounts"] if not x["destination"].startswith("/sys/fs/cgroup")]
            c["mounts"].append({"destination": "/sys/fs/cgroup", "type": "bind", "source": self.cgroup_files(),
                                "options": ["rbind", "ro"]})
        with open(os.path.join(bundle, "config.json"), "w") as f:
            json.dump(c, f)
        # CPU (a hosted cgroup sandbox typically shows the host's CPU count in nproc and holds the sandbox to `cpu`
        # cores with cpu.max): the sentry fixes the CPU count it shows at boot from its affinity, so it boots on
        # SRV.visible_cpus cores (its own pinned cores first), and right after boot every thread of its runsc
        # processes is narrowed to its pinned cores (narrow_cpus). The app sees visible_cpus CPUs and runs on
        # max(cpu, --min-cores) cores. Without a delegated cgroup this affinity is the only limit there is.
        boot = list(m["cpus"]) + [c for c in SRV.all_cpus if c not in m["cpus"]]
        boot = boot[:max(len(m["cpus"]), SRV.visible_cpus)]
        argv = ["taskset", "-c", ",".join(map(str, boot))] + self.R("run", "--detach", "--bundle", bundle, self.cid)
        # output to a file, never a pipe: the detached sandbox inherits it and would hold a pipe open for good
        outp = os.path.join(self.d, "runsc-run.out")
        t0 = now()
        with open(outp, "wb") as f:
            p = subprocess.Popen(argv, stdin=subprocess.DEVNULL, stdout=f, stderr=subprocess.STDOUT,
                                 start_new_session=True)
        try:
            rc = p.wait(timeout=180)
        except subprocess.TimeoutExpired:
            os.killpg(p.pid, signal.SIGKILL)
            rc = None
        if rc != 0:
            raise ApiError(500, "runsc run failed rc=%s: %s" % (rc, builder.tail(open(outp, "rb").read())[-1500:]))
        self.phases["runsc_run"] = round(now() - t0, 3)
        t_p = now()
        self.narrow_cpus()
        self.phases["narrow"] = round(now() - t_p, 3)
        if m.get("gpus"):  # the image's linker cache learns the bound driver libraries, as the NVIDIA runtime's hook does
            t_l = now()
            r = self.bexec(["/bin/sh", "-c", "ldconfig 2>/dev/null || /sbin/ldconfig 2>/dev/null; true"], timeout=120)
            self.phases["ldconfig"] = round(now() - t_l, 3)
            if r.get("rc") != 0:
                LOG("gpu_ldconfig_failed", id=self.id, out=r.get("out", "")[-300:])
        t_p = now()
        if m.get("image_key"):
            self.apply_owners(SRV.images.owners(m["image_key"]))
        self.phases["owners"] = round(now() - t_p, 3)
        if m.get("disk_reserve_mb"):
            t_p = now()
            self.fill_reserve()
            self.phases["reserve"] = round(now() - t_p, 3)
        return round(now() - t0, 2)

    def docker_spec(self, c):
        """docker=true: the OCI spec changes for Docker-in-Docker, as `docker run --privileged` makes them, all inside
        the sentry: every capability; no masked or read-only /proc paths and no seccomp filter (runsc's template has
        none today; dropped here so none can creep in); the sentry's own cgroupfs (v1: cpu, cpuacct, cpuset, devices,
        job, memory, pids) at /sys/fs/cgroup in place of the read-only cpu.max files (cgroup_files), so inner runc can
        make and limit cgroups; and /var/lib/docker on a sentry tmpfs whose memory is the file
        <sbx>/varlib/.gvisor.filestore.<id> (gVisor's pod mount hints, type=tmpfs share=container): inner overlay2
        needs a tmpfs upper layer, and images written there go to disk instead of the sandbox's memory. The size cap
        must be in the hint's options: a hinted mount is mounted with those, never the spec mount's
        (runsc/boot/vfs.go mountSharedMaster)."""
        m = self.meta
        p = c["process"]
        p["capabilities"] = {k: list(ALL_CAPS) for k in ("bounding", "effective", "permitted", "inheritable", "ambient")}
        p["noNewPrivileges"] = False
        p.pop("rlimits", None)  # the template's NOFILE 1024; dockerd and containerd set their own
        for k in ("maskedPaths", "readonlyPaths", "seccomp"):
            c["linux"].pop(k, None)
        c["mounts"] = [x for x in c["mounts"] if not x["destination"].startswith("/sys/fs/cgroup")]
        c["mounts"].append({"destination": "/sys/fs/cgroup", "type": "cgroup", "source": "cgroup",
                            "options": ["nosuid", "noexec", "nodev", "relatime", "rw"]})
        src = os.path.join(self.d, "varlib")
        os.makedirs(src, exist_ok=True)
        c["mounts"].append({"destination": "/var/lib/docker", "type": "bind", "source": src, "options": ["rbind", "rw"]})
        hint = "dev.gvisor.spec.mount.dockerlib."
        c.setdefault("annotations", {}).update({
            hint + "source": src, hint + "type": "tmpfs", hint + "share": "container",
            hint + "options": "rw,size=%dm" % (int(m["docker_disk_gb"]) * 1024)})

    def docker_disk_used(self):
        """Bytes the /var/lib/docker filestore holds on the host now (it is sparse: allocated blocks, not its size)."""
        tot = 0
        try:
            for e in os.scandir(os.path.join(self.d, "varlib")):
                tot += e.stat(follow_symlinks=False).st_blocks * 512
        except OSError:
            pass
        return tot

    def fill_reserve(self):
        """Write the disk reserve (disk_meta): disk_reserve_mb of zeros at DISK_RESERVE_PATH. The layer counts pages, so
        the file takes that much of it, and the sandbox has disk_gb to fill as on a hosted one. A full layer then
        leaves nothing free, where a hosted sandbox's filesystem (XFS under a project quota) refuses the write that
        hits the quota and often keeps the rest of it free (240 KB to 3 MB measured after `dd bs=1M` filled
        10 GiB), so a grader could still upload its tests there; put_file deletes the reserve to get that room."""
        mb = int(self.meta["disk_reserve_mb"])
        r = self.bexec(["/bin/sh", "-c", 'mkdir -p "${1%/*}" && head -c "$2" /dev/zero > "$1" && chmod 0400 "$1"',
                        "sh", DISK_RESERVE_PATH, str(mb << 20)], timeout=120)
        if r["rc"] != 0:  # an image without sh or head: its sandbox keeps the reserve as free disk instead
            LOG("disk_reserve_failed", id=self.id, rc=r["rc"], out=r["out"][-300:])
            self.meta["disk_reserve_mb"] = 0

    def checkpoint_stop(self):
        """Stop: checkpoint the sandbox to <sbx>/ckpt (`runsc checkpoint`: its memory and its writable layer, which
        gVisor keeps in sandbox memory), then end its processes and network helpers. restore_start() boots it again
        from there with its files intact. The checkpoint is as large as the sandbox's memory plus what it wrote."""
        ck = os.path.join(self.d, "ckpt")
        rmtree(ck)
        os.makedirs(ck)
        # up to 30 min for the save, then runsc's own 2 min wait for the sandbox's exit, which must not be cut off
        r = builder.run(self.R("checkpoint", "--image-path=" + ck, self.cid), timeout=1800 + 180)
        if r["rc"] != 0 and CKPT_SAVED_EXIT_WAIT.search(r["out"] or ""):
            # The save completed and ended the sandbox; only runsc's wait for its process to exit failed (2 min).
            # The checkpoint is the only copy of the sandbox's files: keep it, and `delete --force` below ends it.
            LOG("checkpoint_exit_wait_failed", id=self.id, out=r["out"][-300:])
        elif r["rc"] != 0:
            rmtree(ck)
            raise ApiError(500, "checkpoint failed rc=%s: %s" % (r["rc"], r["out"][-800:]))
        builder.run(self.R("delete", "--force", self.cid), timeout=120)
        self._end_helpers()
        self.sentry_pid, self.memfd, self.mem_bytes = None, None, 0
        self.meta["stopped"] = now()
        self.save()

    def restore_start(self):
        """Start a stopped sandbox: `runsc restore` from <sbx>/ckpt on a fresh network holder and netproxy, on newly
        picked cores (the caller pins them into meta["cpus"])."""
        m = self.meta
        ck = os.path.join(self.d, "ckpt")
        bundle = os.path.join(self.d, "bundle")
        cfg_p = os.path.join(bundle, "config.json")
        c = json.load(open(cfg_p))
        if m.get("net_mode") in ("private", "egress") and not m.get("network_block_all"):
            nspath = self.start_network()
            for n in c["linux"]["namespaces"]:
                if n["type"] == "network":
                    n["path"] = nspath
            with open(cfg_p, "w") as f:
                json.dump(c, f)
        builder.run(self.R("delete", "--force", self.cid), timeout=120)  # a leftover record would block restore
        boot = list(m["cpus"]) + [x for x in SRV.all_cpus if x not in m["cpus"]]
        boot = boot[:max(len(m["cpus"]), SRV.visible_cpus)]
        argv = ["taskset", "-c", ",".join(map(str, boot))] + self.R(
            "restore", "--detach", "--image-path=" + ck, "--bundle", bundle, self.cid)
        outp = os.path.join(self.d, "runsc-run.out")
        with open(outp, "ab") as f:
            p = subprocess.Popen(argv, stdin=subprocess.DEVNULL, stdout=f, stderr=subprocess.STDOUT,
                                 start_new_session=True)
        try:
            rc = p.wait(timeout=600)
        except subprocess.TimeoutExpired:
            os.killpg(p.pid, signal.SIGKILL)
            rc = None
        if rc != 0:
            self._end_helpers()
            raise ApiError(500, "runsc restore failed rc=%s: %s" % (rc, builder.tail(open(outp, "rb").read())[-1500:]))
        self.narrow_cpus()
        m.pop("stopped", None)
        rmtree(ck)
        self.last_active = now()
        self.save()

    def _end_helpers(self):
        """Kill and reap this sandbox's network holder and netproxy/netgofer."""
        for pid in self.helper_pids():
            try:
                os.kill(pid, signal.SIGKILL)
            except OSError:
                pass
        for h in self.helpers:
            try:
                h.wait(timeout=5)
            except subprocess.TimeoutExpired:
                pass
        self.helpers = []
        self.meta.pop("holder_pid", None)
        self.meta.pop("netproxy_pid", None)

    def cgroup_files(self):
        """The directory bound read-only at /sys/fs/cgroup: the CPU limit files of a cgroup v2 container with this
        sandbox's `cpu` (as a hosted sandbox shows them: cpu=1 -> cpu.max `100000 100000`, cpu.weight 100). Thread
        pools size themselves from cpu.max (joblib/loky's _cpu_count_cgroup reads /sys/fs/cgroup/cpu.max first); with
        nothing there, n_jobs=-1 in a cpu=1 sandbox starts one worker per visible CPU and can run out of memory. The
        files describe the quota; nothing here enforces it (CPU: docs/design.md). A host directory, since gVisor's own
        cgroupfs takes its cpu values from a host cgroup we do not have (v1) or starts at `max` (v2)."""
        d = os.path.join(self.d, "cgroup")
        os.makedirs(d, exist_ok=True)
        for name, text in (("cpu.max", "%d 100000\n" % (int(self.meta["cpu"]) * 100000)), ("cpu.weight", "100\n")):
            with open(os.path.join(d, name), "w") as f:
                f.write(text)
        return d

    def narrow_cpus(self):
        """Pin every thread of this sandbox's runsc processes (sentry, gofer) and their descendants (the systrap stubs
        that run the application) to its cores. The sentry and gofer pids come from runsc's state file and the
        descendants from /proc/<pid>/task/<tid>/children, and each thread is set with sched_setaffinity: no scan of
        the node's processes and no subprocess per process. (The scan below, run per create, took 43 s p50 in a
        150-create burst on one node: every scan read every process on the node under the GIL.)"""
        roots = []
        try:
            for f in os.listdir(self.state_dir):
                if f.endswith(".state"):
                    st = json.load(open(os.path.join(self.state_dir, f)))
                    sbx = st.get("sandbox") or {}
                    roots += [st.get("goferPid"), sbx.get("pid") or sbx.get("Pid")]
        except (OSError, ValueError):
            pass
        roots = [int(p) for p in roots if p]
        if not roots:
            return self.narrow_cpus_scan()
        cpus = set(self.meta["cpus"])
        seen, todo = set(), list(roots)
        while todo:
            pid = todo.pop()
            if pid in seen:
                continue
            seen.add(pid)
            try:
                tids = os.listdir("/proc/%d/task" % pid)
            except OSError:
                continue
            for tid in tids:
                try:
                    os.sched_setaffinity(int(tid), cpus)
                except OSError:
                    pass
                try:
                    todo.extend(int(c) for c in open("/proc/%d/task/%s/children" % (pid, tid)).read().split())
                except (OSError, ValueError):
                    pass
        self.meta["narrowed_procs"] = len(seen)

    def narrow_cpus_scan(self):
        """narrow_cpus when runsc's state file cannot be read: find the processes by scanning /proc."""
        # including every descendant: under systrap the application's threads run in stub processes the sentry
        # forks (no --root= in their command line); later stubs come from these and inherit the narrowed mask
        cpus = ",".join(map(str, self.meta["cpus"]))
        cmd = proc_cmdlines()
        kids = collections.defaultdict(list)
        for pid in cmd:
            try:
                st = open("/proc/%d/stat" % pid).read()
                kids[int(st[st.rindex(")") + 2:].split()[1])].append(pid)
            except (OSError, ValueError):
                pass
        todo = [pid for pid, c in cmd.items() if ("--root=" + self.state_dir) in c]
        seen = set()
        while todo:
            pid = todo.pop()
            if pid in seen:
                continue
            seen.add(pid)
            todo.extend(kids.get(pid, ()))
        n = 0
        for pid in seen:
            r = subprocess.run(["taskset", "-a", "-p", "-c", cpus, str(pid)], stdout=subprocess.DEVNULL,
                               stderr=subprocess.DEVNULL)
            n += r.returncode == 0
        self.meta["narrowed_procs"] = n

    def bexec(self, argv, env=None, cwd="/", user=None, input=None, timeout=3600, outfile=None):
        """runsc exec of argv (no shell, no timeout wrapper): for the daemon's own setup and the image builder."""
        a = ["exec", "--cwd", cwd]
        if user:
            a += ["--user", user]
        for k, v in (env if env is not None else self.meta["env"]).items():
            a += ["--env", "%s=%s" % (k, v)]
        return builder.run(self.R(*a) + [self.cid] + list(argv), timeout=timeout, input=input, outfile=outfile)

    def apply_owners(self, owners, chown=("chown",)):
        """Give the image's non-root files their owners back (the cached rootfs has them all as root; see
        builder.pull_image): `chown -h uid:gid paths..` in batches. On the overlay this copies each such file
        up into the sandbox's own layer; owners_file_bytes in the image's meta says what that costs."""
        if not owners:
            return
        t0 = now()
        groups, modes = collections.defaultdict(list), collections.defaultdict(list)
        mounted = ("/etc/resolv.conf", "/etc/hosts", "/dev", "/proc", "/sys")  # ours, bound over the image's
        for u, g, md, p in owners:
            if p in mounted or p.startswith(("/dev/", "/proc/", "/sys/")):
                continue
            if (u, g) != (0, 0):
                groups["%d:%d" % (u, g)].append(p)
            if md & 0o7000:  # chown clears setuid/setgid: put the image's mode back after it
                modes["%o" % md].append(p)
        fails = 0
        chmod = list(chown[:-1]) + ["chmod"]
        failed_out = ""
        if chown == ("chown",):
            # one runsc exec for every batch (a script on stdin) instead of one per owner group and mode: in a
            # 150-create burst the separate execs took 6 s p50 of a create. Images without /bin/sh
            # (rc 126/127 or an exec failure) take the per-batch execs below.
            q = builder.shlex.quote
            lines = ["chown -h %s %s" % (ug, " ".join(q(x) for x in paths[i:i + 500]))
                     for ug, paths in groups.items() for i in range(0, len(paths), 500)]
            lines += ["chmod %s %s" % (md, " ".join(q(x) for x in paths[i:i + 500]))
                      for md, paths in modes.items() for i in range(0, len(paths), 500)]
            script = "rc=0\n" + "".join("%s || rc=1\n" % ln for ln in lines) + "exit $rc\n"
            r = self.bexec(["/bin/sh", "-s"], input=script.encode(), timeout=600)
            if r["rc"] in (0, 1):
                fails = r["rc"]
                self.meta["owners_applied"] = {"n": len(owners), "secs": round(now() - t0, 2), "failed_batches": fails,
                                               "one_exec": True}
                if fails:
                    LOG("owners_partial", id=self.id, failed_batches=fails, out=r["out"][-300:])
                return
        for ug, paths in groups.items():
            for i in range(0, len(paths), 500):
                r = self.bexec(list(chown) + ["-h", ug] + paths[i:i + 500], timeout=600)
                if r["rc"] != 0:
                    fails += 1
                    failed_out = r["out"]
        for md, paths in modes.items():
            for i in range(0, len(paths), 500):
                r = self.bexec(chmod + [md] + paths[i:i + 500], timeout=600)
                if r["rc"] != 0:
                    fails += 1
                    failed_out = r["out"]
        self.meta["owners_applied"] = {"n": len(owners), "secs": round(now() - t0, 2), "failed_batches": fails}
        if fails:
            LOG("owners_partial", id=self.id, failed_batches=fails, out=failed_out[-300:])

    def alive(self):
        if self.sentry_pid:
            try:
                os.kill(self.sentry_pid, 0)
                return True
            except ProcessLookupError:
                return False
            except PermissionError:
                return True
        r = builder.run(self.R("state", self.cid), timeout=30)
        try:
            st = json.loads(r["out"][r["out"].index("{"):])
            return st.get("status") == "running"
        except Exception:
            return False

    # exec -----------------------------------------------------------
    def exec_argv(self, user, env, timeout, cwd=None):
        m = self.meta
        # sh where the image has no bash (meta["shell"], set at create): docker:*-dind and other Alpine images
        inner = [m.get("shell") or "bash", "-c", '_sbx_s=$(cat); exec </dev/null; set --; eval "unset _sbx_s; $_sbx_s"']
        if user and user != "root":
            pre = ["runuser", "-u", user]
            if env:
                pre.append("--whitelist-environment=" + ",".join(env.keys()))
            inner = pre + ["--"] + inner
        if env:
            inner = ["env", "--"] + ["%s=%s" % kv for kv in env.items()] + inner
        inner = ["timeout", "-s", "TERM", "-k", "%ds" % KILL_GRACE, "%ds" % int(timeout)] + inner
        argv = self.R("exec", "--cwd", cwd or m["workdir"])
        for k, v in m["env"].items():
            argv += ["--env", "%s=%s" % (k, v)]
        return argv + [self.cid] + inner

    def start_exec(self, exec_id, cmd, user, env, timeout):
        with self.lock:
            if exec_id in self.execs:
                return self.execs[exec_id]
            st = ExecState(exec_id)
            self.execs[exec_id] = st
            self.running_execs += 1
            # bound the stored results: drop the oldest finished ones
            while len(self.execs) > 64:
                old_id, old = next(iter(self.execs.items()))
                if not old.ev.is_set():
                    break
                self.execs.pop(old_id)
        threading.Thread(target=self._run_exec, args=(st, cmd, user, env, timeout), daemon=True).start()
        return st

    def _run_exec(self, st, cmd, user, env, timeout):
        t0 = now()
        rc, out = None, b""
        try:
            argv = self.exec_argv(user, env, timeout)
            p = subprocess.Popen(argv, stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                                 start_new_session=True)
            cap, done, rlock = Capture(), threading.Event(), threading.Lock()
            reader = threading.Thread(target=pump, args=(p.stdout, cap, done, rlock), daemon=True)
            reader.start()
            try:
                p.stdin.write(cmd.encode("utf-8", "surrogateescape"))
                p.stdin.close()
            except (BrokenPipeError, OSError):
                pass
            try:
                rc = p.wait(timeout=timeout + KILL_GRACE + 20)
            except subprocess.TimeoutExpired:
                try:
                    os.killpg(p.pid, signal.SIGKILL)
                except ProcessLookupError:
                    pass
                p.wait()
                rc = 124
            drain(p.stdout, cap, rlock)  # what the command wrote is in the pipe now; no wait for EOF (see drain)
            done.set()
            out = cap.value()
            if rc not in (0, 124) and not out:  # a failure that says nothing: keep what the daemon saw of it
                LOG("exec_silent_fail", id=self.id, rc=rc, secs=round(now() - t0, 3), alive=self.alive())
            if rc not in (0, 124) and not self.alive():
                self.read_enforce_state()  # a kill by the memory limit names the cause
                if not self.lost:
                    self.lost = "sandbox process gone (exec rc=%s): %s" % (rc, out[-300:].decode("utf-8", "replace"))
                    LOG("sandbox_lost", id=self.id, rc=rc)
        except Exception as e:
            out = ("[sbx: exec failed in the daemon: %r]" % e).encode()
            rc = 255
            LOG("exec_error", id=self.id, error=traceback.format_exc()[-600:])
        st.result = {"done": True, "rc": rc, "output_b64": base64.b64encode(out).decode(), "secs": round(now() - t0, 3),
                     "lost": self.lost}
        with self.lock:
            self.running_execs -= 1
        self.last_active = now()
        st.ev.set()

    # files ----------------------------------------------------------
    def put_file(self, path, data, user):
        script = 'mkdir -p "$(dirname "$1")" && cat > "$1"'
        if user and user != "root":
            script += ' && chown "$2": "$1"'
        argv = self.R("exec", "--cwd", "/", self.cid, "/bin/sh", "-c", script, "sh", path, user or "root")
        r = builder.run(argv, timeout=300, input=data)
        if r["rc"] != 0 and "No space left" in r["out"] and self.meta.get("disk_reserve_mb") \
                and not self.meta.get("disk_reserve_released"):
            # the sandbox filled its disk: free the reserve (fill_reserve) once and write again
            rm = self.bexec(["rm", "-f", DISK_RESERVE_PATH], timeout=60)
            self.meta["disk_reserve_released"] = now()
            self.save()
            LOG("disk_reserve_released", id=self.id, path=path, bytes=len(data), rm_rc=rm["rc"])
            r = builder.run(argv, timeout=300, input=data)
        if r["rc"] != 0:
            if not self.alive():
                self.read_enforce_state()
                self.lost = self.lost or "sandbox process gone during write_file"
                raise ApiError(410, self.lost)
            raise ApiError(500, "write_file failed rc=%s: %s" % (r["rc"], r["out"][-800:]))

    def get_file(self, path):
        p = subprocess.Popen(self.R("exec", "--cwd", "/", self.cid, "cat", "--", path), stdin=subprocess.DEVNULL,
                             stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, start_new_session=True)
        try:
            data, _ = p.communicate(timeout=300)
        except subprocess.TimeoutExpired:
            os.killpg(p.pid, signal.SIGKILL)
            p.communicate()
            raise ApiError(504, "read_file timed out")
        if p.returncode != 0:
            if not self.alive():
                self.read_enforce_state()
                self.lost = self.lost or "sandbox process gone during read_file"
                raise ApiError(410, self.lost)
            raise ApiError(404, "cannot read %s" % path)
        return data

    def destroy(self):
        self.deleted = True
        builder.run(self.R("kill", self.cid, "KILL"), timeout=60)
        time.sleep(0.5)
        builder.run(self.R("delete", "--force", self.cid), timeout=120)
        if self.sentry_pid:  # a sentry runsc could not reach still holds memory: kill by pid, it is ours
            try:
                os.kill(self.sentry_pid, signal.SIGKILL)
            except OSError:
                pass
        for pid in self.helper_pids():  # network holder and netgofer, started by this sandbox
            try:
                os.kill(pid, signal.SIGKILL)
            except OSError:
                pass
        for h in self.helpers:  # reap them (adopted sandboxes have none: their helpers were the last daemon's)
            try:
                h.wait(timeout=5)
            except subprocess.TimeoutExpired:
                pass
        # the sandbox's own record of how it ended outlives its directory: <job dir>/ended/<id>/ keeps a non-empty panic
        # log and the runsc run output (copy_traces.sh packs them)
        try:
            panicked = os.path.getsize(os.path.join(self.d, "runsc-panic.log")) > 0
        except OSError:
            panicked = False
        if panicked or self.lost:
            dst = os.path.join(SRV.job_dir, "ended", self.id)
            os.makedirs(dst, exist_ok=True)
            for f in ("runsc-panic.log", "runsc-run.out", "meta.json", "netproxy.err", "holder.out"):
                try:
                    shutil.copy2(os.path.join(self.d, f), dst)
                except OSError:
                    pass
            if self.lost:
                with open(os.path.join(dst, "lost.txt"), "w") as fh:
                    fh.write(str(self.lost) + "\n")
        rmtree(self.d)


# ---------------------------------------------------------------- image build

BUILD_STEPS = ("RUN", "COPY", "ADD")


def build_image(work, rootfs, dockerfile, ctx, blog, cache_dir):
    """Build `dockerfile` into `rootfs`. FROM is pulled from its registry and its layers extracted by
    builder.pull_image (Apptainer's fakeroot cannot run inside the daemon's user namespace, and drops ownership
    anyway), which records the base's real ownership from the layer tars. When the Dockerfile has RUN/COPY/ADD steps they run in a gVisor
    build sandbox on that base, the way Docker runs them: real root (chown, setuid, useradd work), RUN as
    `/bin/sh -c` with the ENV/ARG values, WORKDIR and USER, ports bound in the sandbox's own network stack; COPY/ADD
    files staged on the host and streamed in as a tar. The result is exported from the sandbox as a numeric-owner tar (a static
    busybox, bound in at /.sbx-tools, does the copying and the tar, so the image needs neither) and extracted into
    `rootfs`, recording every non-root owner. -> record: ok, error, env, workdir, user, owners, image_config, path."""
    import tarfile
    rec = {"ok": False, "env": {}, "workdir": "/", "user": None, "steps": []}
    steps = builder.parse_dockerfile(dockerfile)
    froms = [r for i, r in steps if i == "FROM"]
    if len(froms) != 1 or steps[0][0] not in ("FROM", "ARG"):
        rec["error"] = "unsupported: %d FROM stages" % len(froms)
        return rec
    base = os.path.join(work, "base")
    benv, wd, args, user = {}, "/", {}, None
    ref = froms[0].split()[0]
    r = base_from_cache(ref, base, blog) or builder.pull_image(ref, base, blog)
    rec["steps"].append({"instr": "FROM", "rc": r["rc"], "secs": r["secs"], "uri": r.get("uri")})
    if r["rc"] != 0:
        rec["error"] = "FROM pull/extract failed: " + r["out"][-1500:]
        return rec
    cfg = r["config"]
    rec["image_config"] = {k: cfg.get(k) for k in ("WorkingDir", "User", "Entrypoint", "Cmd")}
    rec["pulled_from"] = r.get("uri")
    wd = cfg.get("WorkingDir") or "/"
    user = cfg.get("User") or None
    owners = r["owners"]
    rec["owners_note"] = "from layer tars"
    host_copy = host_copy_only(steps)
    if not any(i in BUILD_STEPS for i, _ in steps) or host_copy:
        for instr, rest in steps[1:]:  # ENV / ARG / WORKDIR / USER only
            if instr == "ARG":
                k, _, v = rest.partition("=")
                args[k.strip()] = v.strip().strip('"')
            elif instr == "ENV":
                b = builder.image_env(base)
                for k, v in builder.split_kv(rest):
                    benv[k] = builder.sub_vars(v, dict(b, **dict(args, **benv)))
            elif instr == "WORKDIR":
                wd = os.path.normpath(os.path.join(wd, builder.sub_vars(rest, benv)))
                os.makedirs(builder.inroot(base, wd), exist_ok=True)
            elif instr == "USER":
                user = rest
            elif instr == "COPY":
                err = copy_on_host(base, ctx, rest, wd, dict(builder.image_env(base), **dict(args, **benv)), owners)
                if err:
                    rec["error"] = err
                    return rec
        os.rename(base, rootfs)
        if builder.ENV_OUTSIDE:
            os.rename(builder.env_dir(base), builder.env_dir(rootfs))
        _write_env(rootfs, benv)
        rec.update(ok=True, env=benv, workdir=wd, user=user, owners=owners,
                   path="host-copy" if host_copy else "pull-only", owners_file_bytes=_owned_bytes(rootfs, owners))
        return rec

    stage = os.path.join(work, "stage")
    os.makedirs(stage)
    tools = SRV.tools_dir
    if not os.path.exists(os.path.join(tools, "busybox")):
        rec["error"] = "no static busybox at %s/busybox (--tools-dir; install_runsc.sh fetches one)" % tools
        return rec
    bid = "bld-" + uuid.uuid4().hex[:16]
    d = os.path.join(work, "bsbx")
    os.makedirs(d)
    cpus = SRV.pick_cpus(SRV.a.build_cpu, SRV.build_cpus if SRV.sandboxes else SRV.all_cpus)  # all while none runs
    deadline = now() + SRV.a.build_timeout
    enforce_d = os.path.join(SRV.sbx_root, bid)  # memenforce.py holds the build sandbox to --build-mem-gb
    sb = Sandbox(d, {"id": bid, "image_key": None, "rootfs": base, "env": builder.image_env(base), "workdir": "/",
                     "cpu": SRV.a.build_cpu, "memory": SRV.a.build_mem_gb, "disk_gb": SRV.a.build_disk_gb,
                     "cpus": cpus, "net_mode": SRV.a.net_mode,
                     "network_block_all": False, "created": now(),
                     "extra_mounts": [("/.sbx-tools", tools, True)]})
    BB = "/.sbx-tools/busybox"
    try:
        sb.start()
        if SRV.a.mem_limit == "on":
            os.makedirs(enforce_d, exist_ok=True)
            json.dump({"id": bid, "memory_gb": SRV.a.build_mem_gb, "state_dir": sb.state_dir, "runsc": sb.R(),
                       "cid": sb.cid}, open(os.path.join(enforce_d, "enforce.json"), "w"))
        sb.apply_owners(sorted([u, g, md, p] for p, (u, g, md) in owners.items()), chown=(BB, "chown"))
        rec["base_owners_applied"] = sb.meta.get("owners_applied")

        def full_env():
            e = builder.image_env(base)
            if SRV.a.net_mode == "egress":
                e.update(egress_env())
            e.update(args)
            e.update(benv)
            e.setdefault("DEBIAN_FRONTEND", "noninteractive")
            return e

        def as_user():
            if not user:
                return None
            name, _, grp = user.partition(":")
            if name.isdigit() and (not grp or grp.isdigit()):
                return name + (":" + grp if grp else "")
            q = sb.bexec([BB, "sh", "-c", 'echo "$(%s id -u "$1"):$(%s id -g "$1")"' % (BB, BB), "sh", name])
            return q["out"].strip().splitlines()[-1] if q["rc"] == 0 else None

        for instr, rest in steps[1:]:
            if now() > deadline:
                rec["error"] = "build timed out: its steps took more than %.0f s (--build-timeout)" % SRV.a.build_timeout
                return rec
            st = {"instr": instr, "arg": rest[:200]}
            rec["steps"].append(st)
            s0 = now()
            if instr == "ARG":
                k, _, v = rest.partition("=")
                args[k.strip()] = v.strip().strip('"')
            elif instr == "ENV":
                b = full_env()
                for k, v in builder.split_kv(rest):
                    benv[k] = builder.sub_vars(v, b)
                    b[k] = benv[k]
            elif instr == "WORKDIR":
                wd = os.path.normpath(os.path.join(wd, builder.sub_vars(rest, full_env())))
                sb.bexec([BB, "mkdir", "-p", wd])
            elif instr == "USER":
                user = builder.sub_vars(rest, full_env())
            elif instr in ("COPY", "ADD"):
                toks = builder.shlex.split(rest)
                flags = [t for t in toks if t.startswith("--")]
                toks = [t for t in toks if not t.startswith("--")]
                if toks and toks[0].startswith("<<"):
                    rec["error"] = "unsupported: COPY heredoc"
                    return rec
                srcs, dst = toks[:-1], builder.sub_vars(toks[-1], full_env())
                dst_abs = dst if dst.startswith("/") else os.path.join(wd, dst)
                frm = [f.split("=", 1)[1] for f in flags if f.startswith("--from=")]
                chown = [f.split("=", 1)[1] for f in flags if f.startswith("--chown=")]
                if frm:
                    fdir = os.path.join(cache_dir, "from", builder.hashlib.sha256(frm[0].encode()).hexdigest()[:16])
                    if not os.path.isdir(fdir):
                        os.makedirs(os.path.dirname(fdir), exist_ok=True)
                        tmpd = fdir + ".tmp%d-%s" % (os.getpid(), uuid.uuid4().hex[:6])
                        rr = builder.pull_image(frm[0], tmpd, blog)
                        if builder.ENV_OUTSIDE:  # only its files are used
                            rmtree(builder.env_dir(tmpd))
                        if rr["rc"] != 0:
                            rec["error"] = "COPY --from pull failed: " + rr["out"][-1500:]
                            return rec
                        try:
                            os.rename(tmpd, fdir)
                        except OSError:
                            rmtree(tmpd)
                    srcs = [builder.inroot(fdir, x) for x in srcs]
                else:
                    expanded = []
                    for x in srcs:
                        g = sorted(builder.glob.glob(os.path.join(ctx, x)))
                        if not g:
                            rec["error"] = "COPY source missing from build context: " + x
                            return rec
                        expanded.extend(g)
                    srcs = expanded
                # where dst really is inside the image (symlinked dirs), and whether it is a directory there
                q = sb.bexec([BB, "sh", "-c", 'p=$(%s readlink -f "$1" 2>/dev/null || echo "$1"); '
                              '[ -d "$p" ] && echo "D $p" || echo "F $p"' % BB, "sh", dst_abs])
                kind, _, real = q["out"].strip().splitlines()[-1].partition(" ")
                dst_is_dir = dst.endswith("/") or len(srcs) > 1 or kind == "D"
                rmtree(stage)
                os.makedirs(stage)
                for x in srcs:
                    builder.copy_into(x, stage + real, dst_is_dir)
                # into the sandbox as a tar on the exec's stdin (files root:root, as Docker's COPY makes them)
                import io
                # Only the copied content goes in: no entry for `real` or its ancestors, so directories that already
                # exist in the image (/tmp, /usr/local, ...) keep their modes, as with Docker's COPY.
                skip = {real.rstrip("/") or "/"} if dst_is_dir else set()
                x = real
                while x not in ("/", ""):
                    x = os.path.dirname(x)
                    skip.add(x)
                buf = io.BytesIO()
                with tarfile.open(fileobj=buf, mode="w") as tw:
                    for dirpath, dirnames, filenames in os.walk(stage):
                        dirnames.sort()
                        for name in sorted(dirnames) + sorted(filenames):
                            full = os.path.join(dirpath, name)
                            arc = os.path.relpath(full, stage)
                            if "/" + arc in skip:
                                continue
                            ti = tw.gettarinfo(full, arcname=arc)
                            ti.uid = ti.gid = 0
                            ti.uname = ti.gname = "root"
                            if ti.isreg():
                                with open(full, "rb") as fh:
                                    tw.addfile(ti, fh)
                            else:
                                tw.addfile(ti)
                r = sb.bexec([BB, "tar", "-x", "-p", "-f", "-", "-C", "/"], input=buf.getvalue(), outfile=blog)
                if r["rc"] == 0 and chown:
                    tops = [os.path.join(real, os.path.basename(x)) for x in srcs] if dst_is_dir else [real]
                    r = sb.bexec([BB, "chown", "-R", chown[0]] + tops, outfile=blog)
                st["rc"] = r["rc"]
                if r["rc"] != 0:
                    rec["error"] = "%s failed: %s :: %s" % (instr, rest[:200], r["out"][-800:])
                    return rec
            elif instr == "RUN":
                cmd = rest
                if cmd.startswith("["):
                    argv = json.loads(cmd)
                elif re.match(r"<<-?\s*['\"]?(\w+)", cmd):
                    argv = ["/bin/sh", "-c", cmd.split("\n", 1)[1].rsplit("\n", 1)[0] if "\n" in cmd else ""]
                else:
                    argv = ["/bin/sh", "-c", cmd]
                with open(blog, "ab") as f:
                    f.write(("\n### RUN %s\n" % cmd[:500]).encode())
                r = sb.bexec(argv, env=full_env(), cwd=wd, user=as_user(), outfile=blog,
                             timeout=max(1, deadline - now()))
                st.update(rc=r["rc"], timeout=r["timeout"])
                if r["timeout"]:
                    rec["error"] = "build timed out in RUN %s: its steps took more than %.0f s (--build-timeout)" % (
                        cmd[:200], SRV.a.build_timeout)
                    return rec
                if r["rc"] != 0:
                    rec["error"] = "RUN failed (rc=%s): %s :: %s" % (r["rc"], cmd[:300], r["out"][-1500:])
                    return rec
            st["secs"] = round(now() - s0, 2)

        # export: every top-level entry except the kernel and tool mounts, numeric owners
        t0 = now()
        script = ('cd / && exec %s tar -cf - --numeric-owner $(%s ls -A / | %s grep -v -x -E '
                  '"proc|sys|dev|\\.sbx-tools")' % (BB, BB, BB))
        p = subprocess.Popen(sb.R("exec", "--cwd", "/", sb.cid, BB, "sh", "-c", script), stdin=subprocess.DEVNULL,
                             stdout=subprocess.PIPE, stderr=open(blog, "ab"), start_new_session=True)
        owners = {}

        class Tar(tarfile.TarFile):
            def chown(self, tarinfo, targetpath, numeric_owner):  # the host cannot hold these owners: recorded
                pass

            def makedev(self, tarinfo, targetpath):  # device nodes: runsc gives every sandbox its own /dev
                pass
        os.makedirs(rootfs)
        os.chmod(rootfs, 0o755)
        dirs = []
        with Tar.open(fileobj=p.stdout, mode="r|") as tf:
            for m in tf:
                name = builder.tar_name(m.name)
                if not name:
                    continue
                if (m.uid, m.gid) != (0, 0) or (m.mode & 0o7000 and not m.issym()):
                    owners["/" + name] = (m.uid, m.gid, m.mode & 0o7777)
                if m.isdir():  # mode and mtime set at the end: a 0555 dir would block its own children here
                    dirs.append((name, m.mode, m.mtime))
                    os.makedirs(os.path.join(rootfs, name), exist_ok=True)
                else:
                    tf.extract(m, rootfs, numeric_owner=True, **builder.EXTRACT_UNFILTERED)
        rc = p.wait()
        if rc != 0:
            rec["error"] = "export failed rc=%s" % rc
            return rec
        for x in ("proc", "sys", "dev"):
            os.makedirs(os.path.join(rootfs, x), exist_ok=True)
        for name, mode, mtime in sorted(dirs, key=lambda x: -x[0].count("/")):
            pth = os.path.join(rootfs, name)
            os.chmod(pth, mode)
            os.utime(pth, (mtime, mtime))
        rec["export_secs"] = round(now() - t0, 2)
        if builder.ENV_OUTSIDE:  # the base's ENV file was beside it, not in the exported tree
            shutil.copytree(builder.env_dir(base), builder.env_dir(rootfs))
    finally:
        rmtree(enforce_d)
        try:
            sb.destroy()
        except Exception:
            pass
        SRV.unpin(cpus)
        rmtree(base)
        if builder.ENV_OUTSIDE:
            rmtree(builder.env_dir(base))
    _write_env(rootfs, benv)
    rec.update(ok=True, env=benv, workdir=wd, user=user, owners=owners, path="gvisor-build",
               owners_file_bytes=_owned_bytes(rootfs, owners))
    return rec


def base_from_cache(ref, base, blog):
    """FROM `ref` as a copy of that image in this node's cache (ImageCache.prefetch_base put it there), with the
    owners and config recorded when it was pulled; None when it is not cached, and the caller pulls it.
    A copy, never hard links: gVisor passes each file's host link count through, so hard links into the cached image
    showed every file of the built image with 2 links inside the sandbox, where Docker shows 1, and a verifier that
    refuses hard-linked files (an anti-tampering check) rejected the whole image. cp --reflink=auto shares the blocks
    on a filesystem that can (XFS with reflink, btrfs) and copies them elsewhere."""
    images = getattr(SRV, "images", None)
    if images is None:
        return None
    key, meta = images.cached_base(ref)
    if key is None:
        return None
    t0 = now()
    src = images.rootfs(key)
    r = builder.run(["cp", "-a", "--reflink=auto", src, base], timeout=3600)
    if r["rc"] == 0 and builder.ENV_OUTSIDE:
        r = builder.run(["cp", "-a", builder.env_dir(src), builder.env_dir(base)], timeout=600)
    with open(blog, "ab") as f:
        f.write(("\n### FROM %s: cached image %s, copy rc=%s\n" % (ref, key, r["rc"])).encode())
    if r["rc"] != 0:
        rmtree(base)
        return None
    owners = {p: (u, g, md) for u, g, md, p in images.owners(key)}
    return {"rc": 0, "secs": round(now() - t0, 2), "uri": "cache:" + key, "out": "", "owners": owners,
            "config": meta.get("image_config") or {}}


def host_copy_only(steps):
    """True for a Dockerfile whose steps after FROM are ENV, ARG, WORKDIR, USER and plain COPY of build-context files
    (no RUN, ADD, --from, --chown, --chmod or heredoc): build_image applies those on the host, with no build sandbox
    and no export of the whole image, which for a multi-GB base (a separate verifier: FROM the evaluation image, COPY
    tests/) takes most of the build."""
    has_copy = False
    for instr, rest in steps[1:]:
        if instr == "COPY":
            if rest.lstrip().startswith("--") or "<<" in rest:
                return False
            has_copy = True
        elif instr not in ("ENV", "ARG", "WORKDIR", "USER"):
            return False
    return has_copy


def copy_on_host(base, ctx, rest, wd, env, owners):
    """One plain COPY into the rootfs `base`, as the build sandbox would do it: sources from the context (globs),
    the destination resolved inside the image (symlinked directories followed), files root:root (their owner records
    dropped), directories that already exist in the image keep their modes. -> error text or None."""
    toks = builder.shlex.split(rest)
    srcs, dst = toks[:-1], builder.sub_vars(toks[-1], env)
    dst_abs = dst if dst.startswith("/") else os.path.join(wd, dst)
    expanded = []
    for x in srcs:
        g = sorted(builder.glob.glob(os.path.join(ctx, x)))
        if not g:
            return "COPY source missing from build context: " + x
        expanded.extend(g)
    host_dst = builder.inroot(base, dst_abs)
    dst_is_dir = dst.endswith("/") or len(expanded) > 1 or os.path.isdir(host_dst)
    stage = base + ".stage"
    rmtree(stage)
    for x in expanded:
        builder.copy_into(x, os.path.join(stage, "c"), dst_is_dir)
    top = os.path.join(stage, "c")
    pairs = [(top, host_dst)] if not dst_is_dir else [(os.path.join(top, n), os.path.join(host_dst, n))
                                                      for n in sorted(os.listdir(top))]
    if dst_is_dir and not os.path.isdir(host_dst):
        os.makedirs(host_dst, mode=0o755)
    os.makedirs(os.path.dirname(host_dst.rstrip("/")) or "/", exist_ok=True)
    for s_top, d_top in pairs:
        items = [(s_top, d_top)]
        if os.path.isdir(s_top) and not os.path.islink(s_top):
            for dirpath, dirnames, filenames in os.walk(s_top):  # top-down: a directory before what it holds
                dirnames.sort()
                for n in sorted(dirnames) + sorted(filenames):
                    sp = os.path.join(dirpath, n)
                    items.append((sp, os.path.join(d_top, os.path.relpath(sp, s_top))))
        for sp, dp in items:
            if os.path.isdir(sp) and not os.path.islink(sp):
                if not os.path.isdir(dp) or os.path.islink(dp):  # an existing directory keeps its mode
                    if os.path.lexists(dp):
                        os.unlink(dp)
                    os.makedirs(dp)
                    os.chmod(dp, os.stat(sp).st_mode & 0o7777)
            else:
                if os.path.isdir(dp) and not os.path.islink(dp):
                    rmtree(dp)
                elif os.path.lexists(dp):
                    os.unlink(dp)  # a new file in its place, as COPY replaces it
                shutil.copy2(sp, dp, follow_symlinks=False)
            owners.pop("/" + os.path.relpath(dp, base), None)
    rmtree(stage)
    return None


def _write_env(rootfs, benv):
    envd = builder.env_dir(rootfs)
    os.makedirs(envd, exist_ok=True)
    try:  # a new file, not a write into the base's (it may share blocks with the cached image: base_from_cache)
        os.unlink(os.path.join(envd, "91-dockerfile-replay.sh"))
    except OSError:
        pass
    with open(os.path.join(envd, "91-dockerfile-replay.sh"), "w") as f:
        for k, v in benv.items():
            f.write("export %s=%s\n" % (k, builder.shlex.quote(v)))


def _owned_bytes(rootfs, owners):
    """Bytes of regular files among `owners`: what replaying their owners copies up into each sandbox."""
    tot = 0
    for pth in owners:
        try:
            st = os.lstat(rootfs + pth)
            if not os.path.isdir(rootfs + pth) and not os.path.islink(rootfs + pth):
                tot += st.st_size
        except OSError:
            pass
    return tot


# the PATH a container gets when its image sets none (Docker's default)
DEFAULT_PATH = "/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin"


def image_shell(rootfs, env):
    """The shell commands run under (exec_argv): bash when an executable bash is on the image's PATH (its ENV, else
    Docker's default) inside `rootfs`, symlinks followed inside it; else sh (Alpine, the docker:*-dind images)."""
    for d in ((env or {}).get("PATH") or DEFAULT_PATH).split(":"):
        if d.startswith("/"):
            p = builder.inroot(rootfs, d.rstrip("/") + "/bash")
            if os.path.isfile(p) and os.access(p, os.X_OK):
                return "bash"
    return "sh"


def disk_meta(img, disk_gb, reserve_mb):
    """A task sandbox's layer sizing (layer_mb). A hosted sandbox's disk quota counts only what the sandbox writes: a
    10 GiB sandbox shows 10 GiB free. Here the layer also takes the image's non-root files, which replaying their
    owners copies up at start (Sandbox.apply_owners; up to 218 MB in one image measured), so owned_mb adds their bytes,
    plus a page per entry for the layer's page rounding; disk_reserve_mb is the file API's reserve."""
    owned = int(img.get("owners_file_bytes") or 0) + 4096 * int(img.get("owners_n") or 0)
    return {"disk_gb": int(disk_gb), "owned_mb": (owned + (1 << 20) - 1) >> 20, "disk_reserve_mb": int(reserve_mb)}


def layer_mb(m):
    """MiB the sandbox's writable layer may hold (runsc --overlay2 size=): disk_gb, plus owned_mb and disk_reserve_mb
    (disk_meta) when the sandbox has them."""
    return int(m["disk_gb"]) * 1024 + int(m.get("owned_mb") or 0) + int(m.get("disk_reserve_mb") or 0)


# ---------------------------------------------------------------- server state

def runsc_has_admission(runsc):
    """Whether this runsc carries patches/memory-admission.patch (its global flags list --memory-admission-limit)."""
    try:
        r = subprocess.run([runsc, "flags"], capture_output=True, text=True, timeout=30)
        return "memory-admission-limit" in r.stdout + r.stderr
    except (OSError, subprocess.TimeoutExpired):
        return False


class Server:
    def __init__(self, a):
        self.a = a
        self.runsc = a.runsc
        # upstream release tarballs ship runsc with its helpers (sentry, runsc-netgofer) in gvisor-bin/ beside it
        self.netgofer = os.path.join(os.path.dirname(a.runsc), "gvisor-bin", "runsc-netgofer")
        self.tools_dir = a.tools_dir or os.path.join(os.path.dirname(a.runsc), "tools")
        self.resolv_conf = pick_resolv_conf(a.resolv_conf)
        if a.net_mode == "egress" and not a.resolv_conf:
            os.makedirs(a.job_dir, exist_ok=True)
            self.resolv_conf = os.path.join(a.job_dir, "resolv.conf")
            with open(self.resolv_conf, "w") as f:
                f.write(EGRESS_RESOLV_CONF)
        self.sock_dir = os.path.join(a.job_dir, "s")
        if len(self.sock_dir) > 80:  # room for "/s<16 hex>.sock" within the 107-byte Unix socket path limit
            import tempfile
            self.sock_dir = tempfile.mkdtemp(prefix="sbxd-")
        os.makedirs(self.sock_dir, mode=0o700, exist_ok=True)
        self.egress_sock = os.path.join(self.sock_dir, "egress.sock")
        if a.net_mode in ("private", "egress") and os.getuid() != 0:
            raise SystemExit("--net-mode private/egress needs the daemon run as root of a user namespace (unshare -Ur)")
        self.token = open(a.token_file).read().strip().encode()
        self.job = os.environ.get("SLURM_JOB_ID", "local%d" % os.getpid())
        self.node = socket.gethostname().split(".")[0]
        self.key = "j" + self.job
        self.job_dir = a.job_dir
        self.sbx_root = os.path.join(a.job_dir, "sbx")
        os.makedirs(self.sbx_root, exist_ok=True)
        self.images = ImageCache(a.images_dir, self.job, max_builds=a.max_builds, min_free_gb=a.min_free_gb,
                                 shared=a.shared_cache or None, shared_cap_gb=a.shared_cache_cap_gb)
        self.images.cap_gb = a.images_cap_gb
        self.images.live_keys = lambda: {sb.meta["image_key"] for sb in list(self.sandboxes.values())}
        self.mem_alloc = int(a.mem_gb * GB)
        self.reserve = int(a.reserve_gb * GB)
        allcpus = sorted(os.sched_getaffinity(0))
        # Image builds get their own slice of the job's cores (the last eighth, at least 4): a burst of cold builds
        # (RUN steps: apt, compilers) pinned onto the cores running sandboxes slowed their timing-sensitive commands
        # (tests with per-test time limits failed under 36 concurrent builds).
        nb = max(4, len(allcpus) // 8) if len(allcpus) >= 16 else 0
        self.build_cpus = allcpus[len(allcpus) - nb:] if nb else allcpus
        self.cpus = allcpus[:len(allcpus) - nb] if nb else allcpus
        self.all_cpus = allcpus
        self.visible_cpus = min(a.visible_cpus, len(allcpus))
        self.pins = collections.Counter({c: 0 for c in allcpus})
        self.gpu_devices, self.gpu_ctl = gpu.discover(a.gpus)
        self.gpu_free = list(self.gpu_devices)
        self.gpu_type = (a.gpu_type or gpu.query_type()) if self.gpu_devices else ""
        self.gpu_libs, self.gpu_tools = gpu.driver_files() if self.gpu_devices else ({}, {})
        self.nvproxy_flags = a.nvproxy_flags.split()
        self.admission = a.mem_limit == "on" and runsc_has_admission(a.runsc)
        self.lock = threading.Lock()
        self.sandboxes = {}
        self.starting = 0
        self.docker_starting_gb = 0  # docker_disk_gb of the docker creates in progress (_create's disk check)
        self.docker_stopping_bytes = 0  # checkpoint bytes reserved by docker stop() calls in progress
        self.requests = {}  # request_id -> sandbox id / Event while starting
        self.cg = job_cgroup_dir()
        self.cg_bytes = None
        self.charged_total = 0
        self.stats_path = os.path.join(a.job_dir, "sandbox-stats.jsonl")
        self.spec_template = self._spec_template()
        self.platform_resolved, self.platform_fallback = resolve_platform(
            self.runsc, a.platform, os.path.join(a.job_dir, "platform-probe"), a.net_mode == "host")
        self.counters = collections.Counter()
        self.warming = None    # prebuild progress while it runs: creates are refused (503) until it is done
        self.prebuilt = None
        self.draining = False  # SIGTERM: no new creates or commands; running commands get time to finish

    def _spec_template(self):
        d = os.path.join(self.job_dir, "spec-template")
        os.makedirs(d, exist_ok=True)
        cfg = os.path.join(d, "config.json")
        if os.path.exists(cfg):
            os.unlink(cfg)
        r = builder.run([self.runsc, "spec", "--bundle", d], timeout=60)
        if r["rc"] != 0:
            raise SystemExit("runsc spec failed: " + r["out"])
        return json.load(open(cfg))

    # capacity -------------------------------------------------------
    def used_bytes(self):
        return max(self.charged_total, self.cg_bytes or 0)

    def capacity(self):
        used = self.used_bytes()
        return {"mem_alloc_bytes": self.mem_alloc, "reserve_bytes": self.reserve, "charged_bytes": self.charged_total,
                "cgroup_nonfile_bytes": self.cg_bytes, "used_bytes": used,
                "free_bytes": self.mem_alloc - used - self.reserve - self.starting * SRV.a.start_reserve_mb * (1 << 20),
                "n_sandboxes": len(self.sandboxes), "starting": self.starting, "n_cpus": len(self.cpus),
                "n_stopped": sum(1 for sb in list(self.sandboxes.values()) if sb.meta.get("stopped")),
                "cpu_requested": sum(self.pins.values()),
                "gpus": len(self.gpu_devices), "gpus_free": len(self.gpu_free), "gpu_type": self.gpu_type,
                "max_sandboxes": self.a.max_sandboxes, "loadavg": open("/proc/loadavg").read().split()[:3],
                "warming": {k: v for k, v in self.warming.items() if k != "t0"} if self.warming else None,
                "prebuilt": self.prebuilt, "draining": self.draining, "platform": self.a.platform,
                "memory_admission": self.admission, "net_mode": self.a.net_mode,
                "docker": self.a.net_mode == "private",
                **({"docker_disk_%s_gb" % k: int(v * 10 // GB) / 10 for k, v in self.docker_disk().items()}
                   if self.a.net_mode == "private" else {}),
                "platform_resolved": self.platform_resolved, "platform_fallback": self.platform_fallback}

    def docker_disk(self):
        """/var/lib/docker space on this node, bytes: max, the largest docker_disk_gb a create could ever get here (the
        disk under the sandboxes less --min-free-gb, within --docker-disk-gb when set); avail, what a create can get
        now (free disk less --min-free-gb, less what the docker sandboxes running or starting may still grow by;
        within --docker-disk-gb less their caps when set). Never below 0."""
        st = os.statvfs(self.sbx_root)
        keep = self.a.min_free_gb * GB
        docker = [sb for sb in list(self.sandboxes.values()) if sb.meta.get("docker")]
        owed = self.docker_starting_gb * GB + sum(max(0, int(sb.meta["docker_disk_gb"]) * GB - sb.docker_disk_used())
                                                  for sb in docker)
        mx = st.f_blocks * st.f_frsize - keep
        avail = st.f_bavail * st.f_frsize - keep - owed - self.docker_stopping_bytes
        if self.a.docker_disk_gb:
            committed = (self.docker_starting_gb + sum(int(sb.meta["docker_disk_gb"]) for sb in docker)) * GB
            mx = min(mx, self.a.docker_disk_gb * GB)
            avail = min(avail, self.a.docker_disk_gb * GB - committed)
        return {"max": max(0, mx), "avail": max(0, avail)}

    def check_create(self, body):
        """The 400s a create gets before it takes a request_id, a slot or a queue place: types and combinations."""
        if "docker" in body and not isinstance(body["docker"], bool):
            raise ApiError(400, "docker must be true or false")
        for k in ("disk_gb", "docker_disk_gb"):
            v = body.get(k)
            if v is not None and (isinstance(v, bool) or not isinstance(v, int) or v <= 0):
                raise ApiError(400, "%s must be a positive integer (GiB)" % k)
        if body.get("docker"):
            if self.a.net_mode != "private":
                raise ApiError(400, "docker=true needs --net-mode private: this daemon runs --net-mode %s (host: the "
                                    "sandbox would share the node's network; egress: not supported, inner containers "
                                    "have no DNS and no proxy)" % self.a.net_mode)
            if body.get("network_block_all"):
                raise ApiError(400, "docker=true with network_block_all is not supported")
            if body.get("gpu"):
                raise ApiError(400, "docker=true with gpu is not supported")

    def pick_cpus(self, n, pool=None):
        pool = pool or self.cpus
        n = max(1, min(int(n), len(pool)))
        with self.lock:
            pick = sorted(pool, key=lambda c: (self.pins[c], c))[:n]
            for c in pick:
                self.pins[c] += 1
        return pick

    def unpin(self, cpus):
        with self.lock:
            for c in cpus or []:
                if self.pins[c] > 0:
                    self.pins[c] -= 1

    def pick_gpus(self, n, types):
        """n of this node's free GPUs, held by the caller until free_gpus. 503 when they are not here now."""
        if n <= 0:
            return []
        want = gpu.normalize_types(types)
        with self.lock:
            if not gpu.type_ok(self.gpu_type, want):
                raise ApiError(503, "no %s GPU here: this node has %s" % ("/".join(want), self.gpu_type or "no GPUs"))
            if len(self.gpu_free) < n:
                raise ApiError(503, "no capacity: %d GPUs asked, %d of %d free" % (
                    n, len(self.gpu_free), len(self.gpu_devices)))
            pick, self.gpu_free = self.gpu_free[:n], self.gpu_free[n:]
        return pick

    def free_gpus(self, gpus):
        with self.lock:
            for g in gpus or []:
                if g in self.gpu_devices and g not in self.gpu_free:
                    self.gpu_free.append(g)
            self.gpu_free.sort(key=lambda p: int(p.rsplit("nvidia", 1)[1]))

    # create ---------------------------------------------------------
    def create(self, body):
        body["_t_recv"] = now()  # when the request reached the daemon (create-path timing)
        self.check_create(body)
        rid = body.get("request_id")
        if rid:
            while True:
                with self.lock:
                    prev = self.requests.get(rid)
                    if prev is None:
                        self.requests[rid] = threading.Event()
                        break
                    if isinstance(prev, str) and prev not in self.sandboxes:
                        self.requests[rid] = threading.Event()
                        break
                if isinstance(prev, threading.Event):
                    prev.wait(1800)
                    continue
                if isinstance(prev, str) and prev in self.sandboxes:
                    return dict(self.sandboxes[prev].describe(), replayed=True)
                if isinstance(prev, dict):  # the first attempt failed: report the same error
                    raise ApiError(prev["code"], prev["error"])
        try:
            out = self._create(body)
            if rid:
                with self.lock:
                    ev = self.requests.get(rid)
                    self.requests[rid] = out["id"]
                if isinstance(ev, threading.Event):
                    ev.set()
            return out
        except ApiError as e:
            if rid:
                with self.lock:
                    ev = self.requests.get(rid)
                    if e.code == 503:
                        self.requests.pop(rid, None)  # capacity refusals are retried elsewhere, never replayed
                    else:
                        self.requests[rid] = {"code": e.code, "error": str(e)}
                if isinstance(ev, threading.Event):
                    ev.set()
            raise
        except BaseException:  # anything else: the request_id is released, never left waiting on for 1800 s
            if rid:
                with self.lock:
                    ev = self.requests.pop(rid, None)
                if isinstance(ev, threading.Event):
                    ev.set()
            raise

    def _create(self, body):
        if not body.get("image") and not body.get("dockerfile"):
            raise ApiError(400, "need image or dockerfile")
        if self.warming:
            raise ApiError(503, "node warming: prebuild %d/%d images" % (self.warming["done"], self.warming["total"]))
        if self.draining:
            raise ApiError(503, "daemon restarting")
        cpu = int(body.get("cpu") or 1)
        mem = int(body.get("memory") or 2)
        disk = int(body.get("disk_gb") or 10)
        docker = bool(body.get("docker"))
        docker_gb = int(body.get("docker_disk_gb") or disk) if docker else 0
        with self.lock:
            if docker:
                # /var/lib/docker's filestore grows on the node's disk up to docker_gb (docker_disk): more than this node
                # could ever give is a 400 (the gateway sends it elsewhere first), more than it can give now a 503
                dd = self.docker_disk()
                if docker_gb * GB > dd["max"]:
                    raise ApiError(400, "docker_disk_gb %d is more than this node can give (%.1f GB: its disk under %s "
                                        "less --min-free-gb%s)" % (docker_gb, dd["max"] / GB, self.sbx_root,
                                                                   ", within --docker-disk-gb" if self.a.docker_disk_gb
                                                                   else ""))
                if docker_gb * GB > dd["avail"]:
                    raise ApiError(503, "no disk: docker_disk_gb %d asked, %.1f GB available for /var/lib/docker" % (
                        docker_gb, dd["avail"] / GB))
            cap = self.capacity()
            if len(self.sandboxes) + self.starting >= self.a.max_sandboxes:
                raise ApiError(503, "no capacity: %d sandboxes (max %d)" % (len(self.sandboxes), self.a.max_sandboxes))
            if cap["free_bytes"] < self.a.start_reserve_mb * (1 << 20):
                raise ApiError(503, "no capacity: memory charged %.1f GB + reserve %.1f GB of %.1f GB" % (
                    cap["used_bytes"] / GB, self.reserve / GB, self.mem_alloc / GB))
            self.starting += 1
            self.docker_starting_gb += docker_gb
        t0 = now()
        cpus = None
        gpus = []
        sb = None
        try:
            gpus = self.pick_gpus(int(body.get("gpu") or 0), body.get("gpu_type"))
            key, img, built = self.images.get(body)
            build_secs = round(now() - t0, 2)
            sid = "%s-%s" % (self.key, uuid.uuid4().hex[:16])
            d = os.path.join(self.sbx_root, sid)
            os.makedirs(d)
            env = dict(img["env"])
            if self.a.net_mode == "egress" and not body.get("network_block_all"):
                env.update(egress_env())
            # A cpu < min_cores sandbox gets up to min_cores cores, more than a cgroup cpu.max quota would allow. A
            # time quota instead (SIGSTOP/SIGCONT of the sentry and its systrap stubs) crashed 3 of 15 fresh
            # sandboxes: a stop during systrap's ptrace attach to a new stub panics the sentry ("Unknown syscall 56
            # error: unable to attach"); runsc's own CPU limits need a cgroup it creates (docs/design.md, "CPU").
            cpus = self.pick_cpus(max(cpu, self.a.min_cores))
            root = self.images.rootfs(key)
            meta = {"id": sid, "image_key": key, "image": body.get("image"), "env": env,
                    "shell": image_shell(root, img["env"]),
                    "workdir": body.get("workdir") or start_dir(img, body.get("dockerfile"), root),
                    "labels": body.get("labels") or {},
                    "cpu": cpu, "memory": mem, "cpus": cpus,
                    **disk_meta(img, disk, self.a.disk_reserve_mb),
                    "gpus": gpus, "gpu_type": self.gpu_type if gpus else None,
                    "shm_mb": int(body.get("shm_mb") or 0) or None,
                    "network_block_all": bool(body.get("network_block_all")), "net_mode": self.a.net_mode,
                    "docker": docker, "docker_disk_gb": docker_gb or None,
                    "idle_ttl_sec": float(body.get("idle_ttl_sec") or self.a.idle_ttl),
                    "ttl_sec": float(body.get("ttl_sec") or 0), "created": now()}
            sb = Sandbox(d, meta)
            self.images.mark(key, sid, True)
            self.images.publish_soon()
            sb.save()
            t1 = now()
            sb.start()
            sb.write_enforce_spec()
            start_secs = round(now() - t1, 2)
            with self.lock:
                self.sandboxes[sid] = sb
            self.counters["created"] += 1
            LOG("create", id=sid, image_key=key, built=built, build_secs=build_secs, start_secs=start_secs, cpus=cpus,
                recv=round(body.get("_t_recv", t0), 3), queued_secs=round(t0 - body.get("_t_recv", t0), 3),
                prestart_secs=round(t1 - t0 - build_secs, 3), phases=sb.phases, labels=meta["labels"])
            return dict(sb.describe(), build_secs=build_secs, start_secs=start_secs, cached=not built,
                        create_secs=round(now() - t0, 2))
        except ApiError as e:
            self.counters["create_failed"] += 1
            LOG("create_failed", code=e.code, error=str(e)[:400])
            if sb is not None:  # it may have started before failing: kill it, then remove its dir
                try:
                    sb.destroy()
                except Exception:
                    rmtree(sb.d)
                self.images.mark(sb.meta["image_key"], sb.id, False)
            self.unpin(cpus)
            self.free_gpus(gpus)
            raise
        except Exception as e:
            self.counters["create_failed"] += 1
            LOG("create_failed", error=traceback.format_exc()[-800:])
            if sb is not None:
                try:
                    sb.destroy()
                except Exception:
                    pass
                self.images.mark(sb.meta["image_key"], sb.id, False)
            self.unpin(cpus)
            self.free_gpus(gpus)
            raise ApiError(500, "create failed: %r" % e)
        finally:
            with self.lock:
                self.starting -= 1
                self.docker_starting_gb -= docker_gb

    def delete(self, sid, reason="api"):
        with self.lock:
            sb = self.sandboxes.pop(sid, None)
        if sb is None:
            return False
        sb.destroy()
        self.unpin(sb.meta.get("cpus"))
        self.free_gpus(sb.meta.get("gpus"))
        self.images.mark(sb.meta["image_key"], sid, False)
        rec = dict(sb.describe(), deleted=now(), reason=reason, life_secs=round(now() - sb.meta["created"], 1))
        with open(self.stats_path, "a") as f:
            f.write(json.dumps(rec) + "\n")
        self.counters["deleted_" + reason] += 1
        LOG("delete", id=sid, reason=reason, life=rec["life_secs"], mem_avg_mb=round(rec["mem_avg_bytes"] / 2**20),
            mem_peak_mb=round(rec["mem_peak_bytes"] / 2**20), enforced_peak_mb=round(sb.mem_enforced_peak / 2**20),
            oom_kills=sb.oom_kills)
        return True

    def stop(self, sid):
        """Checkpoint a sandbox and end its processes, keeping its files (Sandbox.checkpoint_stop); its cores are
        released. A no-op for a sandbox already stopped."""
        sb = self.get(sid)
        if sb.meta.get("gpus"):
            raise ApiError(409, "a GPU sandbox cannot be stopped: gVisor's checkpoint does not cover nvproxy")
        with sb.lock:
            if not sb.meta.get("stopped"):
                reserved = 0
                if sb.meta.get("docker"):
                    # the checkpoint holds the sandbox's memory and what /var/lib/docker holds, written while the
                    # filestore still exists: refused while the disk cannot hold that and 1 GiB more (accounting for
                    # concurrent docker stops in progress)
                    need = sb.mem_bytes + sb.docker_disk_used() + GB
                    with self.lock:
                        st = os.statvfs(sb.d)
                        free = st.f_bavail * st.f_frsize - self.docker_stopping_bytes
                        if free < need:
                            raise ApiError(503, "no disk for the checkpoint: about %.1f GB needed, %.1f GB free" % (
                                need / GB, max(0, free) / GB))
                        self.docker_stopping_bytes += need
                        reserved = need
                try:
                    sb.checkpoint_stop()
                    self.unpin(sb.meta.get("cpus"))
                    sb.meta["cpus"] = []
                    sb.save()
                    self.counters["stopped"] += 1
                    LOG("stop_sandbox", id=sid)
                finally:
                    if reserved:
                        with self.lock:
                            self.docker_stopping_bytes -= reserved
        return sb.describe()

    def start(self, sid):
        """Restore a stopped sandbox on newly picked cores (Sandbox.restore_start). A no-op for a running one."""
        sb = self.get(sid)
        with sb.lock:
            if sb.meta.get("stopped"):
                cpus = self.pick_cpus(max(int(sb.meta["cpu"]), self.a.min_cores))
                sb.meta["cpus"] = cpus
                try:
                    sb.restore_start()
                except Exception:
                    self.unpin(cpus)
                    sb.meta["cpus"] = []
                    raise
                self.counters["started"] += 1
                LOG("start_sandbox", id=sid)
        return sb.describe()

    def get(self, sid):
        sb = self.sandboxes.get(sid)
        if sb is None:
            raise ApiError(404, "sandbox %s not found" % sid)
        if sb.lost:
            raise ApiError(410, "sandbox %s lost: %s" % (sid, sb.lost))
        sb.last_active = now()
        return sb

    # background -----------------------------------------------------
    def adopt(self):
        """On (re)start: sandboxes this job left running are adopted; anything else under sbx/ is removed."""
        for name in sorted(os.listdir(self.sbx_root)):
            d = os.path.join(self.sbx_root, name)
            try:
                meta = json.load(open(os.path.join(d, "meta.json")))
                sb = Sandbox(d, meta)
                if meta.get("stopped") and os.path.isdir(os.path.join(d, "ckpt")):
                    sb.last_active = now()
                    with self.lock:
                        self.sandboxes[sb.id] = sb
                    LOG("adopt", id=sb.id, stopped=True)
                    continue
                if sb.alive():
                    sb.last_active = now()
                    with self.lock:
                        self.sandboxes[sb.id] = sb
                        for c in meta.get("cpus") or []:
                            self.pins[c] += 1
                        self.gpu_free = [g for g in self.gpu_free if g not in (meta.get("gpus") or [])]
                    if not os.path.exists(os.path.join(d, "enforce.json")):
                        sb.write_enforce_spec()
                    LOG("adopt", id=sb.id)
                    continue
                sb.destroy()
                self.images.mark(meta["image_key"], sb.id, False)
                LOG("adopt_cleanup", id=name, reason="not running")
            except Exception as e:
                LOG("adopt_cleanup", id=name, reason=repr(e))
                rmtree(d)

    @staticmethod
    def locate_memfd(sb, cmd, procs):
        """Find the sandbox's sentry (runsc-sandbox among its runsc processes `procs`) and its memory files."""
        if sb.sentry_pid is None or sb.sentry_pid not in cmd:
            sb.sentry_pid, sb.memfd = None, None
            for pid, c in procs:
                if c.startswith("runsc-sandbox"):
                    sb.sentry_pid = pid
        if sb.sentry_pid and sb.memfd is None:
            try:  # runsc-memory (application memory, page cache, tmpfs) and systrap-memory (stubs)
                sb.memfd = ["/proc/%d/fd/%s" % (sb.sentry_pid, fd)
                            for fd in os.listdir("/proc/%d/fd" % sb.sentry_pid)
                            if os.readlink("/proc/%d/fd/%s" % (sb.sentry_pid, fd)).startswith(
                                ("/memfd:runsc-memory", "/memfd:systrap-memory"))] or None
            except OSError:
                pass

    def write_samples(self, t):
        """Every 30 s, per live sandbox, one line in <job dir>/samples.jsonl: its charged memory (as the sampler
        measures it) and the CPU seconds so far of its sentry and descendants (the systrap stubs run the
        application; the same walk as narrow_cpus). Kept with the job's other traces (copy_traces.sh)."""
        hz = float(os.sysconf("SC_CLK_TCK"))
        lines = []
        for sb in list(self.sandboxes.values()):
            ticks, todo, seen = 0, [sb.sentry_pid] if sb.sentry_pid else [], set()
            while todo:
                pid = todo.pop()
                if pid in seen:
                    continue
                seen.add(pid)
                try:
                    f = open("/proc/%d/stat" % pid).read()
                    f = f[f.rindex(")") + 2:].split()
                    ticks += int(f[11]) + int(f[12])
                    for tid in os.listdir("/proc/%d/task" % pid):
                        todo.extend(int(c) for c in open("/proc/%d/task/%s/children" % (pid, tid)).read().split())
                except (OSError, ValueError, IndexError):
                    pass
            sb.read_enforce_state()
            lines.append(json.dumps({"t": round(t, 1), "id": sb.id, "mem_bytes": sb.mem_bytes,
                                     "cpu_secs": round(ticks / hz, 2), "procs": len(seen),
                                     "oom_kills": sb.oom_kills}))
        if lines:
            try:
                with open(os.path.join(self.job_dir, "samples.jsonl"), "a") as f:
                    f.write("\n".join(lines) + "\n")
            except OSError:
                pass

    def sampler(self):
        """Every few seconds: each sandbox's charged memory = committed bytes of its sentry memory files (st_blocks of
        /memfd:runsc-memory: application memory, page cache and tmpfs of the sandbox as the host is charged for them;
        and /memfd:systrap-memory)
        plus the anonymous RSS of its runsc processes (sentry Go heap, gofer, exec clients). Not summed PSS/RSS.
        Thread (THREADS "sampler"): a failed pass is logged at most once a minute and the next one waits longer
        (THREADS.backoff)."""
        while True:
            t = now()
            clean = True
            try:
                cmd = proc_cmdlines()
                by_root = collections.defaultdict(list)
                for pid, c in cmd.items():
                    m = re.search(r"--root=(\S+)", c)
                    if m:
                        by_root[m.group(1)].append((pid, c))
                total = 0
                for sb in list(self.sandboxes.values()):
                    procs = by_root.get(sb.state_dir, [])
                    self.locate_memfd(sb, cmd, procs)
                    memfd = 0
                    for fdp in sb.memfd or ():
                        try:
                            memfd += os.stat(fdp).st_blocks * 512
                        except OSError:
                            sb.memfd = None
                    anon = sum(rss_anon_kb(pid) for pid, _ in procs) * 1024 + \
                        sum(rss_anon_kb(pid) for pid in sb.helper_pids() if pid in cmd) * 1024
                    b = memfd + anon
                    sb.mem_bytes = b
                    sb.mem_peak = max(sb.mem_peak, b)
                    if sb.mem_last_t is not None:
                        sb.mem_integral += b * (t - sb.mem_last_t)
                    else:
                        sb.mem_t0 = t
                    sb.mem_last_t = t
                    total += b
                self.charged_total = total
                if t - getattr(self, "_t_samples", 0) >= 30:
                    self._t_samples = t
                    self.write_samples(t)
                self.cg_bytes = cgroup_nonfile_bytes(self.cg)
            except Exception:
                clean = False
                THREADS.error("sampler", "pass")
            THREADS.done("sampler", clean)
            time.sleep(max(0.5, self.a.sample_sec - (now() - t)) + THREADS.backoff("sampler"))

    def admission_bytes(self, memory_gb):
        """The sentry limit for a sandbox of memory_gb: the limit memenforce.py holds it to (declared memory x the
        factor in force) less the rest charge it adds, so both count the same bytes; 0 (off) while the limit is off."""
        try:
            v = open(os.path.join(self.job_dir, "mem_limit")).read().strip()
            factor = None if v == "off" else float(v)
        except (OSError, ValueError):
            factor = self.a.mem_limit_factor
        if factor is None:
            return 0
        return max(0, int(float(memory_gb) * (1 << 30) * factor) - int(self.a.mem_rest_charge_mb * (1 << 20)))

    def run_enforcer(self):
        """memenforce.py, the per-sandbox memory limit, as its own process (a thread here was starved by the daemon's
        load, see that file), restarted if it exits; started from here so it shares this daemon's user namespace.
        Thread (THREADS "enforcer"): a failure to start it, or a child that exits within 30 s, waits longer before the
        next start (THREADS.backoff); /v1/health shows the running child's pid."""
        args = ["--factor", str(self.a.mem_limit_factor), "--rest-charge-mb", str(self.a.mem_rest_charge_mb)] + \
            (["--off"] if self.a.mem_limit == "off" else []) + (["--admission"] if self.admission else [])
        log = os.path.join(self.job_dir, "memenforce.jsonl")
        script = os.path.join(os.path.dirname(os.path.abspath(__file__)), "memenforce.py")
        while True:
            t0 = now()
            try:
                with open(os.path.join(self.job_dir, "memenforce.err"), "ab") as err:
                    p = subprocess.Popen([sys.executable, "-I", script, "--job-dir", self.job_dir, "--log", log] + args,
                                         stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=err)
                THREADS.note("enforcer", child_pid=p.pid, child_started=round(t0, 1))
                rc = p.wait()
                THREADS.note("enforcer", child_pid=None, last_exit_rc=rc)
                LOG("enforcer_exit", rc=rc, secs=round(now() - t0, 1))
                THREADS.done("enforcer", now() - t0 >= 30)
            except Exception:
                THREADS.error("enforcer", "start")
                THREADS.done("enforcer", False)
            time.sleep(2 + THREADS.backoff("enforcer"))

    def run_egress(self):
        """egressproxy.py (--net-mode egress), restarted if it exits; its log is <job dir>/egress.jsonl. Thread (THREADS
        "egress"), backing off as run_enforcer does."""
        script = os.path.join(os.path.dirname(os.path.abspath(__file__)), "egressproxy.py")
        while True:
            t0 = now()
            try:
                with open(os.path.join(self.job_dir, "egress.err"), "ab") as err:
                    p = subprocess.Popen([sys.executable, "-I", script, "--socket", self.egress_sock,
                                          "--allow", self.a.egress_allow, "--ports", self.a.egress_ports,
                                          "--log", os.path.join(self.job_dir, "egress.jsonl")],
                                         stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=err,
                                         preexec_fn=die_with_parent)
                THREADS.note("egress", child_pid=p.pid, child_started=round(t0, 1))
                rc = p.wait()
                THREADS.note("egress", child_pid=None, last_exit_rc=rc)
                LOG("egress_proxy_exit", rc=rc, secs=round(now() - t0, 1))
                THREADS.done("egress", now() - t0 >= 30)
            except Exception:
                THREADS.error("egress", "start")
                THREADS.done("egress", False)
            time.sleep(2 + THREADS.backoff("egress"))

    REAPER_SEC = 10

    def reaper(self):
        """Thread (THREADS "reaper"), every REAPER_SEC: each sandbox's ttl, idle_ttl, stopped_ttl and loss; and every
        sixth pass the image in-use list, each sandbox's meta.json and the `status` line, every sixtieth the shared
        cache's cap. Each of those steps and each sandbox runs in its own try, so a failure (ENOSPC while the job or
        log filesystem is full, one bad record) is logged at most once a minute per step and every other step and
        sandbox still runs; the fixed period is its backoff."""
        n = 0
        while True:
            time.sleep(self.REAPER_SEC)
            n += 1
            clean = True
            if n % 6 == 0:
                clean &= THREADS.guard("reaper", "publish_inuse", self.images.publish_inuse)
            if n % 60 == 0:
                clean &= THREADS.guard("reaper", "enforce_cap", self.images.enforce_cap)
            for sb in list(self.sandboxes.values()):
                if sb.deleted:  # deleted since the snapshot above; a dead process here is the delete, not a loss
                    continue
                clean &= THREADS.guard("reaper", "sandbox", self.reap_one, sb, n, id=sb.id)
            if n % 6 == 0:
                clean &= THREADS.guard("reaper", "status", self.log_status)
            THREADS.done("reaper", clean)

    def reap_one(self, sb, n):
        idle = now() - sb.last_active
        reason = None
        if sb.meta.get("stopped"):  # no processes to judge; kept until --stopped-ttl
            if now() - sb.meta["stopped"] > self.a.stopped_ttl:
                self.delete(sb.id, "stopped_ttl")
            return
        if sb.running_execs == 0 and idle > sb.meta["idle_ttl_sec"]:
            reason = "idle_ttl"
        elif sb.meta["ttl_sec"] and now() - sb.meta["created"] > sb.meta["ttl_sec"]:
            reason = "ttl"
        elif sb.lost and idle > 600:
            reason = "lost"
        elif n % 6 == 0 and sb.sentry_pid is None and not sb.alive():
            sb.read_enforce_state()
            sb.lost = sb.lost or "sandbox process gone"
            LOG("sandbox_lost", id=sb.id)
        if reason:
            self.delete(sb.id, reason)
        elif n % 6 == 0:
            sb.save()

    def log_status(self):
        c = self.capacity()
        LOG("status", n=c["n_sandboxes"], starting=c["starting"], charged_gb=round(c["charged_bytes"] / GB, 2),
            cgroup_gb=round((c["cgroup_nonfile_bytes"] or 0) / GB, 2), free_gb=round(c["free_bytes"] / GB, 1),
            load=c["loadavg"][0], counters=dict(self.counters))


# ---------------------------------------------------------------- HTTP

class Handler(http.server.BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"
    # headers and body go out in two writes; with Nagle on, the body waits for the delayed ACK of the headers (~40 ms
    # per response, measured as the p90 of every exec's transport time before this was set)
    disable_nagle_algorithm = True

    def log_message(self, fmt, *a):
        pass

    def _send(self, code, obj=None, raw=None, ctype="application/json"):
        body = raw if raw is not None else json.dumps(obj).encode()
        self.send_response(code)
        self.send_header("Content-Type", ctype)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def _body(self):
        n = int(self.headers.get("Content-Length") or 0)
        return self.rfile.read(n) if n else b""

    def _auth(self):
        h = self.headers.get("Authorization", "")
        return h.startswith("Bearer ") and hmac.compare_digest(h[7:].strip().encode(), SRV.token)

    def _dispatch(self, method):
        try:
            if not self._auth():
                self._body()
                return self._send(401, {"error": "unauthorized"})
            u = urllib.parse.urlparse(self.path)
            q = dict(urllib.parse.parse_qsl(u.query))
            parts = [p for p in u.path.split("/") if p]
            body = self._body()
            res = route(method, parts, q, body)
            if isinstance(res, tuple):
                return self._send(200, raw=res[0], ctype=res[1])
            return self._send(200, res)
        except ApiError as e:
            return self._send(e.code, {"error": str(e)})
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


def label_match(sb, sel):
    if not sel:
        return True
    k, _, v = sel.partition("=")
    return (sb.meta.get("labels") or {}).get(k) == v


def wait_exec(sb, st, wait):
    st.ev.wait(max(0.0, min(float(wait), 60.0)))
    if st.ev.is_set():
        st.fetched_at = now()
        if st.result.get("lost"):
            raise ApiError(410, "sandbox %s lost: %s" % (sb.id, st.result["lost"]))
        return dict(st.result, exec_id=st.exec_id)
    return {"done": False, "exec_id": st.exec_id}


def route(method, parts, q, body):
    if parts[:1] != ["v1"]:
        raise ApiError(404, "no such path")
    p = parts[1:]
    if p == ["health"] and method == "GET":
        # set_id: --set-id, the group of pilots this daemon belongs to (null for none), for a gateway or scheduler
        # that keeps a group's sandboxes on its own pilots; image_key_extra: --image-key-extra, so the gateway's
        # image keys match this node's; threads: each background thread's liveness (Threads.report)
        return dict(SRV.capacity(), node=SRV.node, job=SRV.job, key=SRV.key, time=now(), arch=builder.ARCH, env_outside=builder.ENV_OUTSIDE,
                    set_id=SRV.a.set_id or None, image_key_extra=IMAGE_KEY_EXTRA or None, threads=THREADS.report(),
                    images=sorted(k for k in os.listdir(SRV.images.root)
                                  if len(k) == 32 and os.path.exists(os.path.join(SRV.images.root, k, "meta.json"))))
    if p == ["prebuild"] and method == "POST":
        b = json.loads(body or b"{}")
        if SRV.warming:
            raise ApiError(409, "a prebuild is already running")
        SRV.warming = {"total": 0, "done": 0}
        threading.Thread(target=SRV.images.prebuild, args=(b["path"], int(b.get("workers") or SRV.a.max_builds)),
                         daemon=True).start()
        return {"started": True, "path": b["path"]}
    if p == ["stats"] and method == "GET":
        return {"sandboxes": [sb.describe() for sb in SRV.sandboxes.values()], "capacity": SRV.capacity()}
    if p == ["sandboxes"]:
        if method == "POST":
            return SRV.create(json.loads(body or b"{}"))
        if method == "GET":
            return {"sandboxes": [sb.describe() for sb in SRV.sandboxes.values() if label_match(sb, q.get("label"))]}
        if method == "DELETE":
            if not q.get("label"):
                raise ApiError(400, "label=k=v required")
            ids = [sb.id for sb in list(SRV.sandboxes.values()) if label_match(sb, q["label"])]
            for i in ids:
                SRV.delete(i, "label")
            return {"deleted": ids}
    if len(p) >= 2 and p[0] == "sandboxes":
        sid = p[1]
        if len(p) == 2 and method == "DELETE":
            sb = SRV.sandboxes.get(sid)
            was_stopped = bool(sb and sb.meta.get("stopped"))
            return {"deleted": SRV.delete(sid, "api"), "stopped": was_stopped}
        sb = SRV.get(sid)
        if len(p) == 2 and method == "GET":
            return sb.describe()
        if p[2:] == ["stop"] and method == "POST":
            return SRV.stop(sid)
        if p[2:] == ["start"] and method == "POST":
            return SRV.start(sid)
        if sb.meta.get("stopped") and p[2:]:
            raise ApiError(409, "sandbox %s is stopped: start it first" % sid)
        if p[2:] == ["heartbeat"]:
            return {"ok": True}
        if p[2:] == ["exec"] and method == "POST":
            b = json.loads(body)
            timeout = int(b.get("timeout") or 120)
            if timeout <= 0:
                raise ApiError(400, "timeout must be positive")
            eid = b.get("exec_id") or uuid.uuid4().hex
            if SRV.draining and eid not in sb.execs:
                raise ApiError(503, "daemon restarting: resend this command")  # the client retries the same exec_id
            st = sb.start_exec(eid, b["cmd"], b.get("user") or "root", b.get("env") or None, timeout)
            return wait_exec(sb, st, b.get("wait", 20))
        if len(p) == 4 and p[2] == "exec" and method == "GET":
            st = sb.execs.get(p[3])
            if st is None:
                raise ApiError(404, "exec %s unknown" % p[3])
            return wait_exec(sb, st, q.get("wait", 20))
        if p[2:] == ["file"]:
            path = q.get("path")
            if not path or not path.startswith("/"):
                raise ApiError(400, "absolute path required")
            if method == "PUT":
                sb.put_file(path, body, q.get("user") or "root")
                return {"ok": True, "bytes": len(body)}
            if method == "GET":
                return (sb.get_file(path), "application/octet-stream")
    raise ApiError(404, "no such path")


class ThreadingServer(socketserver.ThreadingMixIn, http.server.HTTPServer):
    daemon_threads = True
    allow_reuse_address = True
    request_queue_size = 256


SRV = None


def platform_flags(platform, gpus):
    """runsc's --platform for a sandbox under the daemon's --platform. A GPU sandbox runs on systrap even under kvm:
    gVisor's nvproxy is not reliable on kvm (gVisor's GPU guide), and `auto` skips kvm for GPU sandboxes itself."""
    if platform == "kvm" and gpus:
        platform = "systrap"
    return ["--platform=" + platform]


def check_platform(platform, kvm_dev="/dev/kvm"):
    """--platform kvm needs /dev/kvm open for reading and writing by the daemon's user; fail at start, not per create."""
    if platform == "kvm" and not os.access(kvm_dev, os.R_OK | os.W_OK):
        raise SystemExit("--platform kvm: %s is missing or not read-write for this user (use systrap or auto)" % kvm_dev)


# runsc's own record of what --platform=auto picked (runsc/autoplatform), e.g. `--platform=auto chose "systrap" with
# device "" (in VM: false, NVIDIA GPU: false, skipped: [kvm: open /dev/kvm: no such file or directory])`
AUTO_CHOSE_RE = re.compile(r'--platform=auto chose "([^"]+)" with device "[^"]*" \((.*)\)\s*$', re.M)


def resolve_platform(runsc, platform, root, rootless=False):
    """(platform the daemon's CPU sandboxes run on, why auto fell back from kvm or ""). For systrap and kvm that is the
    flag itself. For auto it is runsc's own choice: gVisor resolves auto in every runsc call by the same rules (kvm
    unless the host is a VM or /dev/kvm does not open read-write for this user, else systrap), so one `runsc list` run
    here, as the daemon's user and in its namespace, logs the choice every sandbox's runsc makes. (None, reason) when
    runsc does not say: a runsc without auto, or one whose log line changed."""
    if platform != "auto":
        return platform, ""
    os.makedirs(root, exist_ok=True)
    try:
        r = subprocess.run([runsc] + (["--rootless"] if rootless else []) +
                           ["--alsologtostderr", "--platform=auto", "--root=" + root, "list"],
                           stdin=subprocess.DEVNULL, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, timeout=60)
        out, rc = r.stdout.decode("utf-8", "replace"), r.returncode
    except (OSError, subprocess.TimeoutExpired) as e:
        return None, "runsc --platform=auto list failed: %s" % e
    m = AUTO_CHOSE_RE.search(out)
    if not m:
        return None, "runsc did not report its --platform=auto choice (rc %s): %s" % (rc, out.strip()[-300:])
    skipped = re.search(r"skipped: \[(.*)\]$", m.group(2))
    return m.group(1), skipped.group(1) if skipped else ""


def main():
    global SRV, LOG, IMAGE_KEY_EXTRA
    ap = argparse.ArgumentParser()
    ap.add_argument("--port", type=int, required=True)
    ap.add_argument("--bind", default="127.0.0.1")
    ap.add_argument("--job-dir", required=True)
    ap.add_argument("--images-dir", required=True)
    ap.add_argument("--runsc", required=True)
    ap.add_argument("--token-file", required=True)
    ap.add_argument("--mem-gb", type=float, required=True)
    ap.add_argument("--reserve-gb", type=float, default=None)
    # memory held for each sandbox still starting, before its charge is measured: starts measured 25-80 MB; 512 let a
    # 140 GB pilot start only ~264 at once and turned a 400-create burst into 503 retries
    ap.add_argument("--start-reserve-mb", type=int, default=128)
    ap.add_argument("--max-sandboxes", type=int, default=600)
    ap.add_argument("--max-builds", type=int, default=12)
    ap.add_argument("--min-free-gb", type=float, default=120)
    ap.add_argument("--docker-disk-gb", type=float, default=0,
                    help="GiB this daemon may promise to docker sandboxes' /var/lib/docker in all (the sum of their "
                         "docker_disk_gb); 0: only the disk's free space less --min-free-gb. Set it when several "
                         "pilots share one node's scratch, so their promises together fit the disk")
    ap.add_argument("--idle-ttl", type=float, default=900)
    ap.add_argument("--stopped-ttl", type=float, default=86400,
                    help="seconds a stopped sandbox (and its checkpoint on disk) is kept before it is deleted")
    ap.add_argument("--sample-sec", type=float, default=3)
    ap.add_argument("--mem-limit", default="on", choices=("on", "off"),
                    help="on: a sandbox past its declared memory gets its largest process SIGKILLed (memenforce.py)")
    ap.add_argument("--mem-limit-factor", type=float, default=1.0,
                    help="the limit is declared memory x this (<job dir>/mem_limit overrides it while running)")
    ap.add_argument("--mem-rest-charge-mb", type=float, default=36,
                    help="added to each sandbox's measured memory before the limit check: what a cgroup sandbox is "
                         "charged at rest beyond gVisor's own files, so limits match a hosted backend's")
    ap.add_argument("--log", default=None)
    ap.add_argument("--tools-dir", default=os.environ.get("SBX_TOOLS_DIR", ""),
                    help="directory holding a static busybox for image builds (default: <runsc dir>/tools)")
    ap.add_argument("--resolv-conf", default=os.environ.get("SBX_RESOLV_CONF", ""),
                    help="resolv.conf bound into sandboxes (default: the host's, or systemd-resolved's upstream list "
                         "when the host's points at a loopback stub; with --net-mode egress, one with no search "
                         "domain and no nameserver but the sandbox's own loopback)")
    ap.add_argument("--shared-cache", default=os.environ.get("SBX_SHARED_CACHE", ""),
                    help="directory every node mounts, holding <key>.tar.lz4 image archives ('' for none)")
    ap.add_argument("--shared-cache-cap-gb", type=float, default=float(os.environ.get("SBX_SHARED_CAP_GB") or 150),
                    help="size cap of the shared archives; least recently used go first past it (0: no cap)")
    ap.add_argument("--prebuild", default=os.environ.get("SBX_PREBUILD", ""),
                    help="jsonl of task rows/specs (or a directory of *.json specs): images made present at start")
    ap.add_argument("--drain-secs", type=float, default=120,
                    help="on SIGTERM, how long running commands get to finish before the daemon exits")
    ap.add_argument("--min-cores", type=int, default=4,
                    help="cores a sandbox runs on at least (shared): its own netstack runs there too, and pinning to "
                         "one core starves thread pools sized from the visible CPUs (docs/design.md)")
    ap.add_argument("--visible-cpus", type=int, default=48,
                    help="CPU count a sandbox sees (nproc), capped at the job's cores; it runs on its pinned cores")
    ap.add_argument("--net-mode", default="private", choices=("private", "host", "egress"),
                    help="private: own netstack per sandbox (run under unshare -Ur); host: the node's network; "
                         "egress: own netstack, reaching only the hosts of --egress-allow through egressproxy.py "
                         "(sandboxes and Dockerfile RUN steps alike)")
    ap.add_argument("--egress-allow", default=os.environ.get("SBX_EGRESS_ALLOW", DEFAULT_EGRESS_ALLOW),
                    help="--net-mode egress: comma-separated host names a sandbox may reach (*.suffix: subdomains)")
    ap.add_argument("--egress-ports", default="80,443", help="--net-mode egress: destination ports allowed")
    ap.add_argument("--clean-rootfs", action="store_true",
                    help="keep each image's ENV files beside its rootfs instead of in /.singularity.d, so sandboxes "
                         "and build sandboxes have no such directory (images get keys of their own)")
    ap.add_argument("--build-cpu", type=int, default=4, help="cores of the sandbox a Dockerfile's RUN steps run in")
    ap.add_argument("--build-mem-gb", type=float, default=8,
                    help="memory limit of a build sandbox (held like a sandbox's, when --mem-limit is on)")
    ap.add_argument("--build-disk-gb", type=int, default=200, help="disk of a build sandbox")
    ap.add_argument("--disk-reserve-mb", type=int, default=16,
                    help="MiB each sandbox's layer holds beyond disk_gb, filled at start by a file that a file API "
                         "write deletes when it meets a full disk, so a grader can still upload its tests after the "
                         "sandbox filled its disk (0: none)")
    ap.add_argument("--build-timeout", type=float, default=3600,
                    help="seconds a Dockerfile's steps may take in all; past it the build fails (422)")
    ap.add_argument("--images-cap-gb", type=float, default=0,
                    help="size cap of this node's image cache: least recently used images no sandbox uses are "
                         "deleted past it when a new image arrives (0: only --min-free-gb applies)")
    ap.add_argument("--image-key-extra", default=os.environ.get("SBX_IMAGE_KEY_EXTRA", ""),
                    help="JSON object of fields merged into every image key (those under \"with_context\" only for "
                         "images with a build context), to keep using a cache built under other key fields")
    ap.add_argument("--set-id", default=os.environ.get("SBX_SET_ID", ""),
                    help="name of the group of pilots this daemon belongs to, reported as set_id in /v1/health")
    ap.add_argument("--registry-mirror-first", action="store_true",
                    help="pull every Docker Hub image from the mirror first (SBX_REGISTRY_MIRROR, mirror.gcr.io), "
                         "not only digest-pinned ones")
    ap.add_argument("--dockerhub-auth-file", default=os.environ.get("SBX_DOCKERHUB_AUTH_FILE", ""),
                    help="file holding user:token for Docker Hub, so pulls count against that account's quota "
                         "instead of the node's shared anonymous one")
    ap.add_argument("--gpus", default=os.environ.get("SBX_GPUS", "auto"),
                    help="GPUs this daemon hands out: auto (every /dev/nvidia<N> it can open: in a Slurm job, its "
                         "allocation), none, or a comma list of N")
    ap.add_argument("--gpu-type", default=os.environ.get("SBX_GPU_TYPE", ""),
                    help="the GPU type name creates ask for (gpu_type), e.g. H100 (default: from nvidia-smi)")
    ap.add_argument("--nvproxy-flags", default=os.environ.get("SBX_NVPROXY_FLAGS", ""),
                    help="further runsc flags for GPU sandboxes, e.g. --nvproxy-driver-version=<v>")
    ap.add_argument("--platform", default="systrap", choices=("systrap", "kvm", "auto"),
                    help="gVisor platform of the sandboxes: systrap (any Linux host); kvm (needs /dev/kvm read-write: "
                         "system calls and mmap churn far cheaper, first touches of new memory and file reads "
                         "dearer; docs/design.md, \"Platform\"; GPU sandboxes stay on systrap); auto (gVisor's choice: "
                         "kvm where /dev/kvm works and the host is not a VM, else systrap; /v1/health and the "
                         "start log report its pick as platform_resolved and why it fell back as platform_fallback). "
                         "A stopped sandbox restores "
                         "under the daemon's current platform: whether a checkpoint taken on another one restores "
                         "is untested, so change it only on a node without stopped sandboxes")
    a = ap.parse_args()
    check_platform(a.platform)
    # Prefer Python 3.11+, whose subprocess starts children with vfork: Python 3.9 forks, holding the GIL while it
    # copies the page tables of a process with ~1000 threads, and at 300 sandboxes per daemon that fork was 73% of the
    # GIL's time (py-spy --gil) and every exec waited ~5 s. SBX_PYTHON names a 3.11+ interpreter to re-exec under.
    py = os.environ.get("SBX_PYTHON", "")
    if sys.version_info < (3, 11) and py and os.access(py, os.X_OK):
        os.execv(py, [py, "-I", os.path.abspath(__file__)] + sys.argv[1:])
    threading.stack_size(512 << 10)
    import faulthandler  # `kill -USR2 <pid>` writes every thread's stack to the stderr log (for a stuck daemon)
    faulthandler.register(signal.SIGUSR2, all_threads=True)  # ~1000 threads under load: smaller stacks, a smaller address space to manage
    if a.net_mode in ("private", "egress") and os.getuid() != 0:
        # become root of a fresh user namespace that keeps the node's network (unshare execs in place: same pid)
        os.execvp("unshare", ["unshare", "-Ur", sys.executable, "-I", os.path.abspath(__file__)] + sys.argv[1:])
    import resource  # the soft open-file limit is often 1024; hundreds of sandboxes need more
    soft, hard = resource.getrlimit(resource.RLIMIT_NOFILE)
    resource.setrlimit(resource.RLIMIT_NOFILE, (hard, hard))
    os.umask(0o022)  # Slurm's umask (077) would make every directory the builder creates owner-only
    if a.reserve_gb is None:
        a.reserve_gb = max(8.0, 0.05 * a.mem_gb)
    LOG = Log(a.log)
    builder.MIRROR_FIRST = a.registry_mirror_first
    builder.ENV_OUTSIDE = a.clean_rootfs
    if a.image_key_extra:
        IMAGE_KEY_EXTRA = json.loads(a.image_key_extra)
        if not isinstance(IMAGE_KEY_EXTRA, dict):
            raise SystemExit("--image-key-extra must be a JSON object")
    if a.dockerhub_auth_file:
        builder.DOCKERHUB_AUTH = open(os.path.expanduser(a.dockerhub_auth_file)).read().strip()
    SRV = Server(a)
    LOG("start", node=SRV.node, job=SRV.job, port=a.port, mem_gb=a.mem_gb, reserve_gb=a.reserve_gb,
        cpus=len(SRV.cpus), cgroup=SRV.cg, gpus=len(SRV.gpu_devices), gpu_type=SRV.gpu_type,
        gpu_libs=len(SRV.gpu_libs), platform=a.platform, platform_resolved=SRV.platform_resolved,
        platform_fallback=SRV.platform_fallback)
    SRV.adopt()
    SRV.images.release_own_claims()
    SRV.images.publish_inuse()
    threading.Thread(target=SRV.images.enforce_cap, daemon=True).start()
    THREADS.start("sampler", SRV.sampler, period=a.sample_sec)
    THREADS.start("reaper", SRV.reaper, period=Server.REAPER_SEC)
    THREADS.start("enforcer", SRV.run_enforcer)
    if a.net_mode == "egress":
        THREADS.start("egress", SRV.run_egress)
    THREADS.start("publisher", SRV.images.publisher, period=60)
    httpd = ThreadingServer((a.bind, a.port), Handler)

    def drain_and_exit():
        """Refuse new creates and commands (503: the client resends the same exec_id, which the restarted daemon then
        runs), let running commands finish (up to --drain-secs), then exit. Sandboxes stay for the restarted daemon to
        adopt; the pilot's exit trap removes them when the pilot ends. A command still running at the deadline is
        lost (its output pipe belongs to this process)."""
        t0 = now()
        while now() - t0 < a.drain_secs and any(sb.running_execs for sb in list(SRV.sandboxes.values())):
            time.sleep(0.2)
        left = sum(sb.running_execs for sb in list(SRV.sandboxes.values()))
        LOG("stop", sandboxes=len(SRV.sandboxes), drained_secs=round(now() - t0, 1), commands_cut=left)
        os._exit(0)

    def stop(signum, frame):
        if SRV.draining:
            return
        SRV.draining = True
        LOG("draining", signal=signum)
        threading.Thread(target=drain_and_exit, daemon=True).start()
    signal.signal(signal.SIGTERM, stop)
    signal.signal(signal.SIGINT, stop)
    if a.prebuild:
        SRV.warming = {"total": 0, "done": 0}
        threading.Thread(target=SRV.images.prebuild, args=(a.prebuild, a.max_builds), daemon=True).start()
    httpd.serve_forever()


if __name__ == "__main__":
    main()
