"""sbxd: the sandbox daemon of one node (typically one per Slurm pilot job). Rootless gVisor sandboxes behind an HTTP
API. No real root, no subuid range and no delegated cgroup are needed.

usage: python3 -I sbxd.py --port P --job-dir DIR --images-dir DIR --runsc PATH --token-file F --mem-gb N [--reserve-gb N]
                          [--log FILE] [--max-sandboxes N] [--shared-cache DIR] ...   (--help lists every flag)

API (every request carries `Authorization: Bearer <token>`; JSON unless noted):
  GET    /v1/health                         node, job, capacity (memory as the host is charged for it), counts
  POST   /v1/sandboxes                      {image|dockerfile(+build_context), cpu, memory, disk_gb, labels,
                                             network_block_all, idle_ttl_sec, ttl_sec, request_id, workdir}
                                            -> {id, workdir, image_key, build_secs, start_secs, cached}
  GET    /v1/sandboxes[?label=k=v]          list
  DELETE /v1/sandboxes?label=k=v            delete every sandbox carrying that label
  GET    /v1/sandboxes/<id>                 one sandbox (state, memory)
  DELETE /v1/sandboxes/<id>
  POST   /v1/sandboxes/<id>/exec            {cmd, user, env, timeout, exec_id, wait} -> {done, rc, output_b64, secs, cause,
                                             signal, cause_detail, mem_peak_bytes, cpu_secs}; 410 when lost, with
                                             lost_cause and last_exec
  GET    /v1/sandboxes/<id>/exec/<exec_id>?wait=S   long-poll the same command
  PUT    /v1/sandboxes/<id>/file?path=P&user=U      body = file bytes
  GET    /v1/sandboxes/<id>/file?path=P             body = file bytes, 404 if unreadable
  POST   /v1/sandboxes/<id>/heartbeat
  POST   /v1/sandboxes/<id>/stop            checkpoint it and end its processes; its files are kept
  POST   /v1/sandboxes/<id>/start           restore a stopped sandbox
  GET    /v1/stats                          per-sandbox memory, time-averaged and peak
  POST   /v1/prebuild                       {path}: make the images of a task list present (see ImageCache.prebuild)

How a sandbox runs: `runsc --ignore-cgroups --network=sandbox --network-proxy-path=<sock dir>/<cid>.sock
--overlay2=root:dir=<sbx>/upper,size=<disk>g` (the daemon runs as root of a user namespace, `unshare -Ur`; see
Sandbox.start_network for the private network: each sandbox has its own gVisor netstack, loopback and port space, and
reaches out through a netgofer in the node's network namespace; network_block_all gives --network=none; --net-mode
host gives `runsc --rootless --network=host`) on an OCI bundle whose root is the cached image rootfs (shared read-only lower; every write lands in the sandbox's own
disk-backed filestore under <sbx>/upper, capped at disk_gb, so a full disk is ENOSPC inside that sandbox only). Docker's
default capability set; the host's resolv.conf bound in, and a per-sandbox /etc/hosts (10.88.0.2 and the hostname, a UUID). The image has a placeholder in /tmp so runsc keeps /tmp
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
An exec is `runsc exec` of `timeout -s TERM -k 10s <t>s [env K=V..] [runuser -u <user> --] bash -c <reader>` with the
command text on stdin (never in an argv, so a `pkill -f` in it cannot match its own shell); rc 124 = timed out.
What ended it (`cause`) is named by elimination in exec_cause, from rc, the time it took, the shell's exit record and
the memory limit's kills; a lost sandbox's reason by lost_cause_from.
Python 3.9+, standard library only (3.11+ recommended, see SBX_PYTHON in main).
"""
import argparse, base64, select, collections, hmac, http.server, json, os, re, shutil, signal, socket, socketserver, \
    subprocess, sys, threading, time, traceback, urllib.parse, uuid

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import builder  # noqa: E402

GB = 1 << 30
CLK_TCK = float(os.sysconf("SC_CLK_TCK"))
OUTPUT_HEAD = 4 << 20
OUTPUT_TAIL = 4 << 20
KILL_GRACE = 10
DOCKER_CAPS = ["CAP_CHOWN", "CAP_DAC_OVERRIDE", "CAP_FSETID", "CAP_FOWNER", "CAP_MKNOD", "CAP_NET_RAW",
               "CAP_SETGID", "CAP_SETUID", "CAP_SETFCAP", "CAP_SETPCAP", "CAP_NET_BIND_SERVICE", "CAP_SYS_CHROOT",
               "CAP_KILL", "CAP_AUDIT_WRITE"]
TMP_PLACEHOLDER = ".sbx-keep"


class ApiError(Exception):
    def __init__(self, code, msg, extra=None):
        Exception.__init__(self, msg)
        self.code = code
        self.extra = extra or {}


def now():
    return time.time()


# ---------------------------------------------------------------- logging

class Log:
    def __init__(self, path):
        self.f = open(path, "a", buffering=1) if path else sys.stderr
        self.lock = threading.Lock()

    def __call__(self, msg, **kv):
        line = "[%s] %s %s" % (time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()), msg,
                               " ".join("%s=%s" % (k, json.dumps(v) if isinstance(v, (dict, list)) or
                                                   (isinstance(v, str) and " " in v) else v) for k, v in kv.items()))
        with self.lock:
            self.f.write(line.rstrip() + "\n")


LOG = Log(None)


# ---------------------------------------------------------------- image cache

IMAGE_FORMAT = 1  # part of every image key: bump it to rebuild all images after a change to how images are made


# Mode bits of a COPYed build-context file: the context carries no modes, and hosted sandbox images hold COPYed
# context files as 0664 and directories as 0775, so the context is written with 0o666 / 0o777 & ~CONTEXT_UMASK. The
# daemon's own umask (022) gave 0644, and a task whose logrotate config logrotate refuses as group-writable then
# passed here only. Part of the image key, so images built with other modes are rebuilt.
CONTEXT_UMASK = 0o002


def image_key(spec):
    key = {"image": spec.get("image") or "", "dockerfile": spec.get("dockerfile") or "",
           "build_context": spec.get("build_context") or {}, "format": IMAGE_FORMAT}
    if spec.get("build_context"):
        key["context_umask"] = CONTEXT_UMASK
    if builder.ARCH != "amd64":  # amd64 stays out of the key; other platforms get their own images
        key["arch"] = builder.ARCH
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
        while True:
            self.inuse_dirty.wait()
            self.inuse_dirty.clear()
            self.publish_inuse()
            time.sleep(1)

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

    def gc(self):
        """Delete least-recently-used images no live sandbox uses while the disk has less than min_free_gb free."""
        def free_gb():
            st = os.statvfs(self.root)
            return st.f_bavail * st.f_frsize / GB
        if free_gb() >= self.min_free_gb:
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
            if free_gb() >= self.min_free_gb:
                break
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
        subprocess.run(["chmod", "-R", "u+rwX", p], stderr=subprocess.DEVNULL)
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

# ---------------------------------------------------------------- what ended a command

LAST_CMD_CHARS = 2000  # last_exec keeps a command's first and last 1,000 characters
# the bash an exec runs (Sandbox.exec_argv): marker line, then the command text, from stdin; the EXIT trap writes the
# exit record that take_exit_record takes out of the output
EXEC_READER = ("read -r _sbx_m; _sbx_s=$(cat); exec </dev/null; set --; "
               "trap \"printf '\\037%s:%d\\n' $_sbx_m \\$?\" EXIT; unset _sbx_m; "
               'eval "unset _sbx_s; $_sbx_s"')


def proc_tree_cpu_ticks(root):
    """CPU time (clock ticks) of `root` and every descendant, found from /proc/<pid>/task/<tid>/children (the walk
    narrow_cpus does): utime + stime of each, plus cutime + cstime (its reaped children), so a process that exits
    moves its time to its parent instead of out of the sum. -> (ticks, number of processes); (0, 0) without a root."""
    ticks, todo, seen = 0, [root] if root else [], set()
    while todo:
        pid = todo.pop()
        if pid in seen:
            continue
        seen.add(pid)
        try:
            f = open("/proc/%d/stat" % pid).read()
            f = f[f.rindex(")") + 2:].split()
            ticks += int(f[11]) + int(f[12]) + int(f[13]) + int(f[14])
            for tid in os.listdir("/proc/%d/task" % pid):
                todo.extend(int(c) for c in open("/proc/%d/task/%s/children" % (pid, tid)).read().split())
        except (OSError, ValueError, IndexError):
            pass
    return ticks, len(seen)


def take_exit_record(out, marker):
    """The shell's exit record (see Sandbox.exec_argv): every "<0x1f><marker>:<status><newline>" taken out of the output.
    -> (output without them, the last status or None when the shell wrote none)."""
    pat = re.compile(b"\x1f" + re.escape(marker.encode()) + b":(-?[0-9]+)\n?")
    found = pat.findall(out)
    return (pat.sub(b"", out), int(found[-1])) if found else (out, None)


def signal_name(n):
    try:
        return signal.Signals(n).name
    except (ValueError, TypeError):
        return None


def exec_cause(rc, secs, timeout, shell_rc, error=None, outer_timeout=False, kills=(), lost=None):
    """What ended a command, by elimination from what the daemon knows. -> (cause, signal number or None, detail).
    rc: runsc exec's status (negative: runsc exec itself died of that host signal); secs: the daemon's wall time;
    shell_rc: the status the command's bash wrote in its exit record, None if it wrote none; error: the daemon's own
    failure; outer_timeout: the daemon's wait ran out and it killed runsc exec; kills: memory-limit kills of this
    sandbox in the command's window; lost: (lost_cause, signal, detail) when the sandbox was lost during the command.
      platform           the daemon failed, runsc exec failed to run the command (status 128 without an exit record) or
                         died of a host signal, or the sandbox was lost for a platform reason
      timeout            the daemon's wait expired, or `timeout` fired: status 124 (TERM) or 137 (KILL after the
                         grace) with at least `timeout` seconds gone; `timeout` cannot fire earlier
      oom                the memory limit killed a process of this sandbox while the command ran, whatever the status
      killed_in_sandbox  status 128+n while the shell wrote no exit record, or one that differs: the shell, or the
                         `timeout` / `runuser` around it, died of signal n, and neither `timeout`, the memory limit nor
                         the daemon sent it, so a process in the sandbox did
      exited             anything else: the command finished on its own, with any status"""
    if error:
        return "platform", None, "exec failed in the daemon: %s" % error
    if lost:
        return lost
    if outer_timeout:
        return "timeout", None, "no status %d s past the timeout: the daemon killed runsc exec" % (KILL_GRACE + 20)
    if rc is not None and rc < 0:
        return "platform", None, "runsc exec died of host signal %s" % (signal_name(-rc) or -rc)
    if rc in (124, 137) and secs >= timeout:
        return "timeout", None, ("timeout sent TERM at %d s" % timeout if rc == 124 else
                                 "timeout sent KILL %d s after TERM at %d s" % (KILL_GRACE, timeout))
    if kills:
        return "oom", None, "memory limit killed " + ", ".join(
            "pid %s (%s)" % (k.get("pid"), k.get("comm") or "?") for k in kills)
    if rc == 128 and shell_rc is None:
        return "platform", None, "runsc exec failed to run the command"
    if rc is not None and rc > 128 and shell_rc != rc:
        sig = rc - 128
        record = ("the shell wrote no exit record" if shell_rc is None else
                  "the shell's exit record says %d (a shell dying of a catchable signal writes its last command's "
                  "status; a shell that lives on writes its own)" % shell_rc)
        return "killed_in_sandbox", sig, ("the shell or the timeout around it died of signal %d (%s), which neither "
                                          "timeout, the memory limit nor the daemon sent; %s" % (
                                              sig, signal_name(sig) or "?", record))
    return "exited", None, None


def lost_cause_from(panic_text, boot_tail, kills):
    """Why a sandbox's PID 1 is gone, from its runsc panic log, the tail of its runsc boot log (runsc writes
    `application exiting with killed by signal N` there when the container's init dies of a signal) and the memory
    limit's kills of it (one of kind "sandbox" is memenforce.py's last resort: it SIGKILLed the sandbox's host
    processes, which leaves no record in either log). -> (lost_cause, signal or None, detail)."""
    sk = next((k for k in kills if k.get("kind") == "sandbox"), None)
    if sk:
        return "oom", 9, "the memory limit killed the whole sandbox from the host" + (
            " at %s MB (limit %s MB): %s" % (sk.get("used_mb"), sk.get("limit_mb"), sk["why"]) if sk.get("why") else "")
    if panic_text.strip():
        return "platform", None, "runsc panicked: " + panic_text.strip().splitlines()[0][:300]
    ms = re.findall(r"application exiting with (.+)", boot_tail)
    if not ms:
        return "platform", None, "the sandbox process ended with no record of its init's exit (host kill, node failure, crash)"
    m = re.match(r"killed by signal (\d+)", ms[-1])
    if not m:
        return "platform", None, "init ended: " + ms[-1].strip()[:200]
    sig = int(m.group(1))
    if any(str(k.get("pid")) == "1" for k in kills):
        return "oom", sig, "the memory limit killed PID 1"
    return "killed_in_sandbox", sig, "PID 1 died of signal %d (%s), sent from inside the sandbox" % (
        sig, signal_name(sig) or "?")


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
        self.lost_why = None  # (lost_cause, signal, detail), set with self.lost (mark_lost)
        # the commands started last (newest at the end), and the one a lost sandbox's record names (mark_lost)
        self.exec_hist = collections.deque(maxlen=8)
        self.last_exec = None
        self.deleted = False
        self.sentry_pid = None
        self.memfd = None
        self.mem_bytes = 0
        self.mem_anon = 0  # the runsc processes' anonymous RSS at the sampler's last pass
        self.mem_peak = 0
        self.mem_integral = 0.0
        self.mem_t0 = None
        self.mem_last_t = None
        self.oom_kills = 0
        self.hard_kills = 0
        self.sandbox_kill = None  # memenforce.py's whole-sandbox kill ({t, used_mb, limit_mb, why, pids}), if it made one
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
        elif m.get("net_mode", "host") == "private":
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
        # the sentry's info-level log (runsc-boot.log, no --debug): its last lines say how the container's init ended
        # ("application exiting with killed by signal 9"), which is how a lost sandbox gets its lost_cause. It also
        # has one EXEC line (the argv: timeout, env K=V, runuser, bash; never the command text) per command.
        if a and a[0] in ("run", "restore") and not debug:
            debug = ["--debug-log=" + os.path.join(self.d, "runsc-%COMMAND%.log")]
        return [SRV.runsc] + rootless + debug + panic + ["--ignore-cgroups"] + net + [
                "--overlay2=root:dir=%s,size=%dg" % (os.path.join(self.d, "upper"), int(m["disk_gb"])),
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
        np = subprocess.Popen(["/usr/bin/python3", "-I", os.path.join(os.path.dirname(os.path.abspath(__file__)),
                                                                     "netproxy.py"),
                               self.np_sock(), SRV.netgofer, self.cid],
                              stdin=subprocess.DEVNULL, stdout=subprocess.PIPE,
                              stderr=open(os.path.join(self.d, "netproxy.err"), "wb"), start_new_session=True)
        line = np.stdout.readline()
        np.stdout.close()
        if b"READY" not in line:
            raise ApiError(500, "netproxy failed: %s" % open(os.path.join(self.d, "netproxy.err")).read()[-500:])
        m["netproxy_pid"] = np.pid
        self.helpers.append(np)
        with open(os.path.join(self.d, "hosts"), "w") as f:
            f.write("127.0.0.1\tlocalhost\n::1\tlocalhost ip6-localhost ip6-loopback\n10.88.0.2\t%s\n" % self.hostname())
        return "/proc/%d/ns/net" % h.pid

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

    def enforce_state(self):
        try:
            return json.load(open(os.path.join(self.d, "enforce_state.json")))
        except (OSError, ValueError):
            return None

    def read_enforce_state(self):
        st = self.enforce_state()
        if st is None:
            return
        self.mem_enforced = st.get("mem_enforced_bytes", 0)
        self.mem_enforced_peak = st.get("mem_enforced_peak_bytes", 0)
        self.oom_kills = st.get("oom_kills", 0) + st.get("hard_kills", 0) + st.get("sandbox_kills", 0)
        self.hard_kills = st.get("hard_kills", 0)
        self.sandbox_kill = st.get("sandbox_kill")
        if self.sandbox_kill and not self.lost:
            self.mark_lost("killed by the memory limit")

    def describe(self):
        self.read_enforce_state()
        m = self.meta
        return {"id": self.id, "image_key": m["image_key"], "image": m.get("image"), "labels": m.get("labels") or {},
                "cpu": m["cpu"], "memory_gb": m["memory"], "disk_gb": m["disk_gb"], "cpus": m.get("cpus"),
                "created": m["created"], "last_active": self.last_active, "workdir": m["workdir"],
                "lost": self.lost, "stopped": bool(m.get("stopped")), "running_execs": self.running_execs,
                "lost_cause": self.lost_why[0] if self.lost_why else None,
                "last_exec": self.last_exec if self.lost else None,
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
        if m.get("net_mode") == "private" and not m.get("network_block_all"):
            t_net = now()
            nspath = self.start_network()
            self.phases["network"] = round(now() - t_net, 3)
            for n in c["linux"]["namespaces"]:
                if n["type"] == "network":
                    n["path"] = nspath
            hosts = os.path.join(self.d, "hosts")
        else:
            c["linux"]["namespaces"] = [n for n in c["linux"]["namespaces"] if n["type"] != "network"]
        c["mounts"] = [x for x in c["mounts"] if x["destination"] not in ("/etc/resolv.conf", "/etc/hosts")]
        # /dev/shm as Docker gives it: a 64 MiB tmpfs of its own (writes past it fail). runsc's default spec has none,
        # so /dev/shm would be part of /dev's unbounded tmpfs.
        c["mounts"].append({"destination": "/dev/shm", "type": "tmpfs", "source": "shm",
                            "options": ["nosuid", "noexec", "nodev", "mode=1777", "size=65536k"]})
        for dst, src in (("/etc/resolv.conf", SRV.resolv_conf), ("/etc/hosts", hosts)):
            c["mounts"].append({"destination": dst, "type": "bind", "source": src, "options": ["rbind", "ro"]})
        for dst, src, ro in m.get("extra_mounts") or ():
            c["mounts"].append({"destination": dst, "type": "bind", "source": src,
                                "options": ["rbind", "ro" if ro else "rw"]})
        if m.get("image_key"):  # task sandboxes; image-build sandboxes have none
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
        t_p = now()
        if m.get("image_key"):
            self.apply_owners(SRV.images.owners(m["image_key"]))
        self.phases["owners"] = round(now() - t_p, 3)
        return round(now() - t0, 2)

    def checkpoint_stop(self):
        """Stop: checkpoint the sandbox to <sbx>/ckpt (`runsc checkpoint`: its memory and its writable layer, which
        gVisor keeps in sandbox memory), then end its processes and network helpers. restore_start() boots it again
        from there with its files intact. The checkpoint is as large as the sandbox's memory plus what it wrote."""
        ck = os.path.join(self.d, "ckpt")
        rmtree(ck)
        os.makedirs(ck)
        r = builder.run(self.R("checkpoint", "--image-path=" + ck, self.cid), timeout=1800)
        if r["rc"] != 0:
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
        if m.get("net_mode") == "private" and not m.get("network_block_all"):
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

    def sentry_now(self):
        """The sentry's pid: the sampler's, else the sandbox pid in runsc's state file (the sampler finds the sentry
        only on its next pass, seconds after a create)."""
        if self.sentry_pid:
            return self.sentry_pid
        try:
            for f in os.listdir(self.state_dir):
                if f.endswith(".state"):
                    sbx = json.load(open(os.path.join(self.state_dir, f))).get("sandbox") or {}
                    pid = sbx.get("pid") or sbx.get("Pid")
                    if pid:
                        return int(pid)
        except (OSError, ValueError):
            pass
        return None

    def mark_lost(self, reason):
        """The sandbox's processes are gone: record why (lost_cause_from) beside the reason, once, and which command
        ran last before it went: the newest started one that ran (one runsc exec could not even start, status 128
        with no exit record, came after the loss and is passed over)."""
        if self.lost:
            return
        self.last_exec = next((r for r in reversed(self.exec_hist) if not r.get("never_ran")), None)
        try:
            panic = open(os.path.join(self.d, "runsc-panic.log"), errors="replace").read(4096)
        except OSError:
            panic = ""
        boot = ""
        try:
            with open(os.path.join(self.d, "runsc-boot.log"), "rb") as f:
                f.seek(max(0, os.fstat(f.fileno()).st_size - 65536))
                boot = f.read().decode("utf-8", "replace")
        except OSError:
            pass
        sk = (self.enforce_state() or {}).get("sandbox_kill")
        self.lost_why = lost_cause_from(panic, boot, ([dict(sk, kind="sandbox")] if sk else []) +
                                        SRV.enf_kills_of(self.id))
        self.lost = reason
        LOG("sandbox_lost", id=self.id, lost_cause=self.lost_why[0], signal=self.lost_why[1], detail=self.lost_why[2],
            last_exec=self.last_exec and self.last_exec["exec_id"])

    def lost_error(self, msg=None):
        """The 410 for a lost sandbox: its reason, lost_cause (with signal and detail) and last_exec."""
        why = self.lost_why or ("platform", None, None)
        return ApiError(410, msg or "sandbox %s lost: %s" % (self.id, self.lost),
                        {"lost": self.lost, "lost_cause": why[0], "lost_signal": why[1],
                         "lost_signal_name": signal_name(why[1]) if why[1] else None, "lost_detail": why[2],
                         "last_exec": self.last_exec})

    # exec -----------------------------------------------------------
    def exec_argv(self, user, env, timeout, cwd=None):
        """runsc exec of `timeout -s TERM -k 10s <t>s [env K=V..] [runuser -u <user> --] bash -c <reader>`. The reader
        takes an exit-record marker (first line) and then the command text from stdin, and sets an EXIT trap that
        writes "<0x1f><marker>:<status><newline>" to stdout; the daemon takes that line out of the output (it never
        reaches the caller). bash runs the trap on exit and on death by a catchable signal (with $? then the last
        command's status, not 128+n) and cannot run it on SIGKILL, so a status of 128+n with no record, or with a
        record that differs, means the shell or a wrapper around it died of signal n (exec_cause)."""
        m = self.meta
        inner = ["bash", "-c", EXEC_READER]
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
        rc, out, shell_rc, error, outer_timeout, lost = None, b"", None, None, False, None
        marker = "sbx-exit-" + uuid.uuid4().hex[:16]
        half = LAST_CMD_CHARS // 2
        text = cmd if len(cmd) <= LAST_CMD_CHARS else (
            cmd[:half] + "\n...[%d characters]...\n" % (len(cmd) - LAST_CMD_CHARS) + cmd[-half:])
        rec = {"exec_id": st.exec_id, "started": round(t0, 3), "user": user, "timeout": timeout, "cmd": text,
               "cmd_chars": len(cmd)}
        self.exec_hist.append(rec)
        SRV.enf_open(self.id, st.exec_id, t0)
        sentry = self.sentry_now()
        cpu0 = proc_tree_cpu_ticks(sentry)[0] if sentry else None
        try:
            argv = self.exec_argv(user, env, timeout)
            p = subprocess.Popen(argv, stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                                 start_new_session=True)
            cap, done, rlock = Capture(), threading.Event(), threading.Lock()
            reader = threading.Thread(target=pump, args=(p.stdout, cap, done, rlock), daemon=True)
            reader.start()
            try:
                p.stdin.write(marker.encode() + b"\n" + cmd.encode("utf-8", "surrogateescape"))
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
                rc, outer_timeout = 124, True
            drain(p.stdout, cap, rlock)  # what the command wrote is in the pipe now; no wait for EOF (see drain)
            done.set()
            out, shell_rc = take_exit_record(cap.value(), marker)
            if rc == 128 and shell_rc is None:
                rec["never_ran"] = True
            if rc not in (0, 124) and not out:  # a failure that says nothing: keep what the daemon saw of it
                LOG("exec_silent_fail", id=self.id, rc=rc, secs=round(now() - t0, 3), alive=self.alive())
            if rc not in (0, 124) and not self.alive():
                self.mark_lost("sandbox process gone (exec rc=%s): %s" % (rc, out[-300:].decode("utf-8", "replace")))
                lost = self.lost_why
        except Exception as e:
            out = ("[sbx: exec failed in the daemon: %r]" % e).encode()
            rc, error = 255, repr(e)[:300]
            LOG("exec_error", id=self.id, error=traceback.format_exc()[-600:])
        t1 = now()
        kills = SRV.enf_kills_between(self.id, t0, t1)
        peak = SRV.enf_close(self.id, st.exec_id)
        cpu1 = proc_tree_cpu_ticks(sentry)[0] if cpu0 is not None else None
        cause, sig, detail = exec_cause(rc, t1 - t0, timeout, shell_rc, error, outer_timeout, kills, lost)
        st.result = {"done": True, "rc": rc, "output_b64": base64.b64encode(out).decode(), "secs": round(t1 - t0, 3),
                     "lost": self.lost, "cause": cause, "signal": sig, "signal_name": signal_name(sig) if sig else None,
                     "cause_detail": detail, "mem_peak_bytes": peak,
                     "cpu_secs": round((cpu1 - cpu0) / CLK_TCK, 3) if cpu1 is not None else None}
        rec.update(rc=rc, cause=cause)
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
        if r["rc"] != 0:
            if not self.alive():
                self.mark_lost("sandbox process gone during write_file")
                raise self.lost_error()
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
                self.mark_lost("sandbox process gone during read_file")
                raise self.lost_error()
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
            for f in ("runsc-panic.log", "runsc-run.out", "meta.json", "netproxy.err", "holder.out", "runsc-boot.log"):
                try:
                    shutil.copy2(os.path.join(self.d, f), dst)
                except OSError:
                    pass
            if self.lost:
                with open(os.path.join(dst, "lost.txt"), "w") as fh:
                    fh.write(str(self.lost) + "\n" + json.dumps(self.lost_error().extra) + "\n")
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
    r = builder.pull_image(ref, base, blog)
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
    if not any(i in BUILD_STEPS for i, _ in steps):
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
        os.rename(base, rootfs)
        _write_env(rootfs, benv)
        rec.update(ok=True, env=benv, workdir=wd, user=user, owners=owners, path="pull-only",
                   owners_file_bytes=_owned_bytes(rootfs, owners))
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
    cpus = SRV.pick_cpus(4, SRV.build_cpus if SRV.sandboxes else SRV.all_cpus)  # all cores while none runs
    sb = Sandbox(d, {"id": bid, "image_key": None, "rootfs": base, "env": builder.image_env(base), "workdir": "/",
                     "cpu": 4, "memory": 8, "disk_gb": 200, "cpus": cpus, "net_mode": SRV.a.net_mode,
                     "network_block_all": False, "created": now(),
                     "extra_mounts": [("/.sbx-tools", tools, True)]})
    BB = "/.sbx-tools/busybox"
    try:
        sb.start()
        sb.apply_owners(sorted([u, g, md, p] for p, (u, g, md) in owners.items()), chown=(BB, "chown"))
        rec["base_owners_applied"] = sb.meta.get("owners_applied")

        def full_env():
            e = builder.image_env(base)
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
                r = sb.bexec(argv, env=full_env(), cwd=wd, user=as_user(), outfile=blog)
                st.update(rc=r["rc"], timeout=r["timeout"])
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
    finally:
        try:
            sb.destroy()
        except Exception:
            pass
        SRV.unpin(cpus)
        rmtree(base)
    _write_env(rootfs, benv)
    rec.update(ok=True, env=benv, workdir=wd, user=user, owners=owners, path="gvisor-build",
               owners_file_bytes=_owned_bytes(rootfs, owners))
    return rec


def _write_env(rootfs, benv):
    envd = os.path.join(rootfs, ".singularity.d", "env")
    os.makedirs(envd, exist_ok=True)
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


# ---------------------------------------------------------------- server state

class Server:
    def __init__(self, a):
        self.a = a
        self.runsc = a.runsc
        # upstream release tarballs ship runsc with its helpers (sentry, runsc-netgofer) in gvisor-bin/ beside it
        self.netgofer = os.path.join(os.path.dirname(a.runsc), "gvisor-bin", "runsc-netgofer")
        self.tools_dir = a.tools_dir or os.path.join(os.path.dirname(a.runsc), "tools")
        self.resolv_conf = pick_resolv_conf(a.resolv_conf)
        self.sock_dir = os.path.join(a.job_dir, "s")
        if len(self.sock_dir) > 80:  # room for "/s<16 hex>.sock" within the 107-byte Unix socket path limit
            import tempfile
            self.sock_dir = tempfile.mkdtemp(prefix="sbxd-")
        os.makedirs(self.sock_dir, mode=0o700, exist_ok=True)
        if a.net_mode == "private" and os.getuid() != 0:
            raise SystemExit("--net-mode private needs the daemon run as root of a user namespace (unshare -Ur)")
        self.token = open(a.token_file).read().strip().encode()
        self.job = os.environ.get("SLURM_JOB_ID", "local%d" % os.getpid())
        self.node = socket.gethostname().split(".")[0]
        self.key = "j" + self.job
        self.job_dir = a.job_dir
        self.sbx_root = os.path.join(a.job_dir, "sbx")
        os.makedirs(self.sbx_root, exist_ok=True)
        self.images = ImageCache(a.images_dir, self.job, max_builds=a.max_builds, min_free_gb=a.min_free_gb,
                                 shared=a.shared_cache or None, shared_cap_gb=a.shared_cache_cap_gb)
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
        self.lock = threading.Lock()
        self.sandboxes = {}
        self.starting = 0
        self.requests = {}  # request_id -> sandbox id / Event while starting
        self.cg = job_cgroup_dir()
        self.cg_bytes = None
        self.charged_total = 0
        self.stats_path = os.path.join(a.job_dir, "sandbox-stats.jsonl")
        self.spec_template = self._spec_template()
        self.counters = collections.Counter()
        self.warming = None    # prebuild progress while it runs: creates are refused (503) until it is done
        self.prebuilt = None
        self.draining = False  # SIGTERM: no new creates or commands; running commands get time to finish
        # the enforcer's channel (run_enforcer, enf_*): its process, the open command windows (sandbox, exec id) ->
        # start, their memory peaks, and the memory limit's kills per sandbox
        self.enf, self.enf_lock, self.enf_inbuf = None, threading.Lock(), b""
        self.enf_windows, self.enf_peaks = {}, {}
        self.enf_kills = collections.defaultdict(lambda: collections.deque(maxlen=64))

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
                "max_sandboxes": self.a.max_sandboxes, "loadavg": open("/proc/loadavg").read().split()[:3],
                "warming": {k: v for k, v in self.warming.items() if k != "t0"} if self.warming else None,
                "prebuilt": self.prebuilt, "draining": self.draining}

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

    # create ---------------------------------------------------------
    def create(self, body):
        body["_t_recv"] = now()  # when the request reached the daemon (create-path timing)
        rid = body.get("request_id")
        if rid:
            with self.lock:
                prev = self.requests.get(rid)
                if prev is None:
                    self.requests[rid] = threading.Event()
            if prev is not None:
                if isinstance(prev, threading.Event):
                    prev.wait(1800)
                    prev = self.requests.get(rid)
                if isinstance(prev, str) and prev in self.sandboxes:
                    return dict(self.sandboxes[prev].describe(), replayed=True)
                if isinstance(prev, dict):  # the first attempt failed: report the same error
                    raise ApiError(prev["code"], prev["error"])
        try:
            out = self._create(body)
            if rid:
                ev = self.requests.get(rid)
                self.requests[rid] = out["id"]
                if isinstance(ev, threading.Event):
                    ev.set()
            return out
        except ApiError as e:
            if rid:
                ev = self.requests.get(rid)
                if e.code == 503:
                    self.requests.pop(rid, None)  # capacity refusals are retried elsewhere, never replayed
                else:
                    self.requests[rid] = {"code": e.code, "error": str(e)}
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
        with self.lock:
            cap = self.capacity()
            if len(self.sandboxes) + self.starting >= self.a.max_sandboxes:
                raise ApiError(503, "no capacity: %d sandboxes (max %d)" % (len(self.sandboxes), self.a.max_sandboxes))
            if cap["free_bytes"] < self.a.start_reserve_mb * (1 << 20):
                raise ApiError(503, "no capacity: memory charged %.1f GB + reserve %.1f GB of %.1f GB" % (
                    cap["used_bytes"] / GB, self.reserve / GB, self.mem_alloc / GB))
            self.starting += 1
        t0 = now()
        cpus = None
        sb = None
        try:
            key, img, built = self.images.get(body)
            build_secs = round(now() - t0, 2)
            sid = "%s-%s" % (self.key, uuid.uuid4().hex[:16])
            d = os.path.join(self.sbx_root, sid)
            os.makedirs(d)
            env = dict(img["env"])
            # A cpu < min_cores sandbox gets up to min_cores cores, more than a cgroup cpu.max quota would allow. A
            # time quota instead (SIGSTOP/SIGCONT of the sentry and its systrap stubs) crashed 3 of 15 fresh
            # sandboxes: a stop during systrap's ptrace attach to a new stub panics the sentry ("Unknown syscall 56
            # error: unable to attach"); runsc's own CPU limits need a cgroup it creates (docs/design.md, "CPU").
            cpus = self.pick_cpus(max(cpu, self.a.min_cores))
            meta = {"id": sid, "image_key": key, "image": body.get("image"), "env": env,
                    "workdir": body.get("workdir") or start_dir(img, body.get("dockerfile"), self.images.rootfs(key)),
                    "labels": body.get("labels") or {},
                    "cpu": cpu, "memory": mem, "disk_gb": disk, "cpus": cpus,
                    "network_block_all": bool(body.get("network_block_all")), "net_mode": self.a.net_mode,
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
            raise ApiError(500, "create failed: %r" % e)
        finally:
            with self.lock:
                self.starting -= 1

    def delete(self, sid, reason="api"):
        with self.lock:
            sb = self.sandboxes.pop(sid, None)
        if sb is None:
            return False
        sb.destroy()
        with self.enf_lock:
            self.enf_kills.pop(sid, None)
        self.unpin(sb.meta.get("cpus"))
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
        with sb.lock:
            if not sb.meta.get("stopped"):
                sb.checkpoint_stop()
                self.unpin(sb.meta.get("cpus"))
                sb.meta["cpus"] = []
                sb.save()
                self.counters["stopped"] += 1
                LOG("stop_sandbox", id=sid)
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
            raise sb.lost_error()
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
        """Per live sandbox, one line in <job dir>/samples.jsonl: its charged memory (the memory files read now plus
        the runsc processes' anonymous RSS from the sampler's last pass) and the CPU seconds so far of its sentry and
        descendants (the systrap stubs run the application; proc_tree_cpu_ticks). Kept with the job's other traces
        (copy_traces.sh)."""
        lines = []
        for sb in list(self.sandboxes.values()):
            ticks, nprocs = proc_tree_cpu_ticks(sb.sentry_pid)
            mem = sb.mem_bytes
            if sb.memfd:
                try:
                    mem = sum(os.stat(f).st_blocks * 512 for f in sb.memfd) + sb.mem_anon
                except OSError:
                    pass
            sb.read_enforce_state()
            lines.append(json.dumps({"t": round(t, 1), "id": sb.id, "mem_bytes": mem,
                                     "cpu_secs": round(ticks / CLK_TCK, 2), "procs": nprocs,
                                     "oom_kills": sb.oom_kills}))
        if lines:
            try:
                with open(os.path.join(self.job_dir, "samples.jsonl"), "a") as f:
                    f.write("\n".join(lines) + "\n")
            except OSError:
                pass

    def samples_loop(self):
        """write_samples every --samples-sec (host-side reads only)."""
        while True:
            t = now()
            try:
                self.write_samples(t)
            except Exception:
                LOG("samples_error", error=traceback.format_exc()[-600:])
            time.sleep(max(0.05, self.a.samples_sec - (now() - t)))

    def sampler(self):
        """Every few seconds: each sandbox's charged memory = committed bytes of its sentry memory files (st_blocks of
        /memfd:runsc-memory: application memory, page cache and tmpfs of the sandbox as the host is charged for them;
        and /memfd:systrap-memory)
        plus the anonymous RSS of its runsc processes (sentry Go heap, gofer, exec clients). Not summed PSS/RSS."""
        while True:
            t = now()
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
                    sb.mem_bytes, sb.mem_anon = b, anon
                    sb.mem_peak = max(sb.mem_peak, b)
                    if sb.mem_last_t is not None:
                        sb.mem_integral += b * (t - sb.mem_last_t)
                    else:
                        sb.mem_t0 = t
                    sb.mem_last_t = t
                    total += b
                self.charged_total = total
                self.cg_bytes = cgroup_nonfile_bytes(self.cg)
            except Exception:
                LOG("sampler_error", error=traceback.format_exc()[-600:])
            time.sleep(max(0.5, self.a.sample_sec - (now() - t)))

    def run_enforcer(self):
        """memenforce.py, the per-sandbox memory limit, as its own process (a thread here was starved by the daemon's
        load, see that file), restarted if it exits; started from here so it shares this daemon's user namespace."""
        args = ["--factor", str(self.a.mem_limit_factor), "--rest-charge-mb", str(self.a.mem_rest_charge_mb)] + \
            (["--off"] if self.a.mem_limit == "off" else [])
        log = os.path.join(self.job_dir, "memenforce.jsonl")
        script = os.path.join(os.path.dirname(os.path.abspath(__file__)), "memenforce.py")
        while True:
            t0 = now()
            with open(os.path.join(self.job_dir, "memenforce.err"), "ab") as err:
                p = subprocess.Popen([sys.executable, "-I", script, "--job-dir", self.job_dir, "--log", log] + args,
                                     stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=err)
            for f in (p.stdin, p.stdout):
                os.set_blocking(f.fileno(), False)
            with self.enf_lock:
                self.enf, self.enf_inbuf = p, b""
                opens = list(self.enf_windows.items())
            for (sid, eid), t in opens:  # a restarted enforcer learns the commands already running
                self.enf_send({"op": "open", "id": sid, "exec": eid, "t": t})
            poller = select.poll()
            poller.register(p.stdout.fileno(), select.POLLIN | select.POLLHUP | select.POLLERR)
            while p.poll() is None:
                poller.poll(1000)
                self.enf_poll()
            with self.enf_lock:
                self.enf = None
                for ks in self.enf_kills.values():  # kills it had in flight will never be reported
                    for k in ks:
                        k["done"] = True
            LOG("enforcer_exit", rc=p.returncode, secs=round(now() - t0, 1))
            time.sleep(2)

    # the enforcer's channel (memenforce.py's docstring): command windows out, peaks and kills in
    def enf_send(self, obj):
        p = self.enf
        if p is None:
            return
        try:
            os.write(p.stdin.fileno(), (json.dumps(obj) + "\n").encode())  # < PIPE_BUF: whole or not at all
        except BlockingIOError:
            self.counters["enforcer_channel_full"] += 1
        except (OSError, ValueError):
            pass

    def enf_poll(self):
        """Read what the enforcer sent since the last call (non-blocking), from any thread."""
        with self.enf_lock:
            p = self.enf
            if p is None:
                return
            while True:
                try:
                    b = os.read(p.stdout.fileno(), 65536)
                except (BlockingIOError, OSError, ValueError):
                    break
                if not b:
                    break
                self.enf_inbuf += b
            *lines, self.enf_inbuf = self.enf_inbuf.split(b"\n")
            for ln in lines:
                try:
                    m = json.loads(ln)
                except ValueError:
                    continue
                ev, sid = m.get("ev"), m.get("id")
                if ev == "peak":
                    k = (sid, m.get("exec"))
                    if k in self.enf_windows:
                        self.enf_peaks[k] = max(self.enf_peaks.get(k) or 0, m.get("bytes") or 0)
                elif ev == "killing":
                    self.enf_kills[sid].append({"t0": m["t0"], "kind": m.get("kind"), "done": False})
                elif ev in ("kill", "kill_none"):
                    for k in self.enf_kills[sid]:
                        if k["t0"] == m["t0"] and k["kind"] == m.get("kind") and not k["done"]:
                            k.update(done=True, t=m.get("t"), pid=m.get("pid"), comm=m.get("comm"))
                            break
            for sid in [s for s in self.enf_kills if s not in self.sandboxes and not self.enf_kills[s]]:
                self.enf_kills.pop(sid)

    def enf_open(self, sid, eid, t):
        with self.enf_lock:
            self.enf_windows[(sid, eid)] = t
        self.enf_send({"op": "open", "id": sid, "exec": eid, "t": t})

    def enf_close(self, sid, eid):
        """-> the command's memory peak (bytes) as the enforcer read it, None if it read none."""
        self.enf_poll()
        with self.enf_lock:
            self.enf_windows.pop((sid, eid), None)
            peak = self.enf_peaks.pop((sid, eid), None)
        self.enf_send({"op": "close", "id": sid, "exec": eid})
        return peak

    def enf_kills_of(self, sid):
        """The memory limit's kills of this sandbox that landed (dicts: t0 decided, t landed, pid, comm, kind)."""
        self.enf_poll()
        with self.enf_lock:
            return [dict(k) for k in self.enf_kills.get(sid, ()) if k["done"] and k.get("pid") is not None]

    def enf_kills_between(self, sid, t0, t1, wait_max=35.0):
        """The kills of this sandbox in [t0, t1]. A kill decided before t1 whose result has not come back yet is waited
        for (its victim may be what ended the command; the enforcer's own runsc exec gives up at 30 s)."""
        tw = now()
        while True:
            self.enf_poll()
            with self.enf_lock:
                ks = list(self.enf_kills.get(sid, ()))
                pending = [k for k in ks if not k["done"] and k["t0"] <= t1]
            if not pending or now() - tw > wait_max:
                break
            time.sleep(0.05)
        return [dict(k) for k in ks if k["done"] and k.get("pid") is not None and k["t0"] <= t1 and k["t"] >= t0]

    def reaper(self):
        n = 0
        while True:
            time.sleep(10)
            n += 1
            if n % 6 == 0:
                self.images.publish_inuse()
            if n % 60 == 0:
                self.images.enforce_cap()
            for sb in list(self.sandboxes.values()):
                if sb.deleted:  # deleted since the snapshot above; a dead process here is the delete, not a loss
                    continue
                try:
                    idle = now() - sb.last_active
                    reason = None
                    if sb.meta.get("stopped"):  # no processes to judge; kept until --stopped-ttl
                        if now() - sb.meta["stopped"] > self.a.stopped_ttl:
                            self.delete(sb.id, "stopped_ttl")
                        continue
                    if sb.running_execs == 0 and idle > sb.meta["idle_ttl_sec"]:
                        reason = "idle_ttl"
                    elif sb.meta["ttl_sec"] and now() - sb.meta["created"] > sb.meta["ttl_sec"]:
                        reason = "ttl"
                    elif sb.lost and idle > 600:
                        reason = "lost"
                    elif n % 6 == 0 and sb.sentry_pid is None and not sb.alive():
                        sb.mark_lost("sandbox process gone")
                    if reason:
                        self.delete(sb.id, reason)
                    elif n % 6 == 0:
                        sb.save()
                except Exception:
                    LOG("reaper_error", error=traceback.format_exc()[-600:])
            if n % 6 == 0:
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
            return self._send(e.code, dict(e.extra, error=str(e)))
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
            raise sb.lost_error()
        return dict(st.result, exec_id=st.exec_id)
    return {"done": False, "exec_id": st.exec_id}


def route(method, parts, q, body):
    if parts[:1] != ["v1"]:
        raise ApiError(404, "no such path")
    p = parts[1:]
    if p == ["health"] and method == "GET":
        return dict(SRV.capacity(), node=SRV.node, job=SRV.job, key=SRV.key, time=now(), arch=builder.ARCH,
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


def main():
    global SRV, LOG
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
    ap.add_argument("--idle-ttl", type=float, default=900)
    ap.add_argument("--stopped-ttl", type=float, default=86400,
                    help="seconds a stopped sandbox (and its checkpoint on disk) is kept before it is deleted")
    ap.add_argument("--sample-sec", type=float, default=3)
    ap.add_argument("--samples-sec", type=float, default=1,
                    help="interval of <job dir>/samples.jsonl: memory and CPU seconds per live sandbox")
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
                         "when the host's points at a loopback stub)")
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
    ap.add_argument("--net-mode", default="private", choices=("private", "host"),
                    help="private: own netstack per sandbox (run under unshare -Ur); host: the node's network")
    a = ap.parse_args()
    # Prefer Python 3.11+, whose subprocess starts children with vfork: Python 3.9 forks, holding the GIL while it
    # copies the page tables of a process with ~1000 threads, and at 300 sandboxes per daemon that fork was 73% of the
    # GIL's time (py-spy --gil) and every exec waited ~5 s. SBX_PYTHON names a 3.11+ interpreter to re-exec under.
    py = os.environ.get("SBX_PYTHON", "")
    if sys.version_info < (3, 11) and py and os.access(py, os.X_OK):
        os.execv(py, [py, "-I", os.path.abspath(__file__)] + sys.argv[1:])
    threading.stack_size(512 << 10)
    import faulthandler  # `kill -USR2 <pid>` writes every thread's stack to the stderr log (for a stuck daemon)
    faulthandler.register(signal.SIGUSR2, all_threads=True)  # ~1000 threads under load: smaller stacks, a smaller address space to manage
    if a.net_mode == "private" and os.getuid() != 0:
        # become root of a fresh user namespace that keeps the node's network (unshare execs in place: same pid)
        os.execvp("unshare", ["unshare", "-Ur", sys.executable, "-I", os.path.abspath(__file__)] + sys.argv[1:])
    import resource  # the soft open-file limit is often 1024; hundreds of sandboxes need more
    soft, hard = resource.getrlimit(resource.RLIMIT_NOFILE)
    resource.setrlimit(resource.RLIMIT_NOFILE, (hard, hard))
    os.umask(0o022)  # Slurm's umask (077) would make every directory the builder creates owner-only
    if a.reserve_gb is None:
        a.reserve_gb = max(8.0, 0.05 * a.mem_gb)
    LOG = Log(a.log)
    SRV = Server(a)
    LOG("start", node=SRV.node, job=SRV.job, port=a.port, mem_gb=a.mem_gb, reserve_gb=a.reserve_gb,
        cpus=len(SRV.cpus), cgroup=SRV.cg)
    SRV.adopt()
    SRV.images.release_own_claims()
    SRV.images.publish_inuse()
    threading.Thread(target=SRV.images.enforce_cap, daemon=True).start()
    threading.Thread(target=SRV.sampler, daemon=True).start()
    threading.Thread(target=SRV.samples_loop, daemon=True).start()
    threading.Thread(target=SRV.reaper, daemon=True).start()
    threading.Thread(target=SRV.run_enforcer, daemon=True).start()
    threading.Thread(target=SRV.images.publisher, daemon=True).start()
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
