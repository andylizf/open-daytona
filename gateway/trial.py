"""open-daytona public trial front: per-user API keys from GitHub sign-in, limits, and ownership, in front of a gateway
(gateway.py) that serves only the trial's own small pool. Clients use the unmodified `daytona` SDK:
    DAYTONA_API_URL=<public url>/api (SDK 0.x)  or  DAYTONA_V2_API_URL=<public url>/api/v2 (SDK 2.x)
    DAYTONA_API_KEY=<the key the sign-in page shows>

usage: python3 -I trial.py --config trial.json [serve]
       python3 -I trial.py --config trial.json users | usage [DAY] | revoke LOGIN | revoke-all | ban LOGIN |
                                               unban LOGIN | kill | resume
docs/trial.md has the deployment runbook and the reason for each limit.

What it enforces on every request, whatever the client sends:
- Only the Daytona API calls the SDKs use pass (docs/daytona-compat.md), to the inner gateway with the inner pool's
  token; every other path answers 404/501 here. Path segments must be plain ids (no "..", no encoded "/").
- A create is rebuilt from the fields this front knows, so a field the inner layers would read cannot slip through:
  cpu, memory, disk and the hard TTL within the per-sandbox caps (over a cap: 400 naming the cap), the idle TTL at most
  the hard TTL, the admission-queue wait at most queue_sec, labels without the reserved open-daytona.* prefix plus the
  front's owner labels and open-daytona.docker=0 (no Docker-in-Docker, whatever the image). network_block_all is
  passed on when the client asks; otherwise the pool's daemons give the
  sandbox egress to their allowlisted package hosts only (sbxd --net-mode egress), which no request can change.
- Images: any registry image or Dockerfile, unless `image_allowlist` is set. An image no live node has cached costs a
  pull: per user `new_images_per_day`, and for the whole trial `pulls_per_hour`. A Dockerfile is at most
  max_dockerfile_bytes; the SDKs cannot send local build files here.
- Per user: concurrent sandboxes, creates per day, command seconds per day, requests per second; for the trial:
  concurrent sandboxes. Request bodies (uploads) at most max_body_bytes. Stop/start off unless allow_stop_start.
- Ownership: the front records which user created each sandbox id and labels it; get, delete and every toolbox call
  check the record (another user's sandbox answers 404, as a missing one does); lists are filtered by the owner label.
- The 2.x Idempotency-Key is scoped to the user, so one user's key never returns another user's sandbox.
- Audit: one SQLite row per API call (user, time, method, path, sandbox, image, status, bytes, seconds, command size;
  command text only with log_commands).
- Error messages from the pool (status 400 and up) pass through `redact`: every match of its regular expressions is
  replaced, so a site can keep its host names, user names and paths out of what clients see. Every response names
  this server `open-daytona`, never the Python version.
- Kill switch: while `kill_file` exists (or after SIGUSR1, which creates it) every API call answers 503 and every
  trial sandbox, queued creates included, is deleted, again every 10 s while the file stays.
- The log never raises (gateway.Log): a full or over-quota disk drops lines and counts them. The background thread
  (watcher: the kill switch's purge, and charging commands nobody polled to completion) runs under a supervisor that
  restarts it (gateway.Threads); GET /healthz reports it.
Python 3.9+, standard library only.
"""
import argparse, base64, collections, hashlib, hmac, html, http.client, http.cookies, http.server, json, math, os, \
    re, secrets, signal, socket, socketserver, sqlite3, sys, threading, time, traceback, urllib.parse, urllib.request

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
# the inner gateway's image key (to tell cached images from new ones), and its never-raising log and thread supervisor
from gateway import Log, Threads, image_key  # noqa: E402

OWNER = "open-daytona.trial-owner"   # label: the GitHub user id that created the sandbox
TRIAL = "open-daytona.trial"         # label: on every trial sandbox ("1"), what the kill switch deletes by
CREATE = "open-daytona.trial-create"  # label: a token per create, so the caps count a create once whether the pool
                                      # lists it yet or it is still in flight here
RESERVED = "open-daytona."           # label prefix clients may not set (the inner layers use it too)
# the inner Daytona layers' docker-mode label (daytona_compat.DOCKER_LABEL), set to "0" on every trial create: a DinD
# image runs as a plain sandbox, so no trial sandbox gets Docker-in-Docker or a /var/lib/docker beyond max_disk_gb
NO_DOCKER = ("open-daytona.docker", "0")
SEG = re.compile(r"^[A-Za-z0-9._~-]{1,200}$")
DEFAULTS = {
    "bind": "127.0.0.1", "port": 8800,
    "public_url": "http://127.0.0.1:8800",           # what clients use; the toolbox URLs handed out point here
    "inner_url": "http://127.0.0.1:8790",            # the trial pool's gateway
    "inner_token_file": "~/.config/open-daytona-trial/inner-token",
    "data_dir": "~/.local/share/open-daytona-trial",  # trial.db, state secret; kill_file defaults to <data_dir>/KILL
    "kill_file": "",
    "github_client_id": "", "github_client_secret_file": "",
    "github_web": "https://github.com", "github_api": "https://api.github.com",
    "min_account_age_days": 30,
    "max_cpu": 2, "max_memory_gb": 4, "max_disk_gb": 10, "max_ttl_min": 30, "queue_sec": 300,
    "user_concurrent": 3, "user_per_day": 30, "user_exec_sec_per_day": 3600, "new_images_per_day": 5,
    "rate_per_sec": 10, "rate_burst": 60,
    "global_concurrent": 40, "pulls_per_hour": 30,
    "max_body_bytes": 16 << 20, "max_dockerfile_bytes": 64 << 10,
    "image_allowlist": None,                         # None: any image; a list of refs ("python:3.12-slim") or
                                                     # prefixes ending in "*" ("python:*", "ghcr.io/org/*")
    "allow_stop_start": False, "log_commands": False,
    "redact": [],                                    # regexes (case-insensitive) blanked out of the pool's error
                                                     # messages: host, user and path names of the site
}
SERVER = "open-daytona"
REDACTED = "[redacted]"


def redact(data, patterns):
    """`data` (a response body) with every match of `patterns` replaced: in each string of a JSON body, else in the
    text."""
    if not patterns or not data:
        return data

    def sub(s):
        for p in patterns:
            s = p.sub(REDACTED, s)
        return s

    def walk(o):
        if isinstance(o, str):
            return sub(o)
        if isinstance(o, list):
            return [walk(x) for x in o]
        if isinstance(o, dict):
            return {walk(k): walk(v) for k, v in o.items()}
        return o
    try:
        return json.dumps(walk(json.loads(data))).encode()
    except ValueError:
        return sub(data.decode("utf-8", "replace")).encode()


def now():
    return time.time()


def today(t=None):
    return time.strftime("%Y-%m-%d", time.gmtime(t or now()))


class Reject(Exception):
    """A request refused here: (status, message), answered in the caller's protocol envelope."""

    def __init__(self, status, message):
        Exception.__init__(self, message)
        self.status = status


def envelope(v2, status, message):
    if v2:
        codes = {400: "BAD_REQUEST", 401: "UNAUTHORIZED", 403: "FORBIDDEN", 404: "NOT_FOUND", 409: "CONFLICT",
                 411: "LENGTH_REQUIRED", 413: "PAYLOAD_TOO_LARGE", 429: "TOO_MANY_REQUESTS", 501: "NOT_IMPLEMENTED",
                 503: "SERVICE_UNAVAILABLE"}
        return {"code": codes.get(status, "ERROR"), "message": message, "source": "open-daytona-trial"}
    return {"statusCode": status, "message": message, "error": message}


# ---------------------------------------------------------------- storage

class DB:
    SCHEMA = """
    CREATE TABLE IF NOT EXISTS users (gh_id INTEGER PRIMARY KEY, login TEXT, gh_created TEXT, first_seen REAL,
                                      banned INTEGER DEFAULT 0);
    CREATE TABLE IF NOT EXISTS keys (hash TEXT PRIMARY KEY, gh_id INTEGER, created REAL, revoked REAL);
    CREATE TABLE IF NOT EXISTS sandboxes (id TEXT PRIMARY KEY, gh_id INTEGER, image TEXT, created REAL, deleted REAL);
    CREATE TABLE IF NOT EXISTS images (id TEXT PRIMARY KEY, dockerfile TEXT, created REAL);
    CREATE TABLE IF NOT EXISTS usage (gh_id INTEGER, day TEXT, creates INTEGER DEFAULT 0, exec_ms INTEGER DEFAULT 0,
                                      new_images INTEGER DEFAULT 0, PRIMARY KEY (gh_id, day));
    CREATE TABLE IF NOT EXISTS pulls (t REAL, gh_id INTEGER, image TEXT);
    CREATE TABLE IF NOT EXISTS audit (t REAL, gh_id INTEGER, login TEXT, ip TEXT, method TEXT, path TEXT, sid TEXT,
                                      image TEXT, status INTEGER, req_bytes INTEGER, resp_bytes INTEGER, secs REAL,
                                      cmd_bytes INTEGER, cmd TEXT, note TEXT);
    CREATE INDEX IF NOT EXISTS audit_user ON audit (gh_id, t);
    """

    def __init__(self, path):
        self.c = sqlite3.connect(path, check_same_thread=False, isolation_level=None)
        self.c.execute("PRAGMA journal_mode=WAL")
        self.c.executescript(self.SCHEMA)
        os.chmod(path, 0o600)
        self.lock = threading.Lock()

    def q(self, sql, args=()):
        with self.lock:
            return self.c.execute(sql, args).fetchall()

    def one(self, sql, args=()):
        r = self.q(sql, args)
        return r[0] if r else None

    def bump(self, gh_id, field, n=1):
        with self.lock:
            self.c.execute("INSERT OR IGNORE INTO usage (gh_id, day) VALUES (?, ?)", (gh_id, today()))
            self.c.execute("UPDATE usage SET %s = %s + ? WHERE gh_id = ? AND day = ?" % (field, field),
                           (n, gh_id, today()))

    def used(self, gh_id, field):
        r = self.one("SELECT %s FROM usage WHERE gh_id = ? AND day = ?" % field, (gh_id, today()))
        return r[0] if r else 0


def key_hash(key):
    return hashlib.sha256(key.encode()).hexdigest()


# ---------------------------------------------------------------- the front

class Front:
    def __init__(self, cfg):
        self.cfg = cfg
        self.data_dir = os.path.expanduser(cfg["data_dir"])
        os.makedirs(self.data_dir, mode=0o700, exist_ok=True)
        self.db = DB(os.path.join(self.data_dir, "trial.db"))
        self.kill_file = os.path.expanduser(cfg["kill_file"] or os.path.join(self.data_dir, "KILL"))
        sp = os.path.join(self.data_dir, "state-secret")
        if not os.path.exists(sp):
            with open(os.open(sp, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600), "w") as f:
                f.write(secrets.token_hex(32))
        self.state_secret = open(sp).read().strip().encode()
        u = urllib.parse.urlparse(cfg["inner_url"])
        self.inner = (u.hostname, u.port or 80)
        self.inner_token = open(os.path.expanduser(cfg["inner_token_file"])).read().strip() \
            if cfg.get("inner_token_file") else ""
        self.redact = [re.compile(p, re.I) for p in cfg.get("redact") or ()]
        self.lock = threading.Lock()
        self.inflight = collections.defaultdict(set)   # gh_id -> CREATE tokens of creates being forwarded now
        self.buckets = {}                        # gh_id or ip -> [tokens, last]
        self.pending = {}                        # (sid, command id) -> (gh_id, started): commands still running
        self._health = (0, None)

    # -- inner gateway ---------------------------------------------------------
    def call_inner(self, method, path, body=None, headers=None, timeout=600):
        h = {"Authorization": "Bearer " + self.inner_token, "Host": "%s:%d" % self.inner}
        h.update(headers or {})
        conn = http.client.HTTPConnection(self.inner[0], self.inner[1], timeout=timeout)
        try:
            conn.request(method, path, body=body, headers=h)
            r = conn.getresponse()
            return r.status, r.getheader("Content-Type", "application/json"), r.read()
        finally:
            conn.close()

    def trial_sandboxes(self):
        """Every trial sandbox and queued create the inner pool knows, as 0.x DTOs (they carry labels and state)."""
        q = urllib.parse.urlencode({"labels": json.dumps({TRIAL: "1"})})
        st, _, data = self.call_inner("GET", "/api/sandbox?" + q, timeout=120)
        if st != 200:
            raise Reject(503, "the trial pool is not answering (%d); try again shortly" % st)
        return [d for d in json.loads(data).get("items", []) if d.get("state") not in ("destroyed",)]

    def cached(self, spec):
        """True if a live node of the trial pool has this image (a create then pulls nothing)."""
        t, h = self._health
        if now() - t > 5 or h is None:
            st, _, data = self.call_inner("GET", "/v1/health", timeout=30)
            h = json.loads(data) if st == 200 else {"nodes": {}}
            self._health = (now(), h)
        for node in (h.get("nodes") or {}).values():
            if image_key(spec, node.get("arch") or "amd64", bool(node.get("env_outside")),
                         node.get("image_key_extra")) in set(node.get("images") or ()):
                return True
        return False

    # -- users -----------------------------------------------------------------
    def user_of(self, key):
        r = self.db.one("SELECT u.gh_id, u.login, u.banned FROM keys k JOIN users u ON u.gh_id = k.gh_id "
                        "WHERE k.hash = ? AND k.revoked IS NULL", (key_hash(key),))
        return {"id": r[0], "login": r[1], "banned": bool(r[2])} if r else None

    def issue_key(self, gh_id, login, gh_created):
        key = "odt_" + secrets.token_urlsafe(32)
        with self.db.lock:
            c = self.db.c
            c.execute("INSERT INTO users (gh_id, login, gh_created, first_seen) VALUES (?, ?, ?, ?) "
                      "ON CONFLICT(gh_id) DO UPDATE SET login = excluded.login", (gh_id, login, gh_created, now()))
            c.execute("UPDATE keys SET revoked = ? WHERE gh_id = ? AND revoked IS NULL", (now(), gh_id))
            c.execute("INSERT INTO keys (hash, gh_id, created) VALUES (?, ?, ?)", (key_hash(key), gh_id, now()))
        return key

    def rate_ok(self, who, rate=None, burst=None):
        rate = rate or self.cfg["rate_per_sec"]
        burst = burst or self.cfg["rate_burst"]
        with self.lock:
            tok, last = self.buckets.get(who, (burst, now()))
            tok = min(burst, tok + (now() - last) * rate)
            if tok < 1:
                self.buckets[who] = (tok, now())
                return False
            self.buckets[who] = (tok - 1, now())
            return True

    def owns(self, user, sid):
        r = self.db.one("SELECT gh_id FROM sandboxes WHERE id = ? AND deleted IS NULL", (sid,))
        return r is not None and r[0] == user["id"]

    # -- kill switch -----------------------------------------------------------
    def killed(self):
        return os.path.exists(self.kill_file)

    def purge(self):
        """Delete every trial sandbox and queued create on the inner pool, and log how many. Raises on a failure (the
        pool not answering, the database not writable); the watcher counts it and purges again next pass."""
        n = 0
        for d in self.trial_sandboxes():
            st, _, _ = self.call_inner("DELETE", "/api/sandbox/" + urllib.parse.quote(d["id"], safe=""),
                                       timeout=120)
            n += st == 200
        self.call_inner("DELETE", "/v1/sandboxes?" + urllib.parse.urlencode({"label": TRIAL + "=1"}), timeout=120)
        self.db.q("UPDATE sandboxes SET deleted = ? WHERE deleted IS NULL", (now(),))
        log("kill_switch_purge", deleted=n)

    WATCH_SEC = 10

    def watcher(self):
        """Thread (THREADS "watcher"), every WATCH_SEC: while the kill file exists, purge; then charge commands nobody
        polled to completion. The purge and each command's charge run in their own try, so a failure (the pool not
        answering, ENOSPC or a full database while the disk is full) is logged at most once a minute, counted in
        /healthz, and the rest of the pass still runs. Its log lines never raise (Log), so a full log disk cannot end
        it; a log line that once raised here ended this thread, and with it the kill switch's purge."""
        while True:
            clean = True
            if self.killed():
                clean &= THREADS.guard("watcher", "purge", self.purge)
            with self.lock:
                stale = [k for k, (_, t0) in self.pending.items() if now() - t0 > self.cfg["max_ttl_min"] * 60]
            for k in stale:
                clean &= THREADS.guard("watcher", "charge", self.finish_cmd, k, sid=k[0])
            THREADS.done("watcher", clean)
            time.sleep(self.WATCH_SEC)

    # -- command seconds -------------------------------------------------------
    def charge(self, user_id, secs, sid, note):
        secs = min(secs, self.cfg["max_ttl_min"] * 60)
        self.db.bump(user_id, "exec_ms", int(secs * 1000))
        self.db.q("INSERT INTO audit (t, gh_id, method, sid, secs, note) VALUES (?, ?, 'CMD', ?, ?, ?)",
                  (now(), user_id, sid, round(secs, 3), note))

    def start_cmd(self, user_id, sid, cid):
        with self.lock:
            self.pending[(sid, cid)] = (user_id, now())

    def finish_cmd(self, k):
        with self.lock:
            v = self.pending.pop(k, None)
        if v:
            self.charge(v[0], now() - v[1], k[0], "async command " + k[1])

    def finish_sandbox(self, sid):
        with self.lock:
            ks = [k for k in self.pending if k[0] == sid]
        for k in ks:
            self.finish_cmd(k)


FRONT = None
LOG = Log(None)  # stderr; main() opens --log
THREADS = Threads("front", log=lambda msg, **kv: LOG(msg, **kv))


def log(msg, **kv):
    """One line in the front's log. Never raises: a line the disk refuses is dropped and counted (gateway.Log)."""
    return LOG(msg, **kv)


def thread_report():
    """THREADS.report() without each thread's error text: /healthz is public, and an error can name a host path. The
    text is in the log (`watcher_error`, `thread_died`)."""
    return {name: {k: v for k, v in t.items() if k != "last_error"} for name, t in THREADS.report().items()}


# ---------------------------------------------------------------- create rewriting

def _num(v, name, default):
    if v is None or v == "":
        return default
    if isinstance(v, bool) or not isinstance(v, (int, float)) or not math.isfinite(v):
        raise Reject(400, "%s must be a number" % name)
    return v


def _cap(v, cap, what):
    if v > cap:
        raise Reject(400, "%s exceeds the trial limit of %s per sandbox" % (what, cap))
    if v <= 0:
        raise Reject(400, "%s must be positive" % what)
    return v


def _labels(v):
    if v is None:
        return {}
    if not isinstance(v, dict) or len(v) > 32:
        raise Reject(400, "labels must be an object of at most 32 string pairs")
    out = {}
    for k, x in v.items():
        if not isinstance(k, str) or not isinstance(x, str) or len(k) > 128 or len(x) > 512:
            raise Reject(400, "labels must be short strings")
        if k.startswith(RESERVED):
            raise Reject(400, "label keys starting with %s are reserved" % RESERVED)
        out[k] = x
    return out


def _env(v):
    if v is None:
        return None
    if not isinstance(v, dict) or not all(isinstance(k, str) and isinstance(x, str) for k, x in v.items()):
        raise Reject(400, "env must be an object of strings")
    if len(json.dumps(v)) > 64 << 10:
        raise Reject(400, "env is larger than 64 KiB")
    return v


def count_sandboxes(items, inflight, uid):
    """(the user's sandboxes, all trial sandboxes) for the caps: `items` the pool lists (made or queued), `inflight`
    {gh_id: CREATE tokens} of creates still waiting on the pool's answer here. A create is in both from when the pool
    has it until its answer is back, so each is counted once by its token; adding the two counts once refused a
    user's second and third concurrent creates as over the cap of 3."""
    listed = {((d.get("labels") or {}).get(CREATE) or d.get("id")): (d.get("labels") or {}).get(OWNER) for d in items}
    mine = {t for t, o in listed.items() if o == str(uid)} | inflight.get(uid, set())
    return len(mine), len(set(listed).union(*inflight.values()))


def _owner_labels(labels, user):
    return dict(labels, **{OWNER: str(user["id"]), TRIAL: "1", NO_DOCKER[0]: NO_DOCKER[1]})


def from_refs(dockerfile):
    """The image references a Dockerfile pulls: its FROM lines and COPY --from=<ref>."""
    refs = []
    for ln in dockerfile.splitlines():
        t = ln.strip().split()
        if len(t) >= 2 and t[0].upper() == "FROM":
            refs.append([x for x in t[1:] if not x.startswith("--")][0] if any(
                not x.startswith("--") for x in t[1:]) else "")
        elif len(t) >= 2 and t[0].upper() in ("COPY", "ADD"):
            refs += [x.split("=", 1)[1] for x in t[1:] if x.startswith("--from=")]
    return refs


def check_image(cfg, ref=None, dockerfile=None):
    if dockerfile is not None:
        if not isinstance(dockerfile, str):
            raise Reject(400, "dockerfile must be a string")
        if len(dockerfile.encode()) > cfg["max_dockerfile_bytes"]:
            raise Reject(400, "the Dockerfile is larger than the trial limit of %d bytes" % cfg["max_dockerfile_bytes"])
        refs = from_refs(dockerfile)
        if not refs:
            raise Reject(400, "the Dockerfile has no FROM line")
    else:
        if not isinstance(ref, str) or not ref or len(ref) > 300 or any(c.isspace() for c in ref):
            raise Reject(400, "give an image reference")
        refs = [ref]
    allow = cfg.get("image_allowlist")
    if allow is not None:
        for r in refs:
            if not any(r == a or (a.endswith("*") and r.startswith(a[:-1])) for a in allow):
                raise Reject(400, "image %s is not available on the trial; available: %s" % (r, ", ".join(allow)))


def rebuild_v0(cfg, b, user):
    """A 0.x create body rebuilt from the fields this front checks. -> (body, image spec for the cache key, label)"""
    if not isinstance(b, dict):
        raise Reject(400, "the body must be a JSON object")
    if _num(b.get("gpu"), "gpu", 0):
        raise Reject(400, "GPU sandboxes are not available")
    if b.get("volumes"):
        raise Reject(400, "volumes are not supported")
    bi = b.get("buildInfo") or {}
    if not isinstance(bi, dict):
        raise Reject(400, "buildInfo must be an object")
    if bi.get("contextHashes"):
        raise Reject(400, "images with local files are not supported; use a registry image or a Dockerfile without "
                          "local COPY/ADD sources")
    nb = {}
    if bi.get("dockerfileContent"):
        df = bi["dockerfileContent"]
        check_image(cfg, dockerfile=df)
        nb["buildInfo"] = {"dockerfileContent": df}
        spec, shown = {"dockerfile": df}, "dockerfile:" + hashlib.sha256(df.encode()).hexdigest()[:12]
        if re.fullmatch(r"\s*FROM\s+\S+\s*", df, re.I):
            shown = from_refs(df)[0]
    elif b.get("snapshot"):
        check_image(cfg, ref=b["snapshot"])
        nb["snapshot"] = b["snapshot"]
        spec, shown = {"image": b["snapshot"]}, b["snapshot"]
    else:
        raise Reject(400, "give an image (Image.base(...) or a Dockerfile) or a snapshot name usable as an image")
    nb["cpu"] = int(_cap(_num(b.get("cpu"), "cpu", 1), cfg["max_cpu"], "cpu %s" % b.get("cpu")))
    nb["memory"] = int(_cap(_num(b.get("memory"), "memory", 1), cfg["max_memory_gb"],
                            "memory %s GiB" % b.get("memory")))
    nb["disk"] = int(_cap(_num(b.get("disk"), "disk", 3), cfg["max_disk_gb"], "disk %s GiB" % b.get("disk")))
    for k in ("cpu", "memory", "disk"):
        if b.get(k) is not None and b[k] != nb[k]:
            raise Reject(400, "%s must be a whole number" % k)
    ttl = _num(b.get("ttlMinutes"), "ttlMinutes", 0) or cfg["max_ttl_min"]
    nb["ttlMinutes"] = int(_cap(ttl, cfg["max_ttl_min"], "ttl %s minutes" % ttl))
    stop = _num(b.get("autoStopInterval"), "autoStopInterval", 15)
    nb["autoStopInterval"] = int(min(stop, nb["ttlMinutes"])) if stop > 0 else nb["ttlMinutes"]
    nb["networkBlockAll"] = bool(b.get("networkBlockAll"))
    q = _num(b.get("queueTimeout"), "queueTimeout", cfg["queue_sec"])
    nb["queueTimeout"] = int(min(q or cfg["queue_sec"], cfg["queue_sec"]))
    nb["labels"] = _owner_labels(_labels(b.get("labels")), user)
    env = _env(b.get("env"))
    if env:
        nb["env"] = env
    if b.get("name") is not None:
        if not isinstance(b["name"], str) or len(b["name"]) > 128:
            raise Reject(400, "name must be a string of at most 128 characters")
        nb["name"] = b["name"]
    return nb, spec, shown


def rebuild_v2(cfg, b, user, image_dockerfile):
    """A 2.x create body rebuilt from the fields this front checks. -> (body, image spec, label)"""
    if not isinstance(b, dict):
        raise Reject(400, "the body must be a JSON object")
    for f in ("ports", "volumes", "secrets"):
        if b.get(f):
            raise Reject(400, "%s are not supported" % f)
    image = b.get("image") or "debian:bookworm-slim"
    if not isinstance(image, str):
        raise Reject(400, "image must be a string")
    if image.startswith("img_"):
        df = image_dockerfile(image)
        if df is None:
            raise Reject(404, "image %s not found" % image)
        spec, shown = {"dockerfile": df}, image
    else:
        check_image(cfg, ref=image)
        spec, shown = {"dockerfile": "FROM %s\n" % image}, image
    nb = {"image": image}
    cpus = [_num(b.get(k), k, None) for k in ("cpu", "cores_max")]
    cpu = next((c for c in cpus if c), 1)
    for c in cpus:
        if c:
            _cap(c, cfg["max_cpu"], "cpu %s" % c)
    nb["cpu"] = max(1, int(math.ceil(cpu)))
    mems = [_num(b.get(k), k, None) for k in ("memory_mib", "memory_max_mib")]
    for m in mems:
        if m:
            _cap(m, cfg["max_memory_gb"] * 1024, "memory %s MiB" % m)
    nb["memory_mib"] = int(next((m for m in mems if m), 1024))
    disks = [_num(b.get(k), k, None) for k in ("disk_mib", "disk_max_mib")]
    for d in disks:
        if d:
            _cap(d, cfg["max_disk_gb"] * 1024, "disk %s MiB" % d)
    nb["disk_mib"] = int(next((d for d in disks if d), 3072))
    life = b.get("lifecycle_policy") or {}
    if not isinstance(life, dict):
        raise Reject(400, "lifecycle_policy must be an object")
    ttl = _num(life.get("timeout_seconds"), "timeout_seconds", 0) or cfg["max_ttl_min"] * 60
    ttl = int(_cap(ttl, cfg["max_ttl_min"] * 60, "timeout %s seconds" % ttl))
    idle = _num(life.get("idle_expiry_seconds"), "idle_expiry_seconds", 900)
    nb["lifecycle_policy"] = {"timeout_seconds": ttl, "idle_expiry_seconds": int(min(idle, ttl)) if idle > 0 else ttl}
    np_ = b.get("network_policy")
    if isinstance(np_, dict) and np_.get("block_all"):
        nb["network_policy"] = {"block_all": True}
    ct = _num(b.get("create_timeout_seconds"), "create_timeout_seconds", None)
    nb["create_timeout_seconds"] = int(cfg["queue_sec"] if ct is None or ct < 0 else min(ct, cfg["queue_sec"]))
    nb["wait_seconds"] = min(60, max(0, _num(b.get("wait_seconds"), "wait_seconds", 60)))
    nb["labels"] = _owner_labels(_labels(b.get("labels")), user)
    env = _env(b.get("env"))
    if env:
        nb["env"] = env
    if b.get("name") is not None:
        if not isinstance(b["name"], str) or len(b["name"]) > 128:
            raise Reject(400, "name must be a string of at most 128 characters")
        nb["name"] = b["name"]
    return nb, spec, shown


# ---------------------------------------------------------------- response rewriting

def rewrite(obj, user, toolbox_url, owned_only=False):
    """Point toolbox URLs at this front, drop the front's labels; with owned_only, keep only the user's list items."""
    if isinstance(obj, list):
        return [rewrite(x, user, toolbox_url) for x in obj
                if not owned_only or not isinstance(x, dict) or
                (x.get("labels") or {}).get(OWNER) == str(user["id"])]
    if isinstance(obj, dict):
        out = {}
        for k, v in obj.items():
            if k in ("toolboxProxyUrl", "toolbox_proxy_url") and isinstance(v, str):
                v = toolbox_url
            elif k == "labels" and isinstance(v, dict):
                v = {a: b for a, b in v.items() if not a.startswith(RESERVED + "trial") and a != NO_DOCKER[0]}
            elif k in ("items", "sandboxes") and isinstance(v, list):
                v = rewrite(v, user, toolbox_url, owned_only)
            else:
                v = rewrite(v, user, toolbox_url)
            out[k] = v
        if owned_only and "total" in out:
            out["total"] = len(out.get("sandboxes") or out.get("items") or [])
        return out
    return obj


# ---------------------------------------------------------------- HTTP

class ToHome(Exception):
    pass


def prefers_html(accept):
    """True when an Accept header ranks text/html above JSON, as a browser's does; an SDK's (*/* or JSON) does not."""
    q = {}
    for part in (accept or "").split(","):
        bits = [b.strip() for b in part.split(";")]
        w = 1.0
        for b in bits[1:]:
            if b.startswith("q="):
                try:
                    w = float(b[2:])
                except ValueError:
                    w = 0.0
        q[bits[0].lower()] = w
    html_q = q.get("text/html", 0.0)
    json_q = q.get("application/json", q.get("application/*", q.get("*/*", 0.0)))
    return html_q > json_q


PAGE = """<!doctype html><html><head><meta charset="utf-8"><meta name="viewport" content="width=device-width">
<title>open-daytona trial</title>
<meta name="description" content="%(desc)s"><meta property="og:type" content="website">
<meta property="og:title" content="open-daytona trial"><meta property="og:description" content="%(desc)s">
<meta property="og:image" content="%(img)s"><meta name="twitter:card" content="summary_large_image">
<meta name="twitter:image" content="%(img)s"><style>body{font:16px/1.5 system-ui,sans-serif;max-width:46rem;margin:2rem auto;
padding:0 1rem}pre{background:#f4f4f4;padding:.8rem;overflow-x:auto}td{padding:.1rem .8rem .1rem 0}</style></head>
<body>%%s</body></html>""" % {
    "desc": "Free sandboxes for the unmodified Daytona Python SDK: sign in with GitHub to get a trial key.",
    "img": "https://zhifei.li/open-daytona/assets/social-preview.png"}


class Handler(http.server.BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"
    disable_nagle_algorithm = True

    def version_string(self):
        return SERVER

    def log_message(self, fmt, *a):
        pass

    def _send(self, code, data, ctype="application/json", headers=None):
        if isinstance(data, str):  # an HTML page; json.dumps would send it as a quoted string literal
            data = data.encode()
        elif not isinstance(data, bytes):
            data = json.dumps(data).encode()
        self.send_response(code)
        self.send_header("Content-Type", ctype)
        self.send_header("Content-Length", str(len(data)))
        self.send_header("Cache-Control", "no-store")
        for k, v in (headers or {}).items():
            self.send_header(k, v)
        self.end_headers()
        self.wfile.write(data)

    def client_ip(self):
        return self.headers.get("CF-Connecting-IP") or self.client_address[0]

    # -- web pages: landing, GitHub sign-in ----------------------------------------
    def web(self, u):
        F, cfg = FRONT, FRONT.cfg
        if not F.rate_ok("ip:" + self.client_ip(), rate=1, burst=20):
            return self._send(429, PAGE % "<p>Too many requests; wait a minute.</p>", "text/html")
        if u.path == "/":
            rows = "".join("<tr><td>%s</td><td>%s</td></tr>" % r for r in [
                ("per sandbox", "%d cores, %d GiB memory, %d GiB disk, %d minutes" % (
                    cfg["max_cpu"], cfg["max_memory_gb"], cfg["max_disk_gb"], cfg["max_ttl_min"])),
                ("per user", "%d sandboxes at once, %d per day, %d command-minutes per day, %d new images per day" % (
                    cfg["user_concurrent"], cfg["user_per_day"], cfg["user_exec_sec_per_day"] // 60,
                    cfg["new_images_per_day"])),
                ("network", "package hosts only (PyPI, Debian/Ubuntu, npm, GitHub, Hugging Face, uv installer)")])
            base = html.escape(cfg["public_url"].rstrip("/"))
            note = ("<p style='background:#fff6d6;padding:.6rem .8rem'>You opened the API address in a browser. "
                    "<code>%s/api</code> (or <code>%s/api/v2</code> for SDK 2.x) is the value for "
                    "<code>DAYTONA_API_URL</code> (<code>DAYTONA_V2_API_URL</code>); the SDK talks to it, not a "
                    "browser. Sign in below to get a key.</p>" % (base, base)
                    if "from=api" in u.query.split("&") else "")
            body = (note + "<h1>open-daytona trial</h1><p>Try <a href='https://github.com/andylizf/open-daytona'>open-daytona"
                    "</a> with the unmodified <code>daytona</code> Python SDK. Sign in with GitHub to get a key.</p>"
                    "<p><a href='/login'>Sign in with GitHub</a></p><table>%s</table>"
                    "<p>Not affiliated with or endorsed by Daytona Platforms, Inc.</p>") % rows
            return self._send(200, PAGE % body, "text/html")
        if u.path == "/healthz":
            return self._send(503 if F.killed() else 200, {"ok": not F.killed(), "threads": thread_report()})
        if u.path == "/login":
            nonce = secrets.token_urlsafe(16)
            ts = str(int(now()))
            sig = hmac.new(F.state_secret, (nonce + "." + ts).encode(), hashlib.sha256).hexdigest()[:32]
            q = urllib.parse.urlencode({"client_id": cfg["github_client_id"], "state": "%s.%s.%s" % (nonce, ts, sig),
                                        "redirect_uri": cfg["public_url"].rstrip("/") + "/auth/callback",
                                        "allow_signup": "false"})
            secure = "; Secure" if cfg["public_url"].startswith("https://") else ""
            return self._send(302, b"", "text/plain", {
                "Location": cfg["github_web"].rstrip("/") + "/login/oauth/authorize?" + q,
                "Set-Cookie": "od_oauth=%s; Path=/auth; Max-Age=600; HttpOnly; SameSite=Lax%s" % (nonce, secure)})
        if u.path == "/auth/callback":
            return self.callback(dict(urllib.parse.parse_qsl(u.query)))
        return self._send(404, PAGE % "<p>Not found.</p>", "text/html")

    def callback(self, q):
        F, cfg = FRONT, FRONT.cfg

        def page(code, msg):
            return self._send(code, PAGE % msg, "text/html")
        try:
            nonce, ts, sig = (q.get("state") or "").split(".")
        except ValueError:
            return page(400, "<p>Bad sign-in state; <a href='/login'>start again</a>.</p>")
        want = hmac.new(F.state_secret, (nonce + "." + ts).encode(), hashlib.sha256).hexdigest()[:32]
        cookie = http.cookies.SimpleCookie(self.headers.get("Cookie") or "")
        if not hmac.compare_digest(sig, want) or now() - int(ts) > 600 or \
                "od_oauth" not in cookie or not hmac.compare_digest(cookie["od_oauth"].value, nonce):
            return page(400, "<p>The sign-in expired or came from elsewhere; <a href='/login'>start again</a>.</p>")
        try:
            secret = open(os.path.expanduser(cfg["github_client_secret_file"])).read().strip()
            req = urllib.request.Request(
                cfg["github_web"].rstrip("/") + "/login/oauth/access_token",
                data=urllib.parse.urlencode({"client_id": cfg["github_client_id"], "client_secret": secret,
                                             "code": q.get("code", "")}).encode(),
                headers={"Accept": "application/json"})
            tok = json.loads(urllib.request.urlopen(req, timeout=20).read()).get("access_token")
            if not tok:
                return page(400, "<p>GitHub did not confirm the sign-in; <a href='/login'>try again</a>.</p>")
            req = urllib.request.Request(cfg["github_api"].rstrip("/") + "/user",
                                         headers={"Authorization": "Bearer " + tok,
                                                  "Accept": "application/vnd.github+json"})
            gu = json.loads(urllib.request.urlopen(req, timeout=20).read())
        except (OSError, ValueError) as e:
            log("oauth_error", error=repr(e))
            return page(502, "<p>Could not reach GitHub; try again shortly.</p>")
        gh_id, login, created = int(gu["id"]), str(gu["login"]), str(gu.get("created_at") or "")
        try:
            age_days = (now() - time.mktime(time.strptime(created, "%Y-%m-%dT%H:%M:%SZ")) + time.timezone) / 86400
        except ValueError:
            age_days = 0
        r = F.db.one("SELECT banned FROM users WHERE gh_id = ?", (gh_id,))
        if r and r[0]:
            log("signin_banned", gh_id=gh_id, login=login)
            return page(403, "<p>This account cannot use the trial.</p>")
        if age_days < cfg["min_account_age_days"]:
            log("signin_too_new", gh_id=gh_id, login=login, age_days=round(age_days, 1))
            return page(403, "<p>The trial needs a GitHub account at least %d days old.</p>"
                        % cfg["min_account_age_days"])
        key = F.issue_key(gh_id, login, created)
        log("signin", gh_id=gh_id, login=login, ip=self.client_ip())
        base = cfg["public_url"].rstrip("/")
        body = ("<h1>Your open-daytona trial key</h1><p>Signed in as <b>%s</b>. This key is shown once; signing in "
                "again replaces it.</p><pre>export DAYTONA_API_KEY=%s\n"
                "export DAYTONA_API_URL=%s/api          # daytona&lt;1 (SDK 0.x)\n"
                "export DAYTONA_V2_API_URL=%s/api/v2    # daytona 2.x</pre>"
                "<pre>pip install daytona\npython - &lt;&lt;'EOF'\nfrom daytona import Daytona\n"
                "sb = Daytona().v2.create(image=\"python:3.12-slim\")\nprint(sb.exec(\"python -c 'print(6*7)'\"))\n"
                "sb.delete()\nEOF</pre>") % (html.escape(login), key, base, base)
        return page(200, body)

    # -- the API ---------------------------------------------------------------------
    def dispatch(self, method):
        u = urllib.parse.urlparse(self.path)
        if not (u.path == "/api" or u.path.startswith("/api/")):
            if method == "GET":
                return self.web(u)
            return self._send(404, {"error": "no such path"})
        raw = [p for p in u.path.split("/") if p]
        v2 = raw[1:2] == ["v2"]
        parts = [urllib.parse.unquote(p) for p in raw[2 if v2 else 1:]]
        t0 = now()
        F, cfg = FRONT, FRONT.cfg
        rec = {"method": method, "path": u.path[:300], "ip": self.client_ip()}
        user = None
        try:
            if method == "GET" and u.path in ("/api", "/api/v2") and "Authorization" not in self.headers \
                    and prefers_html(self.headers.get("Accept")):
                # a browser that followed the DAYTONA_API_URL value (linkified in posts): send it to the home page
                raise ToHome()
            if F.killed():
                raise Reject(503, "the open-daytona trial is paused; try again later")
            if self.headers.get("Transfer-Encoding"):
                raise Reject(411, "send a Content-Length")
            n = int(self.headers.get("Content-Length") or 0)
            if n > cfg["max_body_bytes"]:
                # read it away first (up to 128 MiB), so the client gets this answer and not a broken pipe
                self.close_connection = True
                left = min(n, 128 << 20)
                while left > 0:
                    chunk = self.rfile.read(min(left, 1 << 20))
                    if not chunk:
                        break
                    left -= len(chunk)
                raise Reject(413, "request body of %d bytes is over the trial limit of %d bytes (uploads included)"
                             % (n, cfg["max_body_bytes"]))
            h = self.headers.get("Authorization", "")
            user = F.user_of(h[7:].strip()) if h.startswith("Bearer ") else None
            body = self.rfile.read(n) if n else None
            rec["req_bytes"] = n
            if user is None:
                raise Reject(401, "unknown or revoked API key: sign in at %s/login to get one" % cfg["public_url"])
            if user["banned"]:
                raise Reject(403, "this account cannot use the trial")
            if not F.rate_ok(user["id"]):
                raise Reject(429, "rate limit: at most %s requests per second (burst %s)" % (
                    cfg["rate_per_sec"], cfg["rate_burst"]))
            if any(not SEG.match(p) or p in (".", "..") for p in parts):
                raise Reject(400, "path segments must be plain ids")
            st, ct, data, extra = self.route(method, v2, parts, u, body, user, rec)
            if st >= 400:
                data = redact(data, F.redact)
        except ToHome:
            st, ct, data = 302, "text/plain", b""
            extra = {"headers": {"Location": cfg["public_url"].rstrip("/") + "/?from=api"}}
            rec["note"] = "browser sent to the home page"
        except Reject as e:
            st, ct, data, extra = e.status, "application/json", json.dumps(envelope(v2, e.status, str(e))).encode(), {}
            rec["note"] = str(e)[:300]
        except Exception as e:
            log("http_error", path=self.path, error=traceback.format_exc()[-800:])
            st, ct, data, extra = 500, "application/json", json.dumps(envelope(v2, 500, "internal error")).encode(), {}
            rec["note"] = repr(e)[:300]
        if extra.get("upgrade"):
            extra["upgrade"](self)
            data = b""
        else:
            self._send(st, data, ct, extra.get("headers"))
        cmd = rec.pop("cmd", None)
        F.db.q("INSERT INTO audit (t, gh_id, login, ip, method, path, sid, image, status, req_bytes, resp_bytes, secs, "
               "cmd_bytes, cmd, note) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
               (t0, user and user["id"], user and user["login"], rec["ip"], method, rec["path"], rec.get("sid"),
                rec.get("image"), st, rec.get("req_bytes", 0), len(data), round(now() - t0, 3),
                len(cmd.encode()) if cmd else None, cmd if cmd and cfg["log_commands"] else None, rec.get("note")))

    def route(self, method, v2, parts, u, body, user, rec):
        F, cfg = FRONT, FRONT.cfg
        prefix = "/api/v2" if v2 else "/api"
        toolbox_url = cfg["public_url"].rstrip("/") + prefix + "/toolbox"
        notfound = Reject(404, "Sandbox with ID or name %s not found" % (parts[1] if len(parts) > 1 else ""))
        coll = "sandboxes" if v2 else "sandbox"

        def fwd(path, data=body, timeout=600, headers=None):
            h = {"Content-Type": self.headers.get("Content-Type") or "application/json"}
            h.update(headers or {})
            st, ct, out = F.call_inner(method, path, data, h, timeout)
            if ct.startswith("application/json") and out:
                try:
                    out = json.dumps(rewrite(json.loads(out), user, toolbox_url)).encode()
                except ValueError:
                    pass
            return st, ct, out, {}

        def body_json():
            try:
                return json.loads(body or b"{}")
            except ValueError:
                raise Reject(400, "the body must be JSON")

        # create
        if parts == [coll] and method == "POST":
            if v2:
                nb, spec, shown = rebuild_v2(cfg, body_json(), user, self.image_dockerfile)
            else:
                nb, spec, shown = rebuild_v0(cfg, body_json(), user)
            rec["image"] = shown
            return self.create(v2, nb, spec, shown, user, toolbox_url, rec)
        # list: the owner label is added to the query and the answer filtered by it again
        if method == "GET" and (parts == [coll] or parts == [coll, "paginated" if not v2 else "search"]):
            q = dict(urllib.parse.parse_qsl(u.query))
            try:
                want = json.loads(q.get("labels") or "{}")
                assert isinstance(want, dict)
            except (ValueError, AssertionError):
                raise Reject(400, "labels must be a JSON object")
            want = {k: v for k, v in want.items() if not str(k).startswith(RESERVED)}
            want[OWNER] = str(user["id"])
            q["labels"] = json.dumps(want)
            st, ct, out = F.call_inner("GET", "%s/%s?%s" % (prefix, "/".join(parts), urllib.parse.urlencode(q)),
                                       timeout=120)
            if st == 200:
                out = json.dumps(rewrite(json.loads(out), user, toolbox_url, owned_only=True)).encode()
            return st, ct, out, {}
        # images (2.x builds): a Dockerfile is checked here and built by the pool when a sandbox uses it
        if v2 and parts == ["images"] and method == "POST":
            b = body_json()
            if b.get("context_upload_id"):
                raise Reject(400, "images with local files are not supported")
            src = b.get("source") or {}
            df = b.get("dockerfile") or ("FROM %s\n" % src["ref"] if isinstance(src, dict) and src.get("ref") else None)
            if not df:
                raise Reject(400, "give a dockerfile or a registry source")
            check_image(cfg, dockerfile=df)
            st, ct, out, x = fwd(prefix + "/images", json.dumps({"dockerfile": df}).encode())
            if st == 200:
                img = json.loads(out).get("id")
                F.db.q("INSERT OR REPLACE INTO images (id, dockerfile, created) VALUES (?, ?, ?)", (img, df, now()))
            return st, ct, out, x
        if v2 and len(parts) == 2 and parts[0] == "images" and method == "GET":
            return fwd(prefix + "/images/" + parts[1])
        if not v2 and parts[:1] == ["object-storage"]:
            raise Reject(400, "images with local files are not supported; use a registry image or a Dockerfile "
                              "without local COPY/ADD sources")
        # one sandbox
        if len(parts) >= 2 and parts[0] == coll:
            sid, sub = parts[1], parts[2:]
            rec["sid"] = sid
            if not F.owns(user, sid):
                raise notfound
            path = "%s/%s/%s" % (prefix, coll, "/".join(urllib.parse.quote(p, safe="") for p in parts[1:]))
            if u.query:
                path += "?" + u.query
            if not sub and method in ("GET", "DELETE"):
                out = fwd(path, None, timeout=600)
                if method == "DELETE" and out[0] in (200, 404):
                    F.db.q("UPDATE sandboxes SET deleted = ? WHERE id = ?", (now(), sid))
                    F.finish_sandbox(sid)
                return out
            if sub in (["stop"], ["start"]) and method == "POST":
                if not cfg["allow_stop_start"]:
                    raise Reject(403, "stop and start are disabled on the trial (a stopped sandbox holds node disk); "
                                      "delete the sandbox and create a new one")
                return fwd(path, body, timeout=1800)
            if not v2 and sub == ["last-activity"] and method == "POST":
                return fwd(path, body)  # sandbox.refresh_activity(), Harbor's keepalive; owner checked above
            if not v2 and sub == ["toolbox-proxy-url"] and method == "GET":
                return 200, "application/json", json.dumps({"url": toolbox_url}).encode(), {}
            if not v2 and len(sub) == 2 and sub[0] in ("autostop", "autoarchive", "autodelete", "autopause", "ttl") \
                    and method == "POST":
                return fwd(path, body)  # accepted and not applied by the layer: the TTLs are fixed at create
            if v2 and sub == ["lifecycle-policy"] and method == "PATCH":
                return fwd(path, body)  # accepted and not applied by the layer
            if v2 and sub == ["reset-idle-timer"] and method == "POST":
                return fwd(path, body)
            raise Reject(501, "not supported on the trial: %s %s/%s" % (method, prefix, "/".join(parts)))
        # toolbox: commands, sessions and files of one sandbox
        if len(parts) >= 3 and parts[0] == "toolbox":
            sid, rest = parts[1], parts[2:]
            rec["sid"] = sid
            if not F.owns(user, sid):
                raise notfound
            return self.toolbox(v2, sid, rest, method, u, body, user, rec, fwd)
        raise Reject(501, "not supported on the trial: %s %s/%s" % (method, prefix, "/".join(parts)))

    def image_dockerfile(self, img_id):
        r = FRONT.db.one("SELECT dockerfile FROM images WHERE id = ?", (img_id,))
        return r[0] if r else None

    def create(self, v2, nb, spec, shown, user, toolbox_url, rec):
        F, cfg = FRONT, FRONT.cfg
        uid = user["id"]
        if F.db.used(uid, "creates") >= cfg["user_per_day"]:
            raise Reject(429, "daily limit: %d sandboxes per user per day (resets 00:00 UTC)" % cfg["user_per_day"])
        # pulls a create may cost: none if a node has the image; else one per image its Dockerfile names (FROM and
        # each COPY --from), counted against both pull caps
        new_image = not F.cached(spec)
        need = (len(from_refs(spec["dockerfile"])) if spec.get("dockerfile") else 1) if new_image else 0
        with F.lock:  # the caps are checked and the create counted in flight under one lock
            mine, total = count_sandboxes(F.trial_sandboxes(), F.inflight, uid)
            if mine >= cfg["user_concurrent"]:
                raise Reject(429, "concurrency limit: %d sandboxes at once per user; delete one first"
                             % cfg["user_concurrent"])
            if total >= cfg["global_concurrent"]:
                raise Reject(429, "the trial pool is full (%d sandboxes); try again in a few minutes" % total)
            if need:
                if F.db.used(uid, "new_images") + need > cfg["new_images_per_day"]:
                    raise Reject(429, "image limit: %d image pulls per user per day for images the trial pool has not "
                                      "cached yet; %s is not cached and needs %d (resets 00:00 UTC)" % (
                                          cfg["new_images_per_day"], shown, need))
                pulls = F.db.one("SELECT COUNT(*) FROM pulls WHERE t > ?", (now() - 3600,))[0]
                if pulls + need > cfg["pulls_per_hour"]:
                    raise Reject(429, "the trial pool's image-pull budget (%d new images per hour) is used up; %s is "
                                      "not cached; try again later or use a cached image" % (cfg["pulls_per_hour"], shown))
                F.db.bump(uid, "new_images", need)
                for _ in range(need):
                    F.db.q("INSERT INTO pulls (t, gh_id, image) VALUES (?, ?, ?)", (now(), uid, shown))
            token = secrets.token_hex(12)
            nb["labels"] = dict(nb.get("labels") or {}, **{CREATE: token})
            F.inflight[uid].add(token)
            F.db.bump(uid, "creates")
        try:
            headers = {"Content-Type": "application/json"}
            idem = self.headers.get("Idempotency-Key")
            if v2 and idem:  # scoped to the user: another user's key never names this create
                headers["Idempotency-Key"] = hashlib.sha256(("%s:%s" % (uid, idem)).encode()).hexdigest()
            st, ct, out = F.call_inner("POST", "/api/v2/sandboxes" if v2 else "/api/sandbox", json.dumps(nb).encode(),
                                       headers, timeout=3600)
            if st == 200:
                d = json.loads(out)
                F.db.q("INSERT OR IGNORE INTO sandboxes (id, gh_id, image, created) VALUES (?, ?, ?, ?)",
                       (d["id"], uid, shown, now()))
                rec["sid"] = d["id"]
                out = json.dumps(rewrite(d, user, toolbox_url)).encode()
                log("create", gh_id=uid, login=user["login"], id=d["id"], image=shown, new_image=new_image)
            return st, ct, out, {}
        finally:
            with F.lock:
                F.inflight[uid].discard(token)
                if not F.inflight[uid]:
                    del F.inflight[uid]

    def toolbox(self, v2, sid, rest, method, u, body, user, rec, fwd):
        F, cfg = FRONT, FRONT.cfg
        uid = user["id"]
        prefix = "/api/v2" if v2 else "/api"
        path = "%s/toolbox/%s" % (prefix, "/".join(urllib.parse.quote(p, safe="") for p in [sid] + rest))
        if u.query:
            path += "?" + u.query
        starts = (not v2 and method == "POST" and (rest == ["process", "execute"] or
                                                    (rest[:2] == ["process", "session"] and rest[3:] == ["exec"]))) or \
                 (v2 and method == "POST" and rest == ["processes"])
        b = {}
        if starts:
            try:
                b = json.loads(body or b"{}")
            except ValueError:
                raise Reject(400, "the body must be JSON")
            if v2 and b.get("kind") == "session":
                starts = False
        if starts:
            used = F.db.used(uid, "exec_ms") / 1000.0
            if used >= cfg["user_exec_sec_per_day"]:
                raise Reject(429, "command-time limit: %d command-seconds per user per day used (resets 00:00 UTC)"
                             % cfg["user_exec_sec_per_day"])
            cmd = b.get("command") or b.get("shellCommand") or " ".join(b.get("argv") or [])
            rec["cmd"] = str(cmd)
            if not v2 and rest == ["process", "execute"]:
                t = b.get("timeout")
                cap = cfg["max_ttl_min"] * 60
                b["timeout"] = int(min(t, cap)) if isinstance(t, (int, float)) and t > 0 else cap
                body = json.dumps(b).encode()
        # the 0.x log WebSocket: owner checked above; relayed to the inner gateway as is
        if (self.headers.get("Upgrade") or "").lower() == "websocket" and method == "GET":
            cid = rest[4] if len(rest) >= 6 and rest[3] == "command" else None
            return 101, "", b"", {"upgrade": lambda h: self.ws_relay(path, sid, cid)}
        t0 = now()
        st, ct, out, x = fwd(path, body, timeout=3600)
        try:
            r = json.loads(out) if ct.startswith("application/json") and out else None
        except ValueError:
            r = None
        if st != 200:
            return st, ct, out, x
        if starts:
            # a command that finished in this request costs its wall time; one still running is charged when the
            # front sees it end (or at delete, or after the TTL)
            cid = (r or {}).get("cmdId") or (r or {}).get("id")
            done = isinstance(r, dict) and (r.get("exitCode") is not None or r.get("state") == "terminal"
                                            or (not v2 and rest == ["process", "execute"]))
            if done:
                F.charge(uid, now() - t0, sid, "command")
            elif cid:
                F.start_cmd(uid, sid, cid)
        else:
            cid = None
            if not v2 and len(rest) >= 5 and rest[3] == "command" and isinstance(r, dict) and \
                    r.get("exitCode") is not None:
                cid = rest[4]
            if v2 and len(rest) >= 2 and rest[0] == "processes":
                ended = (isinstance(r, dict) and (r.get("state") == "terminal" or r.get("exitCode") is not None
                                                  or r.get("eof") is True)) or \
                        (ct.startswith("text/event-stream") and b"event: eof" in out)
                cid = rest[1] if ended else None
            if cid:
                F.finish_cmd((sid, cid))
        return st, ct, out, x

    def ws_relay(self, path, sid, cid):
        """Relay a WebSocket upgrade to the inner gateway with the pool token, bytes both ways until either side
        closes."""
        F = FRONT
        self.close_connection = True
        up = socket.create_connection(F.inner, timeout=3600)
        head = ["GET %s HTTP/1.1" % path, "Host: %s:%d" % F.inner, "Authorization: Bearer " + F.inner_token]
        for k in ("Upgrade", "Connection", "Sec-WebSocket-Key", "Sec-WebSocket-Version", "Sec-WebSocket-Extensions"):
            if self.headers.get(k):
                head.append("%s: %s" % (k, self.headers[k]))
        up.sendall(("\r\n".join(head) + "\r\n\r\n").encode())
        cl = self.connection
        # the pool's answer head, with this server's name in it; what follows it goes through untouched
        resp = b""
        while b"\r\n\r\n" not in resp and len(resp) < 65536:
            d = up.recv(65536)
            if not d:
                break
            resp += d
        head_b, sep, rest = resp.partition(b"\r\n\r\n")
        lines = [ln for ln in head_b.split(b"\r\n") if not ln.lower().startswith(b"server:")]
        if sep:
            lines.insert(1, b"Server: " + SERVER.encode())
        cl.sendall(b"\r\n".join(lines) + sep + rest)

        def pump(a, b):
            try:
                while True:
                    d = a.recv(65536)
                    if not d:
                        break
                    b.sendall(d)
            except OSError:
                pass
            finally:
                for s in (a, b):
                    try:
                        s.shutdown(socket.SHUT_RDWR)
                    except OSError:
                        pass
        t = threading.Thread(target=pump, args=(cl, up), daemon=True)
        t.start()
        pump(up, cl)
        t.join(5)
        up.close()
        if cid:
            F.finish_cmd((sid, cid))

    def do_GET(self):
        self.dispatch("GET")

    def do_POST(self):
        self.dispatch("POST")

    def do_PUT(self):
        self.dispatch("PUT")

    def do_DELETE(self):
        self.dispatch("DELETE")

    def do_PATCH(self):
        self.dispatch("PATCH")


class ThreadingServer(socketserver.ThreadingMixIn, http.server.HTTPServer):
    daemon_threads = True
    allow_reuse_address = True
    request_queue_size = 256


# ---------------------------------------------------------------- admin

def admin(F, cmd, args):
    db = F.db
    if cmd == "users":
        for r in db.q("SELECT gh_id, login, gh_created, banned, (SELECT COUNT(*) FROM keys k WHERE k.gh_id = u.gh_id "
                      "AND k.revoked IS NULL) FROM users u ORDER BY first_seen"):
            print("%-10s %-24s created=%s banned=%s active_keys=%s" % r)
    elif cmd == "usage":
        day = args[0] if args else today()
        for r in db.q("SELECT u.login, s.creates, s.exec_ms / 1000.0, s.new_images FROM usage s JOIN users u "
                      "ON u.gh_id = s.gh_id WHERE s.day = ? ORDER BY s.exec_ms DESC", (day,)):
            print("%-24s creates=%s exec_secs=%.0f new_images=%s" % r)
    elif cmd in ("revoke", "ban", "unban"):
        r = db.one("SELECT gh_id FROM users WHERE login = ?", (args[0],))
        if not r:
            raise SystemExit("no such user: %s" % args[0])
        if cmd in ("revoke", "ban"):
            db.q("UPDATE keys SET revoked = ? WHERE gh_id = ? AND revoked IS NULL", (now(), r[0]))
        if cmd != "revoke":
            db.q("UPDATE users SET banned = ? WHERE gh_id = ?", (1 if cmd == "ban" else 0, r[0]))
        print("%s %s" % (cmd, args[0]))
    elif cmd == "revoke-all":
        db.q("UPDATE keys SET revoked = ? WHERE revoked IS NULL", (now(),))
        print("every key revoked; users sign in again for a new one")
    elif cmd == "kill":
        open(F.kill_file, "a").close()
        print("kill switch on (%s): the running front answers 503 and deletes every trial sandbox" % F.kill_file)
    elif cmd == "resume":
        if os.path.exists(F.kill_file):
            os.unlink(F.kill_file)
        print("kill switch off")
    else:
        raise SystemExit("unknown command %s" % cmd)


def main():
    global FRONT, LOG
    ap = argparse.ArgumentParser()
    ap.add_argument("--config", required=True, help="JSON file; keys and defaults in DEFAULTS")
    ap.add_argument("--log", default=None)
    ap.add_argument("cmd", nargs="?", default="serve")
    ap.add_argument("args", nargs="*")
    a = ap.parse_args()
    cfg = dict(DEFAULTS)
    cfg.update(json.load(open(os.path.expanduser(a.config))))
    unknown = set(cfg) - set(DEFAULTS)
    if unknown:
        raise SystemExit("unknown config keys: %s" % ", ".join(sorted(unknown)))
    if a.log:
        LOG = Log(a.log)
    FRONT = Front(cfg)
    if a.cmd != "serve":
        return admin(FRONT, a.cmd, a.args)
    signal.signal(signal.SIGUSR1, lambda *_: open(FRONT.kill_file, "a").close())
    THREADS.start("watcher", FRONT.watcher, period=Front.WATCH_SEC)
    log("start", bind=cfg["bind"], port=cfg["port"], inner=cfg["inner_url"], public=cfg["public_url"])
    ThreadingServer((cfg["bind"], cfg["port"]), Handler).serve_forever()


if __name__ == "__main__":
    main()
