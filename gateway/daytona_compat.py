"""Daytona-SDK compatibility layer: the subset of Daytona's REST API (main API and per-sandbox toolbox API) that the
official `daytona` Python SDK (0.x) calls for create / exec / files / get / list / stop / delete, translated onto this
pool's own /v1 API. Mounted by gateway.py under /api, so a client configured with
DAYTONA_API_URL=http://<gateway>/api and DAYTONA_API_KEY=<pool token> works unmodified for those calls. Everything
else answers 501 with the call's name. docs/daytona-compat.md lists what is and is not covered.

State: the gateway keeps no sandbox state of its own beyond small in-memory caches (session names and finished
session commands); everything else is read from the daemons, so a gateway restart loses only those caches. Sandbox env
vars given at create are carried in a reserved label and applied to every command. A session's shell state (working
directory, exported variables, functions) is saved in the sandbox after each command and restored before the next
(session_cmd), so it survives gateway and daemon restarts and stop/start.
Python 3.9+, standard library only.
"""
import base64, collections, email.parser, email.policy, hashlib, hmac, io, json, os, re, shlex, struct, sys, \
    tarfile, threading, time, urllib.parse, uuid
from xml.etree import ElementTree

# the Dockerfile parser the image builder uses (sbxd/dockerfile_syntax.py, a sibling directory here and in the wheel's
# open_daytona/_server/), so a Dockerfile's base reads the same here as where it is built; appended, so no sbxd module
# shadows one of the gateway's
sys.path.append(os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "sbxd"))
import dockerfile_syntax  # noqa: E402

ENV_LABEL = "open-daytona.env"      # reserved label: JSON of the sandbox env vars given at create
NAME_LABEL = "open-daytona.name"    # reserved label: the name given at create
QID_LABEL = "open-daytona.qid"      # reserved label: the queue id a sandbox was created under (admission.py)
SHM_LABEL = "open-daytona.shm_mb"   # label a client may set: /dev/shm size in MiB (Docker's --shm-size)
DOCKER_LABEL = "open-daytona.docker"  # label a client may set: 1/true = docker mode (Docker-in-Docker), 0/false = never
HIDDEN = (ENV_LABEL, NAME_LABEL, QID_LABEL)
# largest build context (all its files, uncompressed) a create may carry. It travels base64-encoded in the create
# sent to the daemon, so a create holds a few times this in memory on both sides while it is handed over.
# FantasticML cv-3dgs-densification's verifier context (tests/, its scenes included) is 550 MB.
CONTEXT_MAX_BYTES = 2 << 30
CREATE_HOLD = 25.0                   # longest a create request is held waiting for a queued sandbox
NO_TIMEOUT = 7 * 86400               # a Daytona command without a timeout; /v1 requires one
SEP = "\n__open_daytona_stderr_%s__\n"
_lock = threading.Lock()
_sessions = collections.defaultdict(dict)  # sandbox id -> {session id: [command ids]}
_commands = collections.OrderedDict()  # (sandbox id, command id) -> {"command", "exitCode", "stdout", "stderr"}


class CompatError(Exception):
    def __init__(self, status, message):
        Exception.__init__(self, message)
        self.status = status


def _err(status, message):
    return status, "application/json", json.dumps({"statusCode": status, "message": message,
                                                   "error": message}).encode(), {}


def _ok(obj, status=200):
    return status, "application/json", json.dumps(obj).encode(), {}


def _remember(d, key, value, cap=20000):
    with _lock:
        d[key] = value
        d.move_to_end(key)
        while len(d) > cap:
            d.popitem(last=False)


# ---------------------------------------------------------------- calls onto /v1

def _v1(gw, method, sid, sub="", body=None, timeout=120, ctype="application/json", query=""):
    path = "/v1/sandboxes/%s%s%s" % (sid, sub, query)
    data = json.dumps(body).encode() if isinstance(body, (dict, list)) else body
    st, ct, out = gw.forward(sid.split("-")[0], method, path, data, timeout, ctype if data is not None else None)
    return st, out


def _describe(gw, sid):
    st, out = _v1(gw, "GET", sid)
    if st in (404, 410):
        raise CompatError(404, "Sandbox with ID or name %s not found" % sid)
    if st != 200:
        raise CompatError(st, out.decode("utf-8", "replace")[:500])
    return json.loads(out)


def _exec(gw, sid, cmd, env=None, timeout=None, wait=True, exec_id=None, user="root"):
    """Run `cmd` through /v1 exec. -> (exec id, result dict or None if still running). Retryable 502/503 (a slow
    node, a daemon restarting) are retried with the same exec id, so the command never runs twice."""
    eid = exec_id or uuid.uuid4().hex
    body = {"cmd": cmd, "user": user, "env": env or None, "timeout": int(timeout or NO_TIMEOUT), "exec_id": eid,
            "wait": 25 if wait else 0}
    first_fail = None
    r = None
    while True:
        st, out = (_v1(gw, "POST", sid, "/exec", body, timeout=60) if r is None else
                   _v1(gw, "GET", sid, "/exec/" + eid, query="?wait=%d" % (25 if wait else 0), timeout=60))
        if st in (502, 503):
            first_fail = first_fail or time.time()
            if time.time() - first_fail > 600:
                raise CompatError(503, "sandbox node unreachable")
            time.sleep(2)
            r = None
            continue
        if st in (404, 410):
            raise CompatError(404, "Sandbox with ID or name %s not found" % sid)
        if st != 200:
            raise CompatError(st, out.decode("utf-8", "replace")[:500])
        r = json.loads(out)
        if r.get("done"):
            r["output"] = base64.b64decode(r["output_b64"]).decode("utf-8", "replace")
            return eid, r
        if not wait:
            return eid, None


def _sandbox_env(desc):
    try:
        return json.loads((desc.get("labels") or {}).get(ENV_LABEL) or "{}")
    except ValueError:
        return {}


# ---------------------------------------------------------------- DTOs

def _iso(t):
    return time.strftime("%Y-%m-%dT%H:%M:%S.000Z", time.gmtime(t or time.time()))


def state_of(desc):
    return "error" if desc.get("lost") else ("stopped" if desc.get("stopped") else "started")


def lifecycle(gw, sid, action):
    """stop (checkpoint the sandbox, end its processes, keep its files) or start (restore it), on /v1."""
    st, out = _v1(gw, "POST", sid, "/" + action, {}, timeout=1800)
    if st in (404, 410):
        raise CompatError(404, "Sandbox with ID or name %s not found" % sid)
    if st != 200:
        raise CompatError(st, out.decode("utf-8", "replace")[:500])
    return json.loads(out)


def public_id(desc):
    """The id clients know a sandbox by: its queue id when it was created through admission, else its pool id."""
    return (desc.get("labels") or {}).get(QID_LABEL) or desc["id"]


def resolve(gw, sid):
    """A client's sandbox id -> (pool id or None, admission entry or None). A queue id ("q...") names a create that
    went through admission: its pool id once created, None while it is queued or creating (the entry tells which).
    After a gateway restart the queue id is found again by its label on the sandbox."""
    if not sid.startswith("q") or not gw.adm.enabled:
        return sid, None
    e = gw.adm.get(sid)
    if e is None:
        out, _ = gw.fanout("GET", "/v1/sandboxes?" + urllib.parse.urlencode({"label": QID_LABEL + "=" + sid}))
        for o in out:
            for d in o.get("sandboxes", []):
                return d["id"], gw.adm.remember(sid, d)
        return None, None
    if e.state == "done":
        return e.sandbox["id"], e
    return None, e


def entry_desc(e):
    """A describe()-like record for a create still in the admission queue, from its request."""
    sp = e.spec
    return {"id": e.qid, "labels": sp.get("labels") or {}, "cpu": sp.get("cpu"), "gpu": sp.get("gpu"),
            "memory_gb": sp.get("memory"),
            "disk_gb": sp.get("disk_gb"), "image": sp.get("image"), "created": e.t_enq, "last_active": e.t_enq,
            "network_block_all": sp.get("network_block_all"),
            "lost": e.error[1] if e.error and e.state == "failed" else None}


def submit(gw, spec, timeout, hold):
    """Queue a create through admission and wait up to `hold` s for it. -> the entry."""
    e = gw.adm.submit(spec, timeout=timeout)
    e.ev.wait(hold)
    return e


def _dto(desc, toolbox_url, state="started"):
    labels = {k: v for k, v in (desc.get("labels") or {}).items() if k not in HIDDEN}
    return {
        "id": public_id(desc), "organizationId": "open-daytona", "name": (desc.get("labels") or {}).get(NAME_LABEL) or public_id(desc),
        "snapshot": desc.get("image"), "user": "root", "env": _sandbox_env(desc), "labels": labels,
        "public": False, "networkBlockAll": bool(desc.get("network_block_all")), "kvm": False, "target": "local",
        "cpu": int(desc.get("cpu") or 1), "gpu": int(desc.get("gpu") or 0), "memory": int(desc.get("memory_gb") or 1),
        "disk": int(desc.get("disk_gb") or 1), "state": state, "desiredState": state,
        "errorReason": desc.get("lost"), "recoverable": False,
        "createdAt": _iso(desc.get("created")), "updatedAt": _iso(desc.get("last_active")),
        "lastActivityAt": _iso(desc.get("last_active")), "autoStopInterval": 0, "autoArchiveInterval": 0,
        "autoDeleteInterval": -1, "toolboxProxyUrl": toolbox_url, "daemonVersion": "open-daytona",
        "volumes": [], "spot": False}


# ---------------------------------------------------------------- main API

def is_dind_image(ref):
    """Whether an image reference names a Docker-in-Docker image: its tag is `dind` or ends in `-dind`
    (docker:dind, docker:28.3.3-dind, Harbor's default dind_image; docker:dind-rootless is not one)."""
    name = (ref or "").strip().split("@", 1)[0].rsplit("/", 1)[-1]
    tag = name.split(":", 1)[1] if ":" in name else ""
    return tag == "dind" or tag.endswith("-dind")


def docker_wanted(labels, image=None, dockerfile=None):
    """Docker mode for a create (sbxd docker=true): label open-daytona.docker 1/true or 0/false decides; without it, on
    when the image, or the last FROM of the Dockerfile, is a DinD image (is_dind_image). Raises CompatError 400 on
    another label value."""
    v = (labels or {}).get(DOCKER_LABEL)
    v = "" if v is None else str(v).strip().lower()
    if v in ("1", "true"):
        return True
    if v in ("0", "false"):
        return False
    if v:
        raise CompatError(400, "label %s must be 1, true, 0 or false" % DOCKER_LABEL)
    return is_dind_image(image) or is_dind_image(dockerfile_syntax.final_base(dockerfile))


def _create(gw, body, toolbox_url):
    b = json.loads(body or b"{}")
    if b.get("volumes"):
        return _err(400, "volumes are not supported")
    bi = b.get("buildInfo") or {}
    spec = {"cpu": int(b.get("cpu") or 1), "memory": int(b.get("memory") or 1), "disk_gb": int(b.get("disk") or 3),
            "network_block_all": bool(b.get("networkBlockAll")), "request_id": uuid.uuid4().hex}
    if int(b.get("gpu") or 0) > 0:  # placed on a node with that many free GPUs of a type in gpuType (gateway.py)
        spec["gpu"] = int(b["gpu"])
        if b.get("gpuType"):
            spec["gpu_type"] = b["gpuType"] if isinstance(b["gpuType"], list) else [b["gpuType"]]
    try:
        if int((b.get("labels") or {}).get(SHM_LABEL) or 0) > 0:
            spec["shm_mb"] = int(b["labels"][SHM_LABEL])
    except ValueError:
        return _err(400, "label %s must be a number of MiB" % SHM_LABEL)
    if bi.get("contextHashes"):  # the files the SDK uploaded through the S3 endpoint below
        try:
            spec["build_context"] = context_files(gw, bi["contextHashes"])
        except CompatError as e:
            return _err(e.status, str(e))
    if bi.get("dockerfileContent"):
        spec["dockerfile"] = bi["dockerfileContent"]
    elif b.get("snapshot"):
        spec["image"] = b["snapshot"]  # a snapshot name is taken as an image reference
    else:
        return _err(400, "give an image (buildInfo) or a snapshot name usable as an image reference")
    try:
        if docker_wanted(b.get("labels"), spec.get("image"), spec.get("dockerfile")):
            spec["docker"] = True
    except CompatError as e:
        return _err(e.status, str(e))
    labels = dict(b.get("labels") or {})
    if b.get("env"):
        labels[ENV_LABEL] = json.dumps(b["env"], sort_keys=True)
    if b.get("name"):
        labels[NAME_LABEL] = b["name"]
    spec["labels"] = labels
    # autoStopInterval minutes of inactivity (Daytona's default 15; 0 = never) -> the pool's idle TTL
    stop = b.get("autoStopInterval")
    spec["idle_ttl_sec"] = (15 * 60 if stop is None else (int(stop) * 60 if int(stop) > 0 else NO_TIMEOUT))
    if b.get("ttlMinutes"):
        spec["ttl_sec"] = int(b["ttlMinutes"]) * 60
    if gw.adm.enabled:
        # queueTimeout: seconds the create may wait for a slot before it is destroyed (as Daytona's queue timeout)
        e = submit(gw, spec, float(b["queueTimeout"]) if b.get("queueTimeout") else None, CREATE_HOLD)
        if e.state == "done":
            return _ok(_dto(e.sandbox, toolbox_url))
        if e.state == "failed":
            return _err(400 if e.error[0] == 422 else e.error[0], e.error[1])
        return _ok(_entry_dto(e, toolbox_url))
    st, ct, out = gw.create(json.dumps(spec).encode())
    if st != 200:
        msg = out.decode("utf-8", "replace")[:1000]
        return _err(400 if st == 422 else st, msg)
    return _ok(_dto(json.loads(out), toolbox_url))


def _entry_dto(e, toolbox_url):
    """A create not (yet) a sandbox: `creating` while queued or being created, `destroyed` once its queue timeout
    ran out (with queueTimedOutAt, which the SDK reports as such) or it was deleted, `error` if it failed."""
    state = {"queued": "creating", "creating": "creating", "expired": "destroyed", "cancelled": "destroyed",
             "failed": "error"}[e.state]
    dto = _dto(entry_desc(e), toolbox_url, state)
    if e.state == "expired":
        dto["queueTimedOutAt"] = _iso(e.t_end)
        dto["errorReason"] = e.error[1]
    return dto


def _list(gw, query, toolbox_url):
    want = {}
    if query.get("labels"):
        try:
            want = json.loads(query["labels"])
        except ValueError:
            return _err(400, "labels must be JSON")
    out, _ = gw.fanout("GET", "/v1/sandboxes")
    items = []
    for o in out:
        for d in o.get("sandboxes", []):
            if all((d.get("labels") or {}).get(k) == v for k, v in want.items()):
                items.append(_dto(d, toolbox_url, state_of(d)))
    for e in queued_entries(gw, out):  # creates still waiting for a slot are listed too, so a client can find them
        if all((e.spec.get("labels") or {}).get(k) == v for k, v in want.items()):
            items.append(_entry_dto(e, toolbox_url))
    return _ok({"items": items, "nextCursor": None})


def queued_entries(gw, listed=()):
    """Admission entries still queued or being created, less those whose sandbox is already in `listed` (a fanout's
    answers): a create the node has finished but whose answer the gateway has not read yet is still "creating", and
    listing it twice made a user one sandbox over the trial's per-user cap during a burst."""
    if not gw.adm.enabled:
        return []
    seen = {(d.get("labels") or {}).get(QID_LABEL) for o in listed for d in o.get("sandboxes", [])}
    with gw.adm.cond:
        return [e for e in gw.adm.entries.values() if e.state in ("queued", "creating") and e.qid not in seen]


def main_api(gw, method, parts, query, body, toolbox_url):
    if parts == ["sandbox"] and method == "POST":
        return _create(gw, body, toolbox_url)
    if parts in (["sandbox"], ["sandbox", "paginated"]) and method == "GET":
        return _list(gw, query, toolbox_url)
    if parts == ["object-storage", "push-access"] and method == "GET":
        # where the SDK uploads an Image's local files: this gateway's own S3 endpoint (s3_handle)
        return _ok({"accessKey": "open-daytona", "secret": "open-daytona", "sessionToken": s3_token(gw),
                    "storageUrl": toolbox_url[:-len("/toolbox")] + "/object-storage/s3", "organizationId": "open-daytona",
                    "bucket": "contexts", "region": "us-east-1"})
    if len(parts) >= 2 and parts[0] == "sandbox":
        sid, e = resolve(gw, parts[1])
        sub = parts[2:]
        if sid is None:  # a queued create, or one that never became a sandbox
            if e is None:
                return _err(404, "Sandbox with ID or name %s not found" % parts[1])
            if not sub and method == "DELETE":
                gw.adm.cancel(e)
                dto = _entry_dto(e, toolbox_url)
                dto.update(state="destroyed", desiredState="destroyed")
                return _ok(dto)
            if not sub and method == "GET":
                return _ok(_entry_dto(e, toolbox_url))
            if sub == ["toolbox-proxy-url"] and method == "GET":
                return _ok({"url": toolbox_url})
            return _err(409, "sandbox %s is not running yet (%s)" % (parts[1], e.state))
        if not sub and method == "DELETE":  # answers with the sandbox, as Daytona does
            dto = _dto(_describe(gw, sid), toolbox_url, "destroyed")
            _v1(gw, "DELETE", sid)
            return _ok(dto)
        desc = _describe(gw, sid)
        if not sub and method == "GET":
            return _ok(_dto(desc, toolbox_url, state_of(desc)))
        if sub in (["stop"], ["start"]) and method == "POST":
            return _ok(_dto(lifecycle(gw, sid, sub[0]), toolbox_url, "stopped" if sub == ["stop"] else "started"))
        if sub == ["toolbox-proxy-url"] and method == "GET":
            return _ok({"url": toolbox_url})
        if sub == ["last-activity"] and method == "POST":
            # sandbox.refresh_activity(), Harbor's keepalive: the GET behind _describe above already reset the node's
            # idle timer (sbxd marks a sandbox active on every lookup), so there is nothing more to do. Daytona answers
            # 201 with no body.
            return 201, "application/json", b"", {}
        if len(sub) == 2 and sub[0] in ("autostop", "autoarchive", "autodelete", "autopause", "ttl") and method == "POST":
            # accepted, not applied: the pool's idle TTL is fixed at create (docs/daytona-compat.md)
            return _ok(_dto(desc, toolbox_url))
    return _err(501, "not supported by open-daytona: %s /%s" % (method, "/".join(parts)))


# ---------------------------------------------------------------- toolbox API

def _split_stderr(output, cid):
    sep = SEP % cid
    i = output.rfind(sep)
    if i < 0:
        return output, ""
    return output[:i], output[i + len(sep):]


SESSION_DIR = "/tmp/.open-daytona/sessions"


def session_cmd(command, cid, session, init_cwd=None, init_env=None):
    """A session command as one /v1 exec that behaves like the next command in a persistent shell.

    Before the command: restore the session's saved state (exported variables and functions, then its working
    directory) from <SESSION_DIR>/<session>/ in the sandbox, or apply init_cwd / init_env on its first command. The
    command then runs in the current shell, so `cd`, `export` and function definitions take effect, with its stderr
    to a file. An EXIT trap saves the state again whatever way the command ends (`exit` included), then prints a
    separator and the stderr file after stdout, so one exec returns stdout and stderr apart (/v1 merges them) and the
    command's own exit status. Not kept: unexported variables, aliases, shell options, background jobs; under a POSIX
    sh without bash (Alpine images, where /v1 runs commands with sh), functions either: `declare -f` is bash's, so its
    failure is ignored and the exported variables and working directory are saved all the same."""
    d = "%s/%s" % (SESSION_DIR, re.sub(r"[^A-Za-z0-9_.-]", "_", session))
    q = shlex.quote
    init = ""
    if init_env:
        init += "".join("export %s=%s\n" % (k, q(v)) for k, v in init_env.items() if re.match(r"^[A-Za-z_]\w*$", k))
    if init_cwd:
        init += "cd -- %s 2>/dev/null\n" % q(init_cwd)
    return ("__od_d=%(d)s\nmkdir -p \"$__od_d\"\n"
            "if [ -f \"$__od_d/env\" ]; then . \"$__od_d/env\" 2>/dev/null; cd -- \"$(cat \"$__od_d/cwd\")\" 2>/dev/null\n"
            "else\n%(init)s:\nfi\n"
            "__od_save() {\n__od_rc=$?\n"
            "{ export -p | grep -v -E '^(declare -x|export) (PWD|OLDPWD|SHLVL|_)='; declare -f 2>/dev/null || :; }"
            " > \"$__od_d/env.tmp\" 2>/dev/null && mv -f \"$__od_d/env.tmp\" \"$__od_d/env\"\npwd > \"$__od_d/cwd\"\n"
            "exec 2>&3\nprintf %%s %(sep)s\ncat \"$__od_d/%(cid)s.err\" 2>/dev/null\nrm -f \"$__od_d/%(cid)s.err\"\n"
            "exit $__od_rc\n}\n"
            "exec 3>&2 2>\"$__od_d/%(cid)s.err\"\ntrap __od_save EXIT\n%(cmd)s\n") % {
        "d": q(d), "init": init, "sep": q(SEP % cid), "cid": cid, "cmd": command}


def drop_session_state(gw, sid, session):
    d = "%s/%s" % (SESSION_DIR, re.sub(r"[^A-Za-z0-9_.-]", "_", session))
    try:
        _exec(gw, sid, "rm -rf -- %s" % shlex.quote(d), timeout=60)
    except CompatError:
        pass


def finish(sid, cid, command, r):
    out, err = _split_stderr(r["output"], cid)
    rec = dict(_commands.get((sid, cid)) or {}, id=cid, command=command, exitCode=r["rc"], stdout=out, stderr=err,
               timedOut=r["rc"] == 124)
    _remember(_commands, (sid, cid), rec)
    return rec


def start_session_command(gw, sid, session, command, env=None, wait=True, timeout=None, init_cwd=None,
                          init_env=None, cid=None):
    """Run a command in a session (session_cmd). -> the command record; exitCode None while it runs."""
    cid = cid or uuid.uuid4().hex
    script = session_cmd(command, cid, session, init_cwd, init_env)
    _remember(_commands, (sid, cid), {"id": cid, "command": command, "exitCode": None, "env": env, "script": script,
                                      "timeout": timeout, "session": session, "started": time.time()})
    _, r = _exec(gw, sid, script, env=env, wait=wait, exec_id=cid, timeout=timeout)
    return finish(sid, cid, command, r) if r is not None else _commands[(sid, cid)]


def poll_command(gw, sid, cid, wait=False):
    """The command record, refreshed from /v1 while it runs (wait=True blocks until it ends)."""
    rec = _commands.get((sid, cid))
    if rec is None or rec.get("exitCode") is not None:
        return rec
    _, r = _exec(gw, sid, rec["script"], env=rec.get("env"), wait=wait, exec_id=cid, timeout=rec.get("timeout"))
    while wait and r is None:
        _, r = _exec(gw, sid, rec["script"], env=rec.get("env"), wait=True, exec_id=cid, timeout=rec.get("timeout"))
    return finish(sid, cid, rec["command"], r) if r is not None else rec


# ---------------------------------------------------------------- WebSocket (log streaming)

def ws_accept(handler):
    """Answer a WebSocket upgrade on `handler` (http.server); -> False if the request is not one."""
    key = handler.headers.get("Sec-WebSocket-Key")
    if not key or "websocket" not in (handler.headers.get("Upgrade") or "").lower():
        return False
    accept = base64.b64encode(hashlib.sha1((key + "258EAFA5-E914-47DA-95CA-C5AB0DC85B11").encode()).digest())
    handler.close_connection = True
    handler.wfile.write(b"HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n"
                        b"Sec-WebSocket-Accept: " + accept + b"\r\n\r\n")
    handler.wfile.flush()
    return True


def ws_frame(handler, opcode, payload):
    n = len(payload)
    head = bytes([0x80 | opcode])
    if n < 126:
        head += bytes([n])
    elif n < 65536:
        head += bytes([126]) + struct.pack(">H", n)
    else:
        head += bytes([127]) + struct.pack(">Q", n)
    handler.wfile.write(head + payload)
    handler.wfile.flush()


STAT_FMT = "%n\t%F\t%s\t%Y\t%a\t%A\t%U\t%G\t%u\t%g"


def _file_info(line):
    name, kind, size, mtime, mode, perms, owner, group, uid, gid = line.split("\t")[:10]
    return {"name": name.rsplit("/", 1)[-1] or name, "path": name, "isDir": kind == "directory", "size": int(size),
            "modTime": _iso(int(mtime)), "modifiedAt": _iso(int(mtime)), "mode": perms, "permissions": mode,
            "owner": owner, "group": group, "uid": uid, "gid": gid}


def stat_lines(gw, sid, path, listing=False):
    """`stat` lines for `path`, or for the entries of the directory `path` when listing; None if it is missing."""
    if listing:
        script = ("cd -- %s && for f in * .[!.]* ..?*; do [ -e \"$f\" ] || [ -L \"$f\" ] || continue; "
                  "stat -c %s -- \"$PWD/$f\"; done" % (shlex.quote(path), shlex.quote(STAT_FMT)))
    else:
        script = "stat -c %s -- %s" % (shlex.quote(STAT_FMT), shlex.quote(path))
    _, r = _exec(gw, sid, script, timeout=60)
    if r["rc"] != 0:
        return None
    return [ln for ln in r["output"].splitlines() if ln.count("\t") >= 9]


def _multipart(body, ctype):
    msg = email.parser.BytesParser(policy=email.policy.HTTP).parsebytes(
        b"Content-Type: " + ctype.encode() + b"\r\n\r\n" + body)
    fields = {}
    for part in msg.iter_parts():
        name = part.get_param("name", header="content-disposition")
        fields[name] = part.get_payload(decode=True)
    return fields


def toolbox(gw, method, sid, parts, query, body, headers):
    if parts == ["process", "execute"] and method == "POST":
        b = json.loads(body or b"{}")
        desc = _describe(gw, sid)
        env = dict(_sandbox_env(desc), **(b.get("envs") or {}))
        cmd = b["command"]
        if b.get("cwd"):
            cmd = "cd -- %s && %s" % (shlex.quote(b["cwd"]), cmd)
        _, r = _exec(gw, sid, cmd, env=env, timeout=b.get("timeout"))
        return _ok({"exitCode": r["rc"], "result": r["output"]})
    if parts[:2] == ["process", "session"]:
        rest = parts[2:]
        if not rest and method == "POST":
            sess = json.loads(body or b"{}")["sessionId"]
            with _lock:
                if sess in _sessions[sid]:
                    return _err(409, "session already exists")
                _sessions[sid][sess] = []
            return _ok({}, 201)
        if not rest and method == "GET":
            with _lock:
                ss = dict(_sessions.get(sid, {}))
            return _ok([{"sessionId": s, "commands": [_commands.get((sid, c), {"id": c, "command": ""})
                                                      for c in cids]} for s, cids in ss.items()])
        sess = rest[0] if rest else None
        with _lock:
            known = sess in _sessions.get(sid, {})
        if not known:
            return _err(404, "session %s not found" % sess)
        if len(rest) == 1 and method == "DELETE":
            with _lock:
                _sessions[sid].pop(sess, None)
            drop_session_state(gw, sid, "v0-" + sess)
            return _ok({})
        if len(rest) == 1 and method == "GET":
            with _lock:
                cids = list(_sessions[sid][sess])
            return _ok({"sessionId": sess, "commands": [
                {k: v for k, v in _commands.get((sid, c), {"id": c, "command": ""}).items() if k in ("id", "command", "exitCode")}
                for c in cids]})
        if rest[1:] == ["exec"] and method == "POST":
            b = json.loads(body or b"{}")
            run_async = bool(b.get("runAsync") or b.get("async"))
            cid = uuid.uuid4().hex
            desc = _describe(gw, sid)
            with _lock:
                _sessions[sid][sess].append(cid)
            rec = start_session_command(gw, sid, "v0-" + sess, b["command"], env=_sandbox_env(desc),
                                        wait=not run_async, cid=cid)
            if rec.get("exitCode") is None:
                return _ok({"cmdId": cid})
            return _ok({"cmdId": cid, "exitCode": rec["exitCode"], "output": rec["stdout"] + rec["stderr"],
                        "stdout": rec["stdout"], "stderr": rec["stderr"]})
        if len(rest) >= 3 and rest[1] == "command":
            cid = rest[2]
            if (sid, cid) not in _commands:
                return _err(404, "command %s not found" % cid)
            if rest[3:] == ["logs"] and method == "GET" and query.get("follow") in ("true", "1"):
                def stream(handler):  # the SDK's log WebSocket: stdout/stderr frames, sent when the command ends
                    if not ws_accept(handler):
                        return handler._send(400, json.dumps({"message": "WebSocket upgrade required"}).encode())
                    rec = poll_command(gw, sid, cid, wait=True)
                    for prefix, text in ((b"\x01\x01\x01", rec.get("stdout")), (b"\x02\x02\x02", rec.get("stderr"))):
                        if text:
                            ws_frame(handler, 2, prefix + text.encode("utf-8", "replace"))
                    ws_frame(handler, 8, struct.pack(">H", 1000))
                return 101, "", b"", {"upgrade": stream}
            rec = poll_command(gw, sid, cid)
            if len(rest) == 3 and method == "GET":
                return _ok({"id": cid, "command": rec["command"], "exitCode": rec.get("exitCode")})
            if rest[3:] == ["logs"] and method == "GET":
                out, err = rec.get("stdout", ""), rec.get("stderr", "")
                return _ok({"output": out + err, "stdout": out, "stderr": err})
    if parts == ["files", "bulk-upload"] and method == "POST":
        fields = _multipart(body or b"", headers.get("Content-Type", ""))
        i = 0
        while "files[%d].path" % i in fields:
            path = fields["files[%d].path" % i].decode()
            data = fields.get("files[%d].file" % i) or b""
            q = "?" + urllib.parse.urlencode({"path": path, "user": "root"})
            st, out = _v1(gw, "PUT", sid, "/file", data, timeout=330, ctype="application/octet-stream", query=q)
            if st != 200:
                return _err(st if st != 410 else 404, out.decode("utf-8", "replace")[:500])
            i += 1
        return _ok({})
    if parts == ["files", "bulk-download"] and method == "POST":
        paths = json.loads(body or b"{}").get("paths") or []
        boundary = uuid.uuid4().hex
        chunks = []
        for p in paths:
            st, out = _v1(gw, "GET", sid, "/file", timeout=330, query="?" + urllib.parse.urlencode({"path": p}))
            fn = urllib.parse.quote(p, safe="")
            if st == 200:
                head = ('--%s\r\nContent-Disposition: form-data; name="file"; filename*=utf-8\'\'%s\r\n'
                        'Content-Type: application/octet-stream\r\n\r\n' % (boundary, fn))
                chunks += [head.encode(), out, b"\r\n"]
            else:
                e = json.dumps({"message": "file not found: %s" % p, "statusCode": 404, "code": "FILE_NOT_FOUND"})
                head = ('--%s\r\nContent-Disposition: form-data; name="error"; filename*=utf-8\'\'%s\r\n'
                        'Content-Type: application/json\r\n\r\n' % (boundary, fn))
                chunks += [head.encode(), e.encode(), b"\r\n"]
        chunks.append(("--%s--\r\n" % boundary).encode())
        return 200, "multipart/form-data; boundary=%s" % boundary, b"".join(chunks), {}
    if parts == ["files", "download"] and method == "GET":
        st, out = _v1(gw, "GET", sid, "/file", timeout=330,
                      query="?" + urllib.parse.urlencode({"path": query.get("path", "")}))
        return (200, "application/octet-stream", out, {}) if st == 200 else _err(404, "file not found")
    if parts in (["files", "info"], ["files"]) and method == "GET":
        p = query.get("path") or "."
        lines = stat_lines(gw, sid, p, listing=parts == ["files"])
        if lines is None:
            return _err(404, "path not found: %s" % p)
        infos = [{k: v for k, v in _file_info(ln).items() if k not in ("uid", "gid")} for ln in lines]
        if parts == ["files", "info"]:
            return _ok(infos[0]) if infos else _err(404, "path not found: %s" % p)
        return _ok(infos)
    if parts == ["files", "folder"] and method == "POST":
        p, mode = query.get("path", ""), query.get("mode") or "755"
        _, r = _exec(gw, sid, "mkdir -p -- %s && chmod %s -- %s" % (shlex.quote(p), shlex.quote(mode),
                                                                    shlex.quote(p)), timeout=60)
        return _ok({}) if r["rc"] == 0 else _err(400, r["output"][-500:])
    if parts == ["files"] and method == "DELETE":
        p = query.get("path", "")
        flag = "-rf" if query.get("recursive") in ("true", "1") else "-f"
        _, r = _exec(gw, sid, "[ -e %s ] && rm %s -- %s" % (shlex.quote(p), flag, shlex.quote(p)), timeout=120)
        return _ok({}) if r["rc"] == 0 else _err(404 if "No such" in r["output"] or r["rc"] == 1 else 400,
                                                 r["output"][-500:] or "not found: %s" % p)
    if parts == ["work-dir"]:
        return _ok({"dir": _describe(gw, sid).get("workdir") or "/"})
    if parts == ["user-home-dir"]:
        return _ok({"dir": "/root"})
    if parts == ["version"]:
        return _ok({"version": "open-daytona"})
    return _err(501, "not supported by open-daytona: toolbox %s /%s" % (method, "/".join(parts)))


def handle(gw, method, raw_path, headers, body, public_url):
    """-> (status, content type, body bytes, extra headers) for a request under /api."""
    u = urllib.parse.urlparse(raw_path)
    parts = [urllib.parse.unquote(p) for p in u.path.split("/") if p][1:]  # drop "api"
    query = dict(urllib.parse.parse_qsl(u.query))
    base = (public_url or ("http://" + (headers.get("Host") or "localhost"))).rstrip("/")
    toolbox_url = base + "/api/toolbox"
    try:
        if parts[:1] == ["toolbox"] and len(parts) >= 3:
            sid, e = resolve(gw, parts[1])
            if sid is None:
                return _err(404 if e is None else 409, "sandbox %s is not running" % parts[1])
            return toolbox(gw, method, sid, parts[2:], query, body, headers)
        return main_api(gw, method, parts, query, body, toolbox_url)
    except CompatError as e:
        return _err(e.status, str(e))


# ---------------------------------------------------------------- build contexts (S3 subset)
# The SDK uploads each local file or directory an Image copies (Image.from_dockerfile's COPY sources,
# add_local_file, add_local_dir) as a tar to S3, at <organization>/<md5>/context.tar, with the credentials
# GET /object-storage/push-access gives it, and lists the md5s in the create's buildInfo.contextHashes. This gateway is
# that S3: s3_handle serves the calls the SDK's object store makes (HEAD, PUT, multipart upload) under
# /api/object-storage/s3/<bucket>/<key>, authenticated by the session token push-access handed out (the SDK signs
# with AWS SigV4, which is not checked). The tars land under --context-dir; a create naming them gets their files as
# the /v1 build_context. The SDK's object store refuses a plain-http endpoint (it never sets allow_http): over http the
# client needs client/harbor_env.py (Harbor) or the same allow_http patch; behind https it works unmodified.

def s3_token(gw):
    return hmac.new(gw.token.encode(), b"open-daytona-s3", hashlib.sha256).hexdigest()


def s3_authorized(gw, headers):
    return hmac.compare_digest((headers.get("x-amz-security-token") or "").encode(), s3_token(gw).encode())


def _context_dir(gw):
    return os.path.expanduser(gw.a.context_dir)


def _obj_path(gw, key):
    parts = [p for p in key.split("/") if p]
    if not parts or any(p in (".", "..") or not re.match(r"^[A-Za-z0-9._-]+$", p) for p in parts):
        raise CompatError(400, "bad object key")
    return os.path.join(_context_dir(gw), "objects", *parts)


def _xml(root, **fields):
    body = "".join("<%s>%s</%s>" % (k, v, k) for k, v in fields.items())
    return 200, "application/xml", ('<?xml version="1.0" encoding="UTF-8"?><%s>%s</%s>' % (root, body, root)).encode(), {}


def _s3_err(status, code):
    return status, "application/xml", ("<Error><Code>%s</Code></Error>" % code).encode(), {}


def s3_handle(gw, method, raw_path, headers, body):
    """-> (status, content type, body, {"headers": {...}}) for /api/object-storage/s3/<bucket>/<key>."""
    u = urllib.parse.urlparse(raw_path)
    parts = [urllib.parse.unquote(p) for p in u.path.split("/") if p][3:]  # drop api, object-storage, s3
    query = dict(urllib.parse.parse_qsl(u.query, keep_blank_values=True))
    if len(parts) < 2:
        return _s3_err(400, "InvalidRequest")
    try:
        path = _obj_path(gw, "/".join(parts[1:]))
    except CompatError:
        return _s3_err(400, "InvalidObjectName")
    up_dir = os.path.join(_context_dir(gw), "uploads")
    if method in ("HEAD", "GET") and not query:
        if not os.path.isfile(path):
            return _s3_err(404, "NoSuchKey")
        st = os.stat(path)
        hdrs = {"ETag": '"%x-%x"' % (st.st_size, int(st.st_mtime)), "Last-Modified": time.strftime(
            "%a, %d %b %Y %H:%M:%S GMT", time.gmtime(st.st_mtime))}
        if method == "HEAD":
            hdrs["Content-Length"] = str(st.st_size)
            return 200, "application/octet-stream", b"", {"headers": hdrs}
        return 200, "application/octet-stream", open(path, "rb").read(), {"headers": hdrs}
    if method == "PUT" and not query:
        _write_atomic(path, body or b"")
        return 200, "application/xml", b"", {"headers": {"ETag": '"%s"' % hashlib.md5(body or b"").hexdigest()}}
    if method == "POST" and "uploads" in query:
        uid = uuid.uuid4().hex
        os.makedirs(os.path.join(up_dir, uid), exist_ok=True)
        return _xml("InitiateMultipartUploadResult", Bucket=parts[0], Key="/".join(parts[1:]), UploadId=uid)
    uid = query.get("uploadId", "")
    if not re.match(r"^[0-9a-f]{32}$", uid) or not os.path.isdir(os.path.join(up_dir, uid)):
        return _s3_err(404, "NoSuchUpload")
    if method == "PUT" and query.get("partNumber", "").isdigit():
        _write_atomic(os.path.join(up_dir, uid, "%05d" % int(query["partNumber"])), body or b"")
        return 200, "application/xml", b"", {"headers": {"ETag": '"%s"' % hashlib.md5(body or b"").hexdigest()}}
    if method == "POST":  # complete: the parts in the order the request lists them
        nums = [int(e.text) for e in ElementTree.fromstring(body or b"<x/>").iter() if e.tag.endswith("PartNumber")]
        tmp = path + ".%s.tmp" % uid
        os.makedirs(os.path.dirname(path), exist_ok=True)
        with open(tmp, "wb") as out:
            for n in nums:
                with open(os.path.join(up_dir, uid, "%05d" % n), "rb") as f:
                    out.write(f.read())
        os.rename(tmp, path)
        _rmtree(os.path.join(up_dir, uid))
        return _xml("CompleteMultipartUploadResult", Bucket=parts[0], Key="/".join(parts[1:]), ETag='"%s"' % uid)
    if method == "DELETE":
        _rmtree(os.path.join(up_dir, uid))
        return 204, "application/xml", b"", {}
    return _s3_err(400, "InvalidRequest")


def _write_atomic(path, data):
    os.makedirs(os.path.dirname(path), exist_ok=True)
    tmp = path + ".%s.tmp" % uuid.uuid4().hex
    with open(tmp, "wb") as f:
        f.write(data)
    os.rename(tmp, path)


def _rmtree(d):
    import shutil
    shutil.rmtree(d, ignore_errors=True)


def context_files(gw, hashes):
    """The uploaded tars of these context hashes -> /v1 build_context {path: {"data": base64, "mode": mode}}, paths
    relative to the Dockerfile's directory as the SDK archived them. Directories and links are not carried (COPY of a
    directory copies the files in it)."""
    out, total = {}, 0
    for h in hashes:
        if not re.match(r"^[0-9a-f]{32}$", str(h)):
            raise CompatError(400, "bad context hash %r" % h)
        p = _obj_path(gw, "open-daytona/%s/context.tar" % h)
        if not os.path.isfile(p):
            raise CompatError(400, "build context %s was not uploaded to this gateway" % h)
        with tarfile.open(p) as tf:
            for m in tf:
                if not m.isfile():
                    continue
                name = m.name.lstrip("/")
                while name.startswith("./"):
                    name = name[2:]
                total += m.size
                if total > CONTEXT_MAX_BYTES:
                    raise CompatError(413, "build context over %d MB" % (CONTEXT_MAX_BYTES >> 20))
                out[name] = {"data": base64.b64encode(tf.extractfile(m).read()).decode(), "mode": m.mode & 0o777}
    return out
