"""Daytona SDK 2.x compatibility layer (the v2 protocol): mounted by gateway.py under /api/v2, so a client with
DAYTONA_V2_API_URL=http://<gateway>/api/v2 and DAYTONA_API_KEY=<pool token> works unmodified for the calls
docs/daytona-compat.md lists. Every call is translated onto the pool's /v1 API through daytona_compat's helpers, which
also hold the shared pieces: session state kept in the sandbox, stop/start by checkpoint, stdout/stderr apart.

v2 differs from the 0.x protocol in its paths (/sandboxes, /images; a toolbox under <toolbox_proxy_url>/<sandbox id>
with /processes and /files), its units (cores, MiB), its error envelope ({code, message, source}) and its process
model: a command is a process with an id, waited on with a long poll and read back as log frames (SSE when
followed); a session is a process of kind "session" that later commands name.
Python 3.9+, standard library only.
"""
import collections, hashlib, json, math, shlex, threading, time, urllib.parse, uuid

import daytona_compat as dc

_lock = threading.Lock()
_images = collections.OrderedDict()    # image id -> {"dockerfile", "created"}: images "built" through POST /images
_sessions = {}                         # (sandbox id, session process id) -> {"cwd", "env", "created", "user"}
RUN_HOLD_MAX = 25.0                    # longest single hold of a long poll here; the SDK polls again after it


def _err(status, code, message):
    return status, "application/json", json.dumps({"code": code, "message": message,
                                                   "source": "open-daytona"}).encode(), {}


def _ok(obj, status=200):
    return status, "application/json", json.dumps(obj).encode(), {}


CODES = {400: "BAD_REQUEST", 401: "UNAUTHORIZED", 404: "NOT_FOUND", 409: "CONFLICT", 501: "NOT_IMPLEMENTED",
         503: "SERVICE_UNAVAILABLE"}


def _iso(t):
    return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(t or time.time()))


# ---------------------------------------------------------------- sandboxes

WIRE_STATUS = {"started": "running", "stopped": "stopped", "error": "failed"}  # the v2 wire's status words


def _sandbox(desc, toolbox_url):
    labels = {k: v for k, v in (desc.get("labels") or {}).items() if k not in dc.HIDDEN}
    image = desc.get("image")
    out = {
        "id": dc.public_id(desc), "class": "linux", "name": labels.get("name") or dc.public_id(desc),
        "status": WIRE_STATUS[dc.state_of(desc)], "cpu": float(desc.get("cpu") or 1), "cores_max": float(desc.get("cpu") or 1),
        "memory_mib": int(desc.get("memory_gb") or 1) * 1024, "disk_mib": int(desc.get("disk_gb") or 1) * 1024,
        "labels": labels, "port_map": [], "region_id": "local", "persistent": True, "user": "root",
        "created_at": _iso(desc.get("created")), "updated_at": _iso(desc.get("last_active")),
        "last_activity_at": _iso(desc.get("last_active")), "toolbox_proxy_url": toolbox_url,
    }
    if image:
        out["image_ref"] = image
    if desc.get("lost"):
        out["error"] = desc["lost"]
    return out


def _create(gw, body, headers, toolbox_url):
    b = json.loads(body or b"{}")
    for field in ("ports", "volumes", "secrets"):
        if b.get(field):
            return _err(400, "BAD_REQUEST", "%s are not supported" % field)
    image = b.get("image") or "debian:bookworm-slim"
    spec = {"cpu": max(1, int(math.ceil(float(b.get("cpu") or b.get("cores_max") or 1)))),
            "memory": max(1, int(math.ceil(int(b.get("memory_mib") or b.get("memory_max_mib") or 1024) / 1024.0))),
            "disk_gb": max(1, int(math.ceil(int(b.get("disk_mib") or b.get("disk_max_mib") or 3072) / 1024.0))),
            # the Idempotency-Key the SDK sends makes a retried create return the same sandbox
            "request_id": headers.get("Idempotency-Key") or uuid.uuid4().hex}
    with _lock:
        built = _images.get(image)
    if built:
        spec["dockerfile"] = built["dockerfile"]
    elif image.startswith("img_"):
        return _err(404, "NOT_FOUND", "image %s not found" % image)
    else:
        spec["dockerfile"] = "FROM %s\n" % image
    try:
        if dc.docker_wanted(b.get("labels"), image, spec["dockerfile"]):
            spec["docker"] = True
    except dc.CompatError as e:
        return _err(e.status, "BAD_REQUEST", str(e))
    labels = dict(b.get("labels") or {})
    if b.get("env"):
        labels[dc.ENV_LABEL] = json.dumps(b["env"], sort_keys=True)
    if b.get("name"):
        labels["name"] = b["name"]
    spec["labels"] = labels
    np = b.get("network_policy")
    if isinstance(np, dict) and np.get("block_all"):
        spec["network_block_all"] = True
    life = b.get("lifecycle_policy") or {}
    if life.get("idle_expiry_seconds"):
        spec["idle_ttl_sec"] = int(life["idle_expiry_seconds"])
    if life.get("timeout_seconds"):
        spec["ttl_sec"] = int(life["timeout_seconds"])
    if gw.adm.enabled:
        # create_timeout_seconds: the server's budget for reaching running before it deletes the sandbox (-1: the
        # server maximum, here no limit). The request is held up to wait_seconds (at most CREATE_HOLD).
        ct_s = b.get("create_timeout_seconds")
        timeout = None if ct_s is None else (0 if int(ct_s) < 0 else int(ct_s))
        hold = min(float(b.get("wait_seconds", 60)), dc.CREATE_HOLD)
        e = dc.submit(gw, spec, timeout, hold)
        if e.state == "done":
            return _ok(_sandbox(e.sandbox, toolbox_url))
        if e.state == "failed":
            st = 400 if e.error[0] == 422 else e.error[0]
            return _err(st, CODES.get(st, "INTERNAL_SERVER_ERROR"), e.error[1])
        return _ok(dict(_entry_sandbox(e, toolbox_url), wait_cap_seconds=hold))
    st, ct, out = gw.create(json.dumps(spec).encode())
    if st != 200:
        return _err(400 if st == 422 else st, CODES.get(400 if st == 422 else st, "INTERNAL_SERVER_ERROR"),
                    out.decode("utf-8", "replace")[:1000])
    return _ok(_sandbox(json.loads(out), toolbox_url))


def _entry_sandbox(e, toolbox_url):
    """A create not (yet) a sandbox, on the v2 wire: `queued` while it waits for a slot, `pending` while it is
    created, `deleted` once its create timeout ran out (the server deletes it, as the SDK documents), `failed`."""
    out = _sandbox(dc.entry_desc(e), toolbox_url)
    out["status"] = {"queued": "queued", "creating": "pending", "expired": "deleted", "cancelled": "deleted",
                     "failed": "failed"}[e.state]
    if e.deadline:
        out["create_timeout_at"] = _iso(e.deadline)
    if e.error:
        out["error"] = e.error[1]
    return out


def _search(gw, query, toolbox_url, search):
    want = {}
    if query.get("labels"):
        try:
            want = json.loads(query["labels"])
        except ValueError:
            return _err(400, "BAD_REQUEST", "labels must be JSON")
    out, _ = gw.fanout("GET", "/v1/sandboxes")
    items = [_sandbox(d, toolbox_url) for o in out for d in o.get("sandboxes", [])
             if all((d.get("labels") or {}).get(k) == v for k, v in want.items())]
    items += [_entry_sandbox(e, toolbox_url) for e in dc.queued_entries(gw, out)
              if all((e.spec.get("labels") or {}).get(k) == v for k, v in want.items())]
    if search:  # GET /sandboxes/search answers a search page; GET /sandboxes a plain list
        return _ok({"sandboxes": items, "total": len(items), "total_relation": "eq", "next_cursor": None})
    return _ok({"items": items, "next_cursor": None})


def _image(img_id, rec):
    return {"id": img_id, "anonymous": True, "class": "linux", "default": False, "deprecated": False,
            "format_outdated": False, "format_version": 2, "origin": "build", "platform": False,
            "region_id": "local", "region_ids": ["local"], "retention": "idle", "status": "ready",
            "created_at": _iso(rec["created"]), "updated_at": _iso(rec["created"])}


def main_api(gw, method, parts, query, body, headers, toolbox_url):
    if parts == ["sandboxes"] and method == "POST":
        return _create(gw, body, headers, toolbox_url)
    if parts in (["sandboxes"], ["sandboxes", "search"]) and method == "GET":
        return _search(gw, query, toolbox_url, parts == ["sandboxes", "search"])
    if parts == ["images"] and method == "POST":
        b = json.loads(body or b"{}")
        if b.get("context_upload_id"):
            return _err(501, "NOT_IMPLEMENTED", "images with local files (build contexts) are not supported")
        src = b.get("source") or {}
        dockerfile = b.get("dockerfile") or ("FROM %s\n" % src["ref"] if src.get("ref") else None)
        if not dockerfile:
            return _err(400, "BAD_REQUEST", "give a dockerfile or a registry source")
        # the pool builds images when a sandbox first uses them; the id names the Dockerfile
        img_id = "img_" + hashlib.sha256(dockerfile.encode()).hexdigest()[:24]
        with _lock:
            _images[img_id] = {"dockerfile": dockerfile, "created": time.time()}
            while len(_images) > 10000:
                _images.popitem(last=False)
        return _ok({"id": img_id, "status": "ready"})
    if len(parts) == 2 and parts[0] == "images" and method == "GET":
        with _lock:
            rec = _images.get(parts[1])
        return _ok(_image(parts[1], rec)) if rec else _err(404, "NOT_FOUND", "image %s not found" % parts[1])
    if len(parts) >= 2 and parts[0] == "sandboxes":
        sid, e = dc.resolve(gw, parts[1])
        sub = parts[2:]
        if sid is None and e is not None and not sub and method == "GET" and query.get("wait"):
            # the SDK's wait: hold until the create leaves the queue, up to timeout_ms (at most CREATE_HOLD)
            e.ev.wait(min(dc.CREATE_HOLD, int(query.get("timeout_ms") or 0) / 1000.0))
            sid, e = dc.resolve(gw, parts[1])
        if sid is None:
            if e is None or (e.state == "cancelled" and not sub and method == "GET"):
                return _err(404, "NOT_FOUND", "sandbox %s not found" % parts[1])
            if not sub and method == "DELETE":
                gw.adm.cancel(e)
                return _ok({"id": parts[1], "status": "deleted"})
            if not sub and method == "GET":
                return _ok(_entry_sandbox(e, toolbox_url))
            return _err(409, "CONFLICT", "sandbox %s is not running yet (%s)" % (parts[1], e.state))
        if not sub and method == "DELETE":
            st, out = dc._v1(gw, "DELETE", sid)
            if st in (404, 410):
                return _err(404, "NOT_FOUND", "sandbox %s not found" % sid)
            return _ok({"id": sid, "status": "deleted"})
        desc = dc._describe(gw, sid)
        if not sub and method == "GET":
            return _ok(_sandbox(desc, toolbox_url))
        if sub in (["stop"], ["start"]) and method == "POST":
            return _ok(_sandbox(dc.lifecycle(gw, sid, sub[0]), toolbox_url))
        if sub == ["lifecycle-policy"] and method == "PATCH":
            # accepted, not applied: the pool's idle TTL and hard TTL are fixed at create
            policy = {k: v for k, v in json.loads(body or b"{}").items()
                      if k in ("timeout_seconds", "on_timeout", "idle_expiry_seconds", "on_idle_timeout")}
            return _ok({"id": sid, "lifecycle_policy": policy})
        if sub == ["reset-idle-timer"] and method == "POST":  # any call counts as activity in the pool
            return _ok({"id": sid, "lifecycle_policy": {}})
    return _err(501, "NOT_IMPLEMENTED", "not supported by open-daytona: %s /%s" % (method, "/".join(parts)))


# ---------------------------------------------------------------- processes

def _proc(sid, rec):
    """A process record as the v2 ProcessDto."""
    done = rec.get("exitCode") is not None
    out = {"id": rec["id"], "kind": rec.get("kind", "exec"), "state": "terminal" if done else "running",
           "createdAt": _iso(rec.get("started")), "cwd": rec.get("cwd") or "/", "keepLogs": "on_exit_ttl",
           "stdin": "closed", "truncatedHead": False}
    if rec.get("kind", "exec") == "exec":
        out["shellCommand"] = rec.get("command")
    if rec.get("session_id"):
        out["sessionId"] = rec["session_id"]
    if rec.get("timeout_ms"):
        out["timeoutMs"] = rec["timeout_ms"]
    if done:
        out.update(exitCode=rec["exitCode"], exitedAt=_iso(rec.get("ended") or time.time()),
                   reason="timed_out" if rec.get("timedOut") and rec.get("timeout_ms") else "exited")
        out["lastCursor"] = str(len(_frames(rec)))
    return out


def _frames(rec):
    frames = []
    t = int((rec.get("ended") or time.time()) * 1000)
    for channel in ("stdout", "stderr"):
        if rec.get(channel):
            frames.append({"channel": channel, "cursor": str(len(frames) + 1), "data": rec[channel], "timestamp": t})
    return frames


def _logs_page(rec, cursor):
    done = rec.get("exitCode") is not None
    frames = [f for f in _frames(rec) if int(f["cursor"]) > int(cursor or 0)] if done else []
    nxt = frames[-1]["cursor"] if frames else str(cursor or 0)
    return {"eof": done, "frames": frames, "nextCursor": nxt, "truncatedHead": False}


def _hold(gw, sid, pid, wait_ms):
    """Wait for a process for up to wait_ms (0 or None: one RUN_HOLD_MAX hold), polling /v1. -> the record."""
    budget = RUN_HOLD_MAX if not wait_ms else min(RUN_HOLD_MAX, wait_ms / 1000.0)
    deadline = time.time() + budget
    rec = dc.poll_command(gw, sid, pid)
    while rec is not None and rec.get("exitCode") is None and time.time() < deadline:
        time.sleep(0.05)
        rec = dc.poll_command(gw, sid, pid)
    if rec is not None and rec.get("exitCode") is not None and not rec.get("ended"):
        rec["ended"] = time.time()
    return rec


def _settle(gw, sid, rec):
    """Once a one-off command has ended, remove the state dir its wrapper used."""
    if rec.get("exitCode") is not None and rec.get("oneoff"):
        dc.drop_session_state(gw, sid, rec.pop("oneoff"))
    return rec


def _start_process(gw, sid, query, body):
    b = json.loads(body or b"{}")
    kind = b.get("kind") or "exec"
    desc = dc._describe(gw, sid)
    if kind == "session":
        ses = "ses_" + uuid.uuid4().hex[:20]
        with _lock:
            _sessions[(sid, ses)] = {"cwd": b.get("cwd"), "env": b.get("env") or {}, "created": time.time()}
        return _ok({"id": ses, "kind": "session", "state": "running", "createdAt": _iso(time.time()),
                    "cwd": b.get("cwd") or "/", "keepLogs": "on_exit_ttl", "stdin": "closed", "truncatedHead": False})
    if kind != "exec":
        return _err(501, "NOT_IMPLEMENTED", "process kind %s is not supported" % kind)
    command = b.get("shellCommand") or (" ".join(shlex.quote(a) for a in b["argv"]) if b.get("argv") else None)
    if not command:
        return _err(400, "BAD_REQUEST", "give shellCommand or argv")
    if b.get("stdin") == "open":
        return _err(501, "NOT_IMPLEMENTED", "stdin=open is not supported")
    timeout_ms = int(b.get("timeoutMs") or 0)
    timeout = int(math.ceil(timeout_ms / 1000.0)) if timeout_ms else None
    env = dict(dc._sandbox_env(desc), **(b.get("env") or {}))
    pid = uuid.uuid4().hex
    ses_id = b.get("sessionId")
    if ses_id:
        with _lock:
            ses = _sessions.get((sid, ses_id))
        if ses is None:
            return _err(404, "NOT_FOUND", "session %s not found" % ses_id)
        rec = dc.start_session_command(gw, sid, "v2-" + ses_id, command, env=env, wait=False, timeout=timeout,
                                       init_cwd=ses["cwd"], init_env=ses["env"], cid=pid)
    else:
        rec = dc.start_session_command(gw, sid, "x-" + pid, command, env=env, wait=False, timeout=timeout,
                                       init_cwd=b.get("cwd"), cid=pid)
    rec.update(kind="exec", cwd=b.get("cwd") or "/", session_id=ses_id, timeout_ms=timeout_ms,
               oneoff=None if ses_id else "x-" + pid)
    if "waitMs" in query:
        rec = _hold(gw, sid, pid, int(query["waitMs"]))
    out = _proc(sid, _settle(gw, sid, rec))
    if query.get("logs") == "text" and rec.get("exitCode") is not None:
        out["logs"] = _logs_page(rec, 0)
    return _ok(out)


def _sse(events):
    return "".join("event: %s\ndata: %s\n\n" % (name, json.dumps(data)) for name, data in events).encode()


def processes(gw, method, sid, parts, query, body):
    if parts == ["processes"] and method == "POST":
        return _start_process(gw, sid, query, body)
    if len(parts) < 2 or parts[0] != "processes":
        return None
    pid, sub = parts[1], parts[2:]
    with _lock:
        ses = _sessions.get((sid, pid))
    if ses is not None:  # a session process
        if not sub and method == "DELETE":
            with _lock:
                _sessions.pop((sid, pid), None)
            dc.drop_session_state(gw, sid, "v2-" + pid)
            return _ok({})
        if not sub and method == "GET":
            return _ok({"id": pid, "kind": "session", "state": "running", "createdAt": _iso(ses["created"]),
                        "cwd": ses.get("cwd") or "/", "keepLogs": "on_exit_ttl", "stdin": "closed",
                        "truncatedHead": False})
        return _err(501, "NOT_IMPLEMENTED", "not supported for a session process: %s" % "/".join(sub))
    if (sid, pid) not in dc._commands:
        return _err(404, "NOT_FOUND", "process %s not found" % pid)
    if not sub and method == "DELETE":
        with dc._lock:
            dc._commands.pop((sid, pid), None)
        return _ok({})
    if not sub and method == "GET":
        return _ok(_proc(sid, _settle(gw, sid, _hold(gw, sid, pid, 1))))
    if sub == ["wait"] and method == "GET":
        rec = _settle(gw, sid, _hold(gw, sid, pid, int(query.get("timeoutMs") or 0)))
        if rec.get("exitCode") is None:
            return _ok({"reason": "timed_out"})  # the hold ended first: the SDK reads the record and waits again
        p = _proc(sid, rec)
        return _ok({"exitCode": p["exitCode"], "reason": p["reason"]})
    if sub == ["logs"] and method == "GET":
        if query.get("follow") in ("true", "1"):  # SSE: the frames, the terminal state and eof, once it has ended
            rec = _settle(gw, sid, dc.poll_command(gw, sid, pid, wait=True))
            rec.setdefault("ended", time.time())
            frames = [f for f in _frames(rec) if int(f["cursor"]) > int(query.get("cursor") or 0)]
            last = str(len(_frames(rec)))
            body = _sse([("log", f) for f in frames] + [("state", dict(_proc(sid, rec), cursor=last)),
                                                       ("eof", {"cursor": last})])
            return 200, "text/event-stream", body, {}
        return _ok(_logs_page(_settle(gw, sid, _hold(gw, sid, pid, 1)), query.get("cursor")))
    return _err(501, "NOT_IMPLEMENTED", "not supported by open-daytona: %s /processes/%s/%s" % (method, pid,
                                                                                               "/".join(sub)))


# ---------------------------------------------------------------- files

def _file_info_v2(line):
    i = dc._file_info(line)
    return {"name": i["name"], "path": i["path"], "isDir": i["isDir"], "size": i["size"], "modTime": i["modTime"],
            "modifiedAt": i["modifiedAt"], "mode": i["mode"], "permissions": "%04o" % int(i["permissions"], 8),
            "owner": i["uid"], "group": i["gid"]}


def files(gw, method, sid, parts, query, body, headers):
    path = query.get("path") or ""
    if parts == ["files", "download"] and method == "GET":
        st, out = dc._v1(gw, "GET", sid, "/file", timeout=330, query="?" + urllib.parse.urlencode({"path": path}))
        if st == 409:
            return _err(409, "CONFLICT", "sandbox %s is stopped" % sid)
        return (200, "application/octet-stream", out, {}) if st == 200 else _err(404, "NOT_FOUND",
                                                                                 "file not found: %s" % path)
    if parts == ["files", "upload"] and method == "POST":
        data = dc._multipart(body or b"", headers.get("Content-Type", "")).get("file") or b""
        q = "?" + urllib.parse.urlencode({"path": path, "user": "root"})
        st, out = dc._v1(gw, "PUT", sid, "/file", data, timeout=330, ctype="application/octet-stream", query=q)
        if st != 200:
            return _err(st if st in CODES else 400, CODES.get(st, "BAD_REQUEST"), out.decode("utf-8", "replace")[:500])
        return _ok({"path": path, "size": len(data)})
    if parts in (["files", "info"], ["files"]) and method == "GET":
        lines = dc.stat_lines(gw, sid, path or ".", listing=parts == ["files"])
        if lines is None:
            return _err(404, "NOT_FOUND", "path not found: %s" % path)
        infos = [_file_info_v2(ln) for ln in lines]
        if parts == ["files", "info"]:
            return _ok(infos[0]) if infos else _err(404, "NOT_FOUND", "path not found: %s" % path)
        return _ok({"items": infos, "next_cursor": None})
    if parts == ["files", "folder"] and method == "POST":
        _, r = dc._exec(gw, sid, "mkdir -p -- %s && chmod %s -- %s" % (
            shlex.quote(path), shlex.quote(query.get("mode") or "0755"), shlex.quote(path)), timeout=60)
        return _ok({}) if r["rc"] == 0 else _err(400, "BAD_REQUEST", r["output"][-500:])
    if parts == ["files"] and method == "DELETE":
        flag = "-rf" if query.get("recursive") in ("true", "True", "1") else "-f"
        _, r = dc._exec(gw, sid, "[ -e %s ] && rm %s -- %s" % (shlex.quote(path), flag, shlex.quote(path)),
                        timeout=120)
        return _ok({}) if r["rc"] == 0 else _err(404, "NOT_FOUND", "not found: %s" % path)
    return None


def handle(gw, method, raw_path, headers, body, public_url):
    """-> (status, content type, body bytes, extra headers) for a request under /api/v2."""
    u = urllib.parse.urlparse(raw_path)
    parts = [urllib.parse.unquote(p) for p in u.path.split("/") if p][2:]  # drop "api", "v2"
    query = dict(urllib.parse.parse_qsl(u.query))
    base = (public_url or ("http://" + (headers.get("Host") or "localhost"))).rstrip("/")
    toolbox_url = base + "/api/v2/toolbox"
    try:
        if parts[:1] == ["toolbox"] and len(parts) >= 3:
            sid, e = dc.resolve(gw, parts[1])
            rest = parts[2:]
            if sid is None:
                return _err(404 if e is None else 409, "NOT_FOUND" if e is None else "CONFLICT",
                            "sandbox %s is not running" % parts[1])
            res = processes(gw, method, sid, rest, query, body) if rest[0] == "processes" else \
                files(gw, method, sid, rest, query, body, headers) if rest[0] == "files" else None
            return res or _err(501, "NOT_IMPLEMENTED", "not supported by open-daytona: toolbox %s /%s" % (
                method, "/".join(rest)))
        return main_api(gw, method, parts, query, body, headers, toolbox_url)
    except dc.CompatError as e:
        status = 409 if e.status == 409 else e.status
        return _err(status, CODES.get(status, "INTERNAL_SERVER_ERROR"), str(e))
