"""Test of the trial front (gateway/trial.py) on one machine, no gVisor needed: a fake node daemon (fake_sbxd.py) behind
the real gateway.py, a fake GitHub for sign-in, and two fronts (one with an image allowlist). Prints PASS/FAIL per
check. Then, for each Python given in TRIAL_SDK_PYTHONS (interpreters with a `daytona` SDK installed), runs
trial_sdk_test.py through the front with a signed-in user's key.

usage: python3 tests/trial_test.py              state and logs in ./tmp/trial-<pid>/ (removed on success)
       TRIAL_SDK_PYTHONS=/path/venv0/bin/python,/path/venv2/bin/python python3 tests/trial_test.py
"""
import http.client, http.server, json, os, re, secrets, socket, socketserver, sqlite3, subprocess, sys, threading, \
    time, urllib.parse

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
W = os.path.join(ROOT, "tmp", "trial-%d" % os.getpid())
os.makedirs(W)
fails = []


def check(name, ok, detail=""):
    print("%-40s %s %s" % (name, "PASS" if ok else "FAIL", str(detail).replace("\n", "\\n")[:220]), flush=True)
    if not ok:
        fails.append(name)


def free_port():
    s = socket.socket()
    s.bind(("127.0.0.1", 0))
    p = s.getsockname()[1]
    s.close()
    return p


def http_call(port, method, path, body=None, headers=None, timeout=60):
    c = http.client.HTTPConnection("127.0.0.1", port, timeout=timeout)
    data = body if isinstance(body, (bytes, type(None))) else json.dumps(body).encode()
    h = {"Content-Type": "application/json"}
    h.update(headers or {})
    c.request(method, path, body=data, headers=h)
    r = c.getresponse()
    out = r.read()
    hdrs = dict(r.getheaders())
    c.close()
    try:
        return r.status, json.loads(out), hdrs
    except ValueError:
        return r.status, out.decode("utf-8", "replace"), hdrs


# ---------------------------------------------------------------- fake GitHub
GH_USERS = {  # code -> /user
    "alice": {"id": 1001, "login": "alice", "created_at": "2015-03-01T00:00:00Z"},
    "bob": {"id": 1002, "login": "bob", "created_at": "2016-03-01T00:00:00Z"},
    "dave": {"id": 1004, "login": "dave", "created_at": "2017-03-01T00:00:00Z"},
    "erin": {"id": 1005, "login": "erin", "created_at": "2018-03-01T00:00:00Z"},
    "carol": {"id": 1003, "login": "carol",
              "created_at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(time.time() - 86400))},
}


class GH(http.server.BaseHTTPRequestHandler):
    def log_message(self, *a):
        pass

    def reply(self, obj):
        d = json.dumps(obj).encode()
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(d)))
        self.end_headers()
        self.wfile.write(d)

    def do_POST(self):
        n = int(self.headers.get("Content-Length") or 0)
        q = dict(urllib.parse.parse_qsl(self.rfile.read(n).decode()))
        ok = q.get("client_secret") == "gh-secret" and q.get("code") in GH_USERS
        self.reply({"access_token": "tok-" + q["code"]} if ok else {"error": "bad_verification_code"})

    def do_GET(self):
        tok = (self.headers.get("Authorization") or "").replace("Bearer tok-", "")
        self.reply(GH_USERS[tok])


class TS(socketserver.ThreadingMixIn, http.server.HTTPServer):
    daemon_threads = True


gh_port = free_port()
threading.Thread(target=TS(("127.0.0.1", gh_port), GH).serve_forever, daemon=True).start()

# ---------------------------------------------------------------- stack
token = secrets.token_hex(16)
open(os.path.join(W, "token"), "w").write(token)
open(os.path.join(W, "gh-secret"), "w").write("gh-secret")
d_port, g_port, f_port, f2_port = free_port(), free_port(), free_port(), free_port()
procs = []


def start(args, log):
    p = subprocess.Popen([sys.executable, "-I"] + args, stdout=open(os.path.join(W, log), "w"),
                         stderr=subprocess.STDOUT)
    procs.append(p)
    return p


CACHED = "python:3.12-slim,debian:bookworm-slim"
start([os.path.join(ROOT, "tests", "fake_sbxd.py"), "--port", str(d_port), "--token-file", os.path.join(W, "token"),
       "--dir", os.path.join(W, "fake"), "--cached-images", CACHED], "fake_sbxd.log")
start([os.path.join(ROOT, "gateway", "gateway.py"), "--port", str(g_port), "--token-file", os.path.join(W, "token"),
       "--backends", "127.0.0.1:%d" % d_port, "--log", os.path.join(W, "gateway.log")], "gateway.out")
CFG = {"port": f_port, "public_url": "http://127.0.0.1:%d" % f_port, "inner_url": "http://127.0.0.1:%d" % g_port,
       "inner_token_file": os.path.join(W, "token"), "data_dir": os.path.join(W, "front"),
       "github_client_id": "cid", "github_client_secret_file": os.path.join(W, "gh-secret"),
       "github_web": "http://127.0.0.1:%d" % gh_port, "github_api": "http://127.0.0.1:%d" % gh_port,
       "min_account_age_days": 30, "user_concurrent": 3, "global_concurrent": 6, "new_images_per_day": 2,
       "pulls_per_hour": 4, "max_body_bytes": 1 << 20, "rate_per_sec": 10, "rate_burst": 40,
       "user_exec_sec_per_day": 60, "redact": [r"corp\.example\.internal", "poolsite"]}
json.dump(CFG, open(os.path.join(W, "front.json"), "w"))
CFG2 = dict(CFG, port=f2_port, public_url="http://127.0.0.1:%d" % f2_port, data_dir=os.path.join(W, "front2"),
            image_allowlist=["python:3.12-slim", "debian:*"])
json.dump(CFG2, open(os.path.join(W, "front2.json"), "w"))
TRIAL = os.path.join(ROOT, "gateway", "trial.py")
start([TRIAL, "--config", os.path.join(W, "front.json"), "--log", os.path.join(W, "front.log")], "front.out")
start([TRIAL, "--config", os.path.join(W, "front2.json"), "--log", os.path.join(W, "front2.log")], "front2.out")


def wait_up():
    t = time.time()
    while time.time() - t < 30:
        try:
            st, h, _ = http_call(g_port, "GET", "/v1/health", headers={"Authorization": "Bearer " + token})
            if st == 200 and h["nodes"] and all(http_call(p, "GET", "/healthz")[0] == 200 for p in (f_port, f2_port)):
                return True
        except OSError:
            pass
        time.sleep(0.3)
    return False


def sign_in(port, code):
    """The browser's part of the GitHub web flow. -> (status, key or page)"""
    st, _, h = http_call(port, "GET", "/login")
    loc = urllib.parse.urlparse(h["Location"])
    state = dict(urllib.parse.parse_qsl(loc.query))["state"]
    cookie = h["Set-Cookie"].split(";")[0]
    st, page, _ = http_call(port, "GET", "/auth/callback?" + urllib.parse.urlencode({"code": code, "state": state}),
                            headers={"Cookie": cookie})
    m = re.search(r"DAYTONA_API_KEY=(odt_[\w-]+)", page if isinstance(page, str) else "")
    return st, (m.group(1) if m else page)


def api(key, method, path, body=None, headers=None, port=None):
    h = {"Authorization": "Bearer " + key}
    h.update(headers or {})
    return http_call(port or f_port, method, path, body, h)


def v0_create(key, port=None, **kw):
    b = {"buildInfo": {"dockerfileContent": "FROM python:3.12-slim\n"}, "labels": {"t": "x"}}
    b.update(kw)
    return api(key, "POST", "/api/sandbox", b, port=port)


def v2_create(key, port=None, headers=None, **kw):
    b = {"image": "python:3.12-slim", "labels": {"t": "x"}}
    b.update(kw)
    return api(key, "POST", "/api/v2/sandboxes", b, headers=headers, port=port)


def fake_creates():
    return http_call(d_port, "GET", "/fake/creates")[1]


def fake_sandboxes():
    return http_call(d_port, "GET", "/v1/sandboxes", headers={"Authorization": "Bearer " + token})[1]["sandboxes"]


def db(sql, args=()):
    c = sqlite3.connect(os.path.join(W, "front", "trial.db"), isolation_level=None)
    try:
        return c.execute(sql, args).fetchall()
    finally:
        c.close()


def delete_all(key):
    _, ls, _ = api(key, "GET", "/api/sandbox")
    for d in ls["items"]:
        api(key, "DELETE", "/api/sandbox/" + d["id"])


try:
    check("stack_up", wait_up())
    # -------- sign-in
    st, alice = sign_in(f_port, "alice")
    check("oauth_signin_issues_key", st == 200 and alice.startswith("odt_"), st)
    _, bob = sign_in(f_port, "bob")
    _, dave = sign_in(f_port, "dave")
    _, erin = sign_in(f_port, "erin")
    st, page = sign_in(f_port, "carol")
    check("oauth_young_account_rejected", st == 403 and "30 days" in page, st)
    st, _, h = http_call(f_port, "GET", "/login")
    state = dict(urllib.parse.parse_qsl(urllib.parse.urlparse(h["Location"]).query))["state"]
    st, page, _ = http_call(f_port, "GET", "/auth/callback?code=alice&state=" + state)  # no cookie: login CSRF
    check("oauth_state_without_cookie_rejected", st == 400, st)
    check("keys_stored_hashed", db("SELECT COUNT(*) FROM keys WHERE hash = ?", (alice,))[0][0] == 0 and
          db("SELECT COUNT(*) FROM keys WHERE revoked IS NULL")[0][0] == 4)
    st, body, _ = http_call(f_port, "GET", "/api/sandbox")
    check("no_key_401_says_sign_in", st == 401 and "/login" in body["message"], body)
    browser = "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8"
    for path in ("/api", "/api/v2"):
        st, _, h = http_call(f_port, "GET", path, headers={"Accept": browser})
        check("browser_on_%s_sent_home" % path.strip("/").replace("/", "_"),
              st == 302 and h.get("Location") == "http://127.0.0.1:%d/?from=api" % f_port, (st, h.get("Location")))
    for name, hdrs in [("sdk_accept", {"Accept": "*/*"}), ("json_accept", {"Accept": "application/json"}),
                       ("no_accept", {}), ("html_with_auth", {"Accept": browser, "Authorization": "Bearer odt_x"})]:
        st, body, _ = http_call(f_port, "GET", "/api", headers=hdrs)
        check("api_root_%s_keeps_401" % name, st == 401 and "/login" in body.get("message", ""), (st, body))
    st, _, _ = http_call(f_port, "GET", "/api/sandbox", headers={"Accept": browser})
    check("browser_on_other_api_path_keeps_401", st == 401, st)
    st, page, _ = http_call(f_port, "GET", "/?from=api")
    check("home_from_api_note", st == 200 and "You opened the API address" in page and "DAYTONA_API_URL" in page, st)
    st, page, _ = http_call(f_port, "GET", "/")
    check("home_plain_no_note", st == 200 and "You opened the API address" not in page, st)
    c = http.client.HTTPConnection("127.0.0.1", f_port, timeout=30)
    c.request("GET", "/")
    raw = c.getresponse().read()
    c.close()
    check("home_page_is_raw_html_not_json_string", raw.startswith(b"<!doctype html>") and b'\\"' not in raw, raw[:80])
    check("home_og_tags", all(t in page for t in ('property="og:title"', 'property="og:description"',
                                                  'property="og:image" content="https://zhifei.li/open-daytona/'
                                                  'assets/social-preview.png"')), page[:400])
    old_bob = bob
    _, bob = sign_in(f_port, "bob")
    st, _, _ = api(old_bob, "GET", "/api/sandbox")
    check("signin_again_revokes_old_key", st == 401, st)

    # -------- create rewriting and per-sandbox caps
    st, sb, _ = v0_create(alice)
    check("v0_create", st == 200 and sb.get("id"), sb)
    a1 = sb["id"]
    spec = fake_creates()[-1]
    check("v0_ttl_forced_30min", spec.get("ttl_sec") == 1800 and spec.get("idle_ttl_sec") <= 1800, spec)
    check("v0_owner_labels_set_and_hidden", spec["labels"].get("open-daytona.trial-owner") == "1001" and
          spec["labels"].get("open-daytona.trial") == "1" and "open-daytona.trial-owner" not in sb["labels"],
          spec["labels"])
    # no Docker-in-Docker on the trial: the front sets the inner layers' docker label off on every create, and hides it
    check("v0_no_docker_label_set_and_hidden", spec["labels"].get("open-daytona.docker") == "0" and
          not spec.get("docker") and "open-daytona.docker" not in sb["labels"],
          (spec["labels"], sb["labels"]))
    check("v0_toolbox_url_is_front", sb["toolboxProxyUrl"] == "http://127.0.0.1:%d/api/toolbox" % f_port,
          sb["toolboxProxyUrl"])
    check("v0_network_block_all_not_set_by_default", spec.get("network_block_all") is False, spec)
    st, sb2, _ = v0_create(alice, networkBlockAll=True, autoStopInterval=0, ttlMinutes=10)
    spec = fake_creates()[-1]
    check("v0_network_block_all_honoured", st == 200 and spec.get("network_block_all") is True, spec)
    check("v0_autostop_never_becomes_ttl", spec.get("idle_ttl_sec") == 600 and spec.get("ttl_sec") == 600, spec)
    api(alice, "DELETE", "/api/sandbox/" + sb2["id"])
    for i, (kw, want) in enumerate([({"cpu": 4}, "cpu 4 exceeds the trial limit of 2"), ({"memory": 8}, "memory 8 GiB exceeds"),
                     ({"disk": 50}, "disk 50 GiB exceeds"), ({"ttlMinutes": 120}, "ttl 120 minutes exceeds"),
                     ({"gpu": 1}, "GPU"), ({"labels": {"open-daytona.trial-owner": "1002"}}, "reserved"),
                     ({"buildInfo": {"dockerfileContent": "FROM x\n", "contextHashes": ["h"]}}, "local files"),
                     ({"cpu": 1.5}, "whole number"), ({"cpu": "2"}, "must be a number")]):
        st, body, _ = v0_create(alice, **kw)
        check("v0_reject_%d_%s" % (i, list(kw)[0]), st == 400 and want in body.get("message", ""), body)
    st, sb, _ = v2_create(alice, cpu=1, memory_mib=2048, lifecycle_policy={"idle_expiry_seconds": 0})
    check("v2_create", st == 200 and sb.get("id"), sb)
    a2 = sb["id"]
    spec = fake_creates()[-1]
    check("v2_ttl_forced_and_idle_capped", spec.get("ttl_sec") == 1800 and spec.get("idle_ttl_sec") == 1800, spec)
    check("v2_toolbox_url_is_front", sb["toolbox_proxy_url"] == "http://127.0.0.1:%d/api/v2/toolbox" % f_port, sb)
    for kw, want in [({"cpu": 4}, "cpu 4 exceeds"), ({"cpu": 1, "cores_max": 64}, "cpu 64 exceeds"),
                     ({"memory_mib": 8192}, "memory 8192 MiB exceeds"),
                     ({"memory_mib": 1024, "memory_max_mib": 65536}, "memory 65536 MiB exceeds"),
                     ({"disk_mib": 20480}, "disk 20480 MiB exceeds"),
                     ({"lifecycle_policy": {"timeout_seconds": 7200}}, "timeout 7200 seconds exceeds"),
                     ({"ports": [8080]}, "not supported"), ({"labels": {"open-daytona.qid": "q1"}}, "reserved")]:
        st, body, _ = v2_create(alice, **kw)
        check("v2_reject_%s" % "_".join(kw), st == 400 and want in body.get("message", ""), body)

    # -------- images
    st, body, _ = v0_create(alice, buildInfo={"dockerfileContent": "FROM python:3.12-slim\nRUN " + "x" * 70000})
    check("dockerfile_size_cap", st == 400 and "larger than the trial limit" in body["message"], body)
    _, alice2 = sign_in(f2_port, "alice")
    st, body, _ = v0_create(alice2, port=f2_port, buildInfo={"dockerfileContent": "FROM ubuntu:24.04\n"})
    check("allowlist_on_rejects_other_image", st == 400 and "ubuntu:24.04 is not available" in body["message"], body)
    st, body, _ = v2_create(alice2, port=f2_port, image="debian:trixie-slim")
    check("allowlist_on_prefix_allows", st == 200, body)
    api(alice2, "DELETE", "/api/v2/sandboxes/" + body.get("id", "x"), port=f2_port)
    st, body, _ = api(alice2, "POST", "/api/v2/images", {"dockerfile": "FROM python:3.12-slim\nCOPY --from=evil/x /a /a\n"},
                      port=f2_port)
    check("allowlist_on_checks_copy_from", st == 400 and "evil/x" in body["message"], body)
    st, body, _ = api(alice, "POST", "/api/v2/images", {"dockerfile": "FROM python:3.12-slim\nRUN pip install six\n"})
    check("v2_image_build_registered", st == 200 and body["id"].startswith("img_"), body)
    img = body["id"]
    delete_all(alice)
    # new (uncached) images: alice may bring 2 per day; the trial may pull 4 per hour
    results = []
    for ref in ("alpine:3.19", "alpine:3.20", "alpine:3.21"):
        st, body, _ = v2_create(alice, image=ref)
        results.append((st, body.get("message") or body.get("id")))
        if st == 200:
            api(alice, "DELETE", "/api/v2/sandboxes/" + body["id"])
    check("new_image_per_user_cap", [r[0] for r in results] == [200, 200, 429] and "image limit" in results[2][1],
          results)
    time.sleep(9)  # the gateway re-reads node health every 3 s; the front caches it for 5 s
    st, body, _ = v2_create(alice, image="alpine:3.19")
    check("cached_image_not_counted", st == 200, body)
    api(alice, "DELETE", "/api/v2/sandboxes/" + body.get("id", "x"))
    results = []
    for k, ref in ((bob, "busybox:1.36"), (bob, "img"), (dave, "busybox:1.37")):
        st, body, _ = v2_create(k, image=img if ref == "img" else ref)
        results.append((st, body.get("message") or body.get("id")))
        if st == 200:
            api(k, "DELETE", "/api/v2/sandboxes/" + body["id"])
    check("global_pull_cap_per_hour", [r[0] for r in results] == [200, 200, 429] and "pull budget" in results[2][1],
          results)

    # -------- per-user and global caps
    ids = []
    for i in range(4):
        st, body, _ = v0_create(alice)
        ids.append((st, body.get("id") or body.get("message")))
    check("user_concurrency_cap", [s for s, _ in ids] == [200, 200, 200, 429] and "3 sandboxes at once" in ids[3][1],
          ids)
    bob_ids = [v0_create(bob)[1].get("id") for _ in range(3)]
    st, body, _ = v0_create(dave)
    check("global_concurrency_cap", st == 429 and "pool is full" in body["message"], body)
    delete_all(bob)
    db("INSERT OR REPLACE INTO usage (gh_id, day, creates) VALUES (1004, ?, 30)",
       (time.strftime("%Y-%m-%d", time.gmtime()),))
    st, body, _ = v0_create(dave)
    check("user_daily_create_cap", st == 429 and "30 sandboxes per user per day" in body["message"], body)
    db("UPDATE usage SET creates = 0 WHERE gh_id = 1004")
    a_id = ids[0][1]

    # -------- commands: run, charged, capped
    st, r, _ = api(alice, "POST", "/api/toolbox/%s/process/execute" % a_id, {"command": "sleep 2; echo hi"})
    check("exec_through_front", st == 200 and r["result"].strip() == "hi", r)
    used = db("SELECT exec_ms FROM usage WHERE gh_id = 1001")[0][0]
    check("exec_seconds_charged", used >= 2000, used)
    api(alice, "POST", "/api/toolbox/%s/process/session" % a_id, {"sessionId": "s1"})
    st, r, _ = api(alice, "POST", "/api/toolbox/%s/process/session/s1/exec" % a_id,
                   {"command": "sleep 3; echo async", "runAsync": True})
    cid = r.get("cmdId")
    time.sleep(3.5)
    st, r, _ = api(alice, "GET", "/api/toolbox/%s/process/session/s1/command/%s" % (a_id, cid))
    used2 = db("SELECT exec_ms FROM usage WHERE gh_id = 1001")[0][0]
    check("async_exec_charged_when_seen_done", r.get("exitCode") == 0 and used2 - used >= 3000, (r, used2 - used))
    db("UPDATE usage SET exec_ms = 60000 WHERE gh_id = 1001")
    st, body, _ = api(alice, "POST", "/api/toolbox/%s/process/execute" % a_id, {"command": "echo hi"})
    check("exec_seconds_cap", st == 429 and "command-time limit" in body["message"], body)
    st, body, _ = api(alice, "GET", "/api/toolbox/%s/files/info?path=/" % a_id)
    check("non_command_calls_still_work_at_cap", st == 200, body)
    db("UPDATE usage SET exec_ms = 0 WHERE gh_id = 1001")
    audit = db("SELECT cmd_bytes, cmd FROM audit WHERE gh_id = 1001 AND path LIKE '%process/execute'")
    check("audit_has_sizes_not_commands", audit and audit[0][0] == len("sleep 2; echo hi") and audit[0][1] is None,
          audit[:2])

    # -------- uploads
    import uuid
    bnd = uuid.uuid4().hex
    big = (("--%s\r\nContent-Disposition: form-data; name=\"files[0].path\"\r\n\r\n/tmp/big\r\n--%s\r\n"
            "Content-Disposition: form-data; name=\"files[0].file\"; filename=\"big\"\r\n\r\n") % (bnd, bnd)).encode() \
        + b"x" * (2 << 20) + ("\r\n--%s--\r\n" % bnd).encode()
    st, body, _ = api(alice, "POST", "/api/toolbox/%s/files/bulk-upload" % a_id, big,
                      {"Content-Type": "multipart/form-data; boundary=" + bnd})
    check("upload_size_cap", st == 413 and "over the trial limit" in body["message"], (st, body))

    # -------- keepalive (sandbox.refresh_activity(), which Harbor calls every minute)
    st, body, _ = api(alice, "POST", "/api/sandbox/%s/last-activity" % a_id)
    check("v0_last_activity_201", st == 201, (st, body))

    # -------- ownership
    _, b_sb, _ = v0_create(bob)
    b_id = b_sb["id"]
    for name, method, path in [("v0_get", "GET", "/api/sandbox/%s" % a_id), ("v0_delete", "DELETE", "/api/sandbox/%s" % a_id),
                               ("v0_exec", "POST", "/api/toolbox/%s/process/execute" % a_id),
                               ("v0_files", "GET", "/api/toolbox/%s/files/download?path=/etc/passwd" % a_id),
                               ("v2_get", "GET", "/api/v2/sandboxes/%s" % a2),
                               ("v2_delete", "DELETE", "/api/v2/sandboxes/%s" % a2),
                               ("v2_exec", "POST", "/api/v2/toolbox/%s/processes" % a2),
                               ("v0_last_activity", "POST", "/api/sandbox/%s/last-activity" % a_id)]:
        st, body, _ = api(bob, method, path, {"command": "id", "shellCommand": "id"})
        check("cross_user_%s_404" % name, st == 404, (st, body))
    check("cross_user_delete_left_it", any(s["labels"].get("open-daytona.qid") == a_id for s in fake_sandboxes()))
    _, ls, _ = api(bob, "GET", "/api/sandbox?labels=" + urllib.parse.quote(json.dumps({"open-daytona.trial-owner": "1001"})))
    check("cross_user_list_filtered_v0", [d["id"] for d in ls["items"]] == [b_id], ls)
    _, ls, _ = api(bob, "GET", "/api/v2/sandboxes/search")
    check("cross_user_list_filtered_v2", [d["id"] for d in ls["sandboxes"]] == [b_id] and ls["total"] == 1, ls)
    k = uuid.uuid4().hex
    _, s1, _ = v2_create(dave, headers={"Idempotency-Key": k})
    _, s2, _ = v2_create(erin, headers={"Idempotency-Key": k})
    check("idempotency_key_scoped_per_user", s1.get("id") and s2.get("id") and s1["id"] != s2["id"], (s1, s2))
    st, body, _ = api(bob, "GET", "/api/toolbox/%2E%2E/process/execute")
    check("dot_segment_rejected", st == 400, body)
    st, body, _ = api(bob, "GET", "/api/toolbox/%s%%2F..%%2F%s/files" % (b_id, a_id))
    check("encoded_slash_rejected", st == 400, body)
    st, body, _ = api(bob, "GET", "/v1/sandboxes")
    check("own_v1_api_not_exposed", st == 404, body)
    st, body, _ = api(bob, "POST", "/api/sandbox/%s/stop" % b_id)
    check("stop_disabled", st == 403 and "disabled" in body["message"], body)
    st, body, _ = api(bob, "GET", "/api/v2/sandboxes/%s/ssh-access" % b_id)
    check("unknown_call_501", st == 501, body)

    # -------- bypass attempts (each one a request a client could send instead of the SDK's)
    delete_all(dave)
    delete_all(erin)
    st, body, _ = v2_create(bob, image="python:3.12-slim\nRUN curl http://evil")
    check("attack_v2_image_ref_injection", st == 400, body)
    st, body, _ = v0_create(bob, buildInfo=None, snapshot="python:3.12-slim\nRUN x")
    check("attack_v0_snapshot_injection", st == 400, body)
    st, body, _ = v0_create(bob, autoStopInterval=-5)
    spec = fake_creates()[-1]
    check("attack_v0_negative_idle_clamped", st == 200 and spec["idle_ttl_sec"] == 1800, spec.get("idle_ttl_sec"))
    api(bob, "DELETE", "/api/sandbox/" + body.get("id", "x"))
    st, body, _ = v2_create(bob, lifecycle_policy={"idle_expiry_seconds": -5, "timeout_seconds": 600})
    spec = fake_creates()[-1]
    check("attack_v2_negative_idle_clamped", st == 200 and spec["idle_ttl_sec"] == 600, spec.get("idle_ttl_sec"))
    api(bob, "DELETE", "/api/v2/sandboxes/" + body.get("id", "x"))
    st, body, _ = v0_create(bob, cpu=float("nan"))
    check("attack_nan_cpu", st == 400, body)
    st, body, _ = v0_create(bob, cpu=-1)
    check("attack_negative_cpu", st == 400, body)
    st, body, _ = v0_create(bob, memory=10 ** 30)
    check("attack_huge_memory", st == 400, body)
    # one Dockerfile naming several images: each COPY --from is a pull, so this one needs 4 of bob's 2
    db("UPDATE usage SET new_images = 0 WHERE gh_id = 1002")
    db("DELETE FROM pulls")
    df = "FROM python:3.12-slim\n" + "".join("COPY --from=busybox:1.%d /bin/true /t%d\n" % (i, i) for i in range(3))
    st, body, _ = v0_create(bob, buildInfo={"dockerfileContent": df})
    check("attack_copy_from_pulls_counted", st == 429 and "needs 4" in body["message"], body)
    st, body, _ = api(bob, "GET", "/api/toolbox/%s/process/session/s1/command/x/logs?follow=true" % a_id,
                      headers={"Upgrade": "websocket", "Connection": "Upgrade", "Sec-WebSocket-Key": "eA==",
                               "Sec-WebSocket-Version": "13"})
    check("attack_websocket_other_users_sandbox", st == 404, (st, body))
    st, body, _ = api(bob, "GET", "/api/v2/sandboxes?labels=%7B%7D&labels=" +
                      urllib.parse.quote(json.dumps({"open-daytona.trial-owner": "1001"})))
    check("attack_duplicate_labels_param", st == 200 and all(d["id"] != a2 for d in body["items"]), body)
    c = http.client.HTTPConnection("127.0.0.1", f_port, timeout=10)
    c.putrequest("POST", "/api/sandbox")
    for k, v in (("Authorization", "Bearer " + bob), ("Transfer-Encoding", "chunked"),
                 ("Content-Type", "application/json")):
        c.putheader(k, v)
    c.endheaders()
    c.send(b"5\r\n{}   \r\n0\r\n\r\n")
    r = c.getresponse()
    check("attack_chunked_body_refused", r.status == 411, r.status)
    c.close()
    st, body, _ = api(bob, "GET", "/api/v2/../../v1/sandboxes")
    check("attack_dotdot_to_v1", st in (400, 404), (st, str(body)[:80]))
    st, body, _ = api(bob, "GET", "/api/v2/sandboxes/%s" % b_id.replace("q", "j"))
    check("attack_guess_pool_id", st == 404, body)

    # -------- rate limit
    codes = [api(erin, "GET", "/api/v2/sandboxes")[0] for _ in range(80)]
    check("rate_limit", codes.count(429) > 0 and codes[0] == 200, "429s=%d" % codes.count(429))
    rl = [b for s, b, _ in [api(erin, "GET", "/api/sandbox")] if s == 429]
    check("rate_limit_message", not rl or "rate limit" in rl[0]["message"], rl)

    # -------- what clients see of the site: the server's name; the site's names redacted from the pool's errors
    hs = [http_call(f_port, m, p, headers=h)[2].get("Server") for m, p, h in (
        ("GET", "/", None), ("GET", "/healthz", None), ("GET", "/nope", None), ("GET", "/api/sandbox", None),
        ("GET", "/api/sandbox", {"Authorization": "Bearer " + alice}), ("POST", "/api/v1/x", None))]
    check("server_header_generic", hs == ["open-daytona"] * len(hs), hs)
    time.sleep(1)
    delete_all(dave)
    _, ws_sb, _ = v0_create(dave)
    s = socket.create_connection(("127.0.0.1", f_port), timeout=10)
    s.sendall(("GET /api/toolbox/%s/process/session/s1/command/x/logs?follow=true HTTP/1.1\r\nHost: x\r\n"
               "Authorization: Bearer %s\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Key: "
               "eA==\r\nSec-WebSocket-Version: 13\r\n\r\n" % (ws_sb["id"], dave)).encode())
    head = b""
    try:
        while b"\r\n\r\n" not in head:
            d = s.recv(4096)
            if not d:
                break
            head += d
    except OSError:
        pass
    s.close()
    head = head.split(b"\r\n\r\n")[0].decode("latin-1")
    # relayed from the pool (the front's own answers carry Cache-Control), with the front's name
    check("server_header_generic_websocket", "Server: open-daytona" in head and "Python" not in head and
          "BaseHTTP" not in head and "Cache-Control" not in head, head.replace("\r\n", " | ")[:200])
    delete_all(dave)
    leaky = "FROM python:3.12-slim\nRUN FAKE-LEAKY-BUILD\n"
    st, body, _ = v0_create(dave, buildInfo={"dockerfileContent": leaky})
    txt = json.dumps(body)
    check("redact_v0_build_error", st == 400 and "[redacted]" in body["message"] and "RUN failed" in body["message"]
          and "poolsite" not in txt and "corp.example" not in txt, body)
    st, body, _ = api(dave, "POST", "/api/v2/images", {"dockerfile": leaky})
    st, body, _ = v2_create(dave, image=body.get("id"))
    txt = json.dumps(body)
    check("redact_v2_build_error", st == 400 and "[redacted]" in txt and "poolsite" not in txt and
          "corp.example" not in txt, body)
    db("UPDATE usage SET new_images = 0")
    db("DELETE FROM pulls")

    # -------- SDKs through the front
    for py in filter(None, os.environ.get("TRIAL_SDK_PYTHONS", "").split(",")):
        time.sleep(1)
        delete_all(dave)
        env = dict(os.environ, TRIAL_URL="http://127.0.0.1:%d" % f_port, DAYTONA_API_KEY=dave, OTHER_KEY=bob,
                   OTHER_ID=b_id)
        p = subprocess.run([py, os.path.join(ROOT, "tests", "trial_sdk_test.py")], env=env, stdout=subprocess.PIPE,
                           stderr=subprocess.STDOUT, timeout=600)
        out = p.stdout.decode()
        print(out.rstrip())
        check("sdk %s" % py.split("/")[-3], p.returncode == 0, out.strip().splitlines()[-1] if out.strip() else "")

    # -------- kill switch
    n_before = len(fake_sandboxes())
    open(os.path.join(W, "front", "KILL"), "w").close()
    st, body, _ = api(bob, "GET", "/api/sandbox")
    check("kill_switch_503", st == 503 and "paused" in body["message"], body)
    t = time.time()
    while fake_sandboxes() and time.time() - t < 25:
        time.sleep(0.5)
    left = fake_sandboxes()
    check("kill_switch_deletes_all", n_before > 0 and not left, "before=%d after=%d in %.0fs" % (
        n_before, len(left), time.time() - t))
    os.unlink(os.path.join(W, "front", "KILL"))
    st, _, _ = api(bob, "GET", "/api/sandbox")
    check("kill_switch_off_again", st == 200, st)
    procs[2].send_signal(__import__("signal").SIGUSR1)
    time.sleep(0.5)
    st, _, _ = api(bob, "GET", "/api/sandbox")
    check("kill_switch_by_signal", st == 503 and os.path.exists(os.path.join(W, "front", "KILL")), st)
finally:
    for p in procs:
        p.terminate()
    for p in procs:
        p.wait()

print("trial: %s" % ("passed" if not fails else "FAILED: " + ", ".join(fails)))
if not fails:
    import shutil
    shutil.rmtree(W, ignore_errors=True)
else:
    print("logs in %s" % W)
sys.exit(1 if fails else 0)
