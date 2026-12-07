"""Synchronous standard-library client for an open-daytona gateway or a single sbxd daemon (both speak the same API; see
docs/api.md). Python 3.9+. examples/rl_adapter.py wraps it for an asyncio RL harness.

    c = Client()                                  # SBX_URL and SBX_TOKEN / SBX_TOKEN_FILE
    sb = c.create(image="ubuntu:22.04", cpu=1, memory=2, disk_gb=10, labels={"run": "x"})
    # or, for Docker-in-Docker (docs/api.md; start dockerd with a command, as `dockerd-entrypoint.sh dockerd &`):
    #   sb = c.create(image="docker:28.3.3-dind", docker=True, docker_disk_gb=20)
    rc, out = c.exec(sb["id"], "echo hi", user="root", timeout=30)
    c.put(sb["id"], "/tmp/f", b"data"); c.get(sb["id"], "/tmp/f"); c.delete(sb["id"])
"""
import base64, http.client, json, os, time, urllib.parse, uuid


class ApiError(Exception):
    def __init__(self, status, body):
        Exception.__init__(self, "HTTP %s: %s" % (status, body[:500]))
        self.status = status


class Client:
    def __init__(self, url=None, token=None, token_file=None):
        """url: SBX_URL, default http://127.0.0.1:8790. Token: `token`, else SBX_TOKEN, else the file `token_file` /
        SBX_TOKEN_FILE (default ~/.config/open-daytona/token)."""
        url = url or os.environ.get("SBX_URL", "http://127.0.0.1:8790")
        u = urllib.parse.urlparse(url)
        self.host, self.port = u.hostname, u.port or 80
        token = token or os.environ.get("SBX_TOKEN")
        if not token:
            tf = token_file or os.environ.get("SBX_TOKEN_FILE", "~/.config/open-daytona/token")
            token = open(os.path.expanduser(tf)).read()
        self.token = token.strip()

    def call(self, method, path, body=None, timeout=120, raw=False, ctype="application/json"):
        conn = http.client.HTTPConnection(self.host, self.port, timeout=timeout)
        try:
            data = body if isinstance(body, (bytes, type(None))) else json.dumps(body).encode()
            conn.request(method, path, body=data, headers={"Authorization": "Bearer " + self.token,
                                                           "Content-Type": ctype})
            r = conn.getresponse()
            out = r.read()
        finally:
            conn.close()
        if r.status != 200:
            raise ApiError(r.status, out.decode("utf-8", "replace"))
        return out if raw else json.loads(out)

    def health(self):
        return self.call("GET", "/v1/health")

    def create(self, retries=60, **spec):
        spec.setdefault("request_id", uuid.uuid4().hex)
        for i in range(retries):
            try:
                return self.call("POST", "/v1/sandboxes", spec, timeout=3600)
            except ApiError as e:
                if e.status not in (502, 503) or i == retries - 1:
                    raise
                time.sleep(min(30, 2 + i * 2))

    def exec(self, sid, cmd, user="root", env=None, timeout=120, slow_grace=600):
        """-> (rc, merged output str); rc 124 = timed out. Long-polls until the command is done.

        The exec_id makes the call idempotent, so a retryable failure (502/503: a slow node, a daemon restarting, a
        dropped connection) is retried with the same id for up to `slow_grace` seconds and never runs the command
        twice; 404/410 (sandbox or its node gone) raise at once."""
        eid = uuid.uuid4().hex
        body = {"cmd": cmd, "user": user, "env": env, "timeout": timeout, "exec_id": eid, "wait": 25}
        first_fail, r = None, None
        while r is None or not r.get("done"):
            try:
                if r is None:  # (re)submit: with the same exec_id the daemon answers for the command it already has
                    r = self.call("POST", "/v1/sandboxes/%s/exec" % sid, body, timeout=60)
                else:
                    r = self.call("GET", "/v1/sandboxes/%s/exec/%s?wait=25" % (sid, eid), timeout=60)
                first_fail = None
            except (ApiError, OSError) as e:
                if isinstance(e, ApiError) and e.status not in (502, 503):
                    raise
                first_fail = first_fail or time.time()
                if time.time() - first_fail > slow_grace:
                    raise
                time.sleep(2)
                r = None
        return r["rc"], base64.b64decode(r["output_b64"]).decode("utf-8", "replace")

    def put(self, sid, path, data, user="root"):
        q = urllib.parse.urlencode({"path": path, "user": user})
        return self.call("PUT", "/v1/sandboxes/%s/file?%s" % (sid, q), data, timeout=330,
                         ctype="application/octet-stream")

    def get(self, sid, path):
        q = urllib.parse.urlencode({"path": path})
        return self.call("GET", "/v1/sandboxes/%s/file?%s" % (sid, q), timeout=330, raw=True)

    def info(self, sid):
        return self.call("GET", "/v1/sandboxes/%s" % sid)

    def stop(self, sid):
        """Checkpoint the sandbox and end its processes; its files are kept until start() or delete()."""
        return self.call("POST", "/v1/sandboxes/%s/stop" % sid, {}, timeout=1800)

    def start(self, sid):
        """Restore a stopped sandbox."""
        return self.call("POST", "/v1/sandboxes/%s/start" % sid, {}, timeout=900)

    def delete(self, sid):
        return self.call("DELETE", "/v1/sandboxes/%s" % sid)

    def list(self, label=None):
        q = "?" + urllib.parse.urlencode({"label": label}) if label else ""
        return self.call("GET", "/v1/sandboxes" + q)["sandboxes"]
