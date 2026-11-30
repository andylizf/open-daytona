"""Smoke test through the HTTP API (a daemon or a gateway): create from a Dockerfile with RUN steps, exec as root and
as a non-root user, timeout, exit code and merged stderr, file write/read, memory limit (largest process killed with
rc 137, the sandbox survives), disk limit (ENOSPC), stop and start keeping files and ending processes, outbound network (skipped with --no-net), delete.
Each command's `cause` (exited, timeout, oom, killed_in_sandbox), its cpu_secs and mem_peak_bytes, and a sandbox lost
to `kill -9 1` answering 410 with lost_cause killed_in_sandbox and its last command.
The cgroup CPU files (cpu.max for `cpu`, read-only) and the starting directory (WORKDIR, else the user's home) too.
usage: python3 smoke.py [--url URL] [--no-net]      (token: SBX_TOKEN / SBX_TOKEN_FILE)
Exit 0 only if every check passes.
"""
import argparse, base64, os, sys, time

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "client"))
from sbxclient import ApiError, Client  # noqa: E402

ap = argparse.ArgumentParser()
ap.add_argument("--url", default=None)
ap.add_argument("--no-net", action="store_true")
a = ap.parse_args()
c = Client(url=a.url)
fails = []


def check(name, ok, detail=""):
    print("%-22s %s %s" % (name, "PASS" if ok else "FAIL", str(detail)[:300]), flush=True)
    if not ok:
        fails.append(name)


DOCKERFILE = "FROM debian:bookworm-slim\nRUN useradd -m agent && echo built > /etc/smoke-built\nWORKDIR /app\n"
t = time.time()
sb = c.create(dockerfile=DOCKERFILE, cpu=1, memory=1, disk_gb=1, labels={"run": "smoke"})
sid = sb["id"]
check("create", sid, "%.1fs build=%ss start=%ss" % (time.time() - t, sb.get("build_secs"), sb.get("start_secs")))
try:
    rc, out = c.exec(sid, "id -u; pwd; cat /etc/smoke-built; nproc", timeout=30)
    check("exec_root", rc == 0 and out.split()[:3] == ["0", "/app", "built"], out)
    rc, out = c.exec(sid, "cat /sys/fs/cgroup/cpu.max /sys/fs/cgroup/cpu.weight; echo 1 > /sys/fs/cgroup/cpu.max "
                          "2>/dev/null && echo writable", timeout=30)
    check("cgroup_cpu_max", rc != 0 and out.split("\n")[:2] == ["100000 100000", "100"] and "writable" not in out,
          out.strip())
    rc, out = c.exec(sid, 'id -un; echo "FOO=$FOO"', user="agent", env={"FOO": "a b"}, timeout=30)
    check("exec_nonroot_env", rc == 0 and out.startswith("agent") and "FOO=a b" in out, out)
    t = time.time()
    r = c.exec_result(sid, "sleep 30; echo never", timeout=2)
    check("timeout_124", r["rc"] == 124 and "never" not in r["output"] and time.time() - t < 20
          and r["cause"] == "timeout", "rc=%s cause=%s" % (r["rc"], r["cause"]))
    r = c.exec_result(sid, "echo out; echo err >&2; exit 7", timeout=30)
    check("rc_and_stderr", r["rc"] == 7 and r["output"] == "out\nerr\n" and r["cause"] == "exited",
          "rc=%s %r cause=%s" % (r["rc"], r["output"], r["cause"]))
    r = c.exec_result(sid, "timeout 1 sleep 5", timeout=30)
    check("cause_inner_timeout", r["rc"] == 124 and r["cause"] == "exited", "rc=%s cause=%s" % (r["rc"], r["cause"]))
    r = c.exec_result(sid, "echo $$; kill -9 $$; echo unreachable", timeout=30)
    check("cause_killed_self", r["rc"] == 137 and r["cause"] == "killed_in_sandbox" and r["signal"] == 9
          and "unreachable" not in r["output"], "rc=%s cause=%s sig=%s" % (r["rc"], r["cause"], r["signal"]))
    r = c.exec_result(sid, "sh -c 'kill -9 $$'; echo rc=$?", timeout=30)
    check("cause_child_killed", r["rc"] == 0 and "rc=137" in r["output"] and r["cause"] == "exited",
          "rc=%s cause=%s" % (r["rc"], r["cause"]))
    r = c.exec_result(sid, "timeout 3 sh -c 'while :; do :; done'", timeout=30)
    check("cpu_secs", r["cpu_secs"] is not None and r["cpu_secs"] >= 1.5 and r["mem_peak_bytes"],
          "cpu_secs=%s mem_peak_bytes=%s" % (r["cpu_secs"], r["mem_peak_bytes"]))
    data = os.urandom(1 << 16)
    c.put(sid, "/tmp/sub/blob.bin", data, user="agent")
    back = c.get(sid, "/tmp/sub/blob.bin")
    rc, out = c.exec(sid, "stat -c %U /tmp/sub/blob.bin", timeout=30)
    check("file_roundtrip", back == data and out.strip() == "agent", out)
    try:
        c.get(sid, "/no/such/file")
        check("missing_file_404", False)
    except ApiError as e:
        check("missing_file_404", e.status == 404, e.status)
    # dd touches its whole 1.5 GiB block buffer: past memory=1 GiB the largest process is killed, the sandbox lives on
    r = c.exec_result(sid, "dd if=/dev/zero of=/dev/null bs=1500M count=1; echo dd_rc=$?", timeout=60)
    out = r["output"]
    rc2, out2 = c.exec(sid, "echo alive", timeout=30)
    check("memory_limit_137", "dd_rc=137" in out and rc2 == 0 and "alive" in out2, out.strip()[-200:])
    check("cause_oom", r["rc"] == 0 and r["cause"] == "oom" and (r["mem_peak_bytes"] or 0) > 1 << 30,
          "rc=%s cause=%s detail=%s peak=%s" % (r["rc"], r["cause"], r["cause_detail"], r["mem_peak_bytes"]))
    rc, out = c.exec(sid, "dd if=/dev/zero of=/app/fill bs=1M count=2048 2>&1; rm -f /app/fill", timeout=120)
    check("disk_limit_enospc", "No space left" in out, out.strip()[-200:])
    rc, _ = c.exec(sid, "echo kept > /root/keep.txt; sleep 300 >/dev/null 2>&1 &", timeout=30)
    c.stop(sid)
    try:
        c.exec(sid, "true", timeout=10, slow_grace=0)
        stopped_refuses = False
    except ApiError as e:
        stopped_refuses = e.status == 409
    c.start(sid)
    rc, out = c.exec(sid, "cat /root/keep.txt; for p in /proc/[0-9]*; do tr '\\0' ' ' < $p/cmdline; echo; done "
                          "| grep -c '^sleep 300' || true", timeout=30)
    # files are kept; processes commands started are not (as a hosted sandbox's stop ends them)
    check("stop_start_keeps_files", stopped_refuses and rc == 0 and out.split() == ["kept", "0"], "rc=%s %r" % (rc, out))
    if not a.no_net:
        rc, out = c.exec(sid, "timeout 15 bash -c 'exec 3<>/dev/tcp/deb.debian.org/80 && printf \"HEAD / HTTP/1.0\\r\\n"
                              "Host: deb.debian.org\\r\\n\\r\\n\" >&3 && head -1 <&3'", timeout=60)
        check("outbound_net", rc == 0 and "HTTP/" in out, out.strip()[:200])
finally:
    c.delete(sid)

# COPY from a build context: files 0664 and directories 0775, as hosted sandbox images hold them
ctx = {"conf/app.conf": base64.b64encode(b"x\n").decode(), "conf/sub/inner.txt": base64.b64encode(b"y\n").decode()}
sb2 = c.create(dockerfile="FROM debian:bookworm-slim\nCOPY conf/ /etc/ctxtest/\n", build_context=ctx, cpu=2, memory=1,
               disk_gb=1, labels={"run": "smoke"})
try:
    # no WORKDIR in the image: commands start in the user's home (/root), and cpu.max follows cpu
    rc, out = c.exec(sb2["id"], "pwd; cat /sys/fs/cgroup/cpu.max", timeout=30)
    check("home_start_cpu2", rc == 0 and out.split("\n")[:2] == ["/root", "200000 100000"], out.strip())
    rc, out = c.exec(sb2["id"], "stat -c '%a %n' /etc/ctxtest/app.conf /etc/ctxtest/sub /etc/ctxtest/sub/inner.txt",
                     timeout=30)
    modes = [ln.split()[0] for ln in out.split("\n") if ln.strip()]
    check("context_modes_664_775", rc == 0 and modes == ["664", "775", "664"], out.strip())
finally:
    c.delete(sb2["id"])

# PID 1 killed from inside: the sandbox is lost, and the 410 says a process in it did it and which command ran last
sb3 = c.create(image="debian:bookworm-slim", cpu=1, memory=1, disk_gb=1, labels={"run": "smoke"})
try:
    body, t = {}, time.time()
    try:
        c.exec(sb3["id"], "kill -9 1; sleep 2", timeout=30)
    except ApiError as e:  # the loss may already be seen by the command that caused it
        body = e.body if e.status == 410 else {}
    while time.time() - t < 30 and not body:
        try:
            c.exec(sb3["id"], "true", timeout=10, slow_grace=0)
            time.sleep(1)
        except ApiError as e:
            body = e.body if e.status == 410 else {}
    check("lost_cause_pid1", body.get("lost_cause") == "killed_in_sandbox" and body.get("lost_signal") == 9
          and "kill -9 1" in (body.get("last_exec") or {}).get("cmd", ""),
          {k: body.get(k) for k in ("lost_cause", "lost_signal", "last_exec")})
finally:
    c.delete(sb3["id"])
try:
    c.exec(sid, "true", timeout=10, slow_grace=0)
    check("delete", False)
except ApiError as e:
    check("delete", e.status in (404, 410), e.status)
print("FAILED: %s" % ", ".join(fails) if fails else "ALL PASSED")
sys.exit(1 if fails else 0)
