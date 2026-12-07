"""Docker-in-Docker (docker mode) against a running gateway in front of an sbxd with --net-mode private:
the image's own dockerd started unmodified, as Harbor's Daytona environment starts it, then docker run, build,
compose and a stop/start, and the Daytona layers' label and DinD-image triggers. Prints PASS/FAIL per check and the
seconds each step took; exit 1 on any FAIL. Needs outbound network from the node (images are pulled from Docker Hub).

usage: python3 tests/docker_mode_test.py --url http://127.0.0.1:8790 [--refuse-url http://127.0.0.1:<port> ...]
       token: SBX_TOKEN / SBX_TOKEN_FILE (default ~/.config/open-daytona/token)
  --refuse-url an sbxd running --net-mode host or egress (repeatable): a docker=true create there must get 400
  --image      the DinD image (default docker:28.3.3-dind, Harbor's dind_image)
"""
import argparse, os, re, shlex, sys, time, uuid

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "client"))
from open_daytona.sbxclient import ApiError, Client  # noqa: E402

fails = []
DOCKER_DISK_GB = 6
COMPOSE = """services:
  redis:
    image: redis:7-alpine
    networks: [appnet]
  client:
    image: redis:7-alpine
    command: ["sleep", "3600"]
    depends_on: [redis]
    networks: [appnet]
networks:
  appnet:
    driver: bridge
"""
DOCKERFILE = "FROM alpine:3.20\nRUN apk add --no-cache curl >/dev/null\nCOPY hello.txt /hello.txt\nCMD cat /hello.txt\n"


def check(name, ok, detail=""):
    print("%-34s %s %s" % (name, "PASS" if ok else "FAIL", str(detail).replace("\n", "\\n")[:300]), flush=True)
    if not ok:
        fails.append(name)


def run(c, sid, cmd, timeout=600):
    t0 = time.time()
    rc, out = c.exec(sid, cmd, timeout=timeout)
    return rc, out, round(time.time() - t0, 1)


def start_dockerd(c, sid, limit=60):
    """Harbor's _DaytonaDinD start, unchanged: the entrypoint in the background, then `docker info` until it answers.
    -> seconds to ready, or None."""
    t0 = time.time()
    c.exec(sid, "dockerd-entrypoint.sh dockerd > /var/log/dockerd.log 2>&1 &", timeout=10)
    while time.time() - t0 < limit:
        if c.exec(sid, "docker info >/dev/null 2>&1", timeout=10)[0] == 0:
            return round(time.time() - t0, 1)
        time.sleep(0.5)
    return None


def wait_labeled(c, label, limit=600):
    """The /v1 record of the sandbox carrying label k=v, once it runs."""
    t0 = time.time()
    while time.time() - t0 < limit:
        found = c.list(label=label)
        if found:
            return found[0]
        time.sleep(1)
    return None


def dind_suite(c, image):
    t0 = time.time()
    sb = c.create(image=image, cpu=4, memory=8, disk_gb=10, docker=True, docker_disk_gb=DOCKER_DISK_GB,
                  labels={"test": "docker_mode"})
    sid = sb["id"]
    check("v1 create docker=true", sb.get("docker") is True and sb.get("docker_disk_gb") == DOCKER_DISK_GB,
          "%.1fs %s" % (time.time() - t0, {k: sb.get(k) for k in ("docker", "docker_disk_gb", "build_secs", "start_secs")}))
    try:
        ready = start_dockerd(c, sid)
        check("dockerd unmodified, ready < 60 s", ready is not None, "%ss" % ready)
        if ready is None:
            print(c.exec(sid, "tail -40 /var/log/dockerd.log", timeout=30)[1])
            return
        rc, out, s = run(c, sid, "docker info")
        drv = re.search(r"Storage Driver: (\S+)", out)
        back = re.search(r"Backing Filesystem: (\S+)", out)
        check("docker info overlay2 on tmpfs", drv and drv.group(1) == "overlay2" and back and back.group(1) == "tmpfs",
              "%s / %s" % (drv and drv.group(1), back and back.group(1)))
        rc, out, s = run(c, sid, "df -k /var/lib/docker | tail -1")
        kb = int(out.split()[1]) if rc == 0 else 0
        check("df /var/lib/docker = docker_disk_gb", kb == DOCKER_DISK_GB << 20, out.strip())

        rc, out, s = run(c, sid, "docker run --rm --memory 64m alpine:3.20 cat /sys/fs/cgroup/memory/memory.limit_in_bytes")
        check("docker run --memory 64m", rc == 0 and out.strip().splitlines()[-1:] == ["67108864"],
              "%ss %s" % (s, out.strip()[-120:]))
        rc, out, s = run(c, sid, "docker run --rm alpine:3.20 sh -c 'wget -q -O /dev/null https://pypi.org/simple/ "
                                 "&& echo WGET_OK'")
        check("docker run bridge outbound", rc == 0 and "WGET_OK" in out, "%ss %s" % (s, out.strip()[-120:]))

        c.put(sid, "/root/build/Dockerfile", DOCKERFILE.encode())
        c.put(sid, "/root/build/hello.txt", b"built hello\n")
        rc, out, s = run(c, sid, "cd /root/build && docker build -q -t od-test:1 . >/dev/null && docker run --rm od-test:1",
                         timeout=900)
        check("docker build + run", rc == 0 and "built hello" in out, "%ss %s" % (s, out.strip()[-160:]))

        c.put(sid, "/root/app/compose.yaml", COMPOSE.encode())
        rc, out, s = run(c, sid, "cd /root/app && docker compose up -d > /tmp/up.log 2>&1; rc=$?; tail -3 /tmp/up.log; "
                                 "exit $rc", timeout=900)
        check("docker compose up (2 services)", rc == 0, "%ss rc=%s %s" % (s, rc, out.strip()[-160:]))
        probe = ("getent hosts redis; for i in $(seq 30); do r=$(printf 'PING\\r\\n' | nc -w 2 redis 6379) && "
                 "[ -n \"$r\" ] && break; sleep 1; done; echo \"$r\"; "
                 "wget -q -O /dev/null https://pypi.org/simple/ && echo WGET_OK")
        rc, out, s = run(c, sid, "cd /root/app && docker compose exec -T client sh -c %s" % shlex.quote(probe))
        addr = re.search(r"^(172\.\d+\.\d+\.\d+)\s+redis", out, re.M)
        check("compose service DNS redis -> 172.x", bool(addr), out.strip().splitlines()[:1])
        check("compose TCP by name: +PONG", "+PONG" in out, out.strip()[-120:])
        check("compose outbound network", "WGET_OK" in out, out.strip()[-60:])

        rc, out, s = run(c, sid, "du -sm /var/lib/docker | cut -f1")
        lib_mb = int(out.strip() or 0)
        time.sleep(4)  # the memory limit's next reading
        d = c.info(sid)
        enf_mb = (d.get("mem_enforced_bytes") or 0) >> 20
        # the sentry's memory file holds dockerd, containerd and the 2 compose services; /var/lib/docker is on disk
        check("sentry memory excludes /var/lib/docker", 0 < enf_mb < 1024 and lib_mb > 0,
              "sentry memfd %d MB, /var/lib/docker %d MB, sampled mem %d MB" % (enf_mb, lib_mb, d["mem_bytes"] >> 20))

        # 200 MB written to /var/lib/docker goes to the filestore on disk, never into the sentry's memory file: were the
        # mount an in-memory tmpfs, the memory delta would be the 200 MB and the filestore would not grow
        d0 = c.info(sid)
        rc, out, s = run(c, sid, "head -c 209715200 /dev/urandom > /var/lib/docker/od-probe && sync")
        time.sleep(4)
        d1 = c.info(sid)
        disk_mb = ((d1.get("docker_disk_used_bytes") or 0) - (d0.get("docker_disk_used_bytes") or 0)) >> 20
        mem_mb = ((d1.get("mem_enforced_bytes") or 0) - (d0.get("mem_enforced_bytes") or 0)) / 2.0 ** 20
        check("200 MB in /var/lib/docker: disk, not memory", rc == 0 and disk_mb >= 190 and mem_mb < 50,
              "filestore +%d MB, sentry memfd %+.0f MB" % (disk_mb, mem_mb))
        run(c, sid, "rm -f /var/lib/docker/od-probe")

        run(c, sid, "cd /root/app && docker compose down 2>&1 | tail -1")
        t1 = time.time()
        c.stop(sid)
        stop_s = round(time.time() - t1, 1)
        t1 = time.time()
        c.start(sid)
        check("stop + start", True, "stop %ss, start %ss" % (stop_s, round(time.time() - t1, 1)))
        ready = start_dockerd(c, sid, limit=120)
        check("dockerd after restore", ready is not None, "%ss" % ready)
        rc, out, s = run(c, sid, "docker images --format '{{.Repository}}:{{.Tag}}' | sort | tr '\\n' ' '")
        check("images kept across stop/start", all(i in out for i in ("alpine:3.20", "redis:7-alpine", "od-test:1")),
              out.strip())
        rc, out, s = run(c, sid, "docker run --rm alpine:3.20 sh -c 'wget -q -O /dev/null https://pypi.org/simple/ "
                                 "&& echo restored-ok'")
        check("docker run after restore", rc == 0 and "restored-ok" in out, "%ss %s" % (s, out.strip()[-120:]))
        rc, out, s = run(c, sid, "cd /root/app && docker compose up -d >/dev/null 2>&1 && docker compose exec -T client "
                                 "redis-cli -h redis ping")
        check("compose after restore", rc == 0 and "PONG" in out, "%ss %s" % (s, out.strip()[-80:]))
    finally:
        c.delete(sid)


def daytona_suite(c, image):
    """The Daytona layers set docker=true for a DinD image (auto) or the label, and only then."""
    cases = [
        ("0.x Image.base(%s) auto" % image, "/api/sandbox",
         {"buildInfo": {"dockerfileContent": "FROM %s\n" % image}}, True),
        ("0.x label open-daytona.docker=1", "/api/sandbox",
         {"snapshot": "alpine:3.20", "labels": {"open-daytona.docker": "1"}}, True),
        ("0.x plain image: no docker", "/api/sandbox", {"snapshot": "alpine:3.20"}, False),
        ("2.x image %s auto" % image, "/api/v2/sandboxes", {"image": image}, True),
        ("2.x label open-daytona.docker=false", "/api/v2/sandboxes",
         {"image": image, "labels": {"open-daytona.docker": "false"}}, False),
    ]
    for name, path, body, want in cases:
        tag = uuid.uuid4().hex[:12]
        body = dict(body, cpu=1, memory=1, labels=dict(body.get("labels") or {}, odtest=tag))
        t0 = time.time()
        try:
            c.call("POST", path, body, timeout=600)
        except ApiError as e:
            check(name, False, e)
            continue
        d = wait_labeled(c, "odtest=" + tag)
        check(name, d is not None and d.get("docker") is want,
              "docker=%s in %.1fs" % (d and d.get("docker"), time.time() - t0))
        if d:
            c.delete(d["id"])
    # a Daytona session on an image without bash (commands run under sh) keeps its working directory and exports
    sb = c.create(image="alpine:3.20", cpu=1, memory=1, labels={"test": "docker_mode"})
    try:
        base = "/api/toolbox/%s/process/session" % sb["id"]
        try:
            c.call("POST", base, {"sessionId": "s1"})
        except ApiError as e:  # 201 Created, as Daytona answers; the client calls any status but 200 an error
            if e.status != 201:
                raise
        r1 = c.call("POST", base + "/s1/exec", {"command": "cd /tmp && export MARK=ok", "runAsync": False}, timeout=120)
        r2 = c.call("POST", base + "/s1/exec", {"command": 'echo "$(pwd) $MARK"', "runAsync": False}, timeout=120)
        check("session on Alpine keeps cd and export", r1.get("exitCode") == 0 and
              (r2.get("stdout") or "").strip() == "/tmp ok", (r1.get("exitCode"), r2))
    finally:
        c.delete(sb["id"])
    try:
        c.call("POST", "/api/sandbox", {"snapshot": "alpine:3.20", "labels": {"open-daytona.docker": "maybe"}})
        check("0.x bad label value -> 400", False, "accepted")
    except ApiError as e:
        check("0.x bad label value -> 400", e.status == 400, e)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--url", required=True)
    ap.add_argument("--refuse-url", action="append", default=[])
    ap.add_argument("--image", default="docker:28.3.3-dind")
    a = ap.parse_args()
    c = Client(url=a.url)
    for u in a.refuse_url:
        mode = Client(url=u).health().get("net_mode")
        try:
            sb = Client(url=u).create(image=a.image, docker=True, retries=1)
            Client(url=u).delete(sb["id"])
            check("--net-mode %s refuses docker" % mode, False, "created %s" % sb["id"])
        except ApiError as e:
            check("--net-mode %s refuses docker" % mode, e.status == 400 and "net-mode private" in str(e), e)
    if not a.refuse_url:
        print("--net-mode host/egress refusal: not run (no --refuse-url)")
    for name, spec in (("docker as a string", {"docker": "false"}), ("docker_disk_gb not an integer",
                                                                     {"docker": True, "docker_disk_gb": "6GiB"}),
                       ("docker with gpu", {"docker": True, "gpu": 1})):
        try:
            sb = c.create(image=a.image, retries=1, **spec)
            c.delete(sb["id"])
            check("gateway 400 at once: " + name, False, "created %s" % sb["id"])
        except ApiError as e:
            check("gateway 400 at once: " + name, e.status == 400, e)
    try:  # 1 PB of /var/lib/docker: no node's disk holds it
        sb = c.create(image=a.image, docker=True, docker_disk_gb=1 << 20, retries=1)
        c.delete(sb["id"])
        check("docker_disk_gb past every node's disk -> 422", False, "created %s" % sb["id"])
    except ApiError as e:
        check("docker_disk_gb past every node's disk -> 422", e.status == 422, e)
    dind_suite(c, a.image)
    daytona_suite(c, a.image)
    print("docker_mode_test: %s" % ("FAILED: " + ", ".join(fails) if fails else "passed"))
    sys.exit(1 if fails else 0)


if __name__ == "__main__":
    main()
