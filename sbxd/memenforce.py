"""Per-sandbox memory limit of one daemon, in its own process (started and restarted by sbxd.py, inside sbxd's user
namespace so runsc's rootless calls work). It is a process, not a thread of sbxd: a daemon serving ~300 sandboxes
starved a thread, and a few sandboxes ran to 16-84 GB against 2-3 GB limits before a kill landed, taking their nodes
down with them.

The limit behaves as a cgroup memory.max with no swap does under the kernel OOM killer: past the declared memory the
largest process in the sandbox is SIGKILLed (the shell reports "Killed", rc 137) while the sandbox and its other
processes live on. No cgroup here, so every POLL_SEC the sandbox's committed gVisor memory (its runsc-memory and
systrap-memory files) plus --rest-charge-mb is compared with memory_gb GiB x factor, and past it OOM_KILL_SH runs in
the sandbox (runsc exec). Polling means a fast allocator can get somewhat past the limit before the kill lands.
A killed process's memory leaves the files over the next second or two, so after a kill the sandbox is judged again
only once that memory is released: back under the limit, down by half the victim's RSS, or 2 s on.

Backstop: a sandbox past HARD_FACTOR x limit + HARD_EXTRA (it kept growing while the kill was in flight, runsc exec
waiting on a busy node, or the kill took the wrong process) gets its busiest process (most CPU time in `runsc ps`,
never PID 1) SIGKILLed from outside with `runsc kill --pid`, once a second while it stays past that. A runaway
allocator is the busy process; this departs from the OOM killer's choice of victim only for a sandbox already far past
its limit, to keep the node alive.

Input: <job dir>/sbx/<id>/enforce.json, written by sbxd when a sandbox starts or is adopted:
  {"id", "memory_gb", "state_dir", "runsc": [runsc and its global flags], "cid"}.
Output: <id>/enforce_state.json (mem_enforced_bytes, mem_enforced_peak_bytes, oom_kills, hard_kills), rewritten when
it changes (at most once a second), which sbxd reads for its records; events as JSON lines in --log.
Control: <job dir>/mem_limit, "off" or a factor (read every 5 s).

Channel to sbxd, for each command's `cause`, `mem_peak_bytes` and the lost-sandbox record (JSON lines; both ends
non-blocking, so neither process ever waits on the other):
  stdin  {"op": "open", "id", "exec", "t"}   a command started at t: report its sandbox's peak from then on
         {"op": "close", "id", "exec"}       it ended
  stdout {"ev": "peak", "id", "exec", "bytes"}                         a command's window peak rose (latest value)
         {"ev": "killing", "id", "t0", "kind"}                         a kill was decided (kind oom or hard), sent
                                                                        before the kill is made
         {"ev": "kill", "id", "t0", "t", "pid", "comm", "kind"}        it landed (pid as the sandbox numbers it)
         {"ev": "kill_none", "id", "t0", "t", "kind"}                  it found nothing to kill
The window peak is the largest charged reading (the same 50 ms readings the limit compares) from the command's start;
a window opened late is backfilled from the readings of the last 2 s.
usage: memenforce.py --job-dir D --log F [--factor 1.0] [--rest-charge-mb 36] [--off]
"""
import argparse, collections, fcntl, json, os, subprocess, threading, time, traceback

POLL_SEC = 0.05
HARD_FACTOR, HARD_EXTRA = 1.5, 1 << 30
GB = 1 << 30
OOM_KILL_SH = r"""L=$1; best=; bs=-1; bc=; br=0
for d in /proc/[0-9]*; do p=${d#/proc/}; [ "$p" = 1 ] && continue; [ "$p" = $$ ] && continue
  r=0; while read k v u; do [ "$k" = VmRSS: ] && r=$v; done 2>/dev/null < $d/status
  a=0; read a 2>/dev/null < $d/oom_score_adj; [ "$a" = -1000 ] && continue
  sc=$((r + a * L / 1000)); if [ "$sc" -gt "$bs" ]; then bs=$sc; best=$p; br=$r; read bc 2>/dev/null < $d/comm; fi
done
[ -n "$best" ] || { echo none; exit 3; }
kill -9 "$best" && echo "killed $best $br $bc"
"""

ap = argparse.ArgumentParser()
ap.add_argument("--job-dir", required=True)
ap.add_argument("--log", required=True)
ap.add_argument("--factor", type=float, default=1.0)
ap.add_argument("--off", action="store_true")
# a cgroup sandbox's memory.current at rest (measured ~36 MiB on a hosted backend) minus gVisor's files at rest (~0.5 MiB)
ap.add_argument("--rest-charge-mb", type=float, default=36)
a = ap.parse_args()
REST_CHARGE = int(a.rest_charge_mb * (1 << 20))
SBX = os.path.join(a.job_dir, "sbx")
_log_lock = threading.Lock()


def LOG(ev, **kw):
    line = json.dumps(dict(t=round(time.time(), 3), ev=ev, **kw))
    with _log_lock, open(a.log, "a") as f:
        f.write(line + "\n")


class Channel:
    """The JSON-lines channel to sbxd (see the module docstring). Writes never block: a line the pipe cannot take now
    stays queued (peaks coalesced to their latest value) and goes out on the next flush, so a slow daemon can never
    stall a kill."""
    def __init__(self):
        self.lock = threading.Lock()
        self.events, self.peaks, self.buf, self.inbuf = [], {}, b"", b""
        self.ok = True
        for fd in (0, 1):
            try:
                fcntl.fcntl(fd, fcntl.F_SETFL, fcntl.fcntl(fd, fcntl.F_GETFL) | os.O_NONBLOCK)
            except OSError:
                self.ok = False

    def send(self, obj):
        with self.lock:
            self.events.append(obj)
        self.flush()

    def peak(self, sid, eid, b):
        with self.lock:
            self.peaks[(sid, eid)] = b

    def flush(self):
        if not self.ok:
            return
        with self.lock:
            if self.events or self.peaks:
                lines = [json.dumps(e) for e in self.events] + [
                    json.dumps({"ev": "peak", "id": s, "exec": e, "bytes": b}) for (s, e), b in self.peaks.items()]
                self.buf += ("\n".join(lines) + "\n").encode()
                self.events, self.peaks = [], {}
            while self.buf:
                try:
                    n = os.write(1, self.buf)
                except BlockingIOError:
                    return
                except OSError:  # sbxd gone: the parent check ends this process
                    self.ok, self.buf = False, b""
                    return
                self.buf = self.buf[n:]

    def read(self):
        """Lines sbxd sent since the last call."""
        if not self.ok:
            return []
        out = []
        while True:
            try:
                b = os.read(0, 65536)
            except BlockingIOError:
                break
            except OSError:
                break
            if not b:
                break
            self.inbuf += b
        *lines, self.inbuf = self.inbuf.split(b"\n")
        for ln in lines:
            try:
                out.append(json.loads(ln))
            except ValueError:
                pass
        return out


CH = Channel()
WINDOWS = collections.defaultdict(dict)  # sandbox id -> {exec id: [start time, peak bytes]}


def proc_cmdlines():
    out = {}
    for d in os.listdir("/proc"):
        if d.isdigit():
            try:
                with open("/proc/%s/cmdline" % d, "rb") as f:
                    out[int(d)] = f.read().replace(b"\0", b" ").decode("utf-8", "replace")
            except OSError:
                pass
    return out


class Sb:
    def __init__(self, spec):
        self.spec, self.id = spec, spec["id"]
        self.d = os.path.join(SBX, self.id)
        self.memfd = None
        self.used = self.peak = self.oom_kills = self.hard_kills = 0
        self.busy = False
        self.wait = None  # (time, charged bytes, victim RSS) of the last kill, until its memory is released
        self.last_hard = 0.0
        self.written = None
        self.recent = collections.deque(maxlen=int(2 / POLL_SEC))  # (time, charged bytes): backfill for windows
        st = self.read_state()
        if st:  # a restarted enforcer keeps the counts
            self.peak, self.oom_kills = st.get("mem_enforced_peak_bytes", 0), st.get("oom_kills", 0)
            self.hard_kills = st.get("hard_kills", 0)

    def read_state(self):
        try:
            return json.load(open(os.path.join(self.d, "enforce_state.json")))
        except (OSError, ValueError):
            return None

    def write_state(self):
        st = {"mem_enforced_bytes": self.used, "mem_enforced_peak_bytes": self.peak, "oom_kills": self.oom_kills,
              "hard_kills": self.hard_kills}
        if st == self.written:
            return
        try:
            tmp = os.path.join(self.d, "enforce_state.json.tmp")
            with open(tmp, "w") as f:
                json.dump(st, f)
            os.rename(tmp, os.path.join(self.d, "enforce_state.json"))
            self.written = st
        except OSError:
            pass

    def runsc(self, *args, timeout=30):
        # stdin is the channel from sbxd: never handed to runsc
        return subprocess.run(self.spec["runsc"] + list(args), stdin=subprocess.DEVNULL, capture_output=True, text=True,
                              timeout=timeout)

    def oom_kill(self, used, limit):
        victim = 0
        t0 = time.time()
        CH.send({"ev": "killing", "id": self.id, "t0": t0, "kind": "oom"})
        done = {"ev": "kill_none", "id": self.id, "t0": t0, "kind": "oom"}
        try:
            r = self.runsc("exec", "--cwd", "/", self.spec["cid"], "/bin/sh", "-c", OOM_KILL_SH, "oom",
                           str(limit // 1024))
            line = ([x for x in r.stdout.splitlines() if x.startswith("killed ")] or [""])[-1]
            if line:
                self.oom_kills += 1
                _, pid, rss_kb, comm = (line.split(None, 3) + ["", "", "", ""])[:4]
                victim = int(rss_kb or 0) * 1024
                done = {"ev": "kill", "id": self.id, "t0": t0, "pid": int(pid), "comm": comm, "kind": "oom"}
                LOG("oom_kill", id=self.id, pid=pid, comm=comm, rss_mb=victim >> 20, used_mb=used >> 20,
                    limit_mb=limit >> 20, kill_secs=round(time.time() - t0, 3), peak_mb=self.peak >> 20)
            else:
                LOG("oom_kill_none", id=self.id, used_mb=used >> 20, limit_mb=limit >> 20, rc=r.returncode,
                    out=(r.stdout + r.stderr)[-200:], kill_secs=round(time.time() - t0, 3))
        except Exception:
            LOG("oom_kill_error", id=self.id, error=traceback.format_exc()[-300:], kill_secs=round(time.time() - t0, 3))
        finally:
            CH.send(dict(done, t=time.time()))
            self.wait = (time.time(), max(used, self.used), victim)
            self.busy = False

    def hard_kill(self, used, limit):
        """The busiest process from outside: `runsc ps` (host side, no exec in the sandbox), then runsc kill --pid."""
        t0 = time.time()
        CH.send({"ev": "killing", "id": self.id, "t0": t0, "kind": "hard"})
        done = {"ev": "kill_none", "id": self.id, "t0": t0, "kind": "hard"}
        try:
            ps = json.loads(self.runsc("ps", "--format", "json", self.spec["cid"], timeout=10).stdout or "[]")
            procs = [p for p in ps if int(p.get("PID", 0)) > 1]
            if not procs:
                return
            p = max(procs, key=lambda p: (_cpu_secs(p.get("Time", "")), int(p.get("PID", 0))))
            r = self.runsc("kill", "--pid", str(p["PID"]), self.spec["cid"], "KILL", timeout=10)
            self.hard_kills += 1
            if r.returncode == 0:
                done = {"ev": "kill", "id": self.id, "t0": t0, "pid": int(p["PID"]), "comm": str(p.get("Cmd", ""))[:60],
                        "kind": "hard"}
            LOG("hard_kill", id=self.id, pid=p["PID"], cmd=str(p.get("Cmd", ""))[:60], cpu=p.get("Time"),
                used_mb=used >> 20, limit_mb=limit >> 20, rc=r.returncode, secs=round(time.time() - t0, 3))
        except Exception:
            LOG("hard_kill_error", id=self.id, error=traceback.format_exc()[-300:])
        finally:
            CH.send(dict(done, t=time.time()))


def _cpu_secs(t):
    """runsc ps's TIME ("1m2.5s", "350ms", "0s") in seconds."""
    total, num = 0.0, ""
    i = 0
    while i < len(t):
        c = t[i]
        if c.isdigit() or c == ".":
            num += c
        else:
            unit = c
            if t[i:i + 2] in ("ms", "us", "µs"):
                unit = t[i:i + 2]
                i += 1
            v = float(num or 0)
            total += {"h": 3600, "m": 60, "s": 1, "ms": 1e-3, "us": 1e-6, "µs": 1e-6}.get(unit, 0) * v
            num = ""
        i += 1
    return total


def main():
    sbs, factor, off = {}, a.factor, a.off
    t_scan = t_ctl = t_write = t_stat = 0.0
    passes = []
    ppid = os.getppid()
    LOG("start", pid=os.getpid(), factor=factor, off=off, poll_sec=POLL_SEC)
    while True:
        t = time.time()
        if os.getppid() != ppid:  # sbxd is gone (stopped or reloaded): the next one starts its own enforcer
            LOG("exit", reason="parent gone")
            return
        for m in CH.read():
            if m.get("op") == "open":
                s = sbs.get(m["id"])
                back = max([u for tt, u in s.recent if tt >= m["t"] - POLL_SEC] or [0]) if s else 0
                WINDOWS[m["id"]][m["exec"]] = [m["t"], back]
                if back:
                    CH.peak(m["id"], m["exec"], back)
            elif m.get("op") == "close":
                WINDOWS.get(m["id"], {}).pop(m["exec"], None)
        if t - t_ctl > 5:
            t_ctl = t
            try:
                v = open(os.path.join(a.job_dir, "mem_limit")).read().strip()
                off, factor = (True, factor) if v == "off" else (False, float(v))
            except (OSError, ValueError):
                factor, off = a.factor, a.off
        if t - t_scan > 0.5:  # new and removed sandboxes
            t_scan = t
            try:
                names = set(os.listdir(SBX))
            except OSError:
                names = set()
            for n in list(sbs):
                if n not in names or not os.path.exists(os.path.join(SBX, n, "enforce.json")):
                    sbs.pop(n)
            for n in list(WINDOWS):  # windows of sandboxes gone, and any whose close never arrived
                if n not in names:
                    WINDOWS.pop(n)
                else:
                    for e, w in list(WINDOWS[n].items()):
                        if t - w[0] > 6 * 3600:
                            WINDOWS[n].pop(e)
            new = []
            for n in names - set(sbs):
                try:
                    sbs[n] = Sb(json.load(open(os.path.join(SBX, n, "enforce.json"))))
                    new.append(sbs[n])
                except (OSError, ValueError, KeyError):
                    pass
            unlocated = [s for s in sbs.values() if s.memfd is None]
            if unlocated:
                cmd = proc_cmdlines()
                for s in unlocated:
                    pid = next((p for p, c in cmd.items() if c.startswith("runsc-sandbox")
                                and "--root=%s " % s.spec["state_dir"] in c + " "), None)
                    if pid:
                        try:
                            s.memfd = ["/proc/%d/fd/%s" % (pid, fd) for fd in os.listdir("/proc/%d/fd" % pid)
                                       if os.readlink("/proc/%d/fd/%s" % (pid, fd)).startswith(
                                           ("/memfd:runsc-memory", "/memfd:systrap-memory"))] or None
                        except OSError:
                            pass
        for s in list(sbs.values()):
            if not s.memfd:
                continue
            try:
                used = sum(os.stat(f).st_blocks * 512 for f in s.memfd) + REST_CHARGE
            except OSError:
                s.memfd = None  # gone or restarted: located again at the next scan
                continue
            s.used, s.peak = used, max(s.peak, used)
            s.recent.append((t, used))
            for e, w in WINDOWS.get(s.id, {}).items():
                if used > w[1]:
                    w[1] = used
                    CH.peak(s.id, e, used)
            if off:
                continue
            limit = int(float(s.spec["memory_gb"]) * GB * factor)
            if used > HARD_FACTOR * limit + HARD_EXTRA and time.time() - s.last_hard > 1.0:
                s.last_hard = time.time()
                threading.Thread(target=s.hard_kill, args=(used, limit), daemon=True).start()
            if s.busy:
                continue
            if s.wait:
                t0, u0, vr = s.wait
                if used <= limit or used <= u0 - vr // 2 or time.time() - t0 > 2:
                    s.wait = None
                else:
                    continue
            if used > limit:
                s.busy = True
                threading.Thread(target=s.oom_kill, args=(used, limit), daemon=True).start()
        if time.time() - t_write > 1.0:
            t_write = time.time()
            for s in list(sbs.values()):
                s.write_state()
        CH.flush()
        passes.append(time.time() - t)
        if time.time() - t_stat > 60:
            ps = sorted(passes)
            LOG("stats", sandboxes=len(sbs), passes=len(ps), pass_ms_p50=round(1000 * ps[len(ps) // 2], 2),
                pass_ms_p99=round(1000 * ps[int(len(ps) * .99)], 2))
            passes, t_stat = [], time.time()
        time.sleep(max(0.0, POLL_SEC - (time.time() - t)))


main()
