"""Per-sandbox memory limit of one daemon, in its own process (started and restarted by sbxd.py, inside sbxd's user
namespace so runsc's rootless calls work). It is a process, not a thread of sbxd: a daemon serving ~300 sandboxes
starved a thread, and a few sandboxes ran to 16-84 GB against 2-3 GB limits before a kill landed, taking their nodes
down with them.

The limit behaves as a cgroup memory.max with no swap does under the kernel OOM killer: past the declared memory the
largest process in the sandbox is SIGKILLed (the shell reports "Killed", rc 137) while the sandbox and its other
processes live on. No cgroup here, so every POLL_SEC the sandbox's committed gVisor memory (its runsc-memory and
systrap-memory files) plus --rest-charge-mb is compared with memory_gb GiB x factor. Polling means a fast allocator
can get somewhat past the limit before the kill lands.

Past it (oom_kill), the victim is chosen and killed from the host with runsc control calls only: `runsc ps` for the
processes, `runsc read` of /proc/<pid>/status (VmRSS, State) and oom_score_adj, scored as the kernel's oom_badness
weighs them (VmRSS + adj x limit / 1000), never PID 1 (the keep-alive shell), adj -1000 or a zombie; then `runsc kill
--pid`. Not a scan script run in the sandbox with `runsc exec`: that takes 15-25 s to start on a loaded or emulated
host, and an allocator that finishes in the meantime (dd exits 0) leaves a bystander to be killed. (`runsc pause`
cannot hold the allocator meanwhile: runsc refuses to signal a paused container, and a pause waits for every task's
current system call to return.)

The kill at the limit is a single `runsc kill` (~5 ms on a cluster node) when it can be: while a sandbox's charge is
above SNAP_FRACTION of its limit, a thread keeps that choice made in advance (snapshot / want_snapshot), again
SNAP_FAST after the last while the charge climbs (by SNAP_RISE of the limit since), else every SNAP_SLOW; a snapshot
at most SNAP_MAX_AGE old names the victim at the limit. dd allocating 1.5 GiB at 1.4 GB/s leaves ~0.35 s between a
1 GiB limit and its end. Below SNAP_FRACTION, a census every CENSUS_SEC reads the processes not read yet. How the
choice copes with status reads that stall while a process sits in a large system call: choose_victim.

No other victim is chosen until this one has left the process table (or is a zombie) and the charge has stopped
falling, or the charge is back under the limit, as the kernel picks no new victim while one is still exiting. A
SIGKILL lands only when the victim's current system call returns, so a process inside one large read() keeps filling
memory for seconds after it is killed, and judging again on a timer would kill a bystander. For the same reason
nothing is killed while the live processes' VmRSS together is under HELD_SHARE of the limit and every one is
accounted for (read now, or idle and read before): the charge is then memory of a process that exited (an allocator
that finished while its victim was being chosen), not yet released.

Measured on a cluster node (16 cores, runsc release-20261123.0-62-devpts-isig1-cow1), 40 trials each of dd's 1.5 GiB
read in a 1 GiB sandbox with a sleeping bystander: dd killed in 36, no other process ever killed, kill p50 6 ms and
p90 36 ms after the limit; the scan-script enforcer this replaced: dd killed in 28, a bystander (sleep, bash,
timeout) killed 22 times.

With --admission (sbxd passes it when its runsc carries patches/memory-admission.patch), the sentry itself holds the
sandbox's memory files to memory_gb GiB x factor minus --rest-charge-mb: a page that does not fit is not handed out,
and the sentry SIGKILLs the largest process before the allocator runs on, so a fast allocator never gets past the
limit. This process keeps that limit in step with the factor and "off" (`runsc memory-admission-limit <cid> <bytes>`,
every 5 s while it differs from what the sentry holds), reads back the sentry's kills (sentry_oom_kills), and the
polling above stays as the second line, catching whatever the sentry does not account.

Backstop: a sandbox past HARD_FACTOR x limit + HARD_EXTRA (it kept growing while the kill was in flight or the
victim was dying, or the kill took the wrong process) gets its busiest process (most CPU time in the `runsc ps`
table, never PID 1) SIGKILLed from outside with `runsc kill --pid`, one attempt at a time, at most once a second, while
it stays past that. A runaway allocator is the busy process; this departs from the OOM killer's choice of victim only
for a sandbox already far past its limit, to keep the node alive. (`runsc ps --format json` lists PIDs only, so the
table.)

Last resort: when `runsc ps` cannot name a victim (it fails, times out, or lists nothing but PID 1), or the sandbox
stays past the hard line HARD_GRACE seconds whatever was killed, the whole sandbox is SIGKILLed from the host: its
runsc-sandbox processes (the sentry first) and its runsc-gofer, found by their --root in /proc. That needs nothing from
the sandbox, whose own control calls (exec, ps, kill) can all hang once it is far enough gone: one 8 GB sandbox reached
41 GB while its runsc exec and then its runsc ps timed out for half an hour, and the other sandboxes on its node died
with it. The kill is recorded as sandbox_kill in enforce_state.json, and sbxd reports the sandbox lost with cause oom.

Input: <job dir>/sbx/<id>/enforce.json, written by sbxd when a sandbox starts or is adopted:
  {"id", "memory_gb", "state_dir", "runsc": [runsc and its global flags], "cid"}.
Output: <id>/enforce_state.json (mem_enforced_bytes, mem_enforced_peak_bytes, oom_kills, hard_kills, sandbox_kills,
sandbox_kill: {t, used_mb, limit_mb, why, pids} of the whole-sandbox kill, and with --admission sentry_oom_kills and
admission_limit_bytes), rewritten when it changes (at most once a
second), which sbxd reads for its records; events as JSON lines in --log.
Control: <job dir>/mem_limit, "off" or a factor (read every 5 s).
usage: memenforce.py --job-dir D --log F [--factor 1.0] [--rest-charge-mb 36] [--off] [--admission]
"""
import argparse, collections, json, os, signal, subprocess, threading, time, traceback

POLL_SEC = 0.05
HARD_FACTOR, HARD_EXTRA = 1.5, 1 << 30
HARD_GRACE = 10.0  # seconds past the hard line, whatever was killed, before the whole sandbox is
PS_TIMEOUT = 10
GB = 1 << 30
SNAP_FRACTION = 0.25  # above this share of its limit, a sandbox's victim is kept chosen in advance: at 1 GB/s that
# leaves ~0.75 s for a snapshot before a 1 GiB limit (ps and the reads took up to 0.55 s on a cluster node)
SNAP_FAST, SNAP_SLOW = 0.1, 2.0  # seconds between snapshots while the charge climbs / while it does not
SNAP_RISE = 0.05  # climbing: up by this share of the limit since the last snapshot
SNAP_MAX_AGE = 3.0  # oldest snapshot that may name the victim at the limit: dd's one 6 GiB read lasts ~4.3 s, and
# snapshots taken during it can each take 0.6-0.8 s; one rejected at 1.0 s left that dd to exit 0 (a victim gone by the
# kill only fails the kill, and the choice is made then)
SNAP_REREAD = 2.0  # a snapshot does not read again an idle process read this recently (its reads can stall)
CENSUS_SEC = 5.0  # below SNAP_FRACTION: how often processes not read yet are read
SETTLE_MAX = 120.0  # longest wait for a victim to exit and its memory to leave before judging again (measured: 28 s
# for a dd killed inside a 1.5 GiB read on a loaded host); the backstop covers growth meanwhile
READ_RETRY_TIMEOUT = 30  # `runsc kill`, and a second try at `runsc ps` that timed out
READ_FAST = 0.15  # longest wait for a process's status while choosing (a cluster node answers in ~5 ms)
READ_BUDGET = 0.2  # longest time for all status reads of one choice
BUSY_C = 50  # `runsc ps` C (recent CPU %) at which a process counts as running
HELD_SHARE = 0.5  # processes accounted for holding under this share of the limit: the charge is released memory
RISE_WINDOW = 0.2  # the charge counts as rising when it is up over the last this many seconds

ap = argparse.ArgumentParser()
ap.add_argument("--job-dir", required=True)
ap.add_argument("--log", required=True)
ap.add_argument("--factor", type=float, default=1.0)
ap.add_argument("--off", action="store_true")
ap.add_argument("--admission", action="store_true")
# a cgroup sandbox's memory.current at rest (measured ~36 MiB on a hosted backend) minus gVisor's files at rest (~0.5 MiB)
ap.add_argument("--rest-charge-mb", type=float, default=36)
a = SBX = REST_CHARGE = None  # set in __main__ (the module imports without them for tests/memenforce_test.py)
_log_lock = threading.Lock()
_log_dropped = 0
_err_logged = {}  # where -> [time last logged, errors since not logged]


def LOG(ev, **kw):
    """One JSON line in --log. A failed write (ENOSPC or EDQUOT on a full log filesystem) is dropped and counted, never
    raised, so it cannot end the main loop or a kill in flight; the first line that lands after drops is
    `log_dropped`."""
    global _log_dropped
    try:
        line = json.dumps(dict(t=round(time.time(), 3), ev=ev, **kw), default=str)
    except Exception:
        line = json.dumps({"t": round(time.time(), 3), "ev": ev, "note": "fields not loggable"})
    with _log_lock:
        try:
            with open(a.log, "a") as f:
                if _log_dropped:
                    f.write(json.dumps({"t": round(time.time(), 3), "ev": "log_dropped", "lines": _log_dropped}) + "\n")
                f.write(line + "\n")
            _log_dropped = 0
        except Exception:
            _log_dropped += 1


def log_error(where, **kw):
    """From an except block in the main loop: `loop_error` at most once a minute per `where`, with the count skipped."""
    t = time.time()
    rec = _err_logged.setdefault(where, [0.0, 0])
    if t - rec[0] < 60:
        rec[1] += 1
        return
    LOG("loop_error", where=where, suppressed=rec[1], error=traceback.format_exc()[-600:], **kw)
    rec[0], rec[1] = t, 0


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
        self.sentry = None  # host pid of its runsc-sandbox (the sentry), found with memfd
        self.used = self.peak = self.oom_kills = self.hard_kills = self.sandbox_kills = 0
        self.sandbox_kill = None
        self.busy = self.hard_busy = False
        self.last_hard = 0.0
        self.hard_since = None  # when it went past the hard line (None while under it)
        self.snap = None  # (time, (pid, status, unread, held) or None) of the last victim chosen in advance
        self.snap_used, self.snap_t, self.snap_busy = 0, 0.0, False
        self.known = {}  # pid -> its last status read (choose_victim)
        self.read_t = {}  # pid -> when that read was
        self.reads, self.reads_lock, self.killing = set(), threading.Lock(), False
        self.census_t, self.census_busy = 0.0, False
        self.hist = collections.deque(maxlen=32)  # (time, charge) of the main loop's last passes (charge_rising)
        self.timing = None  # (call, pid, seconds) of the last choice, logged with a kill that came to nothing
        self.written = None
        self.admit_set = None  # the sentry's admission limit as last set or read back (None: not known yet)
        self.sentry_oom_kills, self.admit_busy = 0, False
        st = self.read_state()
        if st:  # a restarted enforcer keeps the counts
            self.peak, self.oom_kills = st.get("mem_enforced_peak_bytes", 0), st.get("oom_kills", 0)
            self.hard_kills = st.get("hard_kills", 0)
            self.sandbox_kills, self.sandbox_kill = st.get("sandbox_kills", 0), st.get("sandbox_kill")
            self.sentry_oom_kills = st.get("sentry_oom_kills", 0)

    def read_state(self):
        try:
            return json.load(open(os.path.join(self.d, "enforce_state.json")))
        except (OSError, ValueError):
            return None

    def write_state(self):
        st = {"mem_enforced_bytes": self.used, "mem_enforced_peak_bytes": self.peak, "oom_kills": self.oom_kills,
              "hard_kills": self.hard_kills, "sandbox_kills": self.sandbox_kills, "sandbox_kill": self.sandbox_kill}
        if a.admission:
            st.update(sentry_oom_kills=self.sentry_oom_kills, admission_limit_bytes=self.admit_set)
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

    def spawn(self, flag, target, *args):
        """Set the busy flag `flag` and run target(*args) in a thread, which clears the flag when it returns; if the
        thread cannot start (RuntimeError: can't start new thread), clear it here, or the sandbox is never judged again."""
        setattr(self, flag, True)
        try:
            threading.Thread(target=target, args=args, daemon=True).start()
        except Exception:
            setattr(self, flag, False)
            raise

    def admit_sync(self, want):
        """Set the sentry's admission limit to `want` bytes (0: off) where it differs, then read back its limit and
        kills (`limit=<n> charged=<n> oom_kills=<n>`). A failed call is logged and retried at the next control tick."""
        try:
            cid = self.spec["cid"]
            if want != self.admit_set:
                r = self.runsc("memory-admission-limit", cid, str(want), timeout=10)
                if r.returncode != 0:
                    raise RuntimeError("set rc %s: %s" % (r.returncode, r.stderr[-200:]))
            r = self.runsc("memory-admission-limit", cid, timeout=10)
            if r.returncode != 0:
                raise RuntimeError("read rc %s: %s" % (r.returncode, r.stderr[-200:]))
            f = dict(kv.split("=", 1) for kv in r.stdout.split() if "=" in kv)
            self.admit_set = int(f["limit"])
            kills = int(f["oom_kills"])
            if kills > self.sentry_oom_kills:
                LOG("sentry_oom", id=cid, kills=kills - self.sentry_oom_kills, limit=self.admit_set,
                    charged=int(f["charged"]))
            self.sentry_oom_kills = max(self.sentry_oom_kills, kills)
        except Exception:
            log_error("admission", id=self.spec.get("cid"))
        finally:
            self.admit_busy = False

    def runsc(self, *args, timeout=30):
        """runsc with the sandbox's flags. Reads and ps (not kill) are tracked in self.reads, so that a kill can end
        them first (abort_reads): a read blocked on a process inside a large system call holds up the next calls."""
        if args[0] == "kill":
            return subprocess.run(self.spec["runsc"] + list(args), capture_output=True, text=True, timeout=timeout)
        p = subprocess.Popen(self.spec["runsc"] + list(args), stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
                             start_new_session=True)
        with self.reads_lock:
            self.reads.add(p)
        try:
            out, err = p.communicate(timeout=timeout)
        except subprocess.TimeoutExpired:
            # not a wait for its output to close: a child of runsc in a session of its own can hold it open past the
            # group kill (a 0.15 s read took up to 1.6 s that way); the pipes are dropped and runsc reaped meanwhile
            _kill_group(p)
            for f in (p.stdout, p.stderr):
                try:
                    f.close()
                except OSError:
                    pass
            threading.Thread(target=p.wait, daemon=True).start()
            raise
        finally:
            with self.reads_lock:
                self.reads.discard(p)
        return subprocess.CompletedProcess(p.args, p.returncode, out, err)

    def abort_reads(self):
        """End every read or ps of this sandbox still running (before a kill), and stop snapshots starting new ones
        until the kill is done (self.killing)."""
        self.killing = True
        with self.reads_lock:
            for p in list(self.reads):
                _kill_group(p)

    def proc_status(self, pid, timeout=None):
        """{rss_kb, adj, comm, state} of a process in the sandbox, from /proc through runsc read; None if it is gone,
        "timeout" if the read did not answer in time (a dying process's can take 8-17 s on a loaded host)."""
        timeout = timeout or PS_TIMEOUT
        try:
            r = self.runsc("read", self.spec["cid"], "/proc/%d/status" % pid, timeout=timeout)
        except subprocess.TimeoutExpired:
            return "timeout"
        if r.returncode != 0:
            return None
        st = {"rss_kb": 0, "adj": 0, "comm": "", "state": ""}
        for ln in r.stdout.splitlines():
            k, _, v = ln.partition(":")
            if k == "VmRSS":
                st["rss_kb"] = int(v.split()[0])
            elif k == "Name":
                st["comm"] = v.strip()
            elif k == "State":
                st["state"] = v.strip()[:1]
        try:
            r = self.runsc("read", self.spec["cid"], "/proc/%d/oom_score_adj" % pid, timeout=timeout)
            st["adj"] = int(r.stdout.strip())
        except (subprocess.TimeoutExpired, ValueError):
            pass
        return st

    def choose_victim(self, limit, snapshot=False):
        """The process the kernel's OOM killer would take: largest VmRSS + adj x limit / 1000, never PID 1, adj -1000
        or a zombie. (pid, status, PIDs whose status was not read now, bytes held by the live processes) or None.

        `runsc ps` answers in ~6 ms. A status read of a process inside one large system call on its memory (dd's
        single 1.5 GiB read()) blocks until that call ends (up to 0.77 s on a cluster node), and the sandbox's other
        control calls, the kill included, wait behind it. Such a process is running (C in `ps`: dd 92-99, the shells
        waiting on it 0-1), so running processes are not read at first: they count with their last status read
        (self.known, while `ps` names the same command), or as never read. Reads go one at a time, READ_FAST each and
        READ_BUDGET in all, and a snapshot stops reading once a kill has begun. An idle process not read now counts
        with its last status read; a running one not read counts as never read, its last VmRSS being stale. Those
        never read hold at most the rest of the charge between them:
          - the largest process read is the victim when that rest is no larger than it;
          - else the one never-read process, or of several the only one running (C >= BUSY_C), holds that rest and
            is the victim (status "estimated"), if the charge is rising (charge_rising): an allocator that exited is
            not in `ps`, but its memory stays charged for a second or two while it falls. (Not CPU time: a process
            writing fresh memory shows C 94-99 but its TIME stays at 20-40 ms over 1.5 s of page faults, which
            gVisor does not charge to the task; a check on TIME left every snapshot of such an allocator undecided.)
          - else `ps` is read again, up to three times 20 ms apart (C of a process just started settles), and at
            the limit (not in a snapshot, which must not stall) the running ones are read too (a parallel build:
            several running, none in a stalled call); still no verdict gives no victim, rather than a guess.
        `runsc ps` that times out is tried once more with READ_RETRY_TIMEOUT."""
        self.timing = []

        def ps():
            t = time.time()
            try:
                r = self.runsc("ps", self.spec["cid"], timeout=PS_TIMEOUT)
            except subprocess.TimeoutExpired:
                r = self.runsc("ps", self.spec["cid"], timeout=READ_RETRY_TIMEOUT)
            table = {p["PID"]: p for p in parse_ps(r.stdout) if p["PID"] > 1}
            self.timing.append(("ps", None, round(time.time() - t, 3)))
            self.known = {p: st for p, st in self.known.items()
                          if p in table and st["comm"] == table[p]["Cmd"].split(" ")[0][:15]}
            return table

        table = ps()
        t0 = time.time()
        sts = {}

        def read(pids):
            for p in pids:
                if snapshot and self.killing:
                    return False
                left, t = READ_BUDGET - (time.time() - t0), time.time()
                sts[p] = self.proc_status(p, min(READ_FAST, left)) if left > 0.01 else "timeout"
                self.timing.append(("read", p, round(time.time() - t, 3)))
                if isinstance(sts[p], dict):
                    self.known[p], self.read_t[p] = sts[p], time.time()
            return True

        def judge():
            running = [p for p in table if table[p]["C"] >= BUSY_C]
            # a snapshot refreshes what it can; at the limit what is known is used as it is and only processes never
            # read are read (reads can stall then, whichever process they ask about)
            todo = [p for p in table if p not in running and p not in sts
                    and (p not in self.known
                         or snapshot and time.time() - self.read_t.get(p, 0) >= SNAP_REREAD)]
            if not read(todo):
                return None
            for p in table:
                if p not in sts:
                    sts[p] = "skipped"
            for p in list(sts):
                if p not in table:
                    del sts[p]
            return self._judge(table, sts, limit, max(self.used, limit) if snapshot else self.used, guard=not snapshot)

        v = judge()
        for _ in range(3 if v == "undecided" else 0):  # a process just started: C settles over a few ps
            time.sleep(0.02)
            table = ps()
            v = judge()
            if v != "undecided":
                break
        stale = [p for p in table if sts.get(p) == "skipped" and p in self.known and table[p]["C"] < BUSY_C]
        if v is None and stale and not snapshot:  # no victim by last reads: read them now (an idle-looking process
            for p in stale:                       # that allocates in bursts, under BUSY_C, grows between reads)
                del sts[p]
            if not read(stale):
                return None
            v = self._judge(table, sts, limit, self.used)
        running = [p for p in table if table[p]["C"] >= BUSY_C]
        if v == "undecided" and running and not snapshot:  # a snapshot never reads them: it would stall
            if not read(running):
                return None
            v = self._judge(table, sts, limit, self.used)
        return None if v == "undecided" else v

    def _judge(self, table, sts, limit, charge, guard=True):
        """choose_victim's verdict from the statuses read (dict), not read ("timeout"/"skipped") or gone (None):
        (pid, status, unread, held), None (no process to kill) or "undecided". `charge` is what the sandbox holds
        when the verdict is used: now at the limit, and the limit itself for a snapshot, taken below it (judged at
        its own lower charge, a 300 MB idle process would outweigh an allocator never read that holds 700 MB by the
        time the snapshot is used)."""
        sts = dict(sts)
        unread = [p for p, st in sts.items() if st in ("timeout", "skipped")]
        unknown = []
        for p in unread:
            if p in self.known and table[p]["C"] < BUSY_C:  # an idle process's VmRSS stays; a running one's grows
                sts[p] = dict(self.known[p], state="cached")
            else:
                unknown.append(p)
        held = sum(st["rss_kb"] for st in sts.values() if isinstance(st, dict)) << 10
        best, best_score = None, None
        for pid, st in sts.items():
            if not isinstance(st, dict) or st["state"] == "Z" or st["adj"] == -1000:
                continue
            score = st["rss_kb"] + st["adj"] * (limit // 1024) // 1000
            if best_score is None or score > best_score:
                best, best_score = (pid, st, unread, held), score
        if not unknown:
            # every process accounted for (read now or idle and read before): if together they hold under
            # HELD_SHARE of the limit, the charge past it is an exited process's memory not yet released, and nobody
            # is the victim (VmRSS sums to somewhat less than the charge: sandbox overhead and tmpfs are in no RSS)
            return best if not guard or held + (REST_CHARGE or 0) > HELD_SHARE * limit else None
        rest = max(0, charge - (REST_CHARGE or 0) - held)
        if best and rest >> 10 <= best[1]["rss_kb"]:
            return best  # no process never read can be larger than the largest one read
        # memory being written makes the charge rise; an exited allocator's, being released, makes it fall: then the
        # rest is not held by a process never read (a shell just started), and nobody is blamed for it
        able = unknown if self.charge_rising() else []
        busy = [p for p in able if table[p]["C"] >= BUSY_C]
        holder = able[0] if len(unknown) == 1 and able else busy[0] if len(busy) == 1 else None
        if holder is None:
            return "undecided"
        return (holder, {"rss_kb": rest >> 10, "adj": 0, "comm": table[holder]["Cmd"][:40], "state": "estimated"},
                unread, held + rest)

    def charge_rising(self):
        """Whether the charge is up over the last RISE_WINDOW seconds (by more than 1 MiB); True with no reading that
        old yet, as nothing shows memory being released."""
        if not self.hist:
            return True
        t, now = self.hist[-1]
        old = next((u for tt, u in self.hist if t - tt <= RISE_WINDOW), now)
        return now > old + (1 << 20) or t - self.hist[0][0] < RISE_WINDOW

    def census(self):
        """Below SNAP_FRACTION, every CENSUS_SEC: `runsc ps` and a status read of each process not read yet (thread),
        so that the shells and other processes already there are known when an allocator starts."""
        try:
            r = self.runsc("ps", self.spec["cid"], timeout=PS_TIMEOUT)
            table = {p["PID"]: p for p in parse_ps(r.stdout) if p["PID"] > 1}
            self.known = {p: st for p, st in self.known.items()
                          if p in table and st["comm"] == table[p]["Cmd"].split(" ")[0][:15]}
            t0 = time.time()
            for p in table:
                if p in self.known or table[p]["C"] >= BUSY_C or time.time() - t0 > READ_BUDGET:
                    continue
                st = self.proc_status(p, READ_FAST)
                if isinstance(st, dict):
                    self.known[p], self.read_t[p] = st, time.time()
        except Exception:
            LOG("census_error", id=self.id, error=traceback.format_exc()[-300:])
        finally:
            self.census_t, self.census_busy = time.time(), False

    def background(self, used, limit, t):
        """From the main loop, under the limit: start a snapshot when want_snapshot, else, under SNAP_FRACTION, a census
        every CENSUS_SEC. Each has its own busy flag: a census running when an allocator starts (its `ps` can stall
        0.3 s) must not hold off the first snapshot (sharing one flag, a dd at 1.6 GB/s reached the limit first)."""
        if used > limit:
            return
        if self.want_snapshot(used, limit, t):
            self.spawn("snap_busy", self.snapshot, used, limit)
        elif used <= SNAP_FRACTION * limit and not self.census_busy and t - self.census_t > CENSUS_SEC:
            self.spawn("census_busy", self.census)

    def want_snapshot(self, used, limit, t):
        """Whether to choose the victim in advance now (main loop): above SNAP_FRACTION of the limit, SNAP_FAST after
        the last snapshot while the charge has climbed SNAP_RISE of the limit since, else SNAP_SLOW after it."""
        if used <= SNAP_FRACTION * limit or self.snap_busy:
            return False
        gap = SNAP_FAST if used - self.snap_used > SNAP_RISE * limit else SNAP_SLOW
        return t - self.snap_t >= gap

    def snapshot(self, used, limit):
        """Choose the victim now and keep it (thread; started by the main loop when want_snapshot)."""
        t = time.time()
        try:
            v = self.keep_running_victim(limit) or self.choose_victim(limit, snapshot=True)
            if self.killing:
                return
            self.snap = (t, v)
            if time.time() - t > 0.1:
                LOG("snapshot_slow", id=self.id, secs=round(time.time() - t, 3), used_mb=used >> 20,
                    pid=v and v[0], unread=v and v[2])
        except Exception:
            self.snap = None
            LOG("snapshot_error", id=self.id, error=traceback.format_exc()[-300:])
        finally:
            self.snap_used, self.snap_t, self.snap_busy = used, t, False

    def keep_running_victim(self, limit):
        """The last snapshot's victim, if it was named for the charge it does not account for (status "estimated")
        and `runsc ps` still shows it running under the same command: kept, with that charge as its estimate, after a
        `ps` alone. A snapshot redone while an allocator climbs then sends no status read: one still in the sandbox
        when the kill goes out holds the kill up behind it (kills from a snapshot took up to 0.3-0.6 s, and a dd at
        1.7 GB/s ended first)."""
        prev = self.snap[1] if self.snap else None
        if not prev or prev[1].get("state") != "estimated":
            return None
        r = self.runsc("ps", self.spec["cid"], timeout=PS_TIMEOUT)
        p = next((x for x in parse_ps(r.stdout) if x["PID"] == prev[0]), None)
        if not p or p["C"] < BUSY_C or not p["Cmd"].startswith(prev[1]["comm"][:15]) or not self.charge_rising():
            return None
        rest = max(0, max(self.used, limit) - (REST_CHARGE or 0) - (prev[3] - (prev[1]["rss_kb"] << 10)))
        return (prev[0], dict(prev[1], rss_kb=rest >> 10), prev[2], prev[3] - (prev[1]["rss_kb"] << 10) + rest)

    def oom_kill(self, used, limit):
        """Past the limit: SIGKILL the victim, from a fresh snapshot (one runsc kill) or chosen now, then wait until it
        is gone and its memory released. When it is already gone by the kill (it exited meanwhile), the memory it
        leaves is still charged for a second or two: that is waited out too, or the next judgement would kill a
        bystander for it. Runs in its own thread; self.busy holds off another judgement until it returns."""
        t0 = time.time()
        try:
            self.abort_reads()
            snap = self.snap
            v, snap_age = None, None
            # what became of the snapshot, for the log: none, too old, or its pid and its kill's rc
            snap_note = "none" if not snap else "no victim" if not snap[1] else \
                "age %.3f pid %s" % (t0 - snap[0], snap[1][0])
            if snap and snap[1] and t0 - snap[0] <= SNAP_MAX_AGE:
                v, snap_age = snap[1], round(t0 - snap[0], 3)
                pid = v[0]
                r = self._kill(pid)
                if r is not None and r.returncode != 0:  # gone since the snapshot: choose now
                    snap_note += " kill rc %s" % r.returncode
                    v = None
            elif snap and snap[1]:
                snap_note += " too old"
            if v is None:
                v = self.choose_victim(limit)
                snap_age = None
                if not v:
                    LOG("oom_kill_none", id=self.id, used_mb=used >> 20, limit_mb=limit >> 20,
                        why="no process to kill", choose_secs=round(time.time() - t0, 3), snapshot=snap_note,
                        timing=self.timing)
                    self.wait_released(limit, t0)
                    return
                pid, st, unread, held = v
                if held + (REST_CHARGE or 0) <= HELD_SHARE * limit and not [p for p in unread if p not in self.known]:
                    # the processes left hold too little to be over the limit: the charge is memory of a process that
                    # exited meanwhile, not yet released (tmpfs, which no RSS shows, is left to the backstop)
                    LOG("oom_kill_none", id=self.id, used_mb=used >> 20, limit_mb=limit >> 20, held_mb=held >> 20,
                        why="live processes hold under HELD_SHARE of the limit", choose_secs=round(time.time() - t0, 3),
                        snapshot=snap_note, timing=self.timing)
                    self.wait_released(limit, t0)
                    return
                r = self._kill(pid)
                if r is not None and r.returncode != 0:
                    why = "runsc kill rc %s: %s" % (r.returncode, (r.stdout + r.stderr).strip()[-200:])
                    LOG("oom_kill_none", id=self.id, pid=str(pid), comm=st["comm"], used_mb=used >> 20,
                        limit_mb=limit >> 20, why=why, kill_secs=round(time.time() - t0, 3), snapshot=snap_note,
                        timing=self.timing)
                    self.wait_released(limit, t0)
                    return
            pid, st, unread = v[0], v[1], v[2]
            self.oom_kills += 1
            self.snap = None
            LOG("oom_kill", id=self.id, pid=str(pid), comm=st["comm"], rss_mb=st["rss_kb"] >> 10, rss_from=st["state"],
                used_mb=used >> 20,
                limit_mb=limit >> 20, kill_secs=round(time.time() - t0, 3), snapshot_age=snap_age,
                snapshot=snap_note, timing=None if snap_age is not None else self.timing,
                peak_mb=self.peak >> 20, unread=unread, confirmed=r is not None)
            self.wait_gone(pid, limit, t0)
            self.wait_released(limit, t0)
            LOG("oom_settled", id=self.id, pid=str(pid), used_mb=self.used >> 20, secs=round(time.time() - t0, 3))
        except Exception:
            LOG("oom_kill_error", id=self.id, error=traceback.format_exc()[-300:], kill_secs=round(time.time() - t0, 3))
        finally:
            self.killing = False
            self.busy = False

    def _kill(self, pid):
        """runsc kill --pid <pid> KILL; None when it did not answer in time (the signal may still land)."""
        try:
            return self.runsc("kill", "--pid", str(pid), self.spec["cid"], "KILL", timeout=READ_RETRY_TIMEOUT)
        except subprocess.TimeoutExpired:
            return None

    def wait_gone(self, pid, limit, t0):
        """Until the victim has left the process table (or is a zombie), or the charge is under the limit, or SETTLE_MAX
        seconds from t0. A status read that times out counts as still there."""
        while time.time() - t0 < SETTLE_MAX and self.used > limit:
            st = self.proc_status(pid)
            if st is None or isinstance(st, dict) and st["state"] == "Z":
                return
            time.sleep(0.2)

    def wait_released(self, limit, t0):
        """Until the charge has stopped falling for 0.5 s or is under the limit, or SETTLE_MAX seconds from t0."""
        low, t_low = self.used, time.time()
        while time.time() - t0 < SETTLE_MAX and self.used > limit and time.time() - t_low < 0.5:
            time.sleep(POLL_SEC)
            if self.used < low - (1 << 20):
                low, t_low = self.used, time.time()

    def backstop(self, used, limit, t):
        """Past the hard line: the busiest process (hard_kill), and past HARD_GRACE seconds there the whole sandbox
        (kill_sandbox). Each runs in its own thread, at most once a second."""
        if used <= HARD_FACTOR * limit + HARD_EXTRA:
            self.hard_since = None
            return
        if self.hard_since is None:
            self.hard_since = t
        if self.hard_busy or t - self.last_hard < 1.0:
            return
        self.last_hard = t
        if t - self.hard_since >= HARD_GRACE:
            why = "past %d MB for %.0f s whatever was killed" % ((HARD_FACTOR * limit + HARD_EXTRA) // (1 << 20),
                                                                t - self.hard_since)
            self.spawn("hard_busy", self.kill_sandbox, used, limit, why)
        else:
            self.spawn("hard_busy", self.hard_kill, used, limit)

    def hard_kill(self, used, limit):
        """The busiest process from outside: `runsc ps` (host side, no exec in the sandbox), then runsc kill --pid.
        A ps that names no victim hands over to kill_sandbox."""
        t0 = time.time()
        try:
            try:
                r = self.runsc("ps", self.spec["cid"], timeout=PS_TIMEOUT)
                procs = [p for p in parse_ps(r.stdout) if p["PID"] > 1]
                why = None if procs else "runsc ps (rc %s) named no process but PID 1: %s" % (
                    r.returncode, (r.stdout + r.stderr).strip()[-200:])
            except subprocess.TimeoutExpired:
                procs, why = [], "runsc ps timed out after %g s" % PS_TIMEOUT
            if not procs:
                self.kill_sandbox(used, limit, why)
                return
            p = max(procs, key=lambda p: (_cpu_secs(p["Time"]), p["PID"]))
            r = self.runsc("kill", "--pid", str(p["PID"]), self.spec["cid"], "KILL", timeout=10)
            self.hard_kills += 1
            LOG("hard_kill", id=self.id, pid=p["PID"], cmd=p["Cmd"][:60], cpu=p["Time"],
                used_mb=used >> 20, limit_mb=limit >> 20, rc=r.returncode, secs=round(time.time() - t0, 3))
        except Exception:
            LOG("hard_kill_error", id=self.id, error=traceback.format_exc()[-300:])
        finally:
            self.hard_busy = False

    def kill_sandbox(self, used, limit, why):
        """SIGKILL the sandbox's host processes: its runsc-sandbox ones (the sentry first) and its runsc-gofer."""
        t0 = time.time()
        try:
            tag = "--root=%s " % self.spec["state_dir"]
            pids = sorted((p for p, c in proc_cmdlines().items()
                           if c.startswith(("runsc-sandbox", "runsc-gofer")) and tag in c + " "),
                          key=lambda p: (p != self.sentry, p))
            killed, errors = [], []
            for p in pids:
                try:
                    os.kill(p, signal.SIGKILL)
                    killed.append(p)
                except ProcessLookupError:
                    pass
                except OSError as e:
                    errors.append("%d: %s" % (p, e))
            if killed:
                self.sandbox_kills += 1
                self.sandbox_kill = {"t": round(time.time(), 3), "used_mb": used >> 20, "limit_mb": limit >> 20,
                                     "why": why, "pids": killed}
                self.memfd = None
                self.write_state()
            LOG("sandbox_kill" if killed else "sandbox_kill_none", id=self.id, why=why, pids=killed, errors=errors,
                used_mb=used >> 20, limit_mb=limit >> 20, secs=round(time.time() - t0, 3))
        except Exception:
            LOG("sandbox_kill_error", id=self.id, why=why, error=traceback.format_exc()[-300:])
        finally:
            self.hard_busy = False


def _kill_group(p):
    """SIGKILL a runsc started with start_new_session, with its children."""
    try:
        os.killpg(p.pid, signal.SIGKILL)
    except OSError:
        pass


def parse_ps(out):
    """The `runsc ps` table (UID PID PPID PGID C TTY STIME TIME CMD; CMD may hold spaces) -> [{PID, C, Time, Cmd}]
    (C: recent CPU use in percent)."""
    procs = []
    for ln in out.splitlines():
        f = ln.split(None, 8)
        if len(f) >= 8 and f[1].isdigit():
            procs.append({"PID": int(f[1]), "C": int(f[4]) if f[4].isdigit() else 0, "Time": f[7],
                          "Cmd": f[8] if len(f) > 8 else ""})
    return procs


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
            if t[i:i + 2] in ("ms", "us", "µs", "ns"):
                unit = t[i:i + 2]
                i += 1
            v = float(num or 0)
            total += {"h": 3600, "m": 60, "s": 1, "ms": 1e-3, "us": 1e-6, "µs": 1e-6, "ns": 1e-9}.get(unit, 0) * v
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
        try:
            if t - t_ctl > 5:
                t_ctl = t
                try:
                    v = open(os.path.join(a.job_dir, "mem_limit")).read().strip()
                    off, factor = (True, factor) if v == "off" else (False, float(v))
                except (OSError, ValueError):
                    factor, off = a.factor, a.off
                if a.admission:
                    for s in list(sbs.values()):
                        if s.sentry and not s.admit_busy:
                            want = 0 if off else max(0, int(float(s.spec["memory_gb"]) * GB * factor) - REST_CHARGE)
                            s.spawn("admit_busy", s.admit_sync, want)
            if t - t_scan > 0.5:  # new and removed sandboxes
                t_scan = t
                try:
                    names = set(os.listdir(SBX))
                except OSError:
                    names = set()
                for n in list(sbs):
                    if n not in names or not os.path.exists(os.path.join(SBX, n, "enforce.json")):
                        sbs.pop(n)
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
                            s.sentry = pid
                            try:
                                s.memfd = ["/proc/%d/fd/%s" % (pid, fd) for fd in os.listdir("/proc/%d/fd" % pid)
                                           if os.readlink("/proc/%d/fd/%s" % (pid, fd)).startswith(
                                               ("/memfd:runsc-memory", "/memfd:systrap-memory"))] or None
                            except OSError:
                                pass
            for s in list(sbs.values()):
                try:
                    if not s.memfd:
                        continue
                    try:
                        used = sum(os.stat(f).st_blocks * 512 for f in s.memfd) + REST_CHARGE
                    except OSError:
                        s.memfd = None  # gone or restarted: located again at the next scan
                        continue
                    s.used, s.peak = used, max(s.peak, used)
                    s.hist.append((time.time(), used))
                    if off:
                        continue
                    limit = int(float(s.spec["memory_gb"]) * GB * factor)
                    s.backstop(used, limit, time.time())
                    if s.busy:
                        continue
                    s.background(used, limit, time.time())
                    if used > limit:
                        s.spawn("busy", s.oom_kill, used, limit)
                except Exception:
                    log_error("sandbox", id=s.spec.get("cid"))
            if time.time() - t_write > 1.0:
                t_write = time.time()
                for s in list(sbs.values()):
                    s.write_state()
            passes.append(time.time() - t)
            if time.time() - t_stat > 60:
                ps = sorted(passes)
                LOG("stats", sandboxes=len(sbs), passes=len(ps), pass_ms_p50=round(1000 * ps[len(ps) // 2], 2),
                    pass_ms_p99=round(1000 * ps[int(len(ps) * .99)], 2))
                passes, t_stat = [], time.time()
        except Exception:
            log_error("pass")
        time.sleep(max(0.0, POLL_SEC - (time.time() - t)))


if __name__ == "__main__":
    a = ap.parse_args()
    REST_CHARGE = int(a.rest_charge_mb * (1 << 20))
    SBX = os.path.join(a.job_dir, "sbx")
    main()
