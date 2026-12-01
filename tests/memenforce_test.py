"""Unit test of the memory enforcer's backstop (sbxd/memenforce.py): parsing the `runsc ps` table, choosing the
victim, and escalating to a whole-sandbox kill when `runsc ps` cannot name one or the sandbox stays past the hard line.
runsc is a fake shell script here; the whole-sandbox kill is run against stand-in processes whose command lines look
like a sandbox's runsc-sandbox and runsc-gofer (Linux only: it reads /proc). Needs no sandbox, no runsc and no root.
usage: python3 tests/memenforce_test.py          Exit 0 only if every check passes.
"""
import argparse, json, os, shutil, subprocess, sys, tempfile, time

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "sbxd"))
import memenforce as me  # noqa: E402

fails = []
W = tempfile.mkdtemp(prefix="memenforce-test-")
me.a = argparse.Namespace(log=os.path.join(W, "enforce.jsonl"))
me.SBX = os.path.join(W, "sbx")


class FakeChannel:
    def __init__(self):
        self.sent = []

    def send(self, obj):
        self.sent.append(obj)


if hasattr(me, "Channel"):  # the copy that reports kills to sbxd over a channel
    me.CH = FakeChannel()


def check(name, ok, detail=""):
    print("%-34s %s %s" % (name, "PASS" if ok else "FAIL", str(detail)[:300]), flush=True)
    if not ok:
        fails.append(name)


def sandbox(name, runsc_script="exit 1"):
    """An Sb whose runsc is a shell script (its arguments: the runsc subcommand and the rest)."""
    d = os.path.join(me.SBX, name)
    os.makedirs(os.path.join(d, "state"), exist_ok=True)
    fake = os.path.join(d, "fake-runsc.sh")
    with open(fake, "w") as f:
        f.write('echo "$@" >> %s/runsc-calls\n%s\n' % (d, runsc_script))
    return me.Sb({"id": name, "memory_gb": 1, "state_dir": os.path.join(d, "state"), "runsc": ["/bin/sh", fake],
                  "cid": "c-" + name})


def calls(s):
    try:
        return open(os.path.join(s.d, "runsc-calls")).read().splitlines()
    except OSError:
        return []


# --- parse_ps on the table runsc ps prints (release-20261116.0-devpts-isig1, 2026-12-01)
TABLE = """UID       PID       PPID      PGID      C         TTY       STIME     TIME      CMD
0         1         0         1         0         ?         01:42     0s        sleep
0         7         0         7         0         ?         01:42     10ms      bash
0         12        7         7         98        ?         01:42     1m2.5s    python3
0         13        7         7         0         pts/0     01:42     350ms     my worker
"""
ps = me.parse_ps(TABLE)
check("ps_rows", [p["PID"] for p in ps] == [1, 7, 12, 13], ps)
check("ps_cmd_with_space", ps[-1]["Cmd"] == "my worker", ps[-1])
check("ps_json_pids_only", me.parse_ps("[1,7,12]\n") == [], "the --format json output names no process")
check("ps_empty", me.parse_ps("") == [])
secs = [me._cpu_secs(t) for t in ("0s", "350ms", "1m2.5s", "1h0m1s", "1.5µs", "20ns")]
check("cpu_secs", all(abs(x - y) <= 1e-12 * max(1, y) for x, y in zip(secs, [0, 0.35, 62.5, 3601, 1.5e-6, 2e-8])), secs)

# --- backstop: hard_kill once a second, kill_sandbox after HARD_GRACE seconds past the hard line
s = sandbox("decide")
made = []
s.hard_kill = lambda used, limit: (made.append("hard"), setattr(s, "hard_busy", False))
s.kill_sandbox = lambda used, limit, why: (made.append("sandbox:" + why), setattr(s, "hard_busy", False))
G, LIM = me.GB, me.GB
hard = int(me.HARD_FACTOR * LIM + me.HARD_EXTRA)


def step(used, t):
    n = len(made)
    s.backstop(used, LIM, t)
    time.sleep(0.05)  # the action runs in its own thread
    return made[n:]


check("under_hard_line_nothing", step(hard, 100.0) == [])
check("past_hard_line_hard_kill", step(hard + G, 100.0) == ["hard"])
check("once_a_second", step(hard + G, 100.5) == [])
check("again_after_a_second", step(hard + G, 101.0) == ["hard"])
check("dip_resets_grace", step(hard, 105.0) == [] and s.hard_since is None)
check("grace_counts_from_return", step(hard + G, 106.0) == ["hard"] and s.hard_since == 106.0)
check("before_grace_still_hard", step(hard + G, 106.0 + me.HARD_GRACE - 0.5) == ["hard"])
out = step(hard + G, 106.0 + me.HARD_GRACE + 0.5)
check("past_grace_kills_sandbox", len(out) == 1 and out[0].startswith("sandbox:past"), out)
s.hard_busy = True
check("one_at_a_time", step(hard + G, 200.0) == [])
s.hard_busy = False

# --- hard_kill: the busiest process from the ps table, or the whole sandbox when ps names none
s = sandbox("victim", 'case "$1" in ps) cat <<"EOF"\n%sEOF\n;; esac' % TABLE)
s.hard_busy = True
s.hard_kill(3 * G, LIM)
kills = [c for c in calls(s) if c.startswith("kill")]
check("hard_kill_busiest", kills == ["kill --pid 12 c-victim KILL"], calls(s))
check("hard_kill_counted", s.hard_kills == 1 and not s.hard_busy)

for name, script, why in [
        ("ps_timeout", 'case "$1" in ps) exec sleep 5;; esac', "timed out"),
        ("ps_fails", 'case "$1" in ps) echo "urpc: connection reset by peer" >&2; exit 128;; esac', "rc 128"),
        ("ps_only_pid1", 'case "$1" in ps) printf "UID PID PPID PGID C TTY STIME TIME CMD\\n0 1 0 1 0 ? 01:42 9s x\\n";; esac',
         "rc 0")]:
    s = sandbox(name, script)
    got = []
    s.kill_sandbox = lambda used, limit, w, got=got: got.append(w)
    me.PS_TIMEOUT, ps_timeout = 0.5, me.PS_TIMEOUT
    t0 = time.time()
    s.hard_kill(3 * G, LIM)
    me.PS_TIMEOUT = ps_timeout
    check("escalate_" + name, len(got) == 1 and why in got[0] and not any(c.startswith("kill") for c in calls(s))
          and time.time() - t0 < 5, (got, calls(s)))

# --- kill_sandbox: SIGKILL the sandbox's runsc-sandbox and runsc-gofer, nothing else; record it
if os.path.isdir("/proc/self"):
    s = sandbox("whole")
    other = sandbox("other")

    def standin(argv0, sb):  # a process whose /proc cmdline reads "<argv0> --root=<state dir> ..."
        return subprocess.Popen(["bash", "-c", 'exec -a "%s --root=%s " sleep 600' % (argv0, sb.spec["state_dir"])])

    sentry, stub, gofer = standin("runsc-sandbox", s), standin("runsc-sandbox", s), standin("runsc-gofer", s)
    decoy = standin("runsc-sandbox", other)
    time.sleep(0.3)
    s.sentry = sentry.pid
    s.memfd = ["/nonexistent"]
    s.hard_busy = True
    s.kill_sandbox(40 * G, LIM, "test")
    dead = [p.wait(timeout=5) for p in (sentry, stub, gofer)]
    check("sandbox_killed", dead == [-9, -9, -9], dead)
    check("sentry_first", s.sandbox_kill and s.sandbox_kill["pids"][0] == sentry.pid, s.sandbox_kill)
    check("decoy_alive", decoy.poll() is None)
    decoy.kill()
    decoy.wait()
    st = json.load(open(os.path.join(s.d, "enforce_state.json")))
    check("state_records_kill", st["sandbox_kills"] == 1 and st["sandbox_kill"]["why"] == "test"
          and st["sandbox_kill"]["used_mb"] == 40 * 1024, st)
    check("state_after_kill", s.memfd is None and not s.hard_busy)
    if hasattr(me, "Channel"):
        ev = [e for e in me.CH.sent if e.get("kind") == "sandbox"]
        check("channel_kill_event", [e["ev"] for e in ev] == ["killing", "kill"] and ev[1]["pid"] == sentry.pid, ev)
    s2 = me.Sb(s.spec)
    check("restart_keeps_record", s2.sandbox_kills == 1 and s2.sandbox_kill["why"] == "test")
    s3 = sandbox("nothing-left")
    s3.kill_sandbox(40 * G, LIM, "test")
    check("nothing_to_kill", s3.sandbox_kills == 0 and s3.sandbox_kill is None)
else:
    print("kill_sandbox checks skipped: no /proc (Linux only)")

shutil.rmtree(W)
print("memenforce_test: %s" % ("FAILED: " + ", ".join(fails) if fails else "passed"))
sys.exit(1 if fails else 0)
