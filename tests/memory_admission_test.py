"""The daemon's side of the sentry memory limit (patches/memory-admission.patch): sbxd finds out whether its runsc
carries the patch, `runsc run` gets --memory-admission-limit equal to the limit memenforce.py holds the sandbox to less
the rest charge (0 while <job dir>/mem_limit says off) and no other runsc call gets it, and memenforce.py sets the
sentry's limit where it differs and reads back the sentry's kills. A fake runsc stands in for the patched one.

usage: python3 tests/memory_admission_test.py          Exit 0 only if every check passes.
"""
import argparse, os, stat, sys, tempfile, types

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(ROOT, "sbxd"))
import sbxd  # noqa: E402
import memenforce as me  # noqa: E402

fails = []


def check(name, ok, detail=""):
    print("%-66s %s %s" % (name, "PASS" if ok else "FAIL", detail if not ok else ""), flush=True)
    if not ok:
        fails.append(name)


W = tempfile.mkdtemp(prefix="admission-test-")
GB, MB = 1 << 30, 1 << 20


def fake_runsc(name, body):
    p = os.path.join(W, name)
    open(p, "w").write("#!/bin/sh\n" + body)
    os.chmod(p, os.stat(p).st_mode | stat.S_IXUSR)
    return p


# probe
patched = fake_runsc("runsc-patched", 'echo "  -memory-admission-limit value"\necho "  -platform string"\n')
plain = fake_runsc("runsc-plain", 'echo "  -platform string"\n')
check("a runsc listing --memory-admission-limit is detected", sbxd.runsc_has_admission(patched))
check("a runsc without it is not", not sbxd.runsc_has_admission(plain))
check("a missing runsc is not", not sbxd.runsc_has_admission(os.path.join(W, "nope")))


# the flag on runsc run
def argv(*a, memory=1, admission=True, factor=1.0):
    srv = types.SimpleNamespace(runsc="runsc", job_dir=W, nvproxy_flags=[], admission=admission,
                                a=types.SimpleNamespace(platform="systrap", mem_limit_factor=factor,
                                                        mem_rest_charge_mb=36))
    srv.admission_bytes = lambda gb: sbxd.Server.admission_bytes(srv, gb)
    sbxd.SRV = srv
    sb = types.SimpleNamespace(meta={"disk_gb": 10, "gpus": 0, "net_mode": "private", "memory": memory}, d=W,
                               state_dir=W, np_sock=lambda: os.path.join(W, "np.sock"))
    return sbxd.Sandbox.R(sb, *a)


def admit(a):
    return [x for x in a if x.startswith("--memory-admission-limit")]


ctl = os.path.join(W, "mem_limit")
want = GB - 36 * MB
check("runsc run gets the limit less the rest charge", admit(argv("run", "cid")) == ["--memory-admission-limit=%d" % want],
      argv("run", "cid"))
a = argv("run", "cid")
check("it comes before the subcommand", a.index(admit(a)[0]) < a.index("run"), a)
check("other runsc calls do not get it", admit(argv("exec", "cid")) == [] and admit(argv()) == [])
check("a daemon whose runsc lacks the patch passes nothing", admit(argv("run", "cid", admission=False)) == [])
check("memory 4, factor 1.5", admit(argv("run", "cid", memory=4, factor=1.5)) ==
      ["--memory-admission-limit=%d" % (int(4 * GB * 1.5) - 36 * MB)])
open(ctl, "w").write("2\n")
check("mem_limit 2 overrides the daemon's factor", admit(argv("run", "cid")) == ["--memory-admission-limit=%d" % (2 * GB - 36 * MB)])
open(ctl, "w").write("off\n")
check("mem_limit off boots the sentry with 0 (off)", admit(argv("run", "cid")) == ["--memory-admission-limit=0"])
os.remove(ctl)

# memenforce: set where it differs, read back the kills
state = os.path.join(W, "sentry")
open(state, "w").write("0 0 0\n")  # limit charged kills
log = os.path.join(W, "calls")
rs = fake_runsc("runsc-admit", """echo "$@" >> %(log)s
read L C K < %(st)s
if [ "$1" = memory-admission-limit ] && [ $# -eq 3 ]; then echo "$3 $C $K" > %(st)s; exit 0; fi
if [ "$1" = memory-admission-limit ]; then echo "limit=$L charged=$C oom_kills=$K"; exit 0; fi
exit 1
""" % {"log": log, "st": state})
me.a = argparse.Namespace(log=os.path.join(W, "enforce.jsonl"), admission=True)
me.SBX = os.path.join(W, "sbx")
os.makedirs(os.path.join(me.SBX, "s1"))
s = me.Sb({"id": "s1", "memory_gb": 1, "state_dir": W, "runsc": [rs], "cid": "c1"})
s.admit_busy = True
s.admit_sync(want)
calls = open(log).read().split("\n")
check("memenforce sets the sentry's limit, then reads it back",
      calls[:2] == ["memory-admission-limit c1 %d" % want, "memory-admission-limit c1"], calls)
check("it records the limit read back and clears its busy flag", s.admit_set == want and not s.admit_busy, s.admit_set)
open(log, "w").close()
open(state, "w").write("%d %d 2\n" % (want, want - 4096))
s.admit_sync(want)
calls = open(log).read().split("\n")
check("an unchanged limit is only read back", calls[:1] == ["memory-admission-limit c1"] and len([c for c in calls if c]) == 1,
      calls)
check("the sentry's kills are counted", s.sentry_oom_kills == 2, s.sentry_oom_kills)
s.write_state()
st = s.read_state()
check("enforce_state carries sentry_oom_kills and the limit",
      st.get("sentry_oom_kills") == 2 and st.get("admission_limit_bytes") == want, st)
s.admit_sync(0)
check("off sets 0", open(state).read().split()[0] == "0" and s.admit_set == 0)
bad = fake_runsc("runsc-bad", "echo boom >&2\nexit 3\n")
s2 = me.Sb({"id": "s1", "memory_gb": 1, "state_dir": W, "runsc": [bad], "cid": "c2"})
s2.admit_busy = True
s2.admit_sync(want)
check("a failed set leaves the limit unknown (retried at the next tick)", s2.admit_set is None and not s2.admit_busy)

print("memory_admission_test:", "FAILED " + ", ".join(fails) if fails else "passed")
sys.exit(1 if fails else 0)
