"""The daemon's --platform reaches every runsc call of a sandbox, GPU sandboxes stay on systrap under kvm,
--platform kvm without a usable /dev/kvm stops the daemon at start, and the platform the daemon reports
(platform_resolved, platform_fallback in /v1/health and the start log) is the flag itself for systrap and kvm and
runsc's own choice for auto. No gVisor, KVM or node needed: a fake runsc prints what runsc logs.

With RUNSC=<path to a real runsc> it also asks that runsc and checks its answer against this host: kvm where
/dev/kvm opens read-write and /proc/cpuinfo has no hypervisor flag, else systrap with the reason.

usage: python3 tests/platform_test.py            RUNSC=/path/to/runsc python3 tests/platform_test.py
"""
import os, stat, sys, tempfile, types

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(ROOT, "sbxd"))
import sbxd  # noqa: E402

fails = []


def check(name, ok, detail=""):
    print("%-66s %s %s" % (name, "PASS" if ok else "FAIL", detail if not ok else ""), flush=True)
    if not ok:
        fails.append(name)


W = tempfile.mkdtemp(prefix="platform-test-")


def argv(platform, gpus=0):
    """The argv Sandbox.R builds for `runsc run` under a daemon started with --platform <platform>."""
    sbxd.SRV = types.SimpleNamespace(runsc="runsc", job_dir=W, nvproxy_flags=[], admission=False,
                                     a=types.SimpleNamespace(platform=platform))
    sb = types.SimpleNamespace(meta={"disk_gb": 10, "gpus": gpus, "net_mode": "private"}, d=W, state_dir=W,
                               np_sock=lambda: os.path.join(W, "np.sock"))
    return sbxd.Sandbox.R(sb, "run", "--bundle", W, "cid")


def platforms(a):
    return [x for x in a if x.startswith("--platform")]


for p in ("systrap", "kvm", "auto"):
    a = argv(p)
    check("--platform %s: runsc run gets --platform=%s once" % (p, p), platforms(a) == ["--platform=" + p], a)
    check("--platform %s: it comes before the subcommand" % p, a.index("--platform=" + p) < a.index("run"), a)
check("--platform kvm: a GPU sandbox runs on systrap", platforms(argv("kvm", gpus=1)) == ["--platform=systrap"],
      argv("kvm", gpus=1))
check("--platform auto: a GPU sandbox is left to gVisor's auto", platforms(argv("auto", gpus=1)) == ["--platform=auto"])

missing = os.path.join(W, "no-kvm")
try:
    sbxd.check_platform("kvm", missing)
    check("--platform kvm without the device stops the daemon", False, "no SystemExit")
except SystemExit as e:
    check("--platform kvm without the device stops the daemon", "no-kvm" in str(e), str(e))
unusable = os.path.join(W, "kvm-ro")
open(unusable, "w").close()
os.chmod(unusable, 0o400)
try:
    sbxd.check_platform("kvm", unusable)
    ok = os.getuid() == 0  # root opens it anyway
except SystemExit:
    ok = True
check("--platform kvm with a read-only device stops the daemon", ok)
usable = os.path.join(W, "kvm-rw")
open(usable, "w").close()
try:
    sbxd.check_platform("kvm", usable)
    sbxd.check_platform("systrap", missing)
    sbxd.check_platform("auto", missing)
    check("a usable device, systrap and auto start", True)
except SystemExit as e:
    check("a usable device, systrap and auto start", False, str(e))



def fake_runsc(name, out, rc=0):
    """An executable that records its arguments and prints `out` as runsc would (to stderr), then exits rc."""
    path = os.path.join(W, name)
    with open(path, "w") as f:
        f.write("#!/bin/sh\necho \"$@\" > %s.args\ncat >&2 <<'EOF'\n%s\nEOF\nexit %d\n" % (path, out, rc))
    os.chmod(path, stat.S_IRWXU)
    return path


LINE = ('I1202 02:18:01.726597 1261061 maincli.go:40] --platform=auto chose "%s" with device "%s" '
        '(in VM: %s, NVIDIA GPU: false, skipped: [%s])')
REST = "\nI1202 02:18:01.727051 1261061 config.go:697] Platform: %s\nID PID STATUS BUNDLE CREATED OWNER"
root = os.path.join(W, "probe")
for p in ("systrap", "kvm"):
    got = sbxd.resolve_platform(os.path.join(W, "no-runsc"), p, root)
    check("--platform %s reports %s, no fallback, runsc not asked" % (p, p), got == (p, ""), got)
kvm = fake_runsc("runsc-kvm", LINE % ("kvm", "/dev/kvm", "false", "") + REST % "kvm")
got = sbxd.resolve_platform(kvm, "auto", root)
check("auto on a KVM host: kvm, no fallback", got == ("kvm", ""), got)
args = open(kvm + ".args").read().split()
check("auto asks runsc with --platform=auto and its own --root", "--platform=auto" in args and "--root=" + root in args
      and args[-1] == "list" and os.path.isdir(root), args)
check("net mode host: runsc is asked --rootless, as sandboxes run",
      sbxd.resolve_platform(kvm, "auto", root, rootless=True) == ("kvm", "") and
      open(kvm + ".args").read().split()[0] == "--rootless")
nokvm = fake_runsc("runsc-nokvm", LINE % ("systrap", "", "false", "kvm: open /dev/kvm: no such file or directory")
                   + REST % "systrap")
got = sbxd.resolve_platform(nokvm, "auto", root)
check("auto without /dev/kvm: systrap, with runsc's reason",
      got == ("systrap", "kvm: open /dev/kvm: no such file or directory"), got)
vm = fake_runsc("runsc-vm", LINE % ("systrap", "", "true", "kvm: inside a VM") + REST % "systrap")
got = sbxd.resolve_platform(vm, "auto", root)
check("auto in a VM: systrap, kvm skipped inside a VM", got == ("systrap", "kvm: inside a VM"), got)
old = fake_runsc("runsc-old", 'flag provided but not defined: -platform=auto', rc=2)
got = sbxd.resolve_platform(old, "auto", root)
check("a runsc that does not say: unknown, with its output", got[0] is None and "rc 2" in got[1]
      and "not defined" in got[1], got)
none = fake_runsc("runsc-none", 'F1202 maincli.go:44] --platform=auto found no usable platform (in VM: true, NVIDIA '
                  'GPU: false): kvm: inside a VM; systrap: unavailable', rc=128)
got = sbxd.resolve_platform(none, "auto", root)
check("no usable platform: unknown, with runsc's error", got[0] is None and "no usable platform" in got[1], got)
got = sbxd.resolve_platform(os.path.join(W, "no-runsc"), "auto", root)
check("auto with no runsc binary: unknown, with the error", got[0] is None and "failed" in got[1], got)

real = os.environ.get("RUNSC")
if real:
    try:
        os.close(os.open("/dev/kvm", os.O_RDWR))
        kvm_ok = True
    except OSError:
        kvm_ok = False
    flags = next((l for l in open("/proc/cpuinfo") if l.startswith("flags")), "").split()
    in_vm = "hypervisor" in flags
    got = sbxd.resolve_platform(real, "auto", os.path.join(W, "real-probe"), rootless=os.getuid() != 0)
    want = "kvm" if kvm_ok and not in_vm else "systrap"
    check("real runsc on this host (kvm %s, VM %s): %s" % ("opens" if kvm_ok else "does not open", in_vm, want),
          got[0] == want and (got[1] == "") == (want == "kvm"), got)
    print("real runsc: platform_resolved=%r platform_fallback=%r" % got)

print("platform: %s" % ("passed" if not fails else "FAILED: %s" % fails))
sys.exit(1 if fails else 0)
