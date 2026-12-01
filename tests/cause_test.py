"""Unit test of how sbxd names what ended a command (`cause`) and why a sandbox was lost (`lost_cause`): the decision
functions on recorded facts, and the exec reader's exit record under the real bash and GNU timeout of this machine
(the same wrapper sbxd runs inside the sandbox, minus runsc). Needs no sandbox, no runsc and no root.
usage: python3 tests/cause_test.py          Exit 0 only if every check passes.
"""
import os, shutil, signal, subprocess, sys, uuid

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "sbxd"))
import sbxd  # noqa: E402

fails = []


def check(name, ok, detail=""):
    print("%-34s %s %s" % (name, "PASS" if ok else "FAIL", str(detail)[:300]), flush=True)
    if not ok:
        fails.append(name)


def cause(*a, **kw):
    return sbxd.exec_cause(*a, **kw)[:2]


# --- exec_cause on recorded facts (rc, secs, timeout, shell_rc, ...)
check("exited_rc0", cause(0, 0.4, 30, 0) == ("exited", None))
check("exited_rc3", cause(3, 0.4, 30, 3) == ("exited", None))
check("exited_inner_timeout_124", cause(124, 60.2, 120, 124) == ("exited", None), "the command's own `timeout 60`")
check("exited_shell_137_own", cause(137, 2.0, 30, 137) == ("exited", None), "shell exited 137 itself")
check("timeout_term", cause(124, 30.6, 30, 0) == ("timeout", None))
check("timeout_kill_after_grace", cause(137, 41.0, 30, None) == ("timeout", None))
check("timeout_outer_wait", cause(124, 61.0, 30, None, outer_timeout=True) == ("timeout", None))
check("timeout_before_oom", cause(137, 41.0, 30, None, kills=[{"pid": 9}]) == ("timeout", None))
check("oom_shell_lives", cause(0, 9.0, 90, 0, kills=[{"pid": 20, "comm": "python3"}]) == ("oom", None))
check("oom_shell_killed", cause(137, 9.0, 90, None, kills=[{"pid": 18, "comm": "bash"}]) == ("oom", None))
check("killed_shell_sigkill", cause(137, 0.9, 30, None) == ("killed_in_sandbox", 9), "kill -9 $$")
check("killed_wrapper_shell_lived", cause(137, 2.0, 30, 0) == ("killed_in_sandbox", 9), "kill -9 -1")
check("killed_shell_sigterm", cause(143, 0.9, 30, 0) == ("killed_in_sandbox", 15), "kill $$: trap ran with $?=0")
check("platform_runsc_128", cause(128, 0.2, 30, None) == ("platform", None))
check("exited_shell_128_own", cause(128, 0.2, 30, 128) == ("exited", None))
check("platform_host_signal", cause(-9, 3.0, 30, None) == ("platform", None))
check("platform_daemon_error", cause(255, 0.1, 30, None, error="OSError()") == ("platform", None))
check("lost_wins", cause(137, 1.0, 30, None, lost=("killed_in_sandbox", 9, "x")) == ("killed_in_sandbox", 9))

# --- lost_cause_from (panic log, boot log tail, kills)
BOOT = ("I1130 14:50:14.778573       1 loader.go:1897] Gofer socket disconnected, killing container \"c1\"\n"
        "I1130 14:50:14.779899       1 boot.go:842] application exiting with killed by signal 9\n"
        "I1130 14:50:14.788168       1 cli.go:323] Exiting with status: 9\n")
check("lost_killed_in_sandbox", sbxd.lost_cause_from("", BOOT, [])[:2] == ("killed_in_sandbox", 9))
check("lost_oom_pid1", sbxd.lost_cause_from("", BOOT, [{"pid": 1}])[:2] == ("oom", 9))
check("lost_oom_other_pid", sbxd.lost_cause_from("", BOOT, [{"pid": 40}])[:2] == ("killed_in_sandbox", 9))
check("lost_panic", sbxd.lost_cause_from("panic: runtime error\ngoroutine 1", BOOT, [])[0] == "platform")
SK = {"kind": "sandbox", "pid": 4242, "used_mb": 41188, "limit_mb": 8192, "why": "runsc ps timed out after 10 s"}
check("lost_oom_sandbox_kill", sbxd.lost_cause_from("", "I1130 boot.go:1] started\n", [SK])[:2] == ("oom", 9))
check("lost_oom_sandbox_kill_detail", "41188 MB" in sbxd.lost_cause_from("", "", [SK])[2])
check("lost_oom_sandbox_kill_channel", sbxd.lost_cause_from("", "", [{"kind": "sandbox", "pid": 4242}])[0] == "oom")
check("lost_no_record", sbxd.lost_cause_from("", "I1130 boot.go:1] started\n", [])[0] == "platform")
check("lost_init_exited", sbxd.lost_cause_from("", "application exiting with exit status 0\n", [])[0] == "platform")

# --- take_exit_record
m = "sbx-exit-0123456789abcdef"
out, rc = sbxd.take_exit_record(b"hello\n\x1f" + m.encode() + b":3\n", m)
check("record_taken", (out, rc) == (b"hello\n", 3), (out, rc))
out, rc = sbxd.take_exit_record(b"no newline\x1f" + m.encode() + b":0\nlate\x1f" + m.encode() + b":0\n", m)
check("record_twice_mid_line", (out, rc) == (b"no newlinelate", 0), (out, rc))
out, rc = sbxd.take_exit_record(b"\x1fsbx-exit-ffffffffffffffff:5\n", m)
check("record_other_marker_kept", rc is None and out.startswith(b"\x1f"), (out, rc))

# --- the reader under real bash and GNU timeout (as exec_argv builds it, without runsc)
TIMEOUT = shutil.which("timeout") or shutil.which("gtimeout")


def run(cmd, t=10):
    mk = "sbx-exit-" + uuid.uuid4().hex[:16]
    argv = ["bash", "-c", sbxd.EXEC_READER]
    if TIMEOUT:
        argv = [TIMEOUT, "-s", "TERM", "-k", "%ds" % sbxd.KILL_GRACE, "%ds" % t] + argv
    p = subprocess.run(argv, input=mk.encode() + b"\n" + cmd.encode(), stdout=subprocess.PIPE,
                       stderr=subprocess.STDOUT, start_new_session=True)
    rc = p.returncode if p.returncode >= 0 else 128 - p.returncode  # what runsc exec reports for a signaled process
    out, shell_rc = sbxd.take_exit_record(p.stdout, mk)
    return rc, out.decode(), shell_rc, sbxd.exec_cause(rc, 0.5, t, shell_rc)[:2]


if not shutil.which("bash"):
    check("bash_present", False, "no bash here")
else:
    r = run("echo hi; (exit 3)")
    check("reader_exit3", r[0] == 3 and r[1] == "hi\n" and r[2] == 3 and r[3] == ("exited", None), r)
    r = run("echo hi; exit 7")
    check("reader_exit_builtin", r[0] == 7 and r[2] == 7 and r[3] == ("exited", None), r)
    r = run("set -e; false; echo no")
    check("reader_set_e", r[0] == 1 and r[2] == 1 and "no" not in r[1], r)
    r = run('echo "args=$#"; echo "stdin=$(cat)"; echo "s=${_sbx_s-unset} m=${_sbx_m-unset}"')
    check("reader_clean_env", r[1] == "args=0\nstdin=\ns=unset m=unset\n", r)
    r = run("echo shell; kill -9 $$; echo unreachable")
    check("reader_kill9_self", r[0] == 137 and r[2] is None and r[3] == ("killed_in_sandbox", 9), r)
    r = run("kill -TERM $$; sleep 1; echo unreachable")
    check("reader_term_self", r[0] == 143 and r[2] != 143 and r[3] == ("killed_in_sandbox", 15), r)
    r = run("sh -c 'kill -9 $$'; echo rc=$?")
    check("reader_child_killed_shell_lives", r[0] == 0 and "rc=137" in r[1] and r[3] == ("exited", None), r)
    if TIMEOUT:
        mk_t = 1
        r = run("sleep 5", t=mk_t)
        check("reader_timeout_124", r[0] == 124, r)
        check("cause_timeout_124", sbxd.exec_cause(r[0], 1.2, mk_t, r[2])[0] == "timeout", r)
    else:
        print("(no GNU timeout here: the timeout checks were skipped)")

print("\ncause_test: %s" % ("passed" if not fails else "FAILED: " + ", ".join(fails)))
sys.exit(1 if fails else 0)
