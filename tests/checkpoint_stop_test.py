"""Stopping a sandbox (sbxd's checkpoint_stop) with a fake `runsc checkpoint`: since gVisor release-20261123.0-134,
runsc waits up to 2 min for the sandbox's process to exit after a completed save and fails if it does not. That
failure must keep the checkpoint (the only copy of the sandbox's files; the save already ended the sandbox) and stop
the sandbox as usual; any other checkpoint failure removes the partial checkpoint and is a 500. No gVisor needed.

usage: python3 tests/checkpoint_stop_test.py          Exit 0 only if every check passes.
"""
import os, sys, tempfile

ROOT = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..")
sys.path.insert(0, os.path.join(ROOT, "sbxd"))
import builder  # noqa: E402
import sbxd  # noqa: E402

fails = []


def check(name, ok, detail=""):
    print("%-52s %s %s" % (name, "PASS" if ok else "FAIL", detail if not ok else ""), flush=True)
    if not ok:
        fails.append(name)


def stop(checkpoint_rc, checkpoint_out):
    """checkpoint_stop on a bare Sandbox whose runsc calls are recorded; returns (calls, ckpt kept, error code)."""
    d = tempfile.mkdtemp(prefix="ckpt-stop-test-")
    sb = object.__new__(sbxd.Sandbox)
    sb.d, sb.id, sb.cid, sb.meta = d, "s1", "c1", {}
    sb.R = lambda *a: ["runsc"] + list(a)
    sb._end_helpers = lambda: None
    sb.save = lambda: None
    calls = []

    def run(cmd, timeout=600, **_):
        calls.append(cmd[1])
        if cmd[1] == "checkpoint" and timeout < 1800 + 120:  # a save of up to 30 min, then runsc's 2 min exit wait
            calls.append("timeout %s" % timeout)
        if cmd[1] == "checkpoint":
            open(os.path.join(d, "ckpt", "checkpoint.img"), "w").close()
            return {"rc": checkpoint_rc, "out": checkpoint_out}
        return {"rc": 0, "out": ""}

    orig, builder.run = builder.run, run
    code = None
    try:
        sb.checkpoint_stop()
    except sbxd.ApiError as e:
        code = e.code
    finally:
        builder.run = orig
    return calls, os.path.exists(os.path.join(d, "ckpt", "checkpoint.img")), code, sb.meta


calls, kept, code, meta = stop(0, "")
check("saved: checkpoint kept, sandbox deleted", kept and code is None and calls == ["checkpoint", "delete"]
      and "stopped" in meta, (calls, kept, code))
calls, kept, code, meta = stop(128, 'running container: waiting for checkpointed sandbox "c1" to exit: '
                                    "timed out after 2m0s")
check("saved, exit wait failed: checkpoint kept, deleted", kept and code is None and calls == ["checkpoint", "delete"]
      and "stopped" in meta, (calls, kept, code))
calls, kept, code, meta = stop(128, 'checkpointing container "c1": no space left on device')
check("save failed: checkpoint removed, 500", not kept and code == 500 and calls == ["checkpoint"]
      and "stopped" not in meta, (calls, kept, code))
calls, kept, code, meta = stop(128, 'checkpointing container "c1": creating checkpoint state file '
                                    '"/x/waiting for checkpointed sandbox/ckpt": permission denied')
check("save failed, marker text in a path: removed, 500", not kept and code == 500 and calls == ["checkpoint"],
      (calls, kept, code))
sys.exit(1 if fails else 0)
