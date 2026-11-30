"""How an asyncio RL harness plugs into the pool: a sandbox object with the interface most agent harnesses expect
(async context manager; exec / write_file / read_file), built on the standard-library client in client/sbxclient.py.

    from rl_adapter import PoolSandbox

    async with PoolSandbox({"image": "python:3.12-slim", "cpu": 2, "memory": 4, "disk_gb": 10},
                           labels={"run": "grpo-001"}) as sb:
        rc, out = await sb.exec("python -V", timeout=30)          # sb.last_result["cause"] says what ended it
        await sb.write_file("/app/solution.py", "print('hi')\n", user="agent")
        text = await sb.read_file("/app/solution.py")

Design points that matter for RL rollouts:
  * create is retried while the pool answers 503 (full, node warming); a request_id makes a retried create return the
    same sandbox instead of a second one.
  * exec is idempotent per exec_id (the client retries 502/503 with the same id for SBX_SLOW_GRACE_SEC), so a dropped
    connection or a briefly overloaded node never runs a command twice.
  * a heartbeat keeps a sandbox that is merely waiting on the model alive; the pool deletes one nobody has called for
    idle_ttl_sec, which reaps the sandboxes of a crashed rollout process.
  * delete always runs on exit, including on cancellation.
The blocking client runs in worker threads; size the default executor for your concurrency (SBX_THREADS, default 256).

Environment: SBX_URL, SBX_TOKEN / SBX_TOKEN_FILE (client), SBX_IDLE_TTL_SEC (900), SBX_HEARTBEAT_SEC (120),
SBX_SLOW_GRACE_SEC (600).
"""
from __future__ import annotations

import asyncio
import concurrent.futures
import os
import sys
import uuid

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "client"))
from sbxclient import ApiError, Client  # noqa: E402

_EXECUTOR = concurrent.futures.ThreadPoolExecutor(int(os.environ.get("SBX_THREADS", "256")))
_CLIENT: Client | None = None


def _client() -> Client:
    global _CLIENT
    if _CLIENT is None:
        _CLIENT = Client()
    return _CLIENT


async def _run(fn, *a, **kw):
    loop = asyncio.get_running_loop()
    return await loop.run_in_executor(_EXECUTOR, lambda: fn(*a, **kw))


class SandboxGone(RuntimeError):
    """The sandbox or its node is gone (HTTP 404/410): the rollout should be dropped, not retried in place.
    lost_cause (killed_in_sandbox, oom, platform; None for a 404) and last_exec (the command started last: cmd,
    exec_id, started) say whether the agent or the platform lost it."""
    def __init__(self, msg, body=None):
        RuntimeError.__init__(self, msg)
        self.lost_cause = (body or {}).get("lost_cause")
        self.last_exec = (body or {}).get("last_exec")


class PoolSandbox:
    def __init__(self, spec: dict, *, labels: dict | None = None):
        """spec: image or dockerfile (+ build_context), cpu, memory (GiB), disk_gb, network_block_all, workdir."""
        self.spec = dict(spec)
        self.spec.setdefault("labels", labels or {})
        self.spec.setdefault("idle_ttl_sec", float(os.environ.get("SBX_IDLE_TTL_SEC", "900")))
        self.id: str | None = None
        self.info: dict = {}
        self.last_result: dict = {}
        self._hb: asyncio.Task | None = None

    async def __aenter__(self) -> "PoolSandbox":
        self.info = await _run(_client().create, request_id=uuid.uuid4().hex, **self.spec)
        self.id = self.info["id"]
        self._hb = asyncio.create_task(self._heartbeat(float(os.environ.get("SBX_HEARTBEAT_SEC", "120"))))
        return self

    async def __aexit__(self, *exc) -> None:
        if self._hb:
            self._hb.cancel()
        if self.id:
            try:
                await asyncio.shield(_run(_client().delete, self.id))
            except (ApiError, OSError):
                pass  # the idle TTL reaps it

    async def _heartbeat(self, every: float) -> None:
        while True:
            await asyncio.sleep(every)
            try:
                await _run(_client().call, "POST", "/v1/sandboxes/%s/heartbeat" % self.id, {}, timeout=30)
            except (ApiError, OSError):
                pass

    async def exec(self, cmd: str, *, user: str = "root", env: dict | None = None, timeout: int = 120) -> tuple[int, str]:
        """-> (exit code, stdout and stderr merged). Output past 8 MiB comes back as head + marker + tail.
        The whole result (cause, signal, mem_peak_bytes, cpu_secs, ...) is kept in self.last_result."""
        try:
            r = await _run(_client().exec_result, self.id, cmd, user=user, env=env, timeout=timeout,
                           slow_grace=float(os.environ.get("SBX_SLOW_GRACE_SEC", "600")))
        except ApiError as e:
            if e.status in (404, 410):
                raise SandboxGone(str(e), e.body) from e
            raise
        self.last_result = r
        return r["rc"], r["output"]

    async def write_file(self, path: str, content: str | bytes, *, user: str = "root") -> None:
        data = content.encode() if isinstance(content, str) else content
        await _run(_client().put, self.id, path, data, user=user)

    async def read_file(self, path: str, *, user: str = "root") -> str:
        return (await _run(_client().get, self.id, path)).decode("utf-8", "replace")
