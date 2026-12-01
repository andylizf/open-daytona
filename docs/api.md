# HTTP API (`/v1`)

The node daemon (`sbxd/sbxd.py`) and the gateway (`gateway/gateway.py`) speak the same API, so a client can talk to
one node directly or to the whole pool through the gateway. Every request carries `Authorization: Bearer <token>`.
Bodies are JSON unless noted. `client/sbxclient.py` wraps all of it.

The gateway also serves a Daytona-SDK compatibility layer under `/api`; see [daytona-compat.md](daytona-compat.md).

## Sandboxes

| method and path | body / query | returns |
|---|---|---|
| `POST /v1/sandboxes` | `image` or `dockerfile` (+ `build_context`), `cpu`, `memory` (GiB), `disk_gb`, `labels`, `network_block_all`, `idle_ttl_sec`, `ttl_sec`, `request_id`, `workdir` (where commands start; default the image's WORKDIR, else the image user's home), `queue_timeout_sec` (gateway) | the sandbox (below) plus `build_secs`, `start_secs`, `cached` |
| `GET /v1/sandboxes[?label=k=v]` | | `{"sandboxes": [...]}` |
| `DELETE /v1/sandboxes?label=k=v` | | `{"deleted": [ids]}` |
| `GET /v1/sandboxes/<id>` | | the sandbox: `id`, `image_key`, `labels`, `cpu`, `memory_gb`, `disk_gb`, `cpus`, `created`, `last_active`, `workdir`, `lost`, `lost_cause`, `last_exec` (when lost), `stopped`, `running_execs`, `oom_kills`, memory figures |
| `DELETE /v1/sandboxes/<id>` | | `{"deleted": true}` |
| `POST /v1/sandboxes/<id>/heartbeat` | | `{"ok": true}` |
| `POST /v1/sandboxes/<id>/stop` | | the sandbox, `stopped: true`: checkpointed to the node's disk, the processes its commands started ended, its files kept |
| `POST /v1/sandboxes/<id>/start` | | the sandbox, restored from its checkpoint |

- `build_context` is `{relative path: base64 content}`; COPY and ADD read from it. Context files get mode 0664 and
  directories 0775, the modes hosted sandbox images show for COPYed files.
- `request_id` makes a create idempotent: a retried create returns the same sandbox, and a retry while it is queued
  waits on the same queue entry. The gateway keeps a retried create on the node it first went to.
- Through the gateway, a create beyond the pool's CPU capacity waits in the admission queue ([semantics.md](semantics.md))
  and the request blocks meanwhile; after `queue_timeout_sec` (default the gateway's `--queue-timeout`, 3000 s) it
  returns 503 with `queue_timeout: true`. The create keeps its queue place for the gateway's `--queue-retry-grace`
  (120 s): a retry with the same `request_id` in that window resumes there instead of joining the back, and one nobody
  retries is dropped. `sbxclient`'s `create` retries 503s with the same `request_id`. A created sandbox's record then carries `admission_wait_secs`.
- Every call counts as activity. A sandbox nobody has called for `idle_ttl_sec` (default 900) is deleted, unless a
  command is running in it. This reaps the sandboxes of a client that died.
- A stopped sandbox answers 409 to commands and file calls until it is started. It is deleted once the daemon's
  `--stopped-ttl` (default a day) has passed since it stopped.
- A sandbox id starts with its node's key (`j<job>-`), which is how the gateway routes it.

## Commands

| method and path | body / query | returns |
|---|---|---|
| `POST /v1/sandboxes/<id>/exec` | `cmd`, `user` (default root), `env`, `timeout` (s), `exec_id`, `wait` (s, at most 60) | `{"done", "rc", "output_b64", "secs", "exec_id", "cause", "signal", "signal_name", "cause_detail", "mem_peak_bytes", "cpu_secs"}`, or `{"done": false}` if still running after `wait` |
| `GET /v1/sandboxes/<id>/exec/<exec_id>?wait=S` | | the same, long-polled |

- The command text reaches the sandbox on stdin and runs under `bash`, so a `pkill -f` inside it cannot match its own
  shell.
- stdout and stderr are merged. Output over 8 MiB comes back as the first 4 MiB, a marker line and the last 4 MiB.
- `rc` is the command's exit status: 124 when the exec's own timeout ended it, 128+n when it died of signal n (137
  for SIGKILL). The same status can have different origins, so `cause` says what ended the command:

  | `cause` | meaning | how the daemon knows |
  |---|---|---|
  | `exited` | the command finished on its own, with any `rc` | none of the below |
  | `timeout` | the exec's `timeout` fired, or the daemon's own wait ran out (`timeout` + 30 s) | `rc` 124 (TERM) or 137 (KILL 10 s later) with at least `timeout` seconds gone; `timeout` cannot fire earlier |
  | `oom` | the memory limit killed a process of this sandbox while the command ran, whatever `rc` is (a shell that goes on after its child is killed returns 0) | the memory enforcer reports each kill (pid, time) to the daemon |
  | `killed_in_sandbox` | the command's shell, or the `timeout` around it, died of a signal that neither the timeout, the memory limit nor the daemon sent, so a process in the sandbox sent it (`kill -9 $$`, `kill -9 -1`); `signal` / `signal_name` give it | `rc` 128+n while the shell wrote no exit record, or wrote a different status (see below) |
  | `platform` | the daemon, `runsc` or the node failed: the daemon's own error, `runsc exec` failing to run the command (`rc` 128 with no exit record) or dying of a host signal, the sandbox lost for a platform reason; from the gateway, a retryable 503 with `cause: "platform"` when the node does not answer | |

  Precedence, top first: platform errors and a loss during the command, timeout, oom, killed_in_sandbox, exited.
  `cause_detail` says in words what decided it (the killed pid and process name for `oom`, the signal and which
  process died for `killed_in_sandbox`). The command's `bash` has an EXIT trap that writes its own status as one
  marked line, which the daemon takes out of the output; bash runs it on any exit and on death by a catchable signal
  (with `$?` then the last command's status, not 128+n), never on SIGKILL. So `rc` 128+n with no record, or a
  different one, is a death by signal, while a shell that exits 137 because its last command was killed reads as
  `exited`. A command that replaces its shell with `exec` and exits 129 or more by itself, or redirects the shell's own
  stdout away (`exec >file`) and then exits 129 or more, or sets its own EXIT trap (which replaces the one that writes
  the record) and then exits 129 or more, also reads as `killed_in_sandbox`.
- `mem_peak_bytes`: the sandbox's largest charged memory while the command ran (committed gVisor memory plus the
  36 MiB rest charge, the figure the memory limit compares, read every 50 ms); `null` before the enforcer has located
  the sandbox. `cpu_secs`: CPU seconds the sandbox's gVisor sentry and its descendants (the stubs that run the
  application) used while the command ran, read from the host's `/proc`; `null` in the first seconds after a create,
  before the daemon has found the sentry. Both are of the whole sandbox, so commands running at the same time, and
  processes a command left running in the background, count in them.
- `exec_id` is chosen by the client and makes the call idempotent: resending the same id returns the same command's
  result and never runs it twice. Retry 502 and 503 with the same id.
- A process the command leaves running in the background, still holding stdout, does not block the result.

## Files

| method and path | body / query | returns |
|---|---|---|
| `PUT /v1/sandboxes/<id>/file?path=P&user=U` | raw bytes | `{"ok": true, "bytes": n}`; parent directories are created, the file is owned by `U` |
| `GET /v1/sandboxes/<id>/file?path=P` | | raw bytes; 404 if unreadable |

## Pool

| method and path | body | returns |
|---|---|---|
| `GET /v1/health` | | daemon: its capacity, image keys, warming/draining state, `n_stopped`. Gateway: every live node's health plus totals, and `admission`: `cores_per_sandbox`, `cores` (live nodes' sandbox cores), `capacity`, `running` (counting creates in flight), `creating` (creates in flight), `queued`, `parked` (timed-out creates holding their place for a retry), `oldest_wait_secs` |
| `GET /v1/stats` (daemon) | | per-sandbox memory, time-averaged and peak |
| `POST /v1/prebuild` | `{"path": <jsonl of task rows, or a directory of *.json specs>}` | starts building or importing every image listed; a node takes no creates until it is done |

## Status codes

| code | meaning | client action |
|---|---|---|
| 400 | bad request | fix the request |
| 401 | wrong or missing token | |
| 404 | no such sandbox, command or file | |
| 409 | the sandbox is stopped | start it |
| 410 | the sandbox or its node is gone | drop the rollout; `lost_cause` says whose fault (below) |
| 422 | image build failed (cached for 10 minutes; the message has the build log's tail) | do not retry |
| 502, 503 | no capacity, node warming or draining, node slow or unreachable, admission queue timeout (`queue_timeout: true`) | retry with backoff (same `request_id` / `exec_id`) |

### Lost sandboxes

A sandbox whose PID 1 has died is lost: every call to it answers 410 until it is deleted. The 410 body, and the
sandbox's record in `GET /v1/sandboxes`, say why and what ran last:

```json
{"error": "sandbox j1595-28622ab9 lost: sandbox process gone (exec rc=128): ...",
 "lost": "sandbox process gone (exec rc=128): ...",
 "lost_cause": "killed_in_sandbox", "lost_signal": 9, "lost_signal_name": "SIGKILL",
 "lost_detail": "PID 1 died of signal 9 (SIGKILL), sent from inside the sandbox",
 "last_exec": {"exec_id": "5c1e...", "started": 1795975814.66, "user": "root", "timeout": 30,
               "cmd": "kill -9 1; echo done", "cmd_chars": 20, "rc": 137, "cause": "killed_in_sandbox"}}
```

- `lost_cause` is `killed_in_sandbox` when PID 1 died of a signal the daemon and the memory limit did not send (the
  sentry's log, `runsc-boot.log` in the sandbox's directory, records `application exiting with killed by signal N`),
  `oom` when the memory limit killed it (it never picks PID 1 itself, but as a last resort it kills a sandbox still
  far past its limit as a whole from the host; `lost_detail` then says so and why), and `platform`
  otherwise: a runsc panic, a sandbox process that ended with no record of how its init ended (killed from the host,
  node failure), or, from the gateway, a node that is gone (`last_exec` is then `null`).
- `last_exec` is the command started last in that sandbox before the loss, running or not (a command `runsc exec`
  could no longer start in the dead sandbox, status 128 with no exit record, is passed over): its `exec_id`, start time (Unix seconds),
  `user`, `timeout`, the command text (its first and last 1,000 characters when longer, with `cmd_chars` its full
  length), and its `rc` and `cause` once it has finished.
- A lost sandbox's daemon-side records (`lost.txt` with these fields, the runsc logs) are kept under
  `<job dir>/ended/<id>/`.
