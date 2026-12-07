# HTTP API (`/v1`)

The node daemon (`sbxd/sbxd.py`) and the gateway (`gateway/gateway.py`) speak the same API, so a client can talk to
one node directly or to the whole pool through the gateway. Every request carries `Authorization: Bearer <token>`.
Bodies are JSON unless noted. `client/sbxclient.py` wraps all of it.

The gateway also serves a Daytona-SDK compatibility layer under `/api`; see [daytona-compat.md](daytona-compat.md).

## Sandboxes

| method and path | body / query | returns |
|---|---|---|
| `POST /v1/sandboxes` | `image` or `dockerfile` (+ `build_context`), `cpu`, `memory` (GiB), `disk_gb`, `labels`, `network_block_all`, `idle_ttl_sec`, `ttl_sec`, `request_id`, `workdir` (where commands start; default the image's WORKDIR, else the image user's home), `gpu` (GPUs, default 0), `gpu_type` (a type name or a list of them, e.g. `["H100", "H200"]`; default any), `shm_mb` (size of `/dev/shm`, default 64), `docker` (Docker-in-Docker, default false), `docker_disk_gb` (cap on `/var/lib/docker`, default `disk_gb`), `queue_timeout_sec` (gateway) | the sandbox (below) plus `build_secs`, `start_secs`, `cached` |
| `GET /v1/sandboxes[?label=k=v]` | | `{"sandboxes": [...]}` |
| `DELETE /v1/sandboxes?label=k=v` | | `{"deleted": [ids]}` |
| `GET /v1/sandboxes/<id>` | | the sandbox: `id`, `image_key`, `labels`, `cpu`, `memory_gb`, `disk_gb`, `cpus`, `gpu`, `gpu_type`, `docker`, `docker_disk_gb`, `docker_disk_used_bytes` (what `/var/lib/docker` holds on the node's disk now), `created`, `last_active`, `workdir`, `lost`, `stopped`, `running_execs`, `oom_kills`, memory figures |
| `DELETE /v1/sandboxes/<id>` | | `{"deleted": true}` |
| `POST /v1/sandboxes/<id>/heartbeat` | | `{"ok": true}` |
| `POST /v1/sandboxes/<id>/stop` | | the sandbox, `stopped: true`: checkpointed to the node's disk, the processes its commands started ended, its files kept; a docker sandbox gets 503 while the disk cannot hold its memory, what `/var/lib/docker` holds and 1 GiB more |
| `POST /v1/sandboxes/<id>/start` | | the sandbox, restored from its checkpoint |

- `build_context` is `{relative path: base64 content}`, or `{relative path: {"data": base64, "mode": mode}}`; COPY and
  ADD read from it. Context files get their `mode`, else 0664, and directories 0775, less the group-write bit's
  complement (umask 002): the modes hosted sandbox images show for COPYed files. The Daytona layer passes the modes of
  the files the SDK uploaded, so an executable script stays executable.
- `gpu`: the sandbox gets that many of its node's GPUs to itself, through gVisor's nvproxy, with the host driver's
  libraries bound in (`nvidia-smi` and CUDA work as under Docker's NVIDIA runtime). Through the gateway it goes to a
  node with that many free GPUs of a type in `gpu_type`; it waits in the admission queue while none has them free
  (without holding up the creates behind it) and gets 422 when no live node has that many of such GPUs at all. A GPU
  sandbox cannot be stopped (409). [design.md](design.md#gpus) says how it works.
- `docker: true` gives a sandbox in which the image's own `dockerd` runs, with `docker run`, `docker build` and
  `docker compose` working inside ([design.md](design.md#docker-in-docker)). `/var/lib/docker` is a separate space of
  `docker_disk_gb` on the node's disk, outside `disk_gb` and outside the memory limit. `docker` must be a JSON boolean
  and `disk_gb` / `docker_disk_gb` positive integers, or the create gets 400.
  - Only a daemon with `--net-mode private` takes it; one with `--net-mode host` or `egress` answers 400, as does a
    create that also sets `gpu` or `network_block_all`. The gateway answers those type and combination errors with 400
    before the create takes a queue place.
  - A daemon answers 400 when `docker_disk_gb` is more than its `docker_disk_max_gb` (`/v1/health`), and 503 when it is
    more than its `docker_disk_avail_gb` now.
  - Through the gateway it goes only to a node whose health reports `docker: true` and `docker_disk_max_gb` at least
    `docker_disk_gb` (none live: 422), and of those to one with that much `docker_disk_avail_gb`; while none has, it
    waits in the admission queue without holding up the creates behind it.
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
| `POST /v1/sandboxes/<id>/exec` | `cmd`, `user` (default root), `env`, `timeout` (s), `exec_id`, `wait` (s, at most 60) | `{"done", "rc", "output_b64", "secs", "exec_id"}`, or `{"done": false}` if still running after `wait` |
| `GET /v1/sandboxes/<id>/exec/<exec_id>?wait=S` | | the same, long-polled |

- The command text reaches the sandbox on stdin and runs under `bash`, or `sh` in an image without bash (Alpine, the
  `docker:*-dind` images), so a `pkill -f` inside it cannot match its own shell.
- stdout and stderr are merged. Output over 8 MiB comes back as the first 4 MiB, a marker line and the last 4 MiB.
- `rc` 124 means the command timed out; 137 means a process was killed (for example by the memory limit).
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
| `GET /v1/health` | | daemon: its capacity, image keys, warming/draining state, `n_stopped`, `arch`, `env_outside`, `image_key_extra` (`--image-key-extra`, or null), `set_id` (`--set-id`, or null), `gpus`, `gpus_free`, `gpu_type`, `net_mode` (`--net-mode`), `docker` (whether it takes `docker: true` creates: `--net-mode private`), `docker_disk_max_gb` (on such a daemon, the largest `docker_disk_gb` it could ever give: the disk under its sandboxes less `--min-free-gb`, within `--docker-disk-gb` when set) and `docker_disk_avail_gb` (what it can give now: free disk less `--min-free-gb` and less what its docker sandboxes, running or starting, may still grow by; within `--docker-disk-gb` less their caps), `platform` (`--platform`), `memory_admission` (whether its sandboxes run with the sentry's own memory limit; [design](design.md#memory)), `platform_resolved` (the platform its CPU sandboxes run on: under `auto`, runsc's choice at daemon start; null if runsc did not say), `platform_fallback` (why `auto` did not pick kvm, in runsc's words, else empty; when `platform_resolved` is null, why runsc's choice could not be read; [design](design.md#platform)), and `threads`: per background thread (`reaper`, `sampler`, `publisher`, `enforcer`, `egress`) `alive`, `last_loop_age_secs`, `last_ok_age_secs` (last iteration with no error), `errors`, `consecutive_errors`, `last_error`, `restarts` (times it died and was restarted) and `stale` (alive but no iteration for max(5 periods, 120 s)); `enforcer` and `egress` add their child's `child_pid`. Gateway: every live node's health (with `drain`: its registry entry says drain, so it gets no new creates) plus totals, and `admission`: `cores_per_sandbox`, `cores` (live nodes' sandbox cores), `capacity` (floor of the cores of undrained nodes / `cores_per_sandbox`, plus the sandboxes on drained ones), `running` (counting creates in flight), `creating` (creates in flight), `queued`, `parked` (timed-out creates holding their place for a retry), `oldest_wait_secs`, and `threads`: the same per-thread report for the gateway's `discover` (health poller), `admission` (queue dispatcher) and `status` |
| `GET /v1/stats` (daemon) | | per-sandbox memory, time-averaged and peak |
| `POST /v1/prebuild` | `{"path": <jsonl of task rows, or a directory of *.json specs>}` | starts building or importing every image listed; a node takes no creates until it is done |

## Status codes

| code | meaning | client action |
|---|---|---|
| 400 | bad request | fix the request |
| 401 | wrong or missing token | |
| 404 | no such sandbox, command or file | |
| 409 | the sandbox is stopped; stop of a GPU sandbox | start it |
| 410 | the sandbox or its node is gone | drop the rollout |
| 422 | image build failed (cached for 10 minutes; the message has the build log's tail); no live node has the GPUs asked for | do not retry |
| 502, 503 | no capacity, node warming or draining, node slow or unreachable, admission queue timeout (`queue_timeout: true`) | retry with backoff (same `request_id` / `exec_id`) |
