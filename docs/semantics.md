# Semantics compared with a hosted sandbox

The middle column describes a typical cgroup-based hosted sandbox service.

| | hosted sandbox | open-daytona |
|---|---|---|
| Memory | `memory.max` with no swap; the kernel OOM killer kills the largest process (exit code 137) and the sandbox lives on | the same outcome, enforced by polling every 50 ms because there is no cgroup; page cache is not counted |
| CPU | `nproc` shows the host's CPUs; a `cpu.max` quota holds the sandbox to `cpu` cores | `nproc` shows 48 CPUs by default; `/sys/fs/cgroup/cpu.max` shows the `cpu` quota (read-only, so thread pools such as joblib's size from it); the sandbox runs on `max(cpu, 4)` pinned cores shared with other sandboxes, with no quota within them |
| Working directory | the image's WORKDIR, else the user's home | the same |
| Network | own network namespace; inbound access through preview URLs or published ports | own gVisor network stack; outbound TCP and UDP through the node; no inbound connections; `network_block_all` for none |
| Docker | Docker-in-Docker sandboxes run their own dockerd (privileged in the VM); `docker run`, `build` and `compose` work | the same with `docker: true` (or a `docker:*-dind` image through the Daytona layers), on daemons with `--net-mode private`; dockerd starts in about 2 s; inner images are pulled from their registries at run time; `/var/lib/docker` takes `docker_disk_gb` of node disk and none of the memory limit |
| Disk | per-sandbox quota on what the sandbox writes; the write that would cross it fails, often leaving some of it free | `disk_gb` free at start, the image's files not counted; past it, ENOSPC inside that sandbox only; a file write through the API still has 16 MiB after the sandbox filled its disk |

Commands return stdout and stderr merged, with output over 8 MiB cut to its head and tail, and exit code 124 on
timeout. A sandbox nobody has called for `idle_ttl_sec` (default 900 s) is deleted, which reaps the sandboxes of
crashed rollout workers. Stopping a sandbox checkpoints it to the node's disk and ends the processes its commands
started; starting it restores it with its files. The checkpoint takes node disk about the size of the sandbox's memory, and
a sandbox left stopped is deleted after `--stopped-ttl` (one day by default).

The gateway admits at most floor(live cores / `--cores-per-sandbox`) running sandboxes; the default of 0.8 core per
sandbox is where timing-sensitive tests and RL rewards matched Daytona, and 0 turns admission off. Each running
sandbox takes one slot whatever its `cpu`, from create until it is deleted or stopped. Starting a stopped sandbox
takes a slot again without waiting, so starts can briefly push the running count past capacity. Creates beyond capacity wait in one FIFO queue and are admitted in order
as slots free:

- `/v1` creates block while queued and return 503 with `queue_timeout: true` after the request's `queue_timeout_sec`,
  or after the gateway's `--queue-timeout` (3000 s) when the request does not set one. The create keeps its place in
  the queue for `--queue-retry-grace` (120 s): a retry with the same `request_id` in that window resumes at that
  place, and one nobody retries is dropped. `sbxclient` and the RL adapter retry with the same `request_id`.
- Daytona SDK 2.x gets the create back at once in state `queued` and waits for `started`. A create still queued after
  its `create_timeout_seconds` ends `destroyed`, which is what the SDK documents for that budget.
- Daytona SDK 0.x sees `creating` until the sandbox starts. `CreateSandboxFromImageParams(queue_timeout=N)` bounds the
  wait in seconds, and when it runs out the SDK raises `DaytonaQueueTimeoutError`. Raise `create`'s `timeout` above
  its 60 s default when the pool may queue.
- `GET /v1/health` reports, under `admission`, the capacity, `running` (which includes creates being made), `queued`
  and the oldest wait; free slots are capacity minus running.
