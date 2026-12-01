# Design

Agent RL needs hundreds to thousands of isolated Linux containers at once, each built from a task's Dockerfile, each
running an agent's shell commands for minutes. On a shared HPC cluster you usually cannot run Docker, have no root,
no subuid range and no cgroup delegated to you. open-daytona runs every sandbox under gVisor as an unprivileged user
inside ordinary Slurm jobs, builds images from Dockerfiles itself, and puts one HTTP gateway in front of the whole
pool.

How each piece works and why. The measured figures come from running the pool on 48–96-core CPU nodes of an HPC
cluster with no root access, no subuid range and no delegated cgroup.

## Daemon

gVisor runs each sandbox on a user-space kernel, the sentry, which intercepts the application's system calls (by
default through its systrap platform, which runs the application in stub processes the sentry controls); runsc is
its command-line runtime.

`sbxd.py` re-executes itself under `unshare -Ur`, so it is root of a user namespace of its own while staying in the
node's network namespace. runsc therefore runs without `--rootless`, which the private network and the image builder
need. No real root is used anywhere. Unprivileged user namespaces must be allowed (`unshare -Ur true` works); on
Ubuntu 23.10 and later an administrator has to set `kernel.apparmor_restrict_unprivileged_userns=0`.

Each sandbox is a `runsc run --detach` of an OCI bundle:

- `--ignore-cgroups`, `--overlay2=root:dir=<sandbox>/upper,size=<disk_gb>g`: the cached image rootfs is a shared
  read-only lower layer; writes go to the sandbox's own disk-backed filestore, capped at `disk_gb`, so a full disk is
  ENOSPC inside that sandbox only.
- Docker's default capability set, a keep-alive `sh` as PID 1, a 64 MiB `/dev/shm`, the host's `resolv.conf` (or
  systemd-resolved's upstream list when the host points at a loopback stub, which a sandbox cannot reach), and a
  per-sandbox `/etc/hosts` whose hostname is a UUID.
- Images record their non-root owners and setuid/setgid modes at build time (the host cannot hold them); a new
  sandbox gets them back with one `chown`/`chmod` script.

A restarted daemon re-adopts the sandboxes still running. On SIGTERM it drains for up to `--drain-secs` (120 s):
new creates and commands get a retryable 503, and running commands get time to finish. Only a command still running
at the deadline is lost.

Stopping a sandbox keeps its files. Stop is `runsc checkpoint` into the sandbox's directory, followed by ending its
runsc processes and network helpers; start is `runsc restore` from there on a fresh network holder and newly picked
cores. gVisor keeps the overlay's writable layer in sandbox memory, with its backing file unlinked, so a checkpoint is
the way to keep the files of a stopped sandbox without root. The processes that commands started do not survive the
restore; the sandbox's own keep-alive process does. A checkpoint is about the size of the sandbox's committed memory,
which includes the files it wrote, and stays on the node until start, delete or `--stopped-ttl` (a day).

## Network

Each sandbox has its own gVisor netstack: its own loopback and port space, so sshd on :22 or two services on :8080
in different sandboxes never collide.

- A holder process in a new network namespace (owned by the daemon's user namespace) carries a dummy `eth0`
  (10.88.0.2/24). runsc copies that configuration into the sandbox's netstack.
- The sandbox's link is connected to a Unix socket where `netproxy.py`, in the node's network namespace, hands the
  connection to `runsc-netgofer`, which makes the sandbox's outbound TCP/UDP connections from host sockets. The
  node's own loopback is excluded.
- This needs no `/dev/net/tun` (often missing on cluster nodes, which rules out slirp4netns and pasta).
- Nothing outside can connect in. `network_block_all` gives `--network=none`.
- TCP is processed in the sandbox's netstack on its own cores: one download stream measured 73 MB/s on 1 core and
  150–200 MB/s on 4, against 400 MB/s from the node itself.

## Image builder

The image key is a hash of the image reference, Dockerfile, build context and `IMAGE_FORMAT`.

1. FROM is pulled by `builder.pull_image`, a small registry client: anonymous token, manifest index, the host
   platform's manifest, every blob checked against its digest, layers applied with whiteouts and opaque directories,
   every path resolved inside the rootfs so an image symlink never writes outside it. Docker Hub references pinned by
   digest go to a mirror first (`SBX_REGISTRY_MIRROR`, default `mirror.gcr.io`), because a cluster's nodes usually
   share one NAT address and Docker Hub allows 100 anonymous pulls per hour per address.
2. RUN, COPY and ADD run in a gVisor build sandbox on that base, as Docker runs them: real root inside, so
   `useradd`, `chown` and setuid work; RUN as `/bin/sh -c` with the ENV/ARG values, WORKDIR and USER. The result is
   exported as a numeric-owner tar by a static busybox bound in at `/.sbx-tools`.
3. Builds run on their own slice of the node's cores (the last eighth, at least 4), up to 12 at a time.
4. A build failure is cached for 10 minutes and returned as HTTP 422.

Not supported: more than one FROM stage, `ADD <url>`, archive auto-extraction, zstd layers, `COPY --chmod`.

Cold builds are the slow part of a create: 15–70 s uncontended, p50 93 s and p90 247 s with 12 at a time per node.

## Shared image cache

With `--shared-cache DIR` on a filesystem every node mounts, an image is built once for the whole pool.

1. Lookup order: local disk, then `DIR/<key>.tar.lz4`, then another node's build in progress (waited for), then
   build here.
2. One builder per image: an `O_EXCL` claim file `<key>.building`. A claim is stale once its Slurm job has left the
   queue, or after 2 hours.
3. Measured on six images of 138 MB–2.2 GB: build 22–270 s, export 0.6–11 s, import 0.4–5 s.
4. The archives are capped (`--shared-cache-cap-gb`, default 150): past the cap the least recently used go first.
   Never evicted: an image a live sandbox uses on any node, an image being built, an image used in the last 10
   minutes.

`POST /v1/prebuild` (or `SBX_PREBUILD` at pilot start) makes a task list's images present before a node takes
creates. Each node takes the list in its own shuffled order, so nodes starting together build different images and
import each other's.

## Memory

No cgroup is available, so the daemon measures each sandbox itself: the committed bytes of its sentry memory files
(`/memfd:runsc-memory`, `/memfd:systrap-memory`) plus the anonymous RSS of its runsc and network helper processes.

Admission control refuses a create (503; the gateway tries another node) when
`max(sum charged, job cgroup non-file memory) + reserve + 128 MB per starting sandbox` would exceed the node's
allocation (`--mem-gb`). The reserve is `--reserve-gb`, by default the larger of 8 GB and 5% of the allocation.

The per-sandbox limit is `memenforce.py`, a process of its own. It mimics a cgroup `memory.max` with no swap under the
kernel OOM killer:

- Every 50 ms it compares the sandbox's committed gVisor memory plus `--mem-rest-charge-mb` (36 MiB, what a
  cgroup-based sandbox is charged at rest) with the declared `memory` GiB.
- Past the limit it runs a builtins-only shell script in the sandbox that SIGKILLs the process with the largest RSS,
  weighted by `oom_score_adj`, never PID 1. The shell reports `Killed` and the exec returns 137; the sandbox and its
  other processes live on.
- After a kill it waits for the victim's memory to be released before judging again.
- A sandbox past 1.5x its limit plus 1 GiB gets its busiest process (most CPU time in the `runsc ps` table) killed
  from outside (`runsc kill --pid`), to protect the node from a runaway allocator.
- When that cannot work, because `runsc ps` fails, times out or names nothing but PID 1, or because the sandbox is still
  past that line 10 s later, it SIGKILLs the whole sandbox from the host (its `runsc-sandbox` and `runsc-gofer`
  processes), which needs nothing from a sandbox too far gone to answer its own control calls. The daemon reports the
  sandbox lost with cause oom.
- It reports each kill (decided, landed, pid, process name) and each running command's memory peak to the daemon over
  its stdin/stdout, non-blocking at both ends. The daemon waits for a kill decided before a command ended to land
  before it names the command's `cause` ([api.md](api.md#commands)).

Because the limit is polled, a fast allocator can overshoot by about 8% before the kill lands. Page cache is not
counted. Fork-heavy work takes more memory under gVisor than under Linux (26 forked workers: 4.5 GB against 1.6 GB),
so such a task can be killed here while it fits elsewhere. `set_mem_limit.sh` changes the factor or turns the limit
off on running pilots.

Typical charge per sandbox under RL rollouts: about 40 MB for an idle agent at a shell prompt with tmux, 1–2 GB
during a build or test step.

## CPU

A sandbox sees `--visible-cpus` CPUs in `nproc` (default 48) and runs on `max(cpu, --min-cores)` of the node's
cores, the least used ones at create time. The sentry fixes its CPU count at boot from its affinity, so it boots on
the wider set and every thread of its runsc processes is then narrowed with `sched_setaffinity`.

- `cpu` is a floor with no hard cap. Cores are shared between sandboxes and nothing caps a sandbox below its pinned
  set. Without a delegated cgroup there is no hard cap: runsc's own CPU limits need a cgroup it creates.
- The floor is 4 cores because pinning to exactly one core broke real tasks: thread pools sized from the visible CPU
  count (PyTorch, BLAS, uv) spin on one core, and the sandbox's netstack shares it. The cost is that a `cpu=1` task
  can run up to 4x faster than under a hard quota when the node has room.
- `/sys/fs/cgroup` holds `cpu.max` (`cpu` x 100000 per 100000) and `cpu.weight` (100), bound read-only from a
  per-sandbox host directory, as a cgroup v2 container shows them. Libraries that size thread or process pools from
  the cgroup quota (joblib/loky reads `cpu.max`) then start `cpu` workers rather than one per visible CPU. The files
  only describe the quota. gVisor's own cgroupfs is not used: its v1 cpu values come from a host cgroup we do not
  have, and its v2 `cpu.max` starts at `max`.
- A time quota by SIGSTOP/SIGCONT does not work. It matched a hard quota's throughput, but it crashed 3 of 15
  fresh sandboxes: a stop during systrap's ptrace attach to a new stub panics the sentry.

## Gateway

- CPU admission (`gateway/admission.py`, separate from the daemon's memory admission above): the gateway keeps a count of running sandboxes and admits queued creates in
  FIFO order while it is below floor(live cores / `--cores-per-sandbox`). Deletes, stops and starts that pass through
  it adjust the count at once; after every probe round that began after the last such change, the count is reset to
  the nodes' own sum of sandboxes plus starting minus stopped, which catches idle-TTL reaps and lost nodes. Every
  sandbox counts as one slot: the measured threshold is per sandbox, and counting keeps the queue free of
  head-of-line blocking by large requests. An admitted create that no node will take (503) goes back to the head of
  the queue, and the queue is retried 2 s later. A `/v1` create whose queue timeout fires is parked: its client gets
  the 503, admission skips it, and a retry with the same `request_id` within `--queue-retry-grace` resumes it in
  place. Without this, every client that retried after a timeout waited at the back a second time, which broke FIFO
  order and stretched the wait tail in a 1,536-sandbox validation run. A Daytona-SDK create gets a queue id ("q..."), which it keeps after the sandbox exists; the
  sandbox carries it in a label, so it resolves again after a gateway restart.
- Every 3 s it reads `/v1/health` from each daemon it knows (`--backends`, `--registry-dir`), each probe in its own
  thread so a slow daemon holds up nobody.
- Placement: a create goes to the live node with the lowest load, `max(memory share charged, requested cores /
  (4 x cores))`. The 4 lets a node take four requested cores per physical core before it counts as full, since
  agent rollouts are mostly idle. A node that already has the image is preferred while its load is under 0.8. Each
  create is charged to its node before it is forwarded, so a burst spreads across nodes, and a 503 moves the create
  to the next node.
- Slow-node grace: a node that stops answering health is treated as slow. Its requests are still forwarded,
  and a forward that fails returns a retryable 503. It is declared gone (410, its sandboxes lost) only after 600 s
  without a health answer, or 90 s of refused connections. With a 120 s threshold, three overloaded daemons took about 610
  episodes of a 1,536-sandbox replay with them.

## Create bursts

A create's time is logged in parts: the gateway's `create` line, and the daemon's `queued_secs`, `build_secs`,
`prestart_secs`, `start_secs` and `phases` (`network`, `runsc_run`, `narrow`, `owners`). On one 48-core node, 150
creates at once with warm images are ready in 3.8 s p50 / 5.0 s max, and 400 at once in 19.1 / 24.1 s with no
refusals (CPU-bound: 400 runsc starts on 48 cores).
