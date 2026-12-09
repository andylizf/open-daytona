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

- `--ignore-cgroups`, `--overlay2=root:dir=<sandbox>/upper,size=<layer>m`: the cached image rootfs is a shared
  read-only lower layer; writes go to the sandbox's own disk-backed filestore, so a full disk is ENOSPC inside that
  sandbox only. The layer holds `disk_gb` for the sandbox, as a hosted sandbox's quota counts only what the sandbox
  writes, plus two things of the daemon's own: the image's non-root files, which replaying their owners copies up at
  start (`owners_file_bytes` in the image's meta, plus a page per entry), and a reserve of `--disk-reserve-mb` (16 MiB),
  a file at `/var/lib/sbxd/disk-reserve` written at start. The layer counts pages, so a sandbox that fills its disk
  leaves nothing free; a hosted sandbox's XFS project quota refuses the write that would cross the quota and often
  keeps the rest of it free, and a grader can still upload its tests there. So a file API write that meets a full
  disk deletes the reserve once and writes again; a sandbox that deletes the reserve itself has that much more disk.
- Docker's default capability set (a docker sandbox gets more: [Docker-in-Docker](#docker-in-docker)), a keep-alive `sh` as PID 1, a 64 MiB `/dev/shm`, the host's `resolv.conf` (or
  systemd-resolved's upstream list when the host points at a loopback stub, which a sandbox cannot reach; under
  `--net-mode egress`, one naming no host nameserver or search domain), and a per-sandbox `/etc/hosts` whose
  hostname is a UUID.
- An image's ENV is kept in Apptainer's layout, `/.singularity.d/env` inside its rootfs, where sandboxes see it;
  `--clean-rootfs` keeps it beside the rootfs instead (such images get keys of their own).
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
which includes the files it wrote, and stays on the node until start, delete or `--stopped-ttl` (a day). After a
completed save, `runsc checkpoint` waits up to 2 min for the sandbox's process to exit; when only that wait fails, the
stop keeps the checkpoint (the save already ended the sandbox) and finishes as usual, and any other failure removes
the partial checkpoint and the stop fails (500). runsc restores only a checkpoint the same runsc version wrote, so a
node's runsc is changed while it has no stopped sandboxes.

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
- `--net-mode egress` (the public trial's pool, [trial.md](trial.md)) limits every sandbox, and every Dockerfile RUN
  step, to the hosts of `--egress-allow`. `netproxy.py` and the netgofer it execs run in a network namespace of their
  own, whose one route leads over a veth pair to a relay in a third namespace at 10.89.0.1:3128; the relay hands each
  connection to `egressproxy.py`, one per node, in the node's namespace. That proxy takes `CONNECT host:443` and plain
  `GET http://host/` only for an allowlisted name (an IP never matches), checks the TLS server name against the
  allowlist too, requires a plain-HTTP Host header to name the requested host, and connects only to public addresses.
  The Host header inside a TLS connection is out of its sight, so a CDN behind an allowlisted name can serve another
  site it hosts ([trial.md](trial.md), "Known limits"). Sandboxes get `http_proxy`/`https_proxy`
  pointing at it, which pip, apt, npm, git and curl honor; a connection to anything else, a raw IP or the sandbox's
  own DNS included, has no route. The relay's address sits outside the sandbox's 10.88.0.0/24 because gVisor answers
  that subnet itself, and outside the netgofer's own namespace because netgofer refuses every address that was local
  there when it started. Each proxied connection is a JSON line in `<job dir>/egress.jsonl`. Since no DNS has a
  route out, sandboxes and build sandboxes get a resolv.conf whose only nameserver is their own loopback (a lookup
  without the proxy fails at once), and `/etc/hosts` holds only localhost and the sandbox's hostname, with
  `network_block_all` too.
- TCP is processed in the sandbox's netstack on its own cores: one download stream measured 73 MB/s on 1 core and
  150–200 MB/s on 4, against 400 MB/s from the node itself.

## Docker-in-Docker

A create with `docker: true` gives a sandbox in which the image's own dockerd runs, so `docker run`, `docker build`
and `docker compose` work inside it as in a hosted Docker-in-Docker sandbox. Everything the inner dockerd needs is
granted inside the gVisor sentry, which is the sandbox's kernel; no host process gains a privilege. The daemon
changes four things for such a sandbox (`Sandbox.docker_spec`, `Sandbox.R`), and only under `--net-mode private`:

- Every capability, no masked or read-only `/proc` paths and no seccomp filter, as `docker run --privileged` gives.
- `/sys/fs/cgroup` is gVisor's own cgroupfs (v1: cpu, cpuacct, cpuset, devices, job, memory, pids) instead of the
  read-only `cpu.max` files other sandboxes see, so the inner runc can create cgroups and limit them:
  `docker run --memory 64m` shows `memory.limit_in_bytes` 67108864 inside the container. The sentry enforces them.
- `/var/lib/docker` is a tmpfs inside the sentry whose pages live in a file on the node's disk,
  `<sandbox>/varlib/.gvisor.filestore.<cid>`, through gVisor's pod mount hints
  (`dev.gvisor.spec.mount.dockerlib.{source,type=tmpfs,share=container,options=rw,size=<docker_disk_gb>m}`). The inner
  overlay2 driver needs a tmpfs under it (gVisor's overlay accepts only tmpfs or 9p as an upper layer; a sandbox's
  root is itself an overlay), and a tmpfs in sentry memory would charge every image layer to the sandbox's memory
  limit. The size cap has to be in the hint's options: a hinted mount is mounted with those and never with the spec
  mount's, which left `df` showing 8.0E. `docker_disk_gb` defaults to `disk_gb` and is separate from it. The file is
  sparse, so the daemon counts what it has promised: `docker_disk_avail_gb` is the disk's free space less
  `--min-free-gb` (room for logs, records and checkpoints) and less what each docker sandbox, running or starting, may
  still grow by; with `--docker-disk-gb` it is also within that budget less the caps already given, which is how pilots
  sharing one node's scratch split it. A create gets 503 above `docker_disk_avail_gb` and 400 above
  `docker_disk_max_gb` (the disk less `--min-free-gb`, within the budget); the gateway reads both from `/v1/health` and
  sends a docker create only to a node that could hold it, so a small-disk node never fails a create a larger one
  takes.
- `runsc --net-raw --allow-packet-socket-write`. Docker 28's bridge driver announces each new veth with gratuitous
  ARP and unsolicited neighbor advertisements over packet sockets, and fails with `failed to advertise addresses:
  operation not supported` without them. What those sockets write reaches only the sandbox's own netstack: the
  netgofer's stack registers TCP and UDP alone and makes each flow again from an ordinary host socket, so a forged
  frame or source address never leaves the sentry. Under `--net-mode host` the sandbox would share the node's
  network, and under `--net-mode egress` inner containers would get no DNS and no proxy, so a daemon in either mode
  refuses `docker: true` (400). The public trial sets the docker label off on every create as well.

Nothing is changed inside the image. `dockerd-entrypoint.sh dockerd`, the command Harbor runs, switches to legacy
iptables, the one gVisor implements (it has no nftables), and dockerd then sets up its own NAT (`MASQUERADE` for
each bridge), its filter chains and `ip_forward`, all in the sentry's netstack. Measured on a 256-core x86_64 node
(Rocky-based, `--net-mode private`, systrap, the default runsc) with `docker:28.3.3-dind`, fresh `/var/lib/docker`
and images pulled from Docker Hub at run time (`tests/docker_mode_test.py`):

| step | time |
|---|---|
| create (image cached) | 0.8 s |
| dockerd ready (`docker info` answers), unmodified entrypoint | 1.7-1.9 s |
| `docker run --rm alpine:3.20` with its pull, outbound HTTPS from the container | 1.5-2.4 s |
| `docker build`: `FROM alpine:3.20`, `RUN apk add curl`, `COPY`, then run | 2.7-2.8 s |
| `docker compose up -d`: two services on a custom bridge, with pulls | 3.0-3.8 s |
| stop (checkpoint) / start (restore) | 0.1-0.2 s / 0.3-0.4 s |

In the compose project the client service resolved `redis` to `172.18.0.2` through Docker's embedded DNS, got
`+PONG` from it over TCP, and reached `https://pypi.org`. With dockerd, containerd and the two services running and
127 MB in `/var/lib/docker`, the sentry's memory file held 103 MB, which is what the memory limit counts; the
filestore's pages are file pages on disk and count toward none of the daemon's memory figures.

Stop and start work as for any sandbox. runsc deletes the filestore when the sandbox is checkpointed and the
checkpoint carries what `/var/lib/docker` held (69 MB of `pages.img` with a pulled `redis:7-alpine`); restore writes
it back into a new filestore. Both exist while the checkpoint is written, so a stop is refused (503) while the disk
cannot hold the sandbox's sampled memory, what `/var/lib/docker` holds and 1 GiB more. dockerd does not survive the restore, as no process a command started does; started
again, it finds its images and networks and runs containers with network as before. Inner images come from their
registries over the sandbox's network; there is no pool-side mirror for nodes without internet access
([known-gaps.md](known-gaps.md#docker-in-docker-online-images-private-network-only)).

## Image builder

The image key is a hash of the image reference, Dockerfile, build context and `IMAGE_FORMAT`.
`--image-key-extra` (`SBX_IMAGE_KEY_EXTRA`) merges more fields into every key, `format` included, so a node can keep
using a cache whose keys were made under another scheme for images built the same way; the gateway reads it from each
node's `/v1/health` and computes the same keys.

1. FROM comes from the node's image cache when the base is there as an image of its own: before a build takes a build
   slot, the base is made present like any image (from the shared cache when it holds it, so a node without internet
   access builds on it), and the build starts from a copy of its rootfs (`cp --reflink=auto`: shared blocks where the
   filesystem can, never hard links, whose link count a sandbox would see). Otherwise FROM is pulled by
   `builder.pull_image`, a small registry client: anonymous token, manifest index, the host
   platform's manifest, every blob checked against its digest, layers applied with whiteouts and opaque directories,
   every path resolved inside the rootfs so an image symlink never writes outside it. Docker Hub references pinned by
   digest go to a mirror first (`SBX_REGISTRY_MIRROR`, default `mirror.gcr.io`), because a cluster's nodes usually
   share one NAT address and Docker Hub allows 100 anonymous pulls per hour per address.
   `--registry-mirror-first` sends tag references to the mirror first too; `--dockerhub-auth-file` (`user:token`)
   makes Docker Hub pulls count against that account instead of the shared anonymous quota. A pull that fails on
   the network (a reset or broken connection, a timeout, a stream cut short, a 429 or 5xx) starts again from the same
   source after 5 s and again after 20 s before the next source is tried; a 404, a digest mismatch or a full disk
   moves on at once.
2. RUN, COPY and ADD run in a gVisor build sandbox on that base, as Docker runs them: real root inside, so
   `useradd`, `chown` and setuid work; RUN as `/bin/sh -c` with the ENV/ARG values, WORKDIR and USER. The result is
   exported as a numeric-owner tar by a static busybox bound in at `/.sbx-tools`. A Dockerfile whose steps are only
   ENV, ARG, WORKDIR, USER and plain COPY of context files (a separate verifier: FROM an evaluation image, COPY
   tests/) needs neither: its COPYs are applied to the rootfs on the host with the same rules (files root:root,
   existing directories keep their modes, symlinked destinations followed). On a multi-GB base that skips exporting
   the whole image.
3. Builds run on their own slice of the node's cores (the last eighth, at least 4), up to 12 at a time.
4. A build failure, retries included, is cached for 10 minutes and returned as HTTP 422.
5. The build sandbox has `--build-cpu` cores (4), `--build-mem-gb` of memory (8, held like a sandbox's limit) and
   `--build-disk-gb` of disk (200); a build whose steps run past `--build-timeout` (3600 s) fails.

Not supported: more than one FROM stage, `ADD <url>`, archive auto-extraction, zstd layers, `COPY --chmod`.

Cold builds are the slow part of a create: 15–70 s uncontended, p50 93 s and p90 247 s with 12 at a time per node.

## GPUs

A node daemon hands out the NVIDIA GPUs it can open (`--gpus auto`, the default): on a Slurm node with
`ConstrainDevices=yes`, the device nodes `/dev/nvidia<N>` of its job's allocation and no others, so a pilot
submitted with `--gres=gpu:k` serves exactly k GPUs. `--gpus 0,3` narrows the set, `--gpus none` turns GPUs off; on
a host with no device constraint (a workstation, a shared GPU box), `auto` means every GPU the user can open, so name
them. The node's type (`--gpu-type`, else from `nvidia-smi`, mapped to the Daytona SDK's names: H100, H200, ...) is
what a create's `gpu_type` must include.

A create with `gpu=N` takes N free GPUs for the sandbox's whole life and runs it under `runsc --nvproxy`
(sbxd/gpu.py builds the spec):

1. The sandbox's OCI spec lists `/dev/nvidiactl`, `/dev/nvidia-uvm`, `/dev/nvidia-uvm-tools` and its own
   `/dev/nvidia<N>` as devices. That list is how nvproxy learns which GPUs the sandbox may use, so `nvidia-smi` and
   CUDA inside it see only those.
2. The host driver's user-space libraries (`libcuda`, `libnvidia-ml`, `libnvidia-ptxjitcompiler`, `libnvidia-nvvm`,
   ..., found through the host's ldconfig cache) are bound read-only into the image's library directory under every
   name ldconfig lists, and `nvidia-smi` into `/usr/bin`; `ldconfig` then runs in the sandbox. Docker's NVIDIA runtime
   does the same through a root hook; here they are plain bind mounts, so it needs no privilege.
3. runsc stays root of the daemon's user namespace, with no cgroups, as for every sandbox. nvproxy opens the host
   device nodes from there; the device files' own mode (0666 on common setups) and the job's device constraint decide
   what it may open.

The image's CUDA runtime must be one the host driver supports, as under Docker. nvproxy supports a list of driver
versions (`runsc nvproxy list-supported-drivers`); the runsc `install_runsc.sh` installs lists 40 versions, from
535.129.03 to 620.70.10 (615.71.09, 615.71.10, 615.78.08, 620.70.06 and 620.70.10 among them). A newer driver needs a
newer gVisor release (`GVISOR_RELEASE=<release> sbxd/install_runsc.sh --upstream <dir>`, without this repository's
runsc patches), or `--nvproxy-flags=--nvproxy-allow-unsupported-driver` at your own risk. `--nvproxy-flags` passes
any other runsc flag to GPU sandboxes. A GPU sandbox cannot be stopped: gVisor's checkpoint does not cover nvproxy.

Measured on one H200 node of a Slurm cluster (driver 615.71.10, gVisor release-20261123.2, a 1-GPU allocation of an
8-GPU node): in the sandbox, `nvidia-smi -L` lists that one H200, `torch.cuda.device_count()` is 1 with torch 2.5.1
(CUDA 12.1), and a bf16 8192x8192 matmul runs 50 times in 0.18 s. With the runsc `install_runsc.sh` installs, on one
H100 node of the same cluster (driver 620.70.10, `open-daytona up` with no `--nvproxy-flags`): `nvidia-smi` in a
1-GPU sandbox lists that H100 with driver 620.70.10, torch 2.6.0 (CUDA 12.4) sees 1 GPU, and one fp32 8192x8192
matmul takes 0.19 s.

`/dev/shm` is a 64 MiB tmpfs, as Docker gives it, for every sandbox; `shm_mb` sizes it (Docker's `--shm-size`;
PyTorch data loaders need more than 64 MiB).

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

Without a shared cache, `--images-cap-gb` caps a node's own image directory: when a new image arrives, the least
recently used images no sandbox uses are deleted past the cap (as they are when the disk has less than
`--min-free-gb` free).

`POST /v1/prebuild` (or `SBX_PREBUILD` at pilot start) makes a task list's images present before a node takes
creates. Each node takes the list in its own shuffled order, so nodes starting together build different images and
import each other's.

## Memory

No cgroup is available, so the daemon measures each sandbox itself: the committed bytes of its sentry memory files
(`/memfd:runsc-memory`, `/memfd:systrap-memory`) plus the anonymous RSS of its runsc and network helper processes.

Admission control refuses a create (503; the gateway tries another node) when
`max(sum charged, job cgroup non-file memory) + reserve + 128 MB per starting sandbox` would exceed the node's
allocation (`--mem-gb`). The reserve is `--reserve-gb`, by default the larger of 8 GB and 5% of the allocation.

The per-sandbox limit has two layers. With the default x86_64 runsc, which carries `patches/memory-admission.patch`,
the sentry enforces it itself, as a cgroup `memory.max` with no swap under the kernel OOM killer would:

- The daemon starts each sandbox with `--memory-admission-limit` set to its declared memory times the limit factor
  (`--mem-limit-factor`, 1.0 by default, overridden while running by `<job dir>/mem_limit`), less `--mem-rest-charge-mb`
  (36 MiB, which the polling layer below adds back), when its runsc lists that flag; `/v1/health` reports
  `memory_admission`. A backing page of the sentry's memory files is charged before it can be written or mapped, once
  per file offset however many mappings or forks share it; the charge returns when the page is really released.
  Committed memory never exceeds the limit.
- An operation that needs new pages reserves room under the limit before it takes any lock, and waits there when there
  is none: at a page fault's entry, before each window of a large copy or `/dev/zero` read, before an `execve` loads its
  image, before platform setup. Elsewhere a page that does not fit fails the operation (ENOMEM, or the bytes done so
  far). A fault reserves the whole batch that the path taken with no limit set would map, and falls back to one page
  near the limit, so a fault far from the limit costs what it costs without one: writing 2 GiB page by page in a 4 GiB
  sandbox took 1.709 s with the limit on and 1.704 s with it off on systrap, 1.680 s and 1.756 s on KVM.
- When the sandbox has no room left under its limit, one coordinator per sandbox reclaims freed pages, then SIGKILLs the
  thread group with the largest RSS weighted by `oom_score_adj` (never PID 1 while another candidate exists, never adj
  -1000, never a group sharing its address space with one of those), together with every group sharing its address
  space, and waits for the memory to come back; a victim whose exit returns nothing is skipped and another chosen. With
  nobody left to kill, a system call gets ENOMEM and a page fault waits, killably, as Linux retries a fault after a
  memcg OOM.
- An ordinary signal does not end these waits; SIGKILL, or the task being stopped (as for a checkpoint), does.
- Measured on cluster nodes, on systrap and on KVM: 1000 runs in a row, in one 1 GiB sandbox, of dd's single 1.5 GiB
  read from /dev/zero were all killed, a sleeping process in the same sandbox stayed alive, and a 600 MB allocation in
  it succeeded afterwards.
- `memenforce.py` keeps the sentry's limit in step with `<job dir>/mem_limit` (`runsc memory-admission-limit <cid>
  [<bytes>]`, every 5 s) and reads back its kills (`sentry_oom_kills` in `enforce_state.json`).

The second layer, and the only one with a runsc without the patch (`--upstream`, aarch64), is the polling in
`memenforce.py`, a process of its own. With the patch it keeps polling; since the sentry holds the files' committed
bytes under its limit and the polling limit is that plus the rest charge, its kill fires only if the files' committed
bytes ever pass what the sentry charged, and its backstops below still apply. It mimics the same `memory.max`:

- Every 50 ms it compares the sandbox's committed gVisor memory plus `--mem-rest-charge-mb` (36 MiB, what a
  cgroup-based sandbox is charged at rest) with the declared `memory` GiB.
- Past the limit it SIGKILLs the process with the largest RSS, weighted by `oom_score_adj` as the kernel weighs it,
  never PID 1 or a process with adj -1000, using runsc control calls from the host (`runsc ps`, `runsc read` of
  `/proc/<pid>/status` and `oom_score_adj`, `runsc kill --pid`). A scan run inside the sandbox with `runsc exec` takes
  15-25 s to start on a loaded host, by when an allocator may have finished and a bystander gets killed instead. The
  shell reports `Killed` and the exec returns 137; the sandbox and its other processes live on.
- The choice is made ahead: while a sandbox is above a quarter of its limit, it is redone every 0.1 s while the charge
  climbs (2 s otherwise), so at the limit only `runsc kill` is left (~5 ms). dd writing 1.5 GiB at 1.4 GB/s leaves
  about 0.35 s between a 1 GiB limit and its end.
- A status read of a process inside one large system call on its memory blocks until that call ends, and the
  sandbox's other control calls wait behind it; `runsc ps` does not. So running processes (by `ps`'s CPU column) are
  not read at first; an idle one counts with its last status read. Memory that no process read accounts for is
  given to the one running process never read while the charge is rising (a falling charge is an exited allocator's
  memory being released), and with no such single process nothing is killed rather than a guess. CPU time cannot
  tell: a process writing fresh memory by page faults shows 94-99% CPU in `ps` but almost no CPU time, since gVisor
  does not charge fault handling to it.
- After a kill it chooses no other victim until this one has exited and its memory has been released, as the kernel
  picks no new victim while one is still exiting. A SIGKILL lands only when the victim's current system call
  returns, so one large `read()` can keep filling memory for seconds after the kill.
- It kills nothing while every process is accounted for and together they hold under half the limit: the charge is
  then memory of a process that exited (an allocator that finished while the victim was being chosen) and is about
  to be released. Memory no process's RSS shows (tmpfs) is left to the hard line below.
- A sandbox past 1.5x its limit plus 1 GiB gets its busiest process (most CPU time in the `runsc ps` table) killed
  from outside (`runsc kill --pid`), to protect the node from a runaway allocator.
- When that cannot work, because `runsc ps` fails, times out or names nothing but PID 1, or because the sandbox is still
  past that line 10 s later, it SIGKILLs the whole sandbox from the host (its `runsc-sandbox` and `runsc-gofer`
  processes), which needs nothing from a sandbox too far gone to answer its own control calls. The daemon reports the
  sandbox lost with cause oom.

Without the sentry's limit, because the limit is polled, a fast allocator can overshoot by about 8% before the kill
lands, and a process that fills fresh memory in one large system call can end before the kill (dd's single 1.5 GiB
read at 1.6 GB/s into 1 GiB: 5 of 82 trials): its status reads stall the victim choice while it runs. It then ends
with rc 0 and nothing else is killed; [known gaps](known-gaps.md#memory-limit-is-polled) has the numbers. Page cache
is not counted by either layer.

Forked workers. Upstream gVisor breaks copy-on-write by copying the 2 MiB-aligned range around a written page, to
save faults. After `fork()`, a child that writes a little of a large inherited heap (CPython does, updating reference
counts as it reads objects) then holds a near-full copy of it, where Linux copies 4 KiB pages. The default x86_64 runsc
carries `patches/cow-break-page-granular.patch`, which copies only the pages written. Measured on one node (Xeon Gold
5220R), committed sandbox memory against summed PSS natively:

| | Linux | upstream gVisor | patched |
|---|---|---|---|
| 512 MiB heap, 8 children each writing one byte per 64 KiB | 773 MB | 4,681 MB | 810 MB |
| Terminal-Bench 2.0 `count-dataset-tokens`, its reference solution with 24 worker processes (declared limit 2 GB) | 897 MB | 4,423 MB | 830 MB |

The cost is a fault per written page: with 8 children writing every page of a 512 MiB inherited heap, their writes
took 14.5 s patched against 3.5 s upstream and 1.7 s natively; `count-dataset-tokens` ran in 23.5 s and 23.8 s
patched against 19.6 s and 19.7 s upstream. `install_runsc.sh --upstream` keeps upstream's behavior. `set_mem_limit.sh` changes the factor or turns the limit
off on running pilots.

Small mappings. A program that maps a few pages, writes them and unmaps them in a loop (CPython 3.11+ does it for
its 16 KiB frame-stack chunk each time recursion crosses a chunk boundary; glibc for blocks above its mmap threshold)
gets fresh pages from upstream gVisor every time: the unmap hands the pages to a releaser that decommits them, and
uncommitted allocations never reuse such pages, so the next mapping's first writes fault zero-filled pages in on the
host again. The default x86_64 runsc carries `patches/recycle-small-waste.patch`: allocations of up to 2 MiB reuse
freed pages, zeroed by the sentry, and the releaser leaves up to 4 MiB of freed small pages per sandbox in place for
that (they count toward the sandbox's committed memory; a checkpoint releases them first). 2 MiB is the unit a
private anonymous page fault allocates in (the faulting range expanded to hugepage alignment), so heap growth by
`brk` and blocks glibc maps on its own fall under it. The patch carries Go tests that `scripts/build_runsc_patched.sh`
runs before building; on the unpatched allocator the reuse tests fail (the freed pages are decommitted, and a 2 MiB
allocation gets a fresh range). Measured on one node (Xeon Gold 5320), with and without the patch, on both
platforms ([Platform](#platform)):

| | Linux | systrap | systrap, patched | kvm | kvm, patched |
|---|---|---|---|---|---|
| map 16 KiB, write its 4 pages, unmap (per round) | 7.8 µs | 42.8, 44.3 µs | 38.5, 38.8 µs | 30.3, 31.8 µs | 12.2, 12.4 µs |
| Terminal-Bench 2.0 `schemelike-metacircular-eval`, its slowest case (529,000 such rounds) | 15.5 to 15.9 s | 44.7, 45.6 s | 36.7, 40.3 s | 33.7, 34.0 s | 26.0, 26.0 s |

On other work (another node, Xeon Gold 5220R, systrap) it changed nothing measurable: 8 forked children writing to
a 512 MiB inherited heap took 0.81 and 0.83 s against 0.84 and 0.86 s patched, peaking at 810 and 811 MB; compiling
the Python standard library took 3.5 to 3.7 s against 3.2 to 3.4 s; mapping, writing and unmapping 1 MiB blocks (above
the 256 KiB bound the patch had then) took 693 and 700 µs per round against 680 and 721 µs. After 200,000 rounds of 16 KiB the sandbox held 41.2 MB
committed against 37.8 MB without the patch, the difference within the 4 MiB kept.

Heaps that churn. Freed pages that nothing recycles wait for the releaser, one goroutine that decommits them range by
range. Processes that free and refault memory fast enough outrun it, and the sandbox's committed memory then climbs
with nothing holding it. FantasticML's chip-macro-placement-search does this: nine oracles, each with five forked
decoders whose glibc heaps grow and shrink by `brk` about 1,200 times a second (strace of one decoder: 24,263 `brk`
calls in 20 s and no other memory call). Natively its 45 runs peak at 7.1 GB PSS (9.0 GB RSS) over 40 minutes. With
the 256 KiB bound the sandbox's committed memory grew by about 1 GB/s while its processes held about 6 GB (in-sandbox
RSS); stopping them with SIGSTOP let the releaser bring 65 GB back to 1.4 GB within 10 s, and a full evaluation
passed 375 GB within 6 minutes. With the 2 MiB bound the same nine oracles held 1.5 GB. `tests/churn_memory_test.py`
reproduces the pattern without the task (48 forked processes, each mallocing, touching and freeing 448 KiB from a
`brk` heap that glibc trims on free, for 60 s): 119.5 GB committed, killed by the memory limit, with the 256 KiB bound;
97 MB with the 2 MiB bound.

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

## Platform

`--platform` picks gVisor's platform for every sandbox of a daemon: `systrap` (the default; any Linux host), `kvm`
(the daemon's user needs `/dev/kvm` read-write; the daemon refuses to start without it) or `auto` (gVisor's own
choice: kvm where `/dev/kvm` works and the host is not a VM, else systrap). GPU sandboxes stay on systrap, which is
what gVisor's GPU guide supports; `auto` does the same by itself. Under `auto` the choice is runsc's, made again in
every runsc call, and a node without a usable `/dev/kvm` falls back to systrap without an error; so the daemon asks the
same runsc at start (`runsc --platform=auto list`, as its own user and in its own namespace, which logs runsc's
choice) and reports it in `/v1/health` and its `start` log line. There `platform` is the flag and `platform_resolved`
the platform its CPU sandboxes run on: the flag itself for systrap and kvm, runsc's choice for auto.
`platform_fallback` says why auto did not pick kvm, in runsc's words (`kvm: open /dev/kvm: no such file or
directory`, `kvm: inside a VM`), and is empty when it did; if runsc did not say (a runsc without auto, or a changed log
line), `platform_resolved` is null and `platform_fallback` holds runsc's output. Both platforms keep the rootless model
and gVisor's isolation; they differ in how the application's system calls and page faults reach the sentry. Measured with the
same sandbox spec and binaries, the first five rows on Xeon Gold 5320 nodes (the two read rows with the default runsc,
which reads image files through its own mapping: [File reads](#file-reads)), the next three on a Xeon Gold 5220R
node:

| | Linux | systrap | kvm |
|---|---|---|---|
| `getpid` | 0.12 µs | 3.5 to 3.7 µs | 0.55 µs |
| map 16 KiB and unmap it, untouched | 2.9 to 3.1 µs | 33.7 to 39.4 µs | 7.8 to 8.4 µs |
| first write to a fresh page (1 GiB) | 0.5 to 0.8 µs | 2.3 to 2.6 µs | 3.1 to 3.7 µs |
| random 4 KiB `pread` of a 48 MB file in the image | 0.85 to 0.91 µs | 5.5, 5.6 µs | 2.1, 2.1 µs |
| a fixed slice of a SQLite query that reads its database through a small page cache | 56.9, 57.2 s | 70.2 s | 64.9 s |
| fork of a 512 MiB heap into 8 children, each writing one byte per 64 KiB | | 0.81, 0.83 s | 0.41, 0.43 s |
| compiling the Python standard library | | 3.5, 3.7 s | 3.6, 3.9 s |
| map, write and unmap 1 MiB blocks (per round) | | 693, 700 µs | 985, 1,038 µs |

kvm makes system calls about 6x cheaper and fork twice as fast, and costs a quarter to a half more on first touches
of new memory. Which way a workload goes depends on its mix, so systrap stays the default; set
`--platform auto` in `SBX_DAEMON_ARGS` on nodes with `/dev/kvm` for syscall-heavy work. A stopped sandbox restores
under the daemon's current platform, and a checkpoint taken on the other platform has not been tested, so change it
on a node without stopped sandboxes. Not run: a whole Terminal-Bench 2.0 or RL replay on kvm.

Faults on unmapped addresses reach the application as Linux reports them on both platforms with the default runsc,
which carries `patches/segv-maperr-unmapped.patch`, upstream's
[gvisor/gvisor#17866](https://github.com/gvisor/gvisor/pull/17866), until that pull request merges. Upstream gVisor's
kvm platform reports a write to or a jump into an unmapped page as `SEGV_ACCERR` where Linux and systrap report
`SEGV_MAPERR`; valgrind grows a program's stack only on `SEGV_MAPERR`, so under kvm it kills every program it runs
at its first stack extension ("Bad permissions for mapped region"). With the patch the sentry sets the code from its
own lookup of the address, as Linux does, on every platform. `tests/segv_code_test.py` checks four cases against a running
daemon: a read, a write and an instruction fetch at an unmapped address (`SEGV_MAPERR`) and a write to a `PROT_READ`
page (`SEGV_ACCERR`). With `--upstream` the kvm platform keeps the wrong code.

## File reads

An image's root filesystem is the read-only lower layer of each sandbox's overlay, and the sentry reads its files
through host file descriptors. Upstream gVisor serves every `read` or `pread` of such a file with a host `preadv`: on
top of intercepting the call, about 0.8 to 1 µs more per read under systrap, and about 6.7 µs under kvm, where each host
system call leaves the guest. A program that reads a file in many small pieces pays it every time (SQLite reading its
database through its default 2 MB page cache made about 4.7 million reads in the slice below).

The default x86_64 runsc carries `patches/read-through-host-mapping.patch`. After 16 reads of a file on a read-only
mount, later reads copy from the sentry's own shared mapping of that file's host descriptor, the mapping it already
makes when the application maps the file, so they are served from the host's page cache without a system call. Files
read fewer times (an import, a compiler reading its sources) keep the host read and cost no mapping. The mapping is
made in 2 MiB chunks and kept until the file leaves the sentry's dentry cache, at most 2,048 chunks (4 GiB of address
space) per sandbox; past that, reads go to the host again. It adds nothing to the sandbox's committed memory: the
pages are the host's page cache, which is not counted. A shared mapping of the same file shows the same bytes as a
host read; a read that faults on it (the host file shrank) falls back to the host read. The writable layer and other
mounts are unchanged. The patch carries Go tests (content across chunk boundaries and to an unaligned end, chunks
kept across the application's unmaps and released with the file, the bound) that `scripts/build_runsc_patched.sh`
runs before building, and `tests/small_read_test.py` checks, against a running daemon, that a file of the image reads
the same through `pread` in several block sizes, through `mmap` and from a copy, and that its random 4 KiB reads cost
at most 1.08 times those of the copy in `/tmp` (sandbox memory): 1.28 and 1.34 without the patch, 0.97 to 1.04 with
it.

Measured on one Xeon Gold 5320 node, same sandbox spec and binaries, runsc without and with the patch:

| | Linux | systrap, without | systrap, with | kvm, without | kvm, with |
|---|---|---|---|---|---|
| random 4 KiB `pread` of a 48 MB SQLite file in the image | 0.85 to 0.91 µs | 6.20, 6.24 µs | 5.48, 5.63 µs | 8.79, 8.82 µs | 2.08, 2.08 µs |
| the same reads of its copy in `/tmp` | 1.09 to 1.13 µs | 5.33, 5.40 µs | 5.38, 5.56 µs | 2.10, 2.21 µs | 2.02, 2.12 µs |
| a fixed slice of a SQLite query on that file (Terminal-Bench 2.0 `query-optimize`) | 56.9, 57.2 s | 75.0 s | 70.2 s | 98.2 s | 64.9 s |
| reading that file whole in 64 KiB blocks | 8.5 to 9.5 ms | 13.8 to 14.0 ms | 9.7 to 10.5 ms | 16.1 to 16.7 ms | 6.0 to 6.2 ms |

On other work (same node, systrap, two runs each way) it changed nothing measurable: reading up to 20,000 small files
of the image once each took 273 to 280 ms without and 281 and 282 ms with it (warm, after a first run of 513 and
531 ms); compiling the Python standard library 2.87 to 3.37 s either way; 8 forked children writing to a 512 MiB
inherited heap 0.74 to 0.81 s, peaking at 811 MB, either way; mapping, writing and unmapping 16 KiB 37.7 to 41.3 µs
either way; writing and syncing a 64 MiB file 49 to 58 ms either way.

What remains is the interception itself. Under systrap a system call still costs 3.5 to 3.9 µs, which a CPU profile
of the sentry during the reads puts in systrap's round trip to the stub that runs the application and in the Go
scheduler's switch to and from the task's goroutine; the slice above ran 23% slower than natively under systrap and
14% under kvm.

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
