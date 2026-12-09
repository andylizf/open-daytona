# Known gaps

## No inbound ports

No inbound ports: nothing outside a sandbox can connect to a service inside it, so there are no preview links.

## Docker-in-Docker: online images, private network only

Docker-in-Docker (`docker: true`, [design](design.md#docker-in-docker)) runs only on daemons with `--net-mode private`,
and not with `gpu` or `network_block_all` (400). `--net-mode egress`, the public trial's mode, refuses it: inner
containers there would have no DNS and no proxy. The inner dockerd pulls its images from their registries at run time,
so a node without internet access cannot run a docker compose task; there is no pool-side registry mirror yet.

- Disk: each docker sandbox is promised `docker_disk_gb` of the node's disk on top of `disk_gb`. A daemon only knows
  its own promises, so pilots that share one node's scratch filesystem can together promise more than it holds unless
  each runs with `--docker-disk-gb` set to its share ([slurm.md](slurm.md)).
- Stop: the checkpoint holds the sandbox's memory and what `/var/lib/docker` holds, so a stop needs that much free disk
  (503 otherwise). dockerd and the containers it ran do not survive a stop and start, as with every process a command
  started; `/var/lib/docker` does.
- Inside a docker sandbox `/sys/fs/cgroup` is gVisor's own cgroup v1 tree, so the `cpu.max` file other sandboxes show is
  absent.
- Images without bash (Alpine, the `docker:*-dind` images) run commands under sh, where a Daytona session keeps its
  working directory and exported variables between commands but not its shell functions.

## GPU sandboxes: NVIDIA, one node, no stop

GPU sandboxes ([design.md](design.md#gpus)) use NVIDIA GPUs through gVisor's nvproxy: no other vendor, a host driver
that the installed runsc's nvproxy supports, and all of a sandbox's GPUs on one node. A GPU sandbox cannot be stopped
and started. Outside a Slurm job that constrains devices, the daemon's default `--gpus auto` hands out every GPU its
user can open; name them with `--gpus`.

## CPU is limited by core pinning

CPU is limited by core pinning, not a quota: a `cpu=1` sandbox runs on 4 cores it shares with other sandboxes, so
it gets up to 4 cores when they are idle. Admission keeps the pool at no fewer than `--cores-per-sandbox` cores
(0.8) per running sandbox when it is full; no single sandbox is guaranteed that share.

## Memory limit is polled

With the default x86_64 runsc the sentry holds each sandbox to its limit itself and committed memory does not
overshoot ([design](design.md#memory)). With `--upstream`, and always on aarch64, only the polling limit is left, and
the rest of this section applies: it can overshoot by about 8% before the kill lands.

Fork-heavy work held several times its Linux memory under upstream gVisor, which copies 2 MiB on every copy-on-write break; the default x86_64 runsc copies
only the written pages, as Linux does, and holds forked workers to about their Linux memory, at the cost of more page
faults when children write most of what they inherited ([design](design.md#memory)). With `--upstream`, and always on
aarch64, the gap remains.

Under the polling limit alone, a process that fills fresh memory in one large system call and ends right after it can
finish before it is killed. Measured on one 16-core cluster node: dd reading 1.5 GiB from /dev/zero in a single read() at about 1.6 GB/s into a
1 GiB sandbox exited 0 in 5 of 82 trials (it was killed, rc 137, in the other 77); dd's 6 GiB read into 4 GiB and
python writing 6 GiB by page faults into 4 GiB were killed every time (more than 50 trials each). While a process sits
in such a call, a status read of the sandbox's processes stalls until the call lets go, and the sandbox's other control
calls wait behind it; at 1.6 GB/s the charge goes from a quarter of a 1 GiB limit to the limit in about 0.5 s, and when
the victim chosen ahead is not ready by then, choosing at the limit takes 0.3-0.45 s and the allocator has ended. No
other process is killed in its place: it ends normally with rc 0, holding at most what it allocated, and a sandbox that
keeps growing is stopped by the hard line (1.5x the limit plus 1 GiB) whatever happens ([design](design.md#memory)).

## Memory-mapping churn and system calls

Under gVisor every system call, `mmap`, `munmap` and page fault goes through its kernel; plain computation runs at
native speed. With the default systrap platform a system call cost 3.5 µs where Linux takes 0.12 µs, and mapping and
unmapping 16 KiB 34 to 39 µs against 3 µs. CPython recursing back and forth across a 16 KiB frame-stack chunk boundary
maps and unmaps that chunk on every crossing (529,000 times in one Terminal-Bench 2.0 case), which ran 2.6x to 2.9x
slower than natively on two nodes. The default runsc's reuse of freed small pages brings that case to 2.3x to 2.6x,
and with `--platform kvm` (on nodes with a usable `/dev/kvm`) to 1.7x ([design](design.md#platform)). Many small
file reads pay the interception on each call: a fixed slice of a SQLite query reading its database through a small
page cache ran 23% slower than natively under systrap and 14% under kvm, with the default runsc serving repeated
reads of image files from its own mapping instead of a host read per call ([design](design.md#file-reads)).

## Network throughput

One connection out of a sandbox carried 42 to 44 MB/s where the node itself carried 92 to 196 MB/s (a 900 MB
download, same node, same minute). Slow servers are unaffected.

## Dockerfile coverage

Dockerfile coverage: one FROM stage; no `ADD <url>`, archive auto-extraction, zstd layers or `COPY --chmod`.

## Cold builds

Cold builds take tens of seconds to minutes per image; the shared cache and prebuild pay that once per pool.

## C-c behind an unread terminal line

C-c behind an unread terminal line: upstream gVisor raises no SIGINT for C-c once a line typed with Enter sits
unread on a tty (keys sent to a tmux pane while a command runs). The fix is proposed as
[gvisor/gvisor#18062](https://github.com/gvisor/gvisor/pull/18062). Until gVisor merges it, `install_runsc.sh`
installs a runsc built with it on x86_64
([release](https://github.com/andylizf/open-daytona/releases/tag/runsc-20261123.0-134-devpts-isig1-cow1-recyc2-mapr1-segv1-admit2); rebuild with
`scripts/build_runsc_patched.sh`). With `--upstream`, and always on aarch64, the gap remains; from an exec,
`tcflush(fd, TCIFLUSH)` on the pane's tty and then `kill -INT` its foreground process group works around it.

## One gateway over plain HTTP

One gateway, over plain HTTP: keep it, and the nodes' daemon ports, on a network you trust.

## Daytona SDK

Daytona SDK: the autostop, TTL and lifecycle-policy setters are accepted but not applied; behind a proxy or
tunnel the gateway needs `--public-url` for the SDK's toolbox URLs and its S3 endpoint; calls not listed in
[daytona-compat.md](daytona-compat.md) are unsupported. An Image with local files needs, over plain http,
`client/daytona_s3_http.py` imported in the client (the SDK's uploader refuses http otherwise), and streamed logs arrive
when the command ends. Through the 2.x protocol, images with local files are still refused.
