# Daytona SDK compatibility layers

The gateway serves two translations of Daytona's REST API onto the pool's own `/v1` API, one for each protocol the
official `daytona` Python SDK speaks:

| SDK | protocol | point it at | code |
|---|---|---|---|
| 0.x, e.g. `pip install "daytona<1"`; Harbor pins `daytona>=0.210,<1` | 0.x API and toolbox | `DAYTONA_API_URL=http://<gateway>:8790/api` | `gateway/daytona_compat.py` |
| 2.x, what a plain `pip install daytona` gives | v2 | `DAYTONA_V2_API_URL=http://<gateway>:8790/api/v2` | `gateway/daytona_v2.py` |
| 2.x's bundled 0.x client, `Daytona().v0` or `AsyncDaytona().v0`; needs `pip install "daytona[v0-sdk]"` | 0.x API and toolbox | `DAYTONA_V0_API_URL=http://<gateway>:8790/api` | `gateway/daytona_compat.py` |

Each takes the pool's bearer token as the API key: `DAYTONA_API_KEY=$(cat ~/.config/open-daytona/token)`.
`--no-daytona-api` turns both layers off. If clients reach the gateway under a different address than the `Host` header it
sees (a proxy, a tunnel), pass `--public-url http://<address>` so the toolbox URLs it hands out are reachable.

Not affiliated with or endorsed by Daytona Platforms, Inc. Daytona is a trademark of its owner.

## What was tested

`tests/daytona_sdk_test.py` drives the unmodified SDK's async client through every call marked tested below, against
a gateway and a real node on a Linux VM, and checks each call's visible result: 22 of 22 checks pass with `daytona`
0.234.0 and 20 of 20 with `daytona` 2.3.0. With `DAYTONA_V0_API_URL` set and 2.3.0 installed, the test runs the 0.x
checks through `AsyncDaytona().v0`, and 21 of 21 pass. That client ignores `DAYTONA_API_URL` and, without
`DAYTONA_V0_API_URL`, connects to Daytona's own service. Other versions were not tested. The behavior column says what
the layer does; for create, the test checks that the sandbox runs and that its env vars and labels apply, not each
resource mapping. Below, `d` is an `AsyncDaytona()` client; for 2.x's bundled 0.x client, the SDK 0.x table's `d` is
`AsyncDaytona().v0`.

`tests/admission_test.py sdk` covers the admission queue with both SDKs, against a gateway forced to a capacity of
3: a create that has to wait shows `creating` (0.x) or `queued` (2.x), then reaches `started` when a slot frees and
runs commands; a 0.x `CreateSandboxFromImageParams(queue_timeout=3)` that runs out raises `DaytonaQueueTimeoutError`; a 2.x create still queued after
`create_timeout_seconds` comes back `destroyed`; and a queued create deleted through the SDK leaves the queue (0.x:
found by its labels after a client-side create timeout, as Harbor's cleanup does). 6 of 6 checks pass with each SDK.

## SDK 0.x

| SDK call | behavior here | tested |
|---|---|---|
| `d.create(CreateSandboxFromImageParams(image=Image.base(ref), resources, labels, env_vars, auto_stop_interval))` | a pool sandbox from the image; `cpu`, `memory` and `disk` in GiB map to the pool's; `auto_stop_interval` minutes becomes the idle TTL, 0 meaning none; env vars apply to every command | yes |
| `d.create(...image=Image.base(ref).run_commands(...))` | the Dockerfile is built by the pool's builder | yes |
| `d.create(...image=Image.from_dockerfile(path))` with COPY sources, `add_local_file`, `add_local_dir` | the SDK uploads the local files to the gateway's S3 endpoint (`GET /object-storage/push-access`, then HEAD, PUT and multipart upload under `/api/object-storage/s3/`, kept in `--context-dir`); the create's `contextHashes` become the build's context, file modes kept. Over plain http the client imports `client/daytona_s3_http.py` first: the SDK's uploader refuses an http address otherwise | yes |
| `Resources(gpu=N, gpu_type=[...])` | N GPUs of a listed type on one node, through gVisor's nvproxy ([design.md](design.md#gpus)); none free: queued; none in the pool: refused | with a fake node (`tests/gpu_test.py`); on a GPU node through Harbor (below) |
| `d.get`, `d.list(ListSandboxesQuery(labels=...))`, `sandbox.delete()` | state `started`, `stopped`, or `error` if the sandbox was lost; list filters on all given labels and returns one page | yes |
| `sandbox.stop()`, `sandbox.start()` | stop keeps the sandbox's files and ends the processes its commands started; start boots it again | yes |
| `sandbox.set_autostop_interval()`, `set_ttl()` | accepted but not applied: the idle TTL is fixed at create | yes |
| `sandbox.refresh_activity()` | resets the sandbox's idle timer, as any call on the sandbox does | yes |
| `sandbox.process.exec(cmd, cwd, env, timeout)` | exit code and merged output; a timeout gives exit code 124 | yes |
| `create_session`, `execute_session_command` (`run_async` true and false), `get_session_command`, `get_session_command_logs`, `delete_session` | stdout and stderr apart; the working directory, exported variables and functions carry over between a session's commands | yes |
| `get_session_command_logs_async`, over a WebSocket | stdout and stderr chunks, delivered when the command ends | yes |
| `sandbox.fs.upload_file(bytes, path)`, `download_file(path)`, `get_file_info`, `list_files`, `create_folder`, `delete_file` | a missing file raises `DaytonaNotFoundError` | yes |
| create with `ttl_minutes`, `network_block_all`, a plain-string image or another image without local files; the file calls with local paths, `upload_files`, `download_files`; the auto-archive, auto-delete and auto-pause setters; `CreateSandboxFromSnapshotParams(snapshot=ref)`, whose name is taken as an image reference; `get_work_dir`, `get_user_home_dir` | served by the same handlers | no |

## SDK 2.x, the v2 protocol

| SDK call | behavior here | tested |
|---|---|---|
| `d.v2.create(image_ref, env, labels, resources)` | a pool sandbox from the registry image; `Resources` cores and GiB map to the pool's | yes |
| `d.v2.create_from_build(ImageBuilder.from_registry(ref).run_commands(...))` | the image build returns at once and the pool builds the Dockerfile when the sandbox is created | yes |
| `d.v2.get`, `d.v2.search(labels=...)`, `sandbox.delete()` | status `started`, `stopped`, or `error` if the sandbox was lost; search filters on labels only and returns one page | yes |
| `sandbox.stop()`, `sandbox.start()` | as for 0.x | yes |
| `sandbox.update_lifecycle_policy(...)` | accepted and echoed, not applied | yes |
| `sandbox.exec(cmd, cwd, env, execution_timeout)` / `process.run` | exit code, stdout and stderr apart; `execution_timeout` gives exit code 124 and reason `timed_out` | yes |
| `process.start` with `handle.wait`, `handle.logs`, and `handle.stream_logs` over SSE | logs arrive when the process ends | yes |
| `process.create_session` and `session.run` | working directory, exported variables and functions carry over between commands | yes |
| `fs.write_bytes`, `read_bytes`, `stat`, `list`, `mkdir`, `remove` | a missing file raises `NotFoundError` | yes |
| `fs.upload_file`, `download_file`, `session.start`, `d.v2.list`, `argv=` commands, other builders without local files; `create(..., lifecycle_policy=...)`, whose idle expiry and timeout map to the pool's TTLs | served by the same handlers | no |

### Docker-in-Docker

Both layers create a docker sandbox (`docker: true` in `/v1`, [api.md](api.md)) when the create carries the label
`open-daytona.docker` set to `1` or `true`, or, without that label, when its image is a Docker-in-Docker image: a tag
of `dind` or ending in `-dind` (`docker:dind`, `docker:28.3.3-dind`; `docker:dind-rootless` is not one), given as the
image reference, the snapshot name, or the last `FROM` of the Dockerfile the SDK sends (`Image.base(ref)` sends
`FROM <ref>`). The label set to `0` or `false` turns it off for a DinD image; another value is refused with 400.
`tests/docker_mode_test.py` checks each trigger over HTTP, without the SDK. The Dockerfile is read with the image
builder's own parser (`sbxd/dockerfile_syntax.py`), so continuation lines and heredocs count as they do in a build. The
public trial's front sets the label to `0` on every create ([trial.md](trial.md)).

The v2 SDK also asks for an events-hub ticket and a sandbox access token. Both answer 501 here; the SDK then polls and
uses the API key, and the tests pass that way.

### Harbor

Harbor's Daytona environment, read from its source, makes these calls for a single-container task: create from an
image or a Dockerfile, a session per command with async polling and separate stdout and stderr, file upload and
download, file info and listing, list by labels, stop and delete, and every minute a keepalive that calls
`refresh_activity()` and re-arms the TTL with `set_ttl()`. All are among the tested 0.x calls. Its SSH-access and
network-settings calls are not supported.

For tasks that build an image from local files or ask for GPUs, run Harbor with open-daytona's environment in place of
`-e daytona`. It is on PyPI as `open-daytona` (source: `client/open_daytona/harbor.py`):

```bash
pip install "open-daytona[harbor]"      # Harbor 0.25.0 with daytona 0.x
open-daytona up                         # a one-node pool on this machine or allocation (docs/quickstart.md)
eval "$(open-daytona env)"              # DAYTONA_API_URL=http://127.0.0.1:8790/api and DAYTONA_API_KEY
harbor run -e open_daytona.harbor:OpenDaytonaEnvironment -p <task> -a <agent> ...
open-daytona down
```

Against a pool started some other way, set `DAYTONA_API_URL=http://<gateway>:8790/api` and
`DAYTONA_API_KEY=$(cat <token file>)` yourself.

From a checkout without installing, `PYTHONPATH=<open-daytona>/client` with `-e harbor_env:OpenDaytonaEnvironment`
works too.

It is Harbor's own Daytona environment with two changes: it imports `open_daytona.daytona_s3_http`, so the separate verifier
(`[verifier] environment_mode = "separate"`, built from `tests/Dockerfile` with COPY sources) and any
`environment/Dockerfile` with local files build over plain http; and a task whose `docker-compose.yaml` only sizes
`/dev/shm` and reserves NVIDIA GPUs for its one service `main` runs as a direct sandbox, with that shm size, instead
of Harbor's Docker-in-Docker compose mode, which refuses GPUs. Any other compose task runs in Harbor's own
Docker-in-Docker mode, unchanged: Harbor creates its sandbox from `Image.base("docker:28.3.3-dind")` (its `dind_image`),
which the 0.x layer turns into a docker sandbox, then runs `dockerd-entrypoint.sh dockerd` and polls `docker info` for
up to `dockerd_wait_sec` (60 s); dockerd answers in about 2 s. With `--ek dind_snapshot=<name>`, add
`--ek labels='{"open-daytona.docker": "1"}'` unless the name itself is a DinD image. Such a task needs a pool on
`--net-mode private` whose nodes reach the registries its compose file pulls from
([known-gaps.md](known-gaps.md#docker-in-docker-online-images-private-network-only)). Measured in December 2026 with
Harbor 0.25.0, `daytona` 0.234.0 and this environment on one x86_64 node (`--net-mode private`): a task whose compose
file adds a `redis` service beside `main` (built from a Dockerfile `FROM redis:7-alpine`) ran with Harbor's oracle
agent, which writes a key to `redis` by service name, and its verifier read it back: reward 1.0, no exception, 44 s
in all, of which 16 s set up the environment (sandbox, dockerd, compose build and up). `--ek gpu_types=H100,H200` replaces a task's
`gpu_types`. Harbor 0.25.0's `daytona` extra resolves to `daytona` 2.x, whose package root no longer exports what
Harbor's Daytona environment imports, so that environment reports the extra as missing; the `harbor` extra of `open-daytona` pins `daytona<1`
(tested: 0.234.0 and 0.234.1).

Measured in December 2026 with Harbor 0.25.0, `daytona` 0.234.0 and this environment, on one H200 node of a Slurm
cluster (no internet on the node: images from the shared cache), with a sbxd and a gateway inside one allocation: an
ML-research benchmark task asking for 1 GPU, 8 CPUs, 32 GB and a separate verifier built from `tests/Dockerfile` on a
26 GB evaluation image ran end to end with Harbor's oracle agent. The agent sandbox took 12 s to create, the verifier
image built on the node from its cached base, and the GPU evaluation inside the verifier sandbox finished in 37 min
with a reward and no trial error, twice: with gVisor release-20261123.2 and with the runsc `install_runsc.sh` installs.

## Harbor on Terminal-Bench 2.0

On 2026-12-01, unmodified Harbor 0.27.0 at commit `cf4bd004`, with `daytona` 0.210.0 from its lock file, ran the
89 tasks of Terminal-Bench 2.0 through the 0.x layer, configured only with `DAYTONA_API_URL` and
`DAYTONA_API_KEY`. The agent was Harbor's oracle agent, which runs each task's reference solution. The gateway and
the node daemons were this repository's at `281d8bb`, and the runsc was the one `install_runsc.sh` installed at that
commit, `release-20261123.0-62-devpts-isig1-cow1`, which does not reuse freed small pages. 88 tasks
ran as one job, 24 trials at a time, on two 24-core pilots. compile-compcert, which can take up to its 2400 s agent
timeout, ran at the same time as a job of its own, with its own pilot and gateway.

78 of the 89 passed: 77 of the 88, and compile-compcert. No trial log reports a call that open-daytona does not
support, and `tests/daytona_sdk_test.py` passed 22 of 22 with the same SDK, stop and start included. An earlier run
in November 2026, with the gateway at `430aae7` and an earlier deployment of the node daemon, passed 74.

The 11 tasks that did not pass:

- 5 are the five that [results.md](results.md) lists as also failing on Daytona: build-cython-ext,
  mcmc-sampling-stan, protein-assembly, qemu-alpine-ssh, qemu-startup.
- 3 fail installing apt packages at versions the Debian and Ubuntu mirrors no longer serve: build-pmars and
  rstan-to-pystan, whose reference solutions pin versions of `dpkg-dev` and `curl`, and make-doom-for-mips, whose
  image carries outdated package lists. They would fail on any backend today; that is inferred and was not checked on
  Daytona.
- caffe-cifar-10 fails on hosted Daytona too. The task downloads the 170 MB CIFAR-10 archive from a server that sends about
  100 to 160 KB/s per connection to any client: 130 and 161 KB/s natively on a pool node, 136 and 158 KB/s in a
  sandbox on the same node, and about 105 KB/s from other machines. At that rate the download takes 18 to 28
  minutes, and with the build before it the run outlasts the 1200 s agent timeout. On hosted Daytona the agent timed
  out the same way, with the download at 47%, arriving at 93 to 109 KB/s. open-daytona does not set the rate.
- query-optimize passes on hosted Daytona, and here with `--platform auto` but not reliably under systrap: it
  failed in this run on the verifier's 900 s timeout ([known gaps](known-gaps.md#memory-mapping-churn-and-system-calls)).
  The verifier runs the task's unoptimized query once, besides about 14 runs of the golden query and its own setup.
  On a pool node (Xeon Gold 5320, 2.2 GHz) that query took 632 s natively and the golden query 4.85 s; on hosted
  Daytona the whole verifier took 535 s and the golden query 0.86 s. Most of the time is the query on a 2.2 GHz core,
  which took 458 s on a recent laptop CPU; the sandbox adds to it on each of the query's millions of 4 KiB reads of
  its SQLite database. The default runsc serves repeated reads of image files from its own mapping instead of a
  host read each ([design](design.md#file-reads)): a fixed slice of the query took 70.2 s under systrap and 64.9 s
  under kvm with it, 75.0 s and 98.2 s without it, against 57 s natively. On 2026-12-01, through unmodified Harbor (the same
  commit, SDK and oracle agent) and this repository's gateway and daemons at `a54c73a`, six trials ran side by side on
  one Gold 5320 node, two pilots on it: with `--platform auto`, which
  chose kvm, 2 of 2 passed, the verifier taking 729 and 767 s; under systrap 1 of 2 passed (894 s; the other reached
  900 s), and 0 of 2 with a runsc without the patch, also under systrap. A memory-backed overlay changed nothing (77.6 against 78.7 s on
  the slice), `--directfs=false` could not start a rootless sandbox and `--file-access=shared` is refused with an
  overlay root ([design](design.md#platform)). The pool's Slurm partitions define no node features, so pilots cannot
  be steered to faster CPUs short of naming nodes.
- schemelike-metacircular-eval passes on hosted Daytona and here depends on load. The test runs each case with a
  60 s limit, and one case runs a program through two layers of the metacircular evaluator. Under 24 trials at a
  time, 62 of the 63 cases passed and that case ran past 60 s. In a low-concurrency run on the same stack, with only this task
  and portfolio-optimization running, one trial each, on a 12-core pilot, it passed 63 of 63. Hosted Daytona ran its two slowest cases in 19.5 and 23.6 s. CPython 3.13
  maps and unmaps its 16 KiB frame-stack chunk 529,000 times in the two-layer case, each far costlier under gVisor
  ([known gaps](known-gaps.md#memory-mapping-churn-and-system-calls)). The current default runsc reuses freed small
  pages instead of decommitting them, which brought the case from 44.7 and 45.6 s to 36.7 and 40.3 s on an idle
  Xeon Gold 5320 node, against 15.5 s natively, and to 26.0 s with `--platform kvm` ([design](design.md#memory)). Under
  load it can still run past 60 s, as the table below shows.

portfolio-optimization passed in this run, but its test requires its C path to be 1.2x faster than a pure-Python
loop, two timings on shared cores; in a load test with 12 sandboxes running it at once on a 24-core pilot, 2 of 12
fell under 1.2 ([known gaps](known-gaps.md#cpu-is-limited-by-core-pinning)).

The hosted Daytona results above for caffe-cifar-10, query-optimize and schemelike-metacircular-eval come from one run
on 2026-12-01 with the same Harbor, SDK and oracle agent, 3 trials at a time.

The last three tasks ran again that day with the gateway and daemons at `58f4fde` and the runsc that reuses freed
small pages (`release-20261123.0-62-devpts-isig1-cow1-recyc1`): 2 trials each, 6 at a time on
one 24-core pilot per platform, each pilot on its own node.

| | systrap (Xeon Gold 5320 node) | `--platform auto`, which chose kvm (Xeon Gold 5220R node) |
|---|---|---|
| caffe-cifar-10 | 0 of 2: agent timeout | 0 of 2: agent timeout |
| query-optimize | 1 of 2: one verifier took 867 s, the other hit the 900 s timeout | 0 of 2: verifier timeout |
| schemelike-metacircular-eval | 1 of 2: slowest case 51.4 s in the pass, past 60 s in the failure | 2 of 2: slowest cases 43.0 to 55.6 s |

Under that load the slowest cases took 43.0 to 55.6 s on the kvm pilot, against 26.0 s with kvm on an idle Gold
5320 node, and one systrap trial ran past 60 s. The two pilots ran on different CPUs, so a difference between the
columns may come from the CPU as well as the platform. The SDK check (including stop and start) passed 22 of 22 on both.

## How the harder parts work

- Session state: before each session command the layer restores the session's saved exported variables, functions
  and working directory from a directory inside the sandbox, runs the command in that shell, and saves them again on
  exit, whatever way the command ends. By the wrapper's design, unexported variables, aliases, shell options and
  background jobs do not carry over, and concurrent commands in one session race on the saved state.
- Stop and start: stop checkpoints the whole sandbox with gVisor's `runsc checkpoint`, which holds its files because
  gVisor keeps the writable layer in sandbox memory, then ends its host processes; start restores it. Files come back;
  processes that commands started do not (the smoke test checks both), as when a hosted sandbox stops. The checkpoint
  sits on the node's disk at about the size of the sandbox's committed memory, which includes the files it wrote. A
  stopped sandbox is deleted after the daemon's `--stopped-ttl`, a day by default; pilots pass it in
  `SBX_DAEMON_ARGS`.
- Log streaming: the pool's `/v1` API returns a command's output when the command ends, so the 0.x WebSocket and the
  v2 SSE stream both deliver the whole output at that point.
- Build contexts: the SDK archives each COPY source, relative to the Dockerfile's directory, as a tar and uploads it
  to S3 under its md5, after a HEAD that skips one already there. The gateway serves that S3 subset itself, checking
  the session token push-access handed out (the SDK's SigV4 signature is not checked), and turns the tars of a
  create's `contextHashes` into the build context, each file with its mode.
- Admission: with the gateway's CPU admission on (the default), every SDK create gets a queue id ("q...") that names
  the sandbox from then on. A create is held up to 25 s (2.x: up to `wait_seconds`) and then answers with its current
  state; the SDK polls on. Queued creates appear in `list`/`search` with their labels, so they can be found and
  deleted. A 0.x SDK create waits 60 s by default; raise its `timeout` when the pool may queue.

## Not supported

Calls the layers do not implement answer HTTP 501 with the call's name, which SDK 0.x raises as `DaytonaError` and
2.x as `NotSupportedError`. In particular:

- images with local files through 2.x (`ImageBuilder` with local files); 0.x uploads them as described above;
- snapshots, volumes, preview links and inbound ports, SSH access, PTY sessions, LSP, git helpers, the code
  interpreter, computer use, file search and replace, permissions, network-policy changes, pause and resume, fork,
  resize, organizations and API keys;
- GPUs through 2.x: the v2 layer does not map a GPU request.

## Differences in behavior

- Commands run as root by default.
- Resource semantics are the pool's: `cpu` is a floor of pinned cores with no hard cap, and the memory limit is
  polled (see [design.md](design.md)).
- Sandbox ids have the pool's form, `j<job>-<hex>`.
