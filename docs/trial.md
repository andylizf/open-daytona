# Public trial endpoint

The public trial lets anyone run open-daytona sandboxes with the unmodified `daytona` Python SDK and a personal key:

```bash
export DAYTONA_API_KEY=odt_...                               # from https://sandbox.zhifei.li after GitHub sign-in
export DAYTONA_API_URL=https://sandbox.zhifei.li/api         # daytona<1 (SDK 0.x)
export DAYTONA_V2_API_URL=https://sandbox.zhifei.li/api/v2   # daytona 2.x
```

It runs on a pool of its own, separate from any other pool on the same cluster: its own pilots (Slurm jobs that each
run one node daemon, `sbxd`), its own gateway and its own pool token, which only the trial's gateway and daemons hold.
In front of that gateway sits `gateway/trial.py`, the front, which issues the keys and enforces the limits. This page
describes what the trial enforces and why, how to deploy it on a Slurm cluster, and how to operate it.

## Architecture

```
SDK client --HTTPS--> Cloudflare --tunnel--> cloudflared (gateway host) --> trial.py 127.0.0.1:8800
                                                                              | pool token
                                                                              v
                                                  gateway.py 127.0.0.1:8791, the trial pool only
                                                                              |
                     sbxd --net-mode egress on 2 baseline pilots (16 cores each) + elastic pilots (32 cores each)
                                                                              |
                                                  egressproxy.py on each node --> allowlisted package hosts
```

The gateway host is any machine that can reach the compute nodes (a login node, for example); the front, the
gateway, the autoscaler (`slurm/autoscale.py`) and cloudflared run there, and only cloudflared's outbound connection
leaves it.

- The front accepts only the Daytona API calls the SDKs make, listed in docs/daytona-compat.md, and forwards them to
  the trial gateway with the pool token. The pool's own `/v1` API is not reachable through it.
- A browser that opens `/api` or `/api/v2` itself (a GET with no `Authorization` header whose `Accept` ranks
  `text/html` above JSON, as when someone clicks the `DAYTONA_API_URL` value in a post) is redirected to
  `/?from=api`, where the home page explains that address is for the SDK. Every other request there, SDK calls
  included, gets the API's answer.
- Each user's key is a random string shown once after GitHub sign-in; the front stores its SHA-256 only, in a SQLite
  database (`<data_dir>/trial.db`) that also holds the usage counters and the audit log.
- The daemons run with `--net-mode egress`, so the network limits hold below the sandbox whatever a request asks
  ("Network of trial sandboxes" below).

## Limits and why each exists

Every limit is a key in the front's config (`gateway/trial.example.json`) or a daemon flag. A request over a limit
gets an HTTP 4xx whose message names the limit, which the SDK raises as its own exception: `DaytonaBadRequestError:
Failed to create sandbox: cpu 8 exceeds the trial limit of 2 per sandbox` (0.x), `BadRequestError: cpu 8 exceeds
the trial limit of 2 per sandbox` (2.x).

| limit | default | why |
|---|---|---|
| cores per sandbox (`max_cpu`) | 2 | enough to install packages and run tests; a sandbox's `cpu` is a floor on the cores it may use, while admission counts every sandbox as 0.8 core whatever it asks |
| memory per sandbox (`max_memory_gb`) | 4 GiB | each pilot has 64 GB; a few large sandboxes must not starve the rest. The cap is a limit, not a reservation: 35 sandboxes at 4 GiB would exceed a 32-core pilot's 64 GB, and a daemon whose measured memory use nears its allocation refuses creates, which then go to another node or wait in the admission queue. Trial sandboxes are mostly idle (tens of MB each) |
| disk per sandbox (`max_disk_gb`) | 10 GiB | node-local scratch is shared with other users of the cluster |
| Docker-in-Docker | off | the front sets `open-daytona.docker=0` on every create, so a DinD image runs as a plain sandbox and no sandbox gets a `/var/lib/docker` beyond `max_disk_gb`; the trial's `--net-mode egress` daemons refuse `docker: true` too |
| lifetime (`max_ttl_min`) | 30 min | a trial sandbox is for trying the API, and the lifetime bounds what any one sandbox can do; the idle timeout is at most the lifetime |
| sandboxes at once per user (`user_concurrent`) | 3 | lets a user try parallel sandboxes without taking the pool |
| sandboxes per user per day (`user_per_day`) | 30 | bounds image builds and churn from one account |
| command time per user per day (`user_exec_sec_per_day`) | 60 min | bounds CPU per account; a command still running when the budget runs out finishes, within the sandbox lifetime |
| image pulls per user per day (`new_images_per_day`) | 5 | every node pulls from one Docker Hub anonymous quota, 100 pulls per hour per address, which the whole cluster shares |
| image pulls per hour, all users (`pulls_per_hour`) | 30 | the same quota; leaves the rest for other users of the cluster |
| sandboxes at once, all users (`global_concurrent`) | 300 | the ceiling the autoscaler grows the pool to ("Capacity and scaling"). The gateway admits floor(cores / 0.8) running sandboxes (`--cores-per-sandbox`, the default at which timing-sensitive tests matched a hosted sandbox), so 300 need 240 usable cores; creates beyond what the pilots running now admit wait in the admission queue while a pilot is added, instead of getting the front's "pool is full" 429 |
| wait in the admission queue (`queue_sec`, gateway `--queue-timeout`) | 300 s | a create that cannot start within 5 minutes fails, and the SDK reports a queue timeout, instead of holding a place for the gateway's default 50 minutes |
| sandboxes per node (daemon `--max-sandboxes`) | 40 | above what admission gives any pilot (15 on a 16-core pilot, 35 on a 32-core one), so it only stops a runaway placement |
| requests per second per user (`rate_per_sec`, `rate_burst`) | 10, burst 60 | SDK polling stays well under it; a runaway client does not |
| request body (`max_body_bytes`) | 16 MiB | uploads go through the front and the gateway in memory |
| Dockerfile size (`max_dockerfile_bytes`) | 64 KiB | a Dockerfile is code the pool builds; long ones are not needed to try it |
| GitHub account age (`min_account_age_days`) | 30 days | makes fresh throwaway accounts useless for multiplying the per-user limits |
| stop and start (`allow_stop_start`) | off | a stopped sandbox is a memory checkpoint on node disk, and starting it skips the admission queue; the daemon's `--stopped-ttl 600` removes a checkpoint after 10 minutes if stop is ever turned on |
| build sandbox (daemon `--build-cpu`, `--build-mem-gb`, `--build-disk-gb`, `--build-timeout`) | 2 cores, 4 GB, 20 GB, 900 s | a Dockerfile's RUN steps run as root in a gVisor sandbox with package-host egress; this bounds one build |
| builds at once per node (daemon `--max-builds`) | 2 | with 2 build cores each, builds never take more than 4 of a pilot's 16 cores |
| pull source (daemon `--registry-mirror-first`) | mirror first | Docker Hub images come from `mirror.gcr.io` when it has them, which costs no Docker Hub quota |
| image cache per node (daemon `--images-cap-gb`) | 40 GB | node-local scratch; least recently used images go first |

An image costs pulls when no live node of the pool has it cached. A Dockerfile costs one pull for each image it
names, its FROM and each `COPY --from=<image>`, because the builder pulls each. The pool also has an optional image
allowlist (`image_allowlist`, off by default): a list of references or prefixes ending in `*`, against which every
FROM and `COPY --from` is checked.

## Network of trial sandboxes

A trial sandbox, and every Dockerfile RUN step built for one, reaches only the hosts the daemon's `--egress-allow`
lists: by default PyPI (`pypi.org`, `files.pythonhosted.org`), Debian and Ubuntu archives, npm, GitHub
(`github.com`, `codeload.github.com`, `objects.githubusercontent.com`) and Hugging Face with its download hosts.
Sandboxes get `http_proxy` and `https_proxy` set, which pip, apt, npm, git and curl follow; a client may still ask for
`network_block_all`, which gives no network at all.

The limit holds below the sandbox. The netgofer that carries a sandbox's connections runs in a network namespace
whose only route leads to a relay, and the relay hands every connection to `egressproxy.py` on the node. The proxy
accepts `CONNECT host:443` and plain `GET http://host/...` only for an allowlisted name and refuses IP addresses. It
also requires the server name in the TLS handshake to be allowlisted, and for plain HTTP the `Host` header to name the
same host; it connects only to public addresses.
A raw IP, a DNS query from the sandbox, or a connection with the proxy variables unset has no route. docs/design.md
("Network") has the mechanism; every proxied connection is a JSON line in the job directory's `egress.jsonl`.

## What a trial user sees of the cluster

A trial is often run on hardware lent for other work, so what a user can see of the site is kept to a minimum:

- Sandboxes and build sandboxes get a resolv.conf of their own (no search domain, no site nameserver: the proxy does
  the lookups) and an `/etc/hosts` holding only localhost and the sandbox's random hostname, with `network_block_all`
  too.
- With the daemon's `--clean-rootfs`, an image's ENV is kept beside its rootfs, so no sandbox has the builder's
  `/.singularity.d` directory.
- The front answers as `Server: open-daytona`, on WebSocket upgrades too, and blanks out of every error message from
  the pool (status 400 and up) each match of the regular expressions in its `redact` config: list the site's host,
  domain, user and path names there. A failed build's message carries the tail of its RUN output, so this is what
  keeps a path or host name a daemon error mentions from reaching the client.

What a sandbox still shows: `/proc/meminfo` reports the node's memory, not the sandbox's limit (gVisor takes MemTotal
from the host or from a cgroup it creates, and pilots run it without one), and `df` shows the sizes of the node
filesystems behind `/etc/hosts`, `/etc/resolv.conf` and `/sys/fs/cgroup`, as Docker's bind-mounted files do. The CPU
count is the daemon's `--visible-cpus`, capped at the pilot's cores.

## Deployment

Paths in `<angle brackets>` are site choices. The trial pool needs a checkout of its own, so it never shares a
registry directory, token, logs or code version with another pool on the same cluster.

### 1. Trial pool checkout

```bash
git clone https://github.com/andylizf/open-daytona.git <TRIAL_HOME> && cd <TRIAL_HOME>   # on the shared filesystem
bash sbxd/install_runsc.sh
mkdir -p ~/.config/open-daytona-trial
(umask 077; python3 -c 'import secrets; print(secrets.token_hex(32))' > ~/.config/open-daytona-trial/inner-token)
```

`<TRIAL_HOME>/open-daytona.env`, which the slurm scripts read; in it `$SBX_HOME` is that same checkout:

```bash
SBX_TOKEN_FILE=$HOME/.config/open-daytona-trial/inner-token
SBX_SCRATCH=/tmp/$USER-open-daytona-trial     # node-local; no shared image cache for the trial
SBX_SHARED_CACHE=
SBX_PARTITION=<partitions>                    # comma-separated: Slurm starts the job in whichever can run it first
SBX_TIME=7-00:00:00
SBX_PREBUILD=$SBX_HOME/trial-images.jsonl
SBX_DAEMON_ARGS="--net-mode egress --clean-rootfs --registry-mirror-first --images-cap-gb 40 --max-builds 2 \
  --build-cpu 2 --build-mem-gb 4 --build-disk-gb 20 --build-timeout 900 --max-sandboxes 40 --stopped-ttl 600"
```

- Partitions: pick ones that do not preempt (`scontrol show partition`, `PreemptMode=OFF`) and allow a 7-day limit;
  a requeued pilot loses every sandbox on it.
- `--dockerhub-auth-file <file with user:token>` makes Docker Hub pulls count against that account instead of the
  shared anonymous quota; add it once such an account exists.
- Create `<TRIAL_HOME>/trial-images.jsonl` with the images to have cached before the first user arrives, one
  `{"dockerfile": "FROM <ref>\n"}` per line, the form in which both SDKs send an image: for example
  `python:3.12-slim`, `python:3.11-slim`, `debian:bookworm-slim`, `ubuntu:24.04`, `node:22-slim`.

### 2. Pilots

```bash
cd <TRIAL_HOME> && slurm/start_pilots.sh 0:16:64 1:16:64     # slot:cores:GB, 2 pilots x 16 cores, 64 GB each
```

Each pilot registers in `<TRIAL_HOME>/registry/`, prebuilds the listed images, then takes creates. These two are the
baseline; the autoscaler (step 5b) adds and ends the others, and resubmits a baseline pilot that ends.

### 3. Trial gateway

Check first whether the gateway host can open connections to the pilots' addresses (`curl
http://<ip>:<port>/v1/health` with the token, from a registry entry). If it can and it mounts `<TRIAL_HOME>`, run the
gateway with `--registry-dir`; otherwise use the relay of docs/relay.md with `SBX_RELAY_TARGET=<user>@<gateway host>`
and `--backends`.

```bash
python3 -I gateway/gateway.py --bind 127.0.0.1 --port 8791 --token-file ~/.config/open-daytona-trial/inner-token \
  --registry-dir <TRIAL_HOME>/registry --queue-timeout 300 --log ~/.local/share/open-daytona-trial/gateway.log
```

as a user service (`gateway/open-daytona-gateway.service.example`). Leave `--public-url` unset: the front rewrites
the toolbox URLs to its own address.

### 4. GitHub OAuth App

Register an OAuth App (GitHub, Settings, Developer settings): homepage the project page, callback
`https://<public host>/auth/callback`. It asks for no scope: the front reads only the public profile (id, login,
account creation date). Put the client secret in `~/.config/open-daytona-trial/github-client-secret` (mode 600) on
the gateway host, and the client id in the config.

### 5. Front

Copy `gateway/trial.example.json` to `~/.config/open-daytona-trial/trial.json`, fill in the client id and the
`redact` patterns of your site, and start `gateway/open-daytona-trial.service.example` as a user service. Check it
locally: `curl -s http://127.0.0.1:8800/healthz` answers `{"ok": true, "threads": {"watcher": {...}}}`. `threads`
reports the front's background thread (the kill switch's purge and the charging of commands nobody polled): `alive`,
`errors`, `restarts`, `stale`, and the ages of its last iteration, last clean one and last error. A dead thread is
restarted; its error text is only in `front.log`, since this page is public.

### 5b. Autoscaler

Add to `<TRIAL_HOME>/open-daytona.env`:

```bash
SBX_JOB_NAME=open-daytona-trial                # job names <name>-<slot>, told apart from other pools' pilots
SBX_AS_GATEWAY=http://127.0.0.1:8791
SBX_AS_PARTITIONS=<first choice>,<second>      # one partition per submit, in this order
SBX_AS_SHAPE=32:64                             # cores:GB of an elastic pilot
SBX_AS_YIELD_TO='<regex of other pools' job names>'
```

and run `slurm/autoscale.py` as a user service (`slurm/open-daytona-autoscale.service.example`). Try it first with
`--once --dry-run`, which logs what it would do and does nothing.

### 6. Cloudflare tunnel

Create a tunnel in the Cloudflare dashboard (Zero Trust, Networks, Tunnels) with one public hostname, `<public host>`
to `http://127.0.0.1:8800`. Put its token in `~/.config/open-daytona-trial/cloudflared.env` (`TUNNEL_TOKEN=...`,
mode 600) on the gateway host and run `cloudflared tunnel --no-autoupdate run` as a user service with that
`EnvironmentFile`. A dashboard tunnel token runs that one tunnel only, so the gateway host holds no credential for the
rest of the Cloudflare account.

### 7. Check from outside

Sign in at `https://<public host>`, then run `tests/trial_sdk_test.py` with `TRIAL_URL=https://<public host>`,
`DAYTONA_API_KEY` set to the new key and `OTHER_ID` set to the id of a sandbox created with a second account's key,
under each SDK version.

## Operations

### Keys

- A user rotates their own key by signing in again; the old key stops working at once.
- `python3 -I gateway/trial.py --config <trial.json> users` lists accounts; `revoke <login>` ends a key,
  `ban <login>` / `unban <login>` block or allow an account (a banned account cannot sign in), `revoke-all` ends every
  key, `usage [YYYY-MM-DD]` shows a day's creates, command seconds and pulls per user.
- The pool token: write a new one to the token file, then reload the pilots' daemons
  (`slurm/reload_daemon.sh <job>`) and restart the gateway and the front, which read it at start.
- The GitHub client secret and the tunnel token are rotated in GitHub and in the Cloudflare dashboard, then replaced
  in their files on the gateway host, followed by a restart of the front or of cloudflared.

### Kill switch

`trial.py --config <trial.json> kill`, `touch <data_dir>/KILL` or `systemctl --user kill -s USR1 open-daytona-trial`
turns it on: every API call answers 503 ("the open-daytona trial is paused") and every trial sandbox, queued creates
included, is deleted, again every 10 s while the file exists. `trial.py ... resume` turns it off. To take the trial
off the internet entirely, stop the cloudflared service; to free the cluster, `slurm/stop_pilots.sh <job>...` from
`<TRIAL_HOME>`.

### Capacity and scaling

`slurm/autoscale.py` (its header has every rule and setting) keeps the pool between the baseline and the ceiling:

- Baseline: 2 pilots of 16 cores, 64 GB: 2 x 12 usable cores (each daemon keeps an eighth of its cores, at least 4,
  for image builds), so 30 sandboxes, always up.
- Up: when admitted plus queued sandboxes exceed 70% of the capacity of the pilots that take creates, one pilot of 32
  cores, 64 GB (28 usable cores, 35 sandboxes) is submitted, to the first listed partition with a node that has room
  for it now; the next one only after it is ready. 30 + 8 x 35 = 310 reaches the ceiling of 300. Where a site sends
  long jobs only to some partitions, `SBX_AS_TIME` takes a walltime per partition (`main=1-00:00:00,short=1:00:00`);
  keep each above `SBX_AS_RETIRE_MIN`, since a pilot is drained that long before its walltime.
- Yield: no pilot is submitted to a partition where a job matching `SBX_AS_YIELD_TO` is waiting, and that partition's
  nodes are excluded from a submit elsewhere. A pilot of the trial that waits in a queue is cancelled after 5 minutes
  or as soon as such a job waits in its partition, so the trial never holds a place ahead of the work it yields to.
- Down: when the load would fit in 50% of the capacity without the least-loaded elastic pilot for 30 minutes in a
  row, that pilot is drained (its registry entry gets `"drain": true`: the gateway sends it no new creates and stops
  counting its cores) and cancelled once its last sandbox is gone, which takes at most the 30-minute sandbox lifetime.
  A pilot within 40 minutes of its walltime is drained the same way, and a baseline one is replaced at once.
- A new pilot is ready a few seconds after Slurm starts it (prebuild of the five images: about 15 s); the rest is the
  Slurm queue. A create waits in the admission queue meanwhile, up to `queue_sec`. A 0.x SDK create gives up after
  its own `timeout`, 60 s by default, so the 30% headroom above the scale-up point is what absorbs a burst for SDK
  users who keep the default.

`<TRIAL_HOME>/logs/autoscale.jsonl` has one line per change: the load and each pilot's state, and every submit, drain,
undrain and cancel with its reason.

### Logs

- `<data_dir>/trial.db`, table `audit`: one row per API call (user, time, method, path, sandbox id, image, status,
  bytes in and out, seconds, command size). Command text is stored only with `log_commands` on.
- `<data_dir>/front.log`: sign-ins, creates, kill-switch purges, errors (`watcher_error`, at most once a minute per
  step; `thread_died`). A line the disk refuses is dropped, never raised; the first line that lands afterwards is
  `log_dropped lines=N`.
- On each node, `egress.jsonl` in the pilot's job directory; `copy_traces.sh` packs it with the pilot's other traces.

## Known limits of the trial

- TLS through a shared CDN: the proxy checks the server name a client sends in the TLS handshake, but cannot see the
  HTTP `Host` header inside the encrypted connection. Some allowlisted names sit on a CDN that serves other sites by
  that header (tested: `https://pypi.org/` with `Host: www.fastly.com` returns Fastly's own page), so a determined
  user can reach other sites on that CDN, including one of their own. Closing this needs TLS interception in the
  proxy.
- Cloudflare ends a proxied request whose answer takes more than 100 s. A 0.x `process.exec` call waits for its
  command, so a command over about 100 s fails with HTTP 524 through the trial; session commands with
  `run_async=True` and 2.x commands, which the SDKs poll, are not affected.
- The front's view of which images a node has cached lags by up to about 8 s, so a create right after a pull may
  count as one more pull.
- Async commands nobody polls to the end are charged when their sandbox is deleted, or as a full lifetime after it.
