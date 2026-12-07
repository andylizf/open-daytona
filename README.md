<p align="center">
  <picture>
    <source media="(max-width: 600px) and (prefers-color-scheme: dark)" srcset="docs/assets/lockup-tag2-dark.svg">
    <source media="(max-width: 600px)" srcset="docs/assets/lockup-tag2-light.svg">
    <source media="(prefers-color-scheme: dark)" srcset="docs/assets/lockup-tag-dark.svg">
    <img src="docs/assets/lockup-tag-light.svg" width="717" alt="open-daytona: High-fidelity agent sandboxes on any hardware you already have">
  </picture>
</p>

<p align="center">
  <a href="https://github.com/andylizf">Zhifei Li</a> · Princeton University
  <br>
  <a href="docs/design.md"><b>Design</b></a>&nbsp;&nbsp;·&nbsp;&nbsp;<a href="docs/api.md"><b>HTTP&nbsp;API</b></a>&nbsp;&nbsp;·&nbsp; <a href="docs/daytona-compat.md"><b>Daytona&nbsp;SDK</b></a>&nbsp;&nbsp;·&nbsp;&nbsp;<a href="skills/README.md"><b>Agent&nbsp;skills</b></a>&nbsp;&nbsp;·&nbsp;&nbsp;<a href="https://zhifei.li/open-daytona/"><b>Website</b></a>
</p>

<p align="center">
  <a href="AGENTS.md"><img src="https://img.shields.io/badge/Agent--native-AGENTS.md-0F766E.svg" alt="Agent-native repository"></a>
  <a href="docs/daytona-compat.md"><img src="https://img.shields.io/badge/Daytona_SDK-0.234.0_%C2%B7_2.3.0_tested-2A78D6.svg" alt="Daytona SDK 0.234.0 and 2.3.0 tested"></a>
  <a href="https://gvisor.dev"><img src="https://img.shields.io/badge/runtime-gVisor-4285F4.svg" alt="Runtime: gVisor"></a>
  <img src="https://img.shields.io/badge/Python-3.9%2B_%C2%B7_stdlib_only-3776AB.svg?logo=python&logoColor=white" alt="Python 3.9+, standard library only">
  <a href="LICENSE"><img src="https://img.shields.io/badge/License-Apache_2.0-green.svg" alt="License: Apache 2.0"></a>
  <br>
  <sub>Not affiliated with or endorsed by Daytona Platforms, Inc. Daytona is a trademark of its owner.</sub>
</p>

> [!TIP]
> **This is an agent-native repository.** Your coding agent (Claude Code, Codex, ...) can deploy a pool on your
> cluster and connect your harness to it: it reads [`AGENTS.md`](AGENTS.md) for the rules and the map of the code,
> and follows a [skill](skills/README.md) for each task.

---

<p align="center">
  <img src="docs/assets/demo.svg" width="100%" alt="Terminal recording: with DAYTONA_V2_API_URL pointing at an open-daytona gateway, the unmodified daytona 2.3.0 SDK creates a python:3.12-slim sandbox, runs uname and a Python one-liner in it (gVisor kernel, prints 42) and deletes it">
  <br><sub>The unmodified <code>daytona</code> 2.3.0 SDK against a gateway and one node in a Linux VM. Real recording, played back at its recorded speed.</sub>
</p>

open-daytona runs isolated Linux sandboxes for agent RL inside **ordinary Slurm jobs, with no root and no Docker**,
and serves them through the API that the official `daytona` Python SDK speaks. The same 1,536 recorded terminal-agent
RL episodes were replayed on open-daytona and on Daytona's hosted service. With CPU admission on, the default, a
command round trip took **0.070 s** at the median against **0.156 s** on Daytona, timed from the same client machine, and **no episode ended on an
infrastructure error**. In a run that started all 1,536 sandboxes at once, a sandbox was ready **4.0 s** after its
create against **32.1 s** on Daytona. The unmodified SDK passes the repository's SDK test, **21 of 21** checks at
version 0.234.0 and **20 of 20** at 2.3.0.

<p align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="docs/assets/results-dark.svg">
    <img src="docs/assets/results-light.svg" width="90%" alt="Bar charts. Median command round trip: open-daytona 0.070 s, Daytona 0.156 s. Median time from create to a ready sandbox: open-daytona 4.0 s, Daytona 32.1 s.">
  </picture>
  <br><sub>open-daytona's median command round trip is under half of Daytona's, and its median time to a ready sandbox under an eighth. Command times come from the run with CPU admission (at most one running sandbox per 0.8 core, the rest queued), create times from the run that started all 1,536 sandboxes at once; <a href="#results">Results</a> gives each run's setup.</sub>
</p>

## About

open-daytona turns a cluster's nodes into a sandbox service, CPU nodes for most sandboxes and NVIDIA GPU nodes for those
that ask for GPUs ([design.md](docs/design.md#gpus)), through three designs:

1. **gVisor with no privileges.** [gVisor](https://gvisor.dev) is a kernel written in Go that runs in user space and
   serves each sandbox's system calls. The node daemon re-executes itself under `unshare -Ur`, so gVisor's runtime,
   `runsc`, runs as root of a user namespace of its own. It needs no setuid helper, and neither of the two things
   rootless Docker and Podman rely on an administrator for: a subuid range and a delegated cgroup. The nodes need only
   unprivileged user namespaces enabled. Each sandbox gets its own network stack, a disk cap with ENOSPC inside it,
   and a memory limit that kills its largest process with exit code 137 while the sandbox lives on.
2. **A pool made of Slurm jobs.** Pilot jobs turn ordinary allocations into capacity. Dockerfiles are built once per
   pool into a shared image cache, and one gateway places each create on the least-loaded node, preferring one that
   has the image. The gateway runs sandboxes at 0.8 core each and queues further creates in FIFO order, the
   density at which timing-sensitive tests and RL rewards matched Daytona.
3. **The Daytona SDK as the client.** Both protocols of the official `daytona` Python SDK, 0.x (the line Harbor pins;
   unmodified Harbor passed 78 of Terminal-Bench 2.0's 89 tasks through it with the oracle agent, see [daytona-compat.md](docs/daytona-compat.md#harbor-on-terminal-bench-20)) and 2.x (what a plain `pip install daytona` gives), work unmodified, alongside the pool's own `/v1` API, a
   standard-library client and an asyncio adapter for RL harnesses.

### Overview

<p align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="docs/assets/architecture-dark.svg">
    <img src="docs/assets/architecture-light.svg" width="100%" alt="Architecture: RL rollout workers (daytona SDK, sbxclient.py, rl_adapter.py) send HTTP requests to gateway.py, which serves the pool's own API and both Daytona protocols, admits sandboxes at 0.8 core each in FIFO order and places them by load and cached image. The gateway forwards to pilot jobs on a Slurm cluster, each running sbxd.py under unshare -Ur with several gVisor sandboxes, and the pilots share one image cache.">
  </picture>
</p>

Rollout workers call one gateway over HTTP with a bearer token. The gateway forwards each call to the node daemon
(`sbxd.py`) that holds the sandbox; each daemon runs inside one Slurm pilot job and starts gVisor sandboxes there,
with `builder.py` pulling and building images, `memenforce.py` holding each sandbox to its memory limit and
`netproxy.py` connecting each sandbox's network stack to the node's network. The
daemon and the gateway speak the same API ([docs/api.md](docs/api.md)), so a client can use one node directly or the
whole pool through the gateway. When the gateway cannot reach the compute nodes, reverse SSH tunnels carry the traffic
([docs/relay.md](docs/relay.md)). How each piece works and why: [docs/design.md](docs/design.md).

## Getting started

> [!TIP]
> To set up a pool with a coding agent, ask it: "Deploy an open-daytona pool on our Slurm cluster, following
> `skills/deploy-pool/SKILL.md`." Then: "Point our harness at the pool, following `skills/connect-sdk/SKILL.md`."
> Each skill checks every step and reports what it ran.

### Requirements

- Linux on x86_64 or aarch64 with unprivileged user namespaces (`unshare -Ur true` works).
- Python 3.9 or newer, standard library only (3.10 for the `open-daytona` command); `curl`, `bzip2`, `tar`; `lz4`
  for the shared image cache.
- Tens of GB of node-local disk.
- For a pool: Slurm, and a filesystem shared by the login node and the compute nodes.

### Quickstart: one node

On a Linux x86_64 machine, or inside a Slurm allocation:

```bash
pip install open-daytona            # add [harbor] for Harbor
open-daytona up                     # prints DAYTONA_API_URL and DAYTONA_API_KEY
eval "$(open-daytona env)"          # in any shell, while the pool runs
open-daytona down                   # stops the pool and its sandboxes
```

The Linux x86_64 wheel bundles the patched runsc and a static busybox (`NOTICE` lists them and their licenses), so
`up` itself downloads nothing and starts on a node without internet (images then come from a `--shared-cache`).
`up` checks the machine (`unshare -Ur true`; for GPUs, that runsc's nvproxy supports the driver), creates a token,
and starts one daemon and a gateway on 127.0.0.1 in the background, with state and logs in
`~/.local/share/open-daytona`. It gives sandboxes the GPUs of the allocation (`CUDA_VISIBLE_DEVICES` or Slurm's,
else every GPU it can open) and its memory less 10%; `--gpus`, `--mem-gb`, `--port` and `--shared-cache` change
that, and `open-daytona status` shows what runs.

The same from a checkout, by hand:

```bash
git clone https://github.com/andylizf/open-daytona.git && cd open-daytona
bash sbxd/install_runsc.sh          # gVisor runsc + a static busybox, into ./bin
mkdir -p ~/.config/open-daytona
(umask 077; python3 -c 'import secrets; print(secrets.token_hex(32))' > ~/.config/open-daytona/token)
python3 -I sbxd/sbxd.py --bind 127.0.0.1 --port 8791 --job-dir ./tmp/job --images-dir ./tmp/images \
    --runsc ./bin/runsc --token-file ~/.config/open-daytona/token --mem-gb 16 --log ./tmp/sbxd.log &
python3 -I gateway/gateway.py --port 8790 --backends 127.0.0.1:8791 &
```

Then create a sandbox with the unmodified Daytona SDK, as in the recording above (with `open-daytona up`, the token is
the `DAYTONA_API_KEY` it printed):

```bash
pip install daytona
export DAYTONA_V2_API_URL=http://127.0.0.1:8790/api/v2 DAYTONA_API_KEY=$(cat ~/.config/open-daytona/token)
python3 -c 'from daytona import Daytona; s = Daytona().v2.create("python:3.12-slim"); print(s.exec("echo 42").stdout); s.delete()'
```

[docs/quickstart.md](docs/quickstart.md) covers aarch64, the standard-library client, SDK 0.x, the smoke test and
the asyncio RL adapter.

### Running a pool on Slurm

Clone the repository on the shared filesystem (that path is `SBX_HOME`), install runsc and create the token as above,
and copy `slurm/open-daytona.env.example` to `$SBX_HOME/open-daytona.env` with your partition and paths. Then submit
pilot jobs, which register their daemons under `$SBX_HOME/registry/`, and start the gateway on that registry:

```bash
slurm/start_pilots.sh 0:64:128 1:64:128 2:64:128 3:64:128    # one pilot job per slot:cores:mem_gb
python3 -I gateway/gateway.py --bind <address> --port 8790 --registry-dir $SBX_HOME/registry
```

[docs/slurm.md](docs/slurm.md) gives every step, the relay for training on another cluster, and the scripts that
reload pilots, stop them and change their memory limit.

## Results

Each run replayed the same 1,536 recorded terminal-agent RL episodes, with no model and no GPU;
[docs/results.md](docs/results.md) gives how each run was set up and measured.

| | open-daytona, all at once | open-daytona, with CPU admission | Daytona (hosted) |
|---|---|---|---|
| admission | none: all 1,536 at once | at most 323 running, the rest queued in FIFO order | none |
| CPU | 294 cores in all, about 0.19 core per sandbox | 259 sandbox cores, 0.8 core per sandbox | as each task requests (1 core for most, 4 for 96 of 1,536) |
| sandbox ready after create, median | 4.0 s | (time in the queue dominates) | 32.1 s |
| command round trip, median | 0.14 s | 0.070 s (172,533 commands) | 0.156 s (171,731 commands) |

[99 of 104 terminal-agent tasks' reference solutions pass; the 5 that fail also fail on Daytona](docs/results.md).

## Semantics compared with a hosted sandbox

A sandbox behaves like one on a cgroup-based hosted service, except that with no cgroup its memory limit is polled
and its CPU is a set of pinned cores; creates beyond the pool's CPU capacity wait in a FIFO queue.
[docs/semantics.md](docs/semantics.md) compares memory, CPU, working directory, network and disk side by side, and says how each client sees the queue.

## Known gaps

- [No inbound ports](docs/known-gaps.md#no-inbound-ports), so no preview links.
- [Docker-in-Docker](docs/known-gaps.md#docker-in-docker-online-images-private-network-only) needs `--net-mode private` and pulls inner images from their registries at run time.
- [GPU sandboxes](docs/known-gaps.md#gpu-sandboxes-nvidia-one-node-no-stop): NVIDIA only, through gVisor's nvproxy; all of a sandbox's GPUs on one node; no stop and start.
- [CPU is limited by core pinning](docs/known-gaps.md#cpu-is-limited-by-core-pinning), with no quota: a sandbox can use idle neighbors' cores.
- [The memory limit is polled](docs/known-gaps.md#memory-limit-is-polled) and can overshoot.
- [Memory-mapping churn, system calls](docs/known-gaps.md#memory-mapping-churn-and-system-calls) and many small file reads run slower than natively.
- [Network throughput](docs/known-gaps.md#network-throughput) per connection is below the node's.
- [Dockerfiles](docs/known-gaps.md#dockerfile-coverage): one FROM stage, and a few instructions unsupported.
- [Cold image builds](docs/known-gaps.md#cold-builds) take tens of seconds to minutes per image, once per pool.
- [C-c after typed-ahead input](docs/known-gaps.md#c-c-behind-an-unread-terminal-line) raises no SIGINT on upstream gVisor; the default x86_64 runsc fixes it.
- [One gateway over plain HTTP](docs/known-gaps.md#one-gateway-over-plain-http): run it on a trusted network.
- [Daytona SDK](docs/known-gaps.md#daytona-sdk): some setters are accepted but not applied; calls outside the compatibility list are unsupported.

## Record and replay

`replay/` records agent episodes, replays them against a sandbox backend with no model, and compares what the
environment returned across runs. Usage: [replay/README.md](replay/README.md).

## Repository layout

| path | contents |
|---|---|
| `sbxd/` | node daemon, memory enforcer, image builder, network proxy, `install_runsc.sh` |
| `gateway/` | gateway and the Daytona-SDK layer, systemd unit example |
| `client/` | standard-library Python client |
| `slurm/` | pilot job, submit/stop/reload scripts, site config example, optional relay |
| `replay/` | record–replay parity tools ([`replay/README.md`](replay/README.md)) |
| `examples/` | asyncio RL harness adapter |
| `patches/`, `scripts/` | the gVisor patches the default runsc carries, the script that builds that runsc, and the script that builds the PyPI wheels (`build_wheels.sh`; the Linux x86_64 wheel bundles runsc and busybox, see `NOTICE`) |
| `tests/` | single-node smoke test, Daytona SDK test, admission test |
| `docs/` | quickstart, Slurm pool, results, semantics, known gaps, design, API, relay, Daytona compatibility, public trial; `docs/assets/` holds the README's figures and the script that draws them |
| [`AGENTS.md`](AGENTS.md), [`skills/`](skills/README.md) | instructions and skills for coding agents |
| `site/` | the project page, deployed by `.github/workflows/pages.yml` |

## Contributing

Contributions are welcome, and a coding agent is a good way to make one:

- Point the agent at [`AGENTS.md`](AGENTS.md): the rules, the repository map and the commands to test a change.
- A pull request states what it changes and the command and result that show it works, at the level it was checked
  (one node, a pool, an SDK version).
- For a larger change, open an issue first.

<!-- Community links (Discord, Slack, Discussions) go here once a channel exists. -->
Questions and bug reports go to [GitHub issues](https://github.com/andylizf/open-daytona/issues).

## Citation

If you use open-daytona in your research, please cite it ([CITATION.cff](CITATION.cff)):

```bibtex
@software{li2026opendaytona,
  author = {Li, Zhifei},
  title  = {open-daytona: High-Fidelity Agent Sandboxes on Any Hardware You Already Have},
  year   = {2026},
  url    = {https://github.com/andylizf/open-daytona}
}
```

## License

Apache-2.0 ([LICENSE](LICENSE)). gVisor, also Apache-2.0, is not in the source tree. `sbxd/install_runsc.sh` fetches
`runsc` from this repository's release, built from gVisor's source plus the six patches in `patches/`, and
checks it against a SHA-256 pinned in the script. With `--upstream` it fetches gVisor's own release and checks its
published SHA-512.
