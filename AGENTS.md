# Agent instructions for open-daytona

These instructions apply to every change and every deployment made with a coding agent.
[`README.md`](README.md) says what open-daytona is; [`docs/design.md`](docs/design.md) says how each piece works and
why.

## 1. Rules

- **A person owns every pull request.** The submitter reads every changed line, can explain it, and answers the
  review.
- **Claims come with evidence.** Every claim in a pull request (a fix, a speedup, a new flag) has the command that
  shows it and its result, at the level it was checked: the smoke test on one node, a pool on Slurm, an SDK version.
  Say what was not run.
- **A fix states its root cause**: what went wrong, how you found it, and why the change removes it.
- **User-visible changes update the docs in the same pull request**: flags, defaults, environment variables,
  endpoints, the Daytona calls listed in [`docs/daytona-compat.md`](docs/daytona-compat.md).
- **No new dependencies.** Everything runs on the Python 3.9 standard library, so it runs on cluster nodes where
  nothing can be installed. Scripts start the daemon and gateway with `python3 -I`.
- **No privileges.** Nothing may need root, setuid, Docker, a subuid range or a delegated cgroup; that is the
  project's reason to exist.
- **Never paste a token into a session or a commit.** The pool token lives in `~/.config/open-daytona/token` (mode
  600); pass its path.

## 2. Repository map

| Path | Contents | Read first |
|---|---|---|
| `sbxd/` | node daemon (`sbxd.py`), GPU devices (`gpu.py`), memory enforcer, image builder, network proxy, `install_runsc.sh` | [`docs/design.md`](docs/design.md) |
| `gateway/` | gateway, CPU admission, Daytona SDK layers (`daytona_compat.py` for 0.x, `daytona_v2.py` for 2.x) | [`docs/api.md`](docs/api.md), [`docs/daytona-compat.md`](docs/daytona-compat.md) |
| `client/`, `examples/` | standard-library client, asyncio adapter for RL harnesses, Harbor environment (`open_daytona/harbor.py`; `client/open_daytona/` is the PyPI package `open-daytona`, which also ships `sbxd/` and `gateway/` as `open_daytona/_server/` (mapped in `pyproject.toml`, not copied) for the `open-daytona up` command, `open_daytona/cli.py`; the top-level `client/*.py` are shims), the SDK's S3 uploads over http (`daytona_s3_http.py`) | the module docstrings |
| `slurm/` | pilot job, plan/start/stop/reload scripts, autoscaler, site config example, optional relay | [`slurm/open-daytona.env.example`](slurm/open-daytona.env.example), [`docs/relay.md`](docs/relay.md) |
| `replay/` | record and replay of agent episodes across sandbox backends | [`replay/README.md`](replay/README.md) |
| `patches/`, `scripts/` | the gVisor patches the default runsc carries, its build script, and `build_wheels.sh` (the PyPI release: sdist, a py3-none-any wheel, and a Linux x86_64 wheel bundling runsc and a busybox built from source, with busybox's source and the licenses; `NOTICE` lists them) | `sbxd/install_runsc.sh` header, `scripts/build_wheels.sh` header |
| `tests/` | `smoke_local.sh` (one node), `cli_test.py` (the `open-daytona` command's defaults, token and running-pool detection, no gVisor needed), `cli_e2e.sh` (a built wheel's `open-daytona up`, smoke test, SDK test and `down`), `wheel_check.py` (the release artifacts' tags, sizes, bundled files and their sha256s; run by `scripts/build_wheels.sh`), `daytona_sdk_test.py`, `checkpoint_stop_test.py` (a stop keeps a completed checkpoint when only runsc's wait for the sandbox's exit fails, and removes a failed one; a fake runsc), `docker_mode_test.py` (Docker-in-Docker: the image's own dockerd, `docker run`, `build`, `compose`, `/var/lib/docker` on disk and a stop/start in a `docker: true` sandbox, the 400s and 422s, a Daytona session on Alpine, and the Daytona layers' triggers; against a running gateway on a `--net-mode private` daemon, with network), `docker_unit_test.py` (docker mode's logic with no gVisor: the shared Dockerfile parser, the docker label, session state under a POSIX sh, the shell an image gets, create validation and request_id release, the `/var/lib/docker` disk sums, the gateway's node choice and admission passing a waiting docker create), `admission_test.py`, `memenforce_test.py` (memory limit's choice of victim and its backstop, on a simulated sandbox), `memory_admission_test.py` (the daemon's side of the sentry memory limit: runsc's flag at start, kept in step with `mem_limit`, the sentry's kills read back; a fake runsc), `image_key_test.py` (image keys with `--image-key-extra`, daemon and gateway alike), `copy_traces_test.py` (trace packing and its fallback directory), `reload_daemon_test.py` (reloading a pilot's code onto read-only files, or failing before touching anything), `autoscale_test.py`, `drain_test.py`, `list_dedup_test.py`, `last_activity_test.py`, `pull_retry_test.py` (the image pull's retry, no network needed), `fork_memory_test.py` (forked workers' memory, against a running daemon), `churn_memory_test.py` (heaps that grow and shrink fast do not pile up freed memory, against a running daemon), `trial_caps_test.py`, `ctrl_c_test.py` (C-c behind an unread terminal line, against a running daemon), `base_copy_test.py` (a cached FROM image is copied, never hard-linked), `gpu_test.py` (GPU placement and build contexts, no GPU needed), `harbor_env_test.py` (needs Harbor and SDK 0.x), `platform_test.py` (the daemon's `--platform` reaches runsc, and the daemon reports runsc's own choice under `auto`; with `RUNSC=<path>`, it also asks that runsc and checks its choice against this host's `/dev/kvm`), `small_read_test.py` (reads of an image file cost no more than reads of sandbox memory, against a running daemon), `segv_code_test.py` (faults on unmapped and read-only pages raise the SIGSEGV codes Linux gives, against a running daemon), `disk_test.py` (the layer's size and the file API's disk reserve), `background_threads_test.py` (the daemon's background threads survive ENOSPC in the log and in meta.json saves, and report in `/v1/health`), `gateway_threads_test.py` (the gateway's health poller, admission dispatcher and status thread survive ENOSPC in the log and failed rounds, and report in `/v1/health`), `trial_threads_test.py` (the trial front's watcher survives ENOSPC in the log and a full database, and reports in `/healthz` without error text) | each file's header |
| `docs/assets/` | the README's figures; `src/render_assets.py` draws them | |
| `site/` | the project page (static HTML) | |
| `skills/` | agent skills (section 4) | [`skills/README.md`](skills/README.md) |

## 3. Testing a change

On a Linux machine where `unshare -Ur true` works (a VM is fine):

```bash
tests/smoke_local.sh                                   # one sbxd + gateway on 127.0.0.1: create, exec, files, limits, delete
```

For a change to the Daytona layers, with a gateway running and the SDK installed in a venv:

```bash
DAYTONA_API_URL=http://127.0.0.1:8790/api DAYTONA_API_KEY=$(cat ~/.config/open-daytona/token) \
  python tests/daytona_sdk_test.py                     # with daytona 0.x installed
DAYTONA_V2_API_URL=http://127.0.0.1:8790/api/v2 DAYTONA_API_KEY=$(cat ~/.config/open-daytona/token) \
  python tests/daytona_sdk_test.py                     # with daytona 2.x installed
```

For a change to admission, run `tests/admission_test.py` (`v1`, then `sdk`) against a gateway forced to a small
capacity; its header gives the flags.

A change to the daemon that matters at scale (placement, admission, memory, build cache) also needs a run on a pool;
say how many pilots, cores and sandboxes it ran with.

## 4. Skills

| Skill | Use it to |
|---|---|
| [`deploy-pool`](skills/deploy-pool/SKILL.md) | install open-daytona on a Slurm cluster, start pilot jobs and a gateway, and confirm a sandbox runs |
| [`connect-sdk`](skills/connect-sdk/SKILL.md) | point the Daytona SDK, Harbor or an RL harness at a running pool and confirm it with the SDK test |

`.claude/skills` and `.agents/skills` link to `skills/`, so Claude Code and Codex find them on their own.
