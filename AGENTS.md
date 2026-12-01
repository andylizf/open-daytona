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
| `sbxd/` | node daemon (`sbxd.py`), memory enforcer, image builder, network proxy, `install_runsc.sh` | [`docs/design.md`](docs/design.md) |
| `gateway/` | gateway, CPU admission, Daytona SDK layers (`daytona_compat.py` for 0.x, `daytona_v2.py` for 2.x) | [`docs/api.md`](docs/api.md), [`docs/daytona-compat.md`](docs/daytona-compat.md) |
| `client/`, `examples/` | standard-library client, asyncio adapter for RL harnesses | the module docstrings |
| `slurm/` | pilot job, plan/start/stop/reload scripts, site config example, optional relay | [`slurm/open-daytona.env.example`](slurm/open-daytona.env.example), [`docs/relay.md`](docs/relay.md) |
| `replay/` | record and replay of agent episodes across sandbox backends | [`replay/README.md`](replay/README.md) |
| `patches/`, `scripts/` | the gVisor patch the default runsc carries, and its build script | `sbxd/install_runsc.sh` header |
| `tests/` | `smoke_local.sh` (one node), `daytona_sdk_test.py`, `admission_test.py`, `memenforce_test.py` (memory limit's backstop, no sandbox needed) | each file's header |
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
