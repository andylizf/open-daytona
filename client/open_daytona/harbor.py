"""Harbor environment for an open-daytona pool: Harbor's own Daytona environment (`harbor run -e daytona`) with the two
changes a self-hosted pool needs. Use it in place of `-e daytona`:

    pip install "open-daytona[harbor]"
    harbor run -e open_daytona.harbor:OpenDaytonaEnvironment -p <task> ...

with DAYTONA_API_URL=http://<gateway>:8790/api and DAYTONA_API_KEY=<pool token>, as for `-e daytona`
(docs/daytona-compat.md, "Harbor").

1. Build contexts over plain http. An image built from a Dockerfile that copies local files (a task's
   environment/Dockerfile, a separate verifier built from tests/Dockerfile) makes the Daytona SDK upload those files to
   S3 at the address the gateway gives it. The SDK's object store refuses an http address (it never sets allow_http)
   and clears the environment while it builds the store, so no setting can allow it; daytona_s3_http.py, imported
   here, sets allow_http on the SDK's store for http addresses. Against a gateway behind https it changes nothing.
2. A docker-compose.yaml that only sizes /dev/shm and reserves NVIDIA GPUs for the one service `main` (what a GPU task
   writes for Harbor's docker environment) makes Harbor's Daytona environment run the task as docker compose inside
   the sandbox (Docker-in-Docker), which refuses its GPUs (and open-daytona's docker sandboxes take none). Such a task
   runs as a direct sandbox here: the GPUs come from the task's `gpus` / `gpu_types` as with any task, and shm_size is
   passed to the pool as the label open-daytona.shm_mb. Any other compose file is left to Harbor, whose
   Docker-in-Docker sandbox (Image.base of its dind_image, docker:28.3.3-dind) the pool runs in docker mode on a
   --net-mode private node (docs/daytona-compat.md, "Docker-in-Docker").

One option, `--ek gpu_types=H100,H200`: the GPU types a GPU task may get, in place of its task.toml `gpu_types`
(Harbor itself only overrides the count, --override-gpus). The task's time limits assume the types it lists.

Tested with Harbor 0.25.0 and daytona 0.234.0. Needs PyYAML, which Harbor already depends on.
"""
from pathlib import Path
import re

import yaml
from . import daytona_s3_http  # noqa: F401  (1. above: the SDK's S3 uploads over http)
from harbor.environments.daytona import DaytonaEnvironment

SHM_LABEL = "open-daytona.shm_mb"


def _mib(size):
    """A compose size ("16384m", "16g", 17179869184) -> MiB."""
    m = re.fullmatch(r"\s*(\d+(?:\.\d+)?)\s*([bkmg]?)b?\s*", str(size).lower())
    if not m:
        raise ValueError("unreadable shm_size %r" % size)
    return int(float(m.group(1)) * {"": 1 / 2**20, "b": 1 / 2**20, "k": 1 / 1024, "m": 1, "g": 1024}[m.group(2)])


def single_service_shm(compose_path):
    """For a compose file that only sizes /dev/shm and reserves NVIDIA GPUs for its one service `main`: its shm size in
    MiB (0 when it gives none). None for any other compose file."""
    try:
        doc = yaml.safe_load(Path(compose_path).read_text()) or {}
    except (OSError, yaml.YAMLError):
        return None
    services = doc.get("services") or {}
    if set(doc) - {"services"} or set(services) != {"main"}:
        return None
    main = services["main"] or {}
    if set(main) - {"shm_size", "deploy"}:
        return None
    deploy = main.get("deploy") or {}
    resources = deploy.get("resources") or {}
    reservations = resources.get("reservations") or {}
    if set(deploy) - {"resources"} or set(resources) - {"reservations"} or set(reservations) - {"devices"}:
        return None
    for dev in reservations.get("devices") or []:
        if (dev or {}).get("driver") != "nvidia" or set(dev) - {"driver", "count", "capabilities", "device_ids"}:
            return None
    return _mib(main["shm_size"]) if main.get("shm_size") else 0


class OpenDaytonaEnvironment(DaytonaEnvironment):
    """Harbor's Daytona environment for an open-daytona pool (module docstring)."""

    def __init__(self, *args, **kwargs):
        types = kwargs.pop("gpu_types", None)
        if types and kwargs.get("task_env_config") is not None:
            types = [t.strip() for t in (types.split(",") if isinstance(types, str) else types) if t.strip()]
            kwargs["task_env_config"] = kwargs["task_env_config"].model_copy(update={"gpu_types": types})
        env_dir = kwargs.get("environment_dir", args[0] if args else None)
        self._od_compose_path = Path(env_dir) / "docker-compose.yaml" if env_dir else None
        self._od_extra_compose = bool(kwargs.get("extra_docker_compose"))
        self._od_shm_mb = 0
        super().__init__(*args, **kwargs)

    # DaytonaEnvironment.__init__ sets _compose_mode from the presence of docker-compose.yaml before anything else
    # reads it; a compose file of the single-service kind runs as a direct sandbox instead.
    @property
    def _compose_mode(self):
        return self.__dict__.get("_od_compose_mode", False)

    @_compose_mode.setter
    def _compose_mode(self, value):
        if value and not self._od_extra_compose and self._od_compose_path is not None:
            shm = single_service_shm(self._od_compose_path)
            if shm is not None:
                value, self._od_shm_mb = False, shm
        self.__dict__["_od_compose_mode"] = value

    def _sandbox_labels(self):
        labels = super()._sandbox_labels()
        if self._od_shm_mb:
            labels[SHM_LABEL] = str(self._od_shm_mb)
        return labels
