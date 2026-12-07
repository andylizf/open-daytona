# Running a pool on Slurm

1. Clone the repository on the shared filesystem (this path is `SBX_HOME`), run `sbxd/install_runsc.sh` there, and
   create the token as in the [quickstart](quickstart.md).
2. Copy `slurm/open-daytona.env.example` to `$SBX_HOME/open-daytona.env` and set what differs on your cluster:
   node-local scratch, partition and walltime, which node address to listen on, the port range, and optionally a
   shared image cache directory.
3. Submit pilots. Each argument is `slot:cores:mem_gb[:partition[:time]]`: a slot number that names the job
   (`$SBX_JOB_NAME-<slot>`, default `open-daytona-<slot>`) and, with the relay of step 4, picks its tunnel port; then
   the job's cores and memory, and optionally a partition and walltime in place of `SBX_PARTITION` and `SBX_TIME`. `plan_pilots.sh` suggests shapes from what
   the partition has free:

   ```bash
   slurm/plan_pilots.sh <partition> 256          # 256 = target total cores; prints e.g. "0:64:128 1:64:128 2:64:128 3:64:128"
   slurm/start_pilots.sh 0:64:128 1:64:128 2:64:128 3:64:128
   ```

   Each pilot starts one daemon on its node and registers it in `$SBX_HOME/registry/`.
4. Start the gateway where your training jobs can reach it and where it can read the registry:

   ```bash
   python3 -I gateway/gateway.py --bind <address> --port 8790 --registry-dir $SBX_HOME/registry
   ```

   If the gateway cannot connect to the compute nodes (the training runs on another cluster), use the reverse-tunnel
   relay in [docs/relay.md](relay.md).
5. Point clients at it: `SBX_URL=http://<address>:8790`; for Daytona SDK 0.x `DAYTONA_API_URL=http://<address>:8790/api`,
   for 2.x `DAYTONA_V2_API_URL=http://<address>:8790/api/v2`, and `DAYTONA_API_KEY=<token>` for either.

GPU pilots: set `SBX_GRES` (e.g. `gpu:2` or `gpu:h100:2`) in `open-daytona.env` and each pilot asks for those GPUs;
its daemon hands them to sandboxes created with `gpu=N`. The cluster's Slurm must constrain devices
(`ConstrainDevices=yes`, the usual setting), which is what keeps the daemon to its own GPUs. The runsc
`install_runsc.sh` installs must support the nodes' driver: compare `bin/runsc nvproxy list-supported-drivers` with
the version in `/proc/driver/nvidia/version`. For a driver it does not list, point `SBX_RUNSC_DIR` at a newer gVisor
release installed with `GVISOR_RELEASE=<release> bash sbxd/install_runsc.sh --upstream $SBX_HOME/gpu` (then
`SBX_RUNSC_DIR=$SBX_HOME/gpu/bin`), which lacks this repository's two runsc patches.
Run GPU pilots as their own pool (its own `SBX_CONFIG`, `SBX_JOB_NAME` and registry) or beside CPU pilots in one: the
gateway sends creates without GPUs to nodes without GPUs while it can. Compute nodes without internet access get their
images from the shared cache: build or pull them once where there is internet (`POST /v1/prebuild` on a daemon there
with the same `--shared-cache`), and a Dockerfile built on a node (a Harbor separate verifier) starts from its cached
FROM image.

Docker-in-Docker (`docker: true`, [design.md](design.md#docker-in-docker)) needs the daemons' default `--net-mode
private`, and each docker sandbox is promised up to `docker_disk_gb` of the pilot's scratch for `/var/lib/docker` beyond
`--min-free-gb`. A daemon counts only its own promises: when several pilots can land on one node and share its scratch
filesystem, give each a budget that together fits, with `SBX_DAEMON_ARGS="--docker-disk-gb <GiB>"` (for example the
scratch size less `--min-free-gb`, divided by the most pilots one node can hold). `/v1/health` reports each daemon's
`docker_disk_max_gb` and `docker_disk_avail_gb`, and the gateway sends a docker create only to a node with the room.

Operations: `slurm/reload_daemon.sh <job>` loads new daemon code into a running pilot without losing its sandboxes;
`slurm/stop_pilots.sh <job>...` packs each pilot's node-local logs and records and cancels it; `slurm/set_mem_limit.sh` changes the memory
limit on running pilots; `POST /v1/prebuild` builds a task list's images on every node ahead of time.
A registry entry with `"drain": true` added keeps its pilot's sandboxes served but sends it no new creates, and
admission stops counting its cores. `slurm/autoscale.py` uses that to grow and shrink a pool with its load (a
baseline, one pilot at a time up, drain then cancel down); its header lists the rules and settings, and
[docs/trial.md](trial.md) ("Capacity and scaling") shows it in use.
