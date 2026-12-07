"""Image pieces for sbxd's builder (sbxd.build_image): a registry client that pulls an image and extracts its layers into
a rootfs directory recording every non-root owner and setuid/setgid/sticky mode (pull_image; Docker Hub images by
digest from a mirror first: see pull_uris), and the Dockerfile helpers (parse_dockerfile, ENV/ARG substitution, COPY
staging, inroot path resolution inside a rootfs). Image ENV is kept in Apptainer's env-file layout under
/.singularity.d/env, or beside the rootfs with ENV_OUTSIDE (env_dir). Python 3.9+, standard library only.
"""
import base64, errno, glob, hashlib, http.client, json, os, platform, re, shlex, shutil, signal, subprocess, sys, \
    tarfile, time, urllib.request, urllib.error

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from dockerfile_syntax import parse_dockerfile  # noqa: E402,F401  (builder.parse_dockerfile, as sbxd.py calls it)

TAIL = 4000
# the image platform pulled from a multi-arch index: the host's own (SBX_IMAGE_ARCH overrides)
ARCH = os.environ.get("SBX_IMAGE_ARCH") or {"x86_64": "amd64", "aarch64": "arm64"}.get(platform.machine(),
                                                                                        platform.machine())


def tail(b):
    if isinstance(b, bytes):
        b = b.decode("utf-8", "replace")
    return (b or "")[-TAIL:]


def run(cmd, timeout=600, input=None, env=None, outfile=None):
    """Run a host command in its own process group; kill the group on timeout. Returns dict."""
    t0 = time.time()
    p = subprocess.Popen(cmd, stdin=subprocess.PIPE if input is not None else subprocess.DEVNULL,
                         stdout=subprocess.PIPE, stderr=subprocess.STDOUT, env=env, start_new_session=True)
    try:
        out, _ = p.communicate(input=input, timeout=timeout)
        rc, to = p.returncode, False
    except subprocess.TimeoutExpired:
        try:
            os.killpg(p.pid, signal.SIGKILL)
        except ProcessLookupError:
            pass
        try:
            out, _ = p.communicate(timeout=10)
        except subprocess.TimeoutExpired:
            p.stdout.close()
            out = b"(output pipe held open)"
        rc, to = None, True
    if outfile:
        with open(outfile, "ab") as f:
            f.write(out or b"")
    return {"rc": rc, "timeout": to, "secs": round(time.time() - t0, 2), "out": tail(out)}


def to_docker_uri(ref):
    # Apptainer refuses name:tag@digest; Docker resolves such a reference by its digest alone.
    m = re.match(r"^(.*/[^/:@]+|[^/:@]+):[^/@]+(@sha256:[0-9a-f]+)$", ref)
    return "docker://" + (m.group(1) + m.group(2) if m else ref)


# Docker Hub mirror tried for Docker Hub references (SBX_REGISTRY_MIRROR; empty disables it).
MIRROR = os.environ.get("SBX_REGISTRY_MIRROR", "mirror.gcr.io")
MIRROR_FIRST = False   # sbxd --registry-mirror-first: the mirror first for tag references too
DOCKERHUB_AUTH = ""    # sbxd --dockerhub-auth-file: "user:token", so Docker Hub pulls use that account's quota
ENV_OUTSIDE = False    # sbxd --clean-rootfs: image ENV files beside the rootfs, so no sandbox sees /.singularity.d


def env_dir(rootfs):
    """Where the image ENV files of `rootfs` live: <rootfs>/.singularity.d/env, or <rootfs>.env with ENV_OUTSIDE."""
    if ENV_OUTSIDE:
        return rootfs.rstrip("/") + ".env"
    return os.path.join(rootfs, ".singularity.d", "env")


def pull_uris(ref):
    """Where to pull `ref` from, in order. Docker Hub allows 100 anonymous pulls per hour per address, and cluster
    nodes usually leave through one NAT address shared with everyone else on the cluster, so a Docker Hub image pinned
    by digest is pulled from a Docker Hub mirror first (the digest makes it the same bytes), Docker Hub second; a tag
    reference (which the mirror may hold an older copy of) goes to Docker Hub first, the mirror second, unless
    MIRROR_FIRST (sbxd --registry-mirror-first) sends it to the mirror first too. Other registries are pulled as
    given."""
    uri = to_docker_uri(ref)
    registry, repo, _ = _split_ref(ref)
    if registry != "registry-1.docker.io" or not MIRROR:
        return [uri]
    rest = uri[len("docker://"):]
    rest = rest.split("/", 1)[1] if rest.split("/", 1)[0] in ("registry-1.docker.io", "docker.io", "index.docker.io") \
        else rest
    if "/" not in rest.split("@")[0].split(":")[0]:
        rest = "library/" + rest
    mirror = "docker://%s/%s" % (MIRROR, rest)
    return [mirror, uri] if "@sha256:" in uri or MIRROR_FIRST else [uri, mirror]


def _split_ref(ref):
    ref = ref.replace("docker://", "")
    digest = None
    if "@" in ref:
        ref, digest = ref.split("@", 1)
    first = ref.split("/", 1)[0]
    if "/" in ref and ("." in first or ":" in first or first == "localhost"):
        registry, repo = ref.split("/", 1)
    else:
        registry, repo = "registry-1.docker.io", ref
    if registry in ("docker.io", "index.docker.io"):
        registry = "registry-1.docker.io"
    tag = "latest"
    if ":" in repo.rsplit("/", 1)[-1]:
        repo, tag = repo.rsplit(":", 1)
    if registry == "registry-1.docker.io" and "/" not in repo:
        repo = "library/" + repo
    return registry, repo, digest or tag


def _get(url, headers, timeout=30):
    req = urllib.request.Request(url, headers=headers)
    with urllib.request.urlopen(req, timeout=timeout) as r:
        return r.read(), dict(r.headers)


# ---------------------------------------------------------------- build

def inroot(rootfs, path, depth=0):
    """Host path for an absolute in-container path, following symlinks inside rootfs."""
    parts = [p for p in path.split("/") if p not in ("", ".")]
    cur = rootfs
    for idx, part in enumerate(parts):
        if part == "..":
            cur = os.path.dirname(cur) if cur != rootfs else rootfs
            continue
        nxt = os.path.join(cur, part)
        if os.path.islink(nxt) and depth < 20:
            tgt = os.readlink(nxt)
            base = "/" + os.path.relpath(cur, rootfs) if cur != rootfs else "/"
            tgt = tgt if tgt.startswith("/") else os.path.normpath(os.path.join(base, tgt))
            return inroot(rootfs, tgt + "/" + "/".join(parts[idx + 1:]), depth + 1)
        cur = nxt
    return cur


def copy_into(src, dst_host, dst_is_dir):
    if os.path.isdir(src) and not os.path.islink(src):
        os.makedirs(dst_host, exist_ok=True)
        os.chmod(dst_host, os.stat(src).st_mode & 0o7777)  # COPY keeps a context directory's mode (0775)
        for name in os.listdir(src):
            s, d = os.path.join(src, name), os.path.join(dst_host, name)
            if os.path.isdir(s) and not os.path.islink(s):
                copy_into(s, d, True)
            else:
                if os.path.lexists(d) and not os.path.isdir(d):
                    os.unlink(d)
                shutil.copy2(s, d, follow_symlinks=False)
    else:
        if dst_is_dir:
            os.makedirs(dst_host, exist_ok=True)
            dst_host = os.path.join(dst_host, os.path.basename(src))
        else:
            os.makedirs(os.path.dirname(dst_host), exist_ok=True)
        if os.path.lexists(dst_host) and not os.path.isdir(dst_host):
            os.unlink(dst_host)
        shutil.copy2(src, dst_host, follow_symlinks=False)


def split_kv(rest):
    """ENV K=V K2="V 2"  |  ENV K V"""
    toks = shlex.split(rest, posix=True)
    if toks and "=" not in toks[0]:
        return [(toks[0], rest.split(None, 1)[1] if len(rest.split(None, 1)) > 1 else "")]
    return [tuple(t.split("=", 1)) for t in toks if "=" in t]


def sub_vars(s, env):
    # Docker semantics: ${VAR} / $VAR from the image's and earlier ENV/ARG values, unset ones expand to ""
    return re.sub(r"\$\{(\w+)\}|\$(\w+)", lambda m: env.get(m.group(1) or m.group(2), ""), s)


def image_env(rootfs):
    """Image ENV from apptainer's docker2singularity env file, plus the Dockerfile replay ENV."""
    env = {}
    envd = env_dir(rootfs)
    for fn in sorted(glob.glob(os.path.join(envd, "10-docker2singularity.sh"))) + \
            [os.path.join(envd, "91-dockerfile-replay.sh")]:
        try:
            for line in open(fn):
                m = re.match(r'\s*export\s+(\w+)=(.*)$', line.strip())
                if m:
                    v = shlex.split(m.group(2))
                    env[m.group(1)] = v[0] if v else ""
        except OSError:
            pass
    env.setdefault("PATH", "/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin")
    env["HOME"] = "/root"
    return env


def materialize_context(ctxdir, build_context, umask=0o022):
    """build_context: {relative path: base64, or {"data": base64, "mode": file mode}}. Refuses paths that escape
    ctxdir. Files get their given mode, else 0666, and directories 0777, less `umask` (sbxd.CONTEXT_UMASK); COPY keeps
    them. A mode comes with contexts the Daytona SDK uploaded as tars (an executable script stays executable, as with
    docker build)."""
    os.makedirs(ctxdir, exist_ok=True)
    root = os.path.realpath(ctxdir)
    for rel, data in (build_context or {}).items():
        p = os.path.realpath(os.path.join(ctxdir, rel))
        if not (p == root or p.startswith(root + os.sep)):
            raise ValueError("build_context path escapes the context dir: %s" % rel)
        d = os.path.dirname(p)
        os.makedirs(d, exist_ok=True)
        while d != root and d.startswith(root + os.sep):
            os.chmod(d, 0o777 & ~umask)
            d = os.path.dirname(d)
        mode = 0o666
        if isinstance(data, dict):
            data, mode = data["data"], int(data.get("mode", 0o666)) & 0o777
        with open(p, "wb") as f:
            f.write(base64.b64decode(data))
        os.chmod(p, mode & ~umask)


# ---------------------------------------------------------------- tar helpers

def tar_name(name):
    """A tar member's path without its leading "./" or "/" (and never stripping the dot of a dotfile)."""
    while name.startswith("./"):
        name = name[2:]
    return name.lstrip("/").rstrip("/")


# ---------------------------------------------------------------- registry pull (no Apptainer)

# RHEL's Python 3.9 tarfile defaults to the "tar" extraction filter, which clears setuid/setgid/sticky and
# group/other-write bits on every extracted file; paths are kept inside the rootfs here (inroot), so extract unfiltered.
import tarfile as _tarfile
EXTRACT_UNFILTERED = {"filter": _tarfile.fully_trusted_filter} if hasattr(_tarfile, "fully_trusted_filter") else {}

class _Hashing:
    """File-like wrapper that sha256-hashes what is read through it."""

    def __init__(self, f):
        self.f, self.h, self.n = f, hashlib.sha256(), 0

    def read(self, n=-1):
        b = self.f.read(n)
        self.h.update(b)
        self.n += len(b)
        return b


def _registry_session(registry, repo):
    headers = {"Accept": ", ".join([
        "application/vnd.oci.image.index.v1+json", "application/vnd.docker.distribution.manifest.list.v2+json",
        "application/vnd.oci.image.manifest.v1+json", "application/vnd.docker.distribution.manifest.v2+json"])}

    def open_url(url, timeout=60):
        req = urllib.request.Request(url, headers=headers)
        try:
            return urllib.request.urlopen(req, timeout=timeout)
        except urllib.error.HTTPError as e:
            # 401: no token yet, or the one we hold expired (Docker Hub's last 300 s, and a multi-GB image takes
            # longer than that to pull): get a new one and retry once
            if e.code != 401:
                raise
            params = dict(re.findall(r'(\w+)="([^"]*)"', e.headers.get("WWW-Authenticate", "")))
            q = "service=%s&scope=%s" % (params.get("service", ""), params.get("scope", "repository:%s:pull" % repo))
            auth = {}
            if DOCKERHUB_AUTH and registry == "registry-1.docker.io":
                auth["Authorization"] = "Basic " + base64.b64encode(DOCKERHUB_AUTH.encode()).decode()
            tok = json.loads(_get(params["realm"] + "?" + q, auth)[0])
            headers["Authorization"] = "Bearer " + (tok.get("token") or tok.get("access_token"))
            return urllib.request.urlopen(urllib.request.Request(url, headers=headers), timeout=timeout)
    return open_url


def _extract_layer(fileobj, dest, owners, dirs):
    """Apply one layer tar stream to dest. Whiteouts delete, an opaque marker clears what lower layers put in its
    directory; every parent path is resolved inside dest (inroot), so a symlink in the image never sends a write
    outside it; device nodes are skipped (runsc gives each sandbox its own /dev); owners are recorded, not applied."""
    import tarfile

    class Tar(tarfile.TarFile):
        def chown(self, tarinfo, targetpath, numeric_owner):
            pass

        def makedev(self, tarinfo, targetpath):
            pass
    this_layer = set()
    with Tar.open(fileobj=fileobj, mode="r|*") as tf:
        for m in tf:
            name = tar_name(m.name)
            if not name:
                continue
            parent, base = os.path.dirname(name), os.path.basename(name)
            pdir = inroot(dest, "/" + parent) if parent else dest
            if base == ".wh..wh..opq":
                if os.path.isdir(pdir):
                    for child in os.listdir(pdir):
                        img = "/" + os.path.join(parent, child)
                        if img not in this_layer:
                            _remove(os.path.join(pdir, child))
                            for k in [k for k in owners if k == img or k.startswith(img + "/")]:
                                del owners[k]
                continue
            if base.startswith(".wh."):
                img = "/" + os.path.join(parent, base[4:])
                _remove(os.path.join(pdir, base[4:]))
                for k in [k for k in owners if k == img or k.startswith(img + "/")]:
                    del owners[k]
                continue
            img = "/" + name
            this_layer.add(img)
            if m.ischr() or m.isblk() or m.isfifo():
                continue
            os.makedirs(pdir, exist_ok=True)
            target = os.path.join(pdir, base)
            if os.path.lexists(target) and not (m.isdir() and os.path.isdir(target) and not os.path.islink(target)):
                _remove(target)
            if (m.uid, m.gid) != (0, 0) or (m.mode & 0o7000 and not m.issym()):
                owners[img] = (m.uid, m.gid, m.mode & 0o7777)
            else:
                owners.pop(img, None)
            if m.isdir():
                os.makedirs(target, exist_ok=True)
                dirs[target] = (m.mode, m.mtime)
                continue
            m.name = os.path.relpath(target, dest)
            if m.islnk():
                m.linkname = os.path.relpath(inroot(dest, "/" + tar_name(m.linkname)), dest)
            tf.extract(m, dest, numeric_owner=True, **EXTRACT_UNFILTERED)


def _remove(p):
    if os.path.isdir(p) and not os.path.islink(p):
        subprocess.run(["chmod", "-R", "u+rwX", p], stderr=subprocess.DEVNULL)
        shutil.rmtree(p, ignore_errors=True)
    elif os.path.lexists(p):
        os.unlink(p)


# A pull that fails on the network (a reset or broken connection, a timeout, a truncated stream, a 429 or 5xx) is
# tried again from scratch after each of these pauses, from the same source, before the next source is tried: a large
# image's layers stream for minutes, and one dropped connection used to fail the build, which sbxd then keeps failing
# for 10 minutes (sbxd.build_image). A 404, a digest mismatch, an unsupported layer or a full disk fails at once.
PULL_RETRY_SECS = (5, 20)


def transient(e):
    """Whether a pull error is worth retrying (see PULL_RETRY_SECS)."""
    if isinstance(e, urllib.error.HTTPError):
        return e.code in (408, 425, 429, 500, 502, 503, 504)
    if isinstance(e, OSError):  # URLError, ConnectionError (BrokenPipeError, ConnectionResetError), TimeoutError, SSLError
        return e.errno not in (errno.ENOSPC, errno.EDQUOT, errno.EROFS)
    return isinstance(e, (http.client.HTTPException, EOFError, tarfile.ReadError))  # cut off mid-response or mid-layer


def pull_image(ref, dest, blog):
    """Pull `ref` (docker://-style reference) into the directory `dest`, from each source of pull_uris in turn, each
    tried again after a network failure (PULL_RETRY_SECS).
    -> {"rc", "secs", "uri", "out", "config" (OCI config object), "owners" {path: (uid, gid, mode)} for entries not
    owned by root:root or carrying setuid/setgid/sticky bits (a chown replay clears those, so the mode is restored)}.
    The image's ENV goes to env_dir(dest)/10-docker2singularity.sh, which image_env reads."""
    t0 = time.time()
    err = ""
    for uri in pull_uris(ref):
        for pause in PULL_RETRY_SECS + (None,):
            r = _pull_from(uri, dest, blog)
            if r["rc"] == 0:
                r["secs"] = round(time.time() - t0, 2)
                return r
            e = r["error"]
            err += "%s: %r\n" % (uri, e)
            if pause is None or not transient(e):
                break
            with open(blog, "ab") as f:
                f.write(("retrying in %d s\n" % pause).encode())
            time.sleep(pause)
    return {"rc": 1, "secs": round(time.time() - t0, 2), "uri": None, "out": err[-1500:], "config": {}, "owners": {}}


def _pull_from(uri, dest, blog):
    """One attempt at pulling `uri` into `dest`: pull_image's result with rc 0, or {"rc": 1, "error": the exception}."""
    ref2 = uri[len("docker://"):]
    registry, repo, ref_part = _split_ref(ref2)
    with open(blog, "ab") as f:
        f.write(("\n### pull %s\n" % uri).encode())
    try:
        open_url = _registry_session(registry, repo)
        man = json.loads(open_url("https://%s/v2/%s/manifests/%s" % (registry, repo, ref_part)).read())
        if "manifests" in man:
            pick = [x for x in man["manifests"] if x.get("platform", {}).get("os") == "linux"
                    and x.get("platform", {}).get("architecture") == ARCH] or man["manifests"]
            man = json.loads(open_url("https://%s/v2/%s/manifests/%s" % (registry, repo, pick[0]["digest"])).read())
        cfg = json.loads(open_url("https://%s/v2/%s/blobs/%s" % (registry, repo, man["config"]["digest"])).read())
        if os.path.exists(dest):
            _remove(dest)
        os.makedirs(dest)
        os.chmod(dest, 0o755)
        owners, dirs = {}, {}
        for layer in man["layers"]:
            if "zstd" in layer.get("mediaType", ""):
                raise ValueError("zstd layers are not supported")
            resp = open_url("https://%s/v2/%s/blobs/%s" % (registry, repo, layer["digest"]), timeout=600)
            hf = _Hashing(resp)
            _extract_layer(hf, dest, owners, dirs)
            while hf.read(1 << 20):  # the rest of the stream (tar padding) so the digest covers the whole blob
                pass
            if "sha256:" + hf.h.hexdigest() != layer["digest"]:
                raise ValueError("layer %s digest mismatch" % layer["digest"][:19])
        for d, (mode, mtime) in sorted(dirs.items(), key=lambda x: -x[0].count("/")):
            if os.path.isdir(d):
                os.chmod(d, mode)
                os.utime(d, (mtime, mtime))
        envd = env_dir(dest)
        os.makedirs(envd, exist_ok=True)
        with open(os.path.join(envd, "10-docker2singularity.sh"), "w") as f:
            for kv in (cfg.get("config") or {}).get("Env") or []:
                k, _, v = kv.partition("=")
                f.write("export %s=%s\n" % (k, shlex.quote(v)))
        with open(blog, "ab") as f:
            f.write(("pulled %d layers, %d non-root entries\n" % (len(man["layers"]), len(owners))).encode())
        return {"rc": 0, "uri": uri, "out": "",
                "config": cfg.get("config") or {}, "owners": {k: v for k, v in owners.items() if k != "/"}}
    except Exception as e:
        with open(blog, "ab") as f:
            f.write(("pull failed: %r\n" % e).encode())
        return {"rc": 1, "error": e}
