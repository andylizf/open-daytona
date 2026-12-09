#!/bin/bash
# Build the runsc that sbxd/install_runsc.sh installs by default: gVisor at release-20261123.0-134 (a commit on its `go`
# branch, a plain Go module with generated files checked in, built with `go build`, no Bazel; the first one whose
# nvproxy supports NVIDIA driver 620.70.10, google/gvisor#17979, so GPU sandboxes run on such nodes) plus six patches:
# patches/devpts-isig-pending-line.patch, the fix proposed upstream as https://github.com/gvisor/gvisor/pull/18062;
# patches/cow-break-page-granular.patch, which copies only the written pages on a copy-on-write break, as Linux does
# (upstream copies the 2 MiB around them, so forked workers hold far more memory than under Linux);
# patches/recycle-small-waste.patch, which lets allocations of up to 2 MiB (an anonymous page fault's unit) reuse
# recently freed pages instead of having them decommitted and faulted in again (docs/design.md, "Memory", for both);
# patches/read-through-host-mapping.patch, which serves repeated reads of a file on a read-only mount (an image's root
# filesystem) by copying from the sentry's mapping of its host file descriptor instead of a host read per call
# (docs/design.md, "File reads"); patches/memory-admission.patch, which holds a sandbox's gVisor memory files to
# --memory-admission-limit inside the sentry (a page that does not fit is not handed out, and the sentry SIGKILLs the
# largest process before the allocator runs on; docs/design.md, "Memory"); and patches/segv-maperr-unmapped.patch, upstream's
# https://github.com/gvisor/gvisor/pull/17866, which reports a fault on an unmapped address as SEGV_MAPERR on every
# platform (upstream's kvm platform raises SEGV_ACCERR for a write or instruction fetch there, and valgrind kills every
# program it runs; docs/design.md, "Platform").
#
# Output: dist/runsc-<label>-<arch>.tar.gz holding runsc and gvisor-bin/ in the layout of gVisor's own release tarball:
# runsc and its Go sidecars (gvisor_sentry, which carries the patches, runsc-netgofer, runsc-metric-server,
# checkpointgofer) built here, and the C sidecars taken unchanged from the upstream release tarball for that arch
# (checked against its published sha512). Two builds from the same inputs give the same binaries.
#
# linux/amd64 only. The go branch ships the systrap stub's seccomp program precompiled for amd64
# (pkg/sentry/platform/systrap/stubfilter_precompiled.go), and an arm64 build from it panics at sandbox start ("cannot
# render precompiled seccomp program systrap_sysmsg_thread: called with inconsistent vars"); an arm64 build needs that
# file regenerated, which this script does not do.
#
# usage: scripts/build_runsc_patched.sh [amd64]
#   needs: git, Go 1.21+ (it fetches go1.27.3 itself), curl, sha256sum/sha512sum, network access
#   work dir: ./tmp/runsc-build (the gVisor checkout, about 300 MB; reused across runs)
set -euo pipefail
export LC_ALL=C   # FILES.sha256 lists gvisor-bin/* in glob order, which follows the locale's collation
arch=${1:-amd64}
case "$arch" in amd64) upstream_arch=x86_64 ;; *) echo "only amd64 is supported (see the header)" >&2; exit 2 ;; esac
root=$(cd "$(dirname "$0")/.." && pwd)
commit=b8e4d17f2136ca8aa03b9d60edd670ca0dd70942   # go branch: "Merge release-20261123.0-134-gfa2056c7b (automated)"
release=20261123.0                                  # the upstream release whose C sidecars ship alongside
# Not in release format (release-YYYYMMDD.N) on purpose: with a release-format label runsc requires every sidecar in
# gvisor-bin/ to carry the same label and may download missing ones, which would reject the upstream C sidecars.
label=release-20261123.0-134-devpts-isig1-cow1-recyc2-mapr1-segv1-admit2
patches="devpts-isig-pending-line.patch:d304bc40edd3fb89b61da8aa3e93bbf522dddcd7d417a1a1d535ba869a976f8f
cow-break-page-granular.patch:a66bb575a5fe1f43ca80c673b6b796091a6fc4a8a5d5447a35dd7f4818a98933
recycle-small-waste.patch:149b164a98f9352ea65f74f80a17c8f91adf3fcddf4a22cb6e11da230f743d6c
read-through-host-mapping.patch:6d6a962688b6130b305ae89963f9a83047315f552cb4f229ae67291194ccf83e
segv-maperr-unmapped.patch:63da74ab7e0d9413134a1bc86cc0c66ff5fd26de0dbe112494b9537dfbe104f4
memory-admission.patch:787165657307cd678311dd0c04c5f7367c0373799510d5ad7ca3967d41a2b712"   # segv: carried until gvisor/gvisor#17866 merges
work=$root/tmp/runsc-build
src=$work/gvisor
stage=$work/stage-$arch
dist=$root/dist

for p in $patches; do echo "${p#*:}  $root/patches/${p%%:*}" | sha256sum -c -; done
mkdir -p "$work" "$dist"
if [ ! -d "$src/.git" ]; then
  git init -q "$src"
  git -C "$src" remote add origin https://github.com/google/gvisor.git
fi
git -C "$src" cat-file -e "$commit^{commit}" 2>/dev/null || git -C "$src" fetch -q --depth 1 origin "$commit"
git -C "$src" checkout -q --detach "$commit"
git -C "$src" reset -q --hard "$commit"
git -C "$src" clean -q -fdx
for p in $patches; do git -C "$src" apply "$root/patches/${p%%:*}"; done

rm -rf "$stage"; mkdir -p "$stage/gvisor-bin"
# the C sidecars, from the upstream release tarball for this arch
up=$work/gvisor-$release-$upstream_arch.tar.bz2
url=https://storage.googleapis.com/gvisor/releases/release/$release/$upstream_arch
if [ ! -f "$up" ]; then
  curl -fsSL -o "$up.tmp" "$url/gvisor.tar.bz2"
  mv "$up.tmp" "$up"
fi
want=$(curl -fsSL "$url/gvisor.tar.bz2.sha512" | cut -d' ' -f1)
echo "$want  $up" | sha512sum -c -
tar -xjf "$up" -C "$stage" gvisor-bin
rm -f "$stage"/gvisor-bin/{gvisor_sentry,runsc-netgofer,runsc-metric-server,checkpointgofer}

# the patches' own Go tests (recycle-small-waste, read-through-host-mapping and memory-admission carry some), run
# where they can: on a Linux host
if [ "$(uname -s)" = Linux ]; then
  (cd "$src" && GOTOOLCHAIN=go1.27.3 CGO_ENABLED=0 GOFLAGS=-buildvcs=false go test -count=1 ./pkg/sentry/pgalloc/ ./pkg/sentry/fsutil/ ./pkg/sentry/mm/ ./pkg/sentry/kernel/)
fi
export GOTOOLCHAIN=go1.27.3 GOOS=linux GOARCH=$arch CGO_ENABLED=0 GOFLAGS=-buildvcs=false
ld="-s -w -X gvisor.dev/gvisor/runsc/version.version=$label"
(
  cd "$src"
  go build -trimpath -ldflags "$ld" -o "$stage/runsc" ./runsc
  go build -trimpath -ldflags "$ld" -o "$stage/gvisor-bin/gvisor_sentry" ./runsc/cmd/sentry
  go build -trimpath -ldflags "$ld" -o "$stage/gvisor-bin/runsc-netgofer" ./runsc/cmd/netgofer
  go build -trimpath -ldflags "$ld" -o "$stage/gvisor-bin/runsc-metric-server" ./runsc/cmd/metricserver
  go build -trimpath -ldflags "$ld" -o "$stage/gvisor-bin/checkpointgofer" ./runsc/checkpointgofer
)
chmod 755 "$stage/runsc" "$stage/gvisor-bin" "$stage"/gvisor-bin/*
(cd "$stage" && sha256sum runsc gvisor-bin/* > FILES.sha256)
chmod 644 "$stage/FILES.sha256"   # modes set here, not left to the builder's umask
out=$dist/runsc-$label-$arch.tar.gz
# a reproducible tarball: sorted entries, owner root, permission bits only, fixed mtimes, no extended attributes
# (macOS tar would add com.apple.* headers and the builder's user name)
python3 - "$stage" "$out" <<'PY'
import gzip, os, sys, tarfile
stage, out = sys.argv[1], sys.argv[2]
names = ["runsc", "gvisor-bin"] + ["gvisor-bin/" + f for f in sorted(os.listdir(os.path.join(stage, "gvisor-bin")))]
names.append("FILES.sha256")
with open(out, "wb") as raw, gzip.GzipFile(fileobj=raw, mode="wb", mtime=0, filename="") as gz, \
        tarfile.open(fileobj=gz, mode="w", format=tarfile.PAX_FORMAT) as tf:
    for name in names:
        ti = tf.gettarinfo(os.path.join(stage, name), arcname=name)
        ti.mode &= 0o777  # no setgid a parent directory passed down (as on GPFS), so every host builds the same bytes
        ti.uid = ti.gid = 0
        ti.uname = ti.gname = "root"
        ti.mtime = 1794787200  # 2026-11-16 00:00 UTC, the upstream release date
        ti.pax_headers = {}
        if ti.isreg():
            with open(os.path.join(stage, name), "rb") as f:
                tf.addfile(ti, f)
        else:
            tf.addfile(ti)
PY
echo "built $out"
cat "$stage/FILES.sha256"
sha256sum "$out"
