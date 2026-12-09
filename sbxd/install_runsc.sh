#!/bin/bash
# Install gVisor (runsc and its helpers in gvisor-bin/) and a static busybox for the image builder into <dest>/bin
# (default: the repository root).
#
# By default on x86_64, runsc comes from this repository's GitHub release: gVisor at release-20261123.0-134 (the first
# commit whose nvproxy supports NVIDIA driver 620.70.10, so GPU sandboxes run on such nodes) plus six patches:
# the devpts fix proposed upstream as https://github.com/gvisor/gvisor/pull/18062 (without it, C-c written to a terminal
# can raise no SIGINT; docs/known-gaps.md), patches/cow-break-page-granular.patch (without it, forked workers hold
# several times the memory they hold under Linux), patches/recycle-small-waste.patch (without it, a program that
# maps and unmaps a few pages in a loop gets them decommitted and faulted in again every time, and processes that
# grow and shrink their heaps quickly can free pages faster than gVisor decommits them, so the sandbox's memory
# climbs far past what they hold; docs/design.md, "Memory", for both), patches/read-through-host-mapping.patch (without
# it, every read of an image file costs a host system call; docs/design.md, "File reads"),
# patches/segv-maperr-unmapped.patch, upstream's https://github.com/gvisor/gvisor/pull/17866, carried until it merges
# (without it, under --platform kvm a write or jump to an unmapped address raises SEGV_ACCERR instead of SEGV_MAPERR,
# and valgrind kills every program at start; docs/design.md, "Platform") and patches/memory-admission.patch (the
# sentry itself holds a sandbox's memory to --memory-admission-limit, which sbxd passes; without it, a process that
# fills memory in one large system call can end before the polled limit's kill; docs/design.md, "Memory").
# scripts/build_runsc_patched.sh rebuilds it
# byte for byte; the tarball's sha256 is pinned below and every file in it is checked against the FILES.sha256 it
# carries. --upstream (or SBX_RUNSC_UPSTREAM=1) installs gVisor's own release from its bucket instead, checked against
# its sha512 file. There is no patched aarch64 build (see scripts/build_runsc_patched.sh), so aarch64 always gets
# upstream.
#
# busybox: x86_64 gets busybox.net's static build (pinned sha256); on other architectures give BUSYBOX_URL and
# BUSYBOX_SHA256, or BUSYBOX_PATH (a static busybox already on disk, e.g. from a busybox-static package).
#
# usage: install_runsc.sh [--upstream] [dest dir]
#   env: SBX_RUNSC_UPSTREAM=1, GVISOR_RELEASE (upstream only, default 20261207.1), BUSYBOX_URL + BUSYBOX_SHA256,
#        BUSYBOX_PATH
set -euo pipefail
UPSTREAM=${SBX_RUNSC_UPSTREAM:-}
if [ "${1:-}" = --upstream ]; then UPSTREAM=1; shift; fi
DEST=${1:-$(cd "$(dirname "$0")/.." && pwd)}/bin
ARCH=$(uname -m)
case "$ARCH" in
  x86_64) ;;
  aarch64)
    if [ -z "$UPSTREAM" ]; then
      echo "no patched runsc for aarch64: installing upstream gVisor (the C-c gap in docs/known-gaps.md applies)" >&2
      UPSTREAM=1
    fi ;;
  *) echo "gVisor ships x86_64 and aarch64 only (got $ARCH)" >&2; exit 1 ;;
esac
LABEL=release-20261123.0-134-devpts-isig1-cow1-recyc2-mapr1-segv1-admit2
PATCHED_URL=https://github.com/andylizf/open-daytona/releases/download/runsc-20261123.0-134-devpts-isig1-cow1-recyc2-mapr1-segv1-admit2/runsc-$LABEL-amd64.tar.gz
PATCHED_SHA256=437a2e63bc335e6972e7677f98816d2b727e29e34ac4c09525767c0a7d3b2da7
if [ "$ARCH" = x86_64 ]; then
  BUSYBOX_URL=${BUSYBOX_URL:-https://busybox.net/downloads/binaries/1.35.0-x86_64-linux-musl/busybox}
  BUSYBOX_SHA256=${BUSYBOX_SHA256:-6e123e7f3202a8c1e9b1f94d8941580a25135382b99e8d3e34fb858bba311348}
elif [ -z "${BUSYBOX_PATH:-}" ] && { [ -z "${BUSYBOX_URL:-}" ] || [ -z "${BUSYBOX_SHA256:-}" ]; }; then
  echo "on $ARCH set BUSYBOX_PATH, or BUSYBOX_URL and BUSYBOX_SHA256, to a static busybox" >&2; exit 1
fi
mkdir -p "$DEST/tools"
tmp=$(mktemp -d "$DEST/.install.XXXXXX")
trap 'rm -rf "$tmp"' EXIT
cd "$tmp"
if [ -n "$UPSTREAM" ]; then
  REL=${GVISOR_RELEASE:-20261207.1}
  URL=https://storage.googleapis.com/gvisor/releases/release/$REL/$ARCH
  curl -fsSL -o gvisor.tar.bz2 "$URL/gvisor.tar.bz2"
  curl -fsSL -o gvisor.tar.bz2.sha512 "$URL/gvisor.tar.bz2.sha512"
  sha512sum -c gvisor.tar.bz2.sha512
  tar xjf gvisor.tar.bz2
else
  curl -fsSL -o runsc.tar.gz "$PATCHED_URL"
  echo "$PATCHED_SHA256  runsc.tar.gz" | sha256sum -c -
  tar xzf runsc.tar.gz
  sha256sum -c --quiet FILES.sha256
fi
rm -rf "$DEST/gvisor-bin"
mv runsc "$DEST/runsc"
mv gvisor-bin "$DEST/gvisor-bin"
if [ -n "${BUSYBOX_PATH:-}" ]; then
  cp "$BUSYBOX_PATH" busybox
else
  curl -fsSL -o busybox "$BUSYBOX_URL"
  echo "$BUSYBOX_SHA256  busybox" | sha256sum -c -
fi
mv busybox "$DEST/tools/busybox"
chmod 755 "$DEST/runsc" "$DEST"/gvisor-bin/* "$DEST/tools/busybox"
"$DEST/runsc" --version | head -1
echo "installed into $DEST"
