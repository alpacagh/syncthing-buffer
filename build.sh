#!/usr/bin/env bash
# Usage: ./build.sh [build|linux ARCH|test|smoke|direct|multisink|large|stuck|mirror|robust|all|release|clean]
#   build  for this machine -> bin/stbuffer
#   linux  cross-compile for a Linux machine -> bin/stbuffer-linux-ARCH
#          ARCH: amd64, arm64, armv7 (such as a Raspberry Pi 2), armv6
#   test   go vet + go test
#   smoke  end-to-end test against stock Syncthing (needs syncthing + jq in PATH)
#   direct same, with the source and the sink also linked directly (about 2 min)
#   multisink same, with two sinks (about 2.5 min; CONFIRM=1 to test that setting)
#   large  same, joining a folder of 20000 files the sink already has (about 3 min)
#   stuck  same, files deleted on the source before they are delivered (about 2.5 min)
#   mirror same, a sink that follows the source's deletes (about 1.5 min)
#   robust same, unreadable and lost files, full indexes (about 2 min)
#   all    the six above (not large) side by side, each on its own ports (about 2.5 min)
#   release archives for Linux and macOS of the tagged commit -> bin/release
set -euo pipefail
cd "$(dirname "$0")"
VERSION=${VERSION:-$(git describe --always --dirty 2>/dev/null || echo dev)}
LDFLAGS="-s -w -X github.com/alpacagh/syncthing-buffer/internal/engine.Version=$VERSION"
case "${1:-build}" in
  build) go build -trimpath -ldflags "$LDFLAGS" -o bin/stbuffer ./cmd/stbuffer ;;
  linux)
    case "${2:-}" in
      amd64|arm64) export GOARCH=$2 ;;
      armv6|armv7) export GOARCH=arm GOARM=${2#armv} ;;
      *) echo "usage: ./build.sh linux amd64|arm64|armv7|armv6"; exit 1 ;;
    esac
    GOOS=linux CGO_ENABLED=0 go build -trimpath -ldflags "$LDFLAGS" -o "bin/stbuffer-linux-$2" ./cmd/stbuffer ;;
  test)  go vet ./... && go test ./... ;;
  smoke) bash build.sh build && bash test/integration/smoke.sh ;;
  direct) bash build.sh build && bash test/integration/direct.sh ;;
  large) bash build.sh build && bash test/integration/large.sh ;;
  multisink) bash build.sh build && bash test/integration/multisink.sh ;;
  stuck) bash build.sh build && bash test/integration/stuck.sh ;;
  mirror) bash build.sh build && bash test/integration/mirror.sh ;;
  robust) bash build.sh build && bash test/integration/robust.sh ;;
  all) bash build.sh build && bash test/integration/all.sh ;;
  release)
    tag=$(git describe --exact-match)
    [ -z "$(git status --porcelain)" ] || { echo "there are uncommitted changes"; exit 1; }
    out=bin/release
    rm -rf "$out"; mkdir -p "$out"
    for target in linux/amd64 linux/arm64 linux/armv7 linux/armv6 darwin/arm64 darwin/amd64; do
      os=${target%/*} arch=${target#*/} goarm=
      name=stbuffer-$tag-${os/darwin/macos}-$arch
      mkdir "$out/$name"
      case $arch in armv*) goarm=${arch#armv} goarch=arm ;; *) goarch=$arch ;; esac
      GOOS=$os GOARCH=$goarch GOARM=$goarm CGO_ENABLED=0 \
        go build -trimpath -ldflags "-s -w -X github.com/alpacagh/syncthing-buffer/internal/engine.Version=$tag" -o "$out/$name/stbuffer" ./cmd/stbuffer
      cp README.md LICENSE "$out/$name/"
      [ "$os" != linux ] || cp deploy/stbuffer.service "$out/$name/"
      # The licences of what is compiled in ask to be passed on with it.
      {
        printf 'stbuffer contains the following software.\n\n===== Go standard library =====\n\n'
        goroot=$(go env GOROOT)
        cat "$goroot/LICENSE" 2>/dev/null || cat "$goroot/../LICENSE"
        GOOS=$os GOARCH=$goarch go list -deps -f '{{with .Module}}{{if not .Main}}{{.Path}} {{.Version}} {{.Dir}}{{end}}{{end}}' ./cmd/stbuffer | sort -u |
          while read -r mod ver dir; do
            for f in "$dir"/LICENSE* "$dir"/NOTICE*; do
              [ ! -f "$f" ] || { printf '\n===== %s %s: %s =====\n\n' "$mod" "$ver" "${f##*/}"; cat "$f"; }
            done
          done
      } > "$out/$name/THIRD-PARTY-LICENSES.txt"
      COPYFILE_DISABLE=1 tar -C "$out" -czf "$out/$name.tar.gz" "$name"
      rm -r "${out:?}/$name"
    done
    (cd "$out" && shasum -a 256 ./*.tar.gz | sed 's# \./# #' > SHA256SUMS && cat SHA256SUMS) ;;
  clean) rm -rf bin ;;
  *) sed -n '2,14p' "$0"; exit 1 ;;
esac
