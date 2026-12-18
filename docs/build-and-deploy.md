# Build and deploy

stbuffer is a single static binary. It needs nothing installed on the machine it
runs on, and no particular privileges. Download it, or build it on any computer with Go and
copy it over.

- [Download](#download)
- [Build](#build)
- [Build for another machine](#build-for-another-machine)
- [Run](#run)
- [Run as a service on Linux](#run-as-a-service-on-linux)
- [Upgrade and back up](#upgrade-and-back-up)
- [Run the tests](#run-the-tests)

## Download

The [releases page](https://github.com/alpacagh/syncthing-buffer/releases/latest) has an archive for each
system:

| Archive | `uname -m` | For example |
|---|---|---|
| `linux-amd64` | `x86_64` | most servers, mini PCs, NAS boxes with an Intel or AMD CPU |
| `linux-arm64` | `aarch64` | ARM servers, Raspberry Pi 3 and newer with a 64-bit system |
| `linux-armv7` | `armv7l` | Raspberry Pi 2, or newer ones with a 32-bit system |
| `linux-armv6` | `armv6l` | Raspberry Pi 1 and Zero |
| `macos-arm64` | `arm64` | Macs with an Apple chip |
| `macos-amd64` | `x86_64` | Macs with an Intel CPU |

```sh
tar xzf stbuffer-*.tar.gz
./stbuffer-*/stbuffer -version
```

`SHA256SUMS` has the checksums. The macOS programs are not signed by Apple. If macOS refuses to open one that
you downloaded with a browser, allow it with `xattr -d com.apple.quarantine stbuffer`.

With Go installed, `go install github.com/alpacagh/syncthing-buffer/cmd/stbuffer@latest` works as well.

## Build

You need **Go 1.26.2 or newer**. An older Go (1.21+) downloads the right version by
itself, unless `GOTOOLCHAIN` is set to `local`.

```sh
bash build.sh        # -> bin/stbuffer, for this machine
```

## Build for another machine

Go cross-compiles without extra tools, so there is no need to build on the
server:

```sh
bash build.sh linux amd64    # -> bin/stbuffer-linux-amd64
```

| `uname -m` on the server | Build with | For example |
|---|---|---|
| `x86_64` | `linux amd64` | most servers, mini PCs, NAS boxes with an Intel or AMD CPU |
| `aarch64` | `linux arm64` | ARM servers, Raspberry Pi 3 and newer with a 64-bit system |
| `armv7l` | `linux armv7` | Raspberry Pi 2, or newer ones with a 32-bit system |
| `armv6l` | `linux armv6` | Raspberry Pi 1 and Zero |

For anything else, set Go's own variables: `GOOS=freebsd GOARCH=amd64 bash build.sh`
writes `bin/stbuffer` for that system.

**Example: a Raspberry Pi 2.** It has 1 GB of memory and a slow CPU, so building on
it takes long, while a cross-build takes seconds:

```sh
bash build.sh linux armv7
scp bin/stbuffer-linux-armv7 pi@buffer.local:stbuffer
ssh pi@buffer.local ./stbuffer -version
```

If you must build on a small machine, `GOFLAGS=-p=1 bash build.sh` keeps memory use
low.

## Run

```sh
./stbuffer -home ~/.stbuffer
```

Then open `http://<address of the machine>:8390`.

| Flag | Default | Meaning |
|---|---|---|
| `-home` | `~/.stbuffer` | directory for the device's identity, settings and state |
| `-gui` | `0.0.0.0:8390` | address of the web page |
| `-debug` | off | verbose log |
| `-device-id` | | print the device ID and exit |
| `-version` | | print the version and exit |

Everything else is set on the web page. The log goes to standard error.

**Network:**

- **22000/tcp** must be reachable from the source. This is Syncthing's port; you can
  change it on the page if stock Syncthing runs on the same machine.
- **8390/tcp** is the web page. It has **no password**. Keep it inside your
  network, never forward it, or bind it to one address: `-gui 192.168.1.50:8390`.
  With `-gui 127.0.0.1:8390` you can reach it through SSH only:
  `ssh -L 8390:127.0.0.1:8390 buffer.local`.
- The buffer itself connects to the sink, so the sink's Syncthing port must be
  reachable from it.

## Run as a service on Linux

For any distribution with systemd. The example uses its own user and these paths:

| Path | Content |
|---|---|
| `/usr/local/bin/stbuffer` | the program |
| `/var/lib/stbuffer` | identity, settings, state; created by systemd |
| `/srv/stbuffer` | spool directories, on a disk with room for the quota |

1. Copy the binary for the server's architecture (here one you built; a downloaded one is called just
   `stbuffer`) and
   [`deploy/stbuffer.service`](../deploy/stbuffer.service) to the server:

   ```sh
   scp bin/stbuffer-linux-amd64 deploy/stbuffer.service buffer.local:
   ```

2. On the server:

   ```sh
   sudo useradd --system --no-create-home --shell /usr/sbin/nologin stbuffer
   sudo install -m 755 stbuffer-linux-amd64 /usr/local/bin/stbuffer
   sudo install -d -o stbuffer -g stbuffer /srv/stbuffer
   sudo install -m 644 stbuffer.service /etc/systemd/system/
   sudo systemctl daemon-reload
   sudo systemctl enable --now stbuffer
   ```

3. Check it:

   ```sh
   systemctl status stbuffer
   journalctl -u stbuffer -f
   ```

When you add a share on the page, use a spool directory below `/srv/stbuffer`, such
as `/srv/stbuffer/camera`. Elsewhere the `stbuffer` user may not be allowed to write.

If the spool is on a separate disk that is mounted late or may be missing, add
`RequiresMountsFor=/srv/stbuffer` to the `[Unit]` section. Otherwise stbuffer could
start before the disk is there.

**On a Raspberry Pi** this is the same, with the `armv7` or `arm64` binary. Use a
proper power supply, and preferably a USB disk for the spool: every photo is
written to it once, which wears out an SD card.

Next: [set up the source, the sink and the share](getting-started.md).

## Upgrade and back up

Copy the new binary over and restart:

```sh
sudo install -m 755 stbuffer-linux-amd64 /usr/local/bin/stbuffer
sudo systemctl restart stbuffer
```

Buffered files and settings are kept. A file being downloaded at that moment
starts again.

The home directory holds:

| File | Content | If it is lost |
|---|---|---|
| `cert.pem`, `key.pem` | the device's identity | it gets a new device ID, which you have to add on the source and the sinks again |
| `config.json` | settings | set it up again |
| `state.db` | what the peers have and what is in the spool | **the spool is emptied**, see [Product details](product-details.md#restarts-and-lost-data) |

Back up the first three. A copy of `state.db` is only useful together with the
spool from the same moment, taken while stbuffer is stopped.

## Run the tests

```sh
bash build.sh test         # vet and unit tests
bash build.sh smoke        # end to end: source, buffer and sink on this machine
bash build.sh direct       # the source and the sink are also linked directly, about 2 min
bash build.sh multisink    # two sinks, about 2.5 min; CONFIRM=1 tests that setting
bash build.sh large        # joins a folder of 20,000 files, about 3 min
bash build.sh stuck        # files deleted on the source too early, about 2.5 min
bash build.sh mirror       # a sink that follows the source's deletes, about 1.5 min
bash build.sh robust       # unreadable and lost files, full indexes, about 2 min
bash build.sh all          # the six above but large, side by side, about 2.5 min
```

All but the first run real Syncthing nodes and need `syncthing` v2, `jq` and `curl`
(`brew install syncthing jq`). They use their own directories and the ports
18381–18390 and 23001–23004, never your own Syncthing; `PORTS=n` moves them all by
10·n, and `all` gives each suite its own n. The tests shorten stbuffer's own waits
(grace periods, retries, re-checks) to a quarter with `STBUFFER_TIME_SCALE=0.25`;
set it to 1 to run them with the real ones. `all` prints how long each suite took
and keeps their output, each line marked with the second it came. What they check is listed in
[Syncthing experiments](syncthing-experiments.md#tests-of-stbuffer-itself).

A benchmark with the indexes of 50,000 photos:
`SCALE_FILES=50000 go test ./internal/engine -run LargeIndex -v`.

[`test/integration/pi-lab.sh`](../test/integration/pi-lab.sh) starts a test source and
sink on your computer for a buffer that runs on another machine.
