# Product details

What stbuffer does with your files, and what the numbers on its page mean. How this
works on the protocol level is in [Syncthing integration](syncthing-integration.md).

- [Purpose and circumstances](#purpose-and-circumstances)
- [The life of a file](#the-life-of-a-file)
- [When a file is delivered](#when-a-file-is-delivered)
- [Deletes, renames and changes](#deletes-renames-and-changes)
- [Stuck files](#stuck-files)
- [Space and quota](#space-and-quota)
- [The status page](#the-status-page)
- [What a settings change does to buffered files](#what-a-settings-change-does-to-buffered-files)
- [Restarts and lost data](#restarts-and-lost-data)
- [Not supported](#not-supported)
- [Inside the program](#inside-the-program)

## Purpose and circumstances

stbuffer was made for backing up the camera folder of a phone to storage behind a
slow link. Its design follows from what is special about that:

| Circumstance | What stbuffer makes of it |
|---|---|
| The phone is at home only for a while, and the uplink is slow | It takes files at LAN speed and sends them on in its own time. A slow sink never holds up the source |
| A small box has a small disk, far smaller than the photo collection | It keeps only what the sink doesn't have yet, within a quota. A full buffer is a normal state |
| Photos are written once and hardly ever change | Every version is passed on whole. There is no merging, and no history in the buffer |
| You delete photos on the phone to make room | Deletes are not passed on, so the storage keeps everything. Delete once a file is delivered, see [below](#deletes-renames-and-changes) |
| Away from home the phone can still reach the storage directly | Files may take either path. What arrived directly is not transferred again |

*Source* means the send-only node the files come from, such as the phone. A *sink* is a
receive-only node that keeps them.

## The life of a file

```
 source announces it        downloaded and checked           a sink has it
─────────────────► PENDING ───────────────────────► CACHED ───────────────► DELIVERED
                      ▲                                │                (spool space freed)
                      └──── the source has a newer ────┘
                            version
```

| State | Meaning | In the spool |
|---|---|---|
| **Pending** | Only the source has it. It waits for its turn or for space, or is being downloaded | at most a partial file |
| **Cached** | The buffer has it completely, with every block checked, and offers it to the sinks | yes |
| **Delivered** | Enough sinks have this version or a newer one, whichever way they got it | no |

- **Order:** oldest first by modification time. If the oldest doesn't fit into the
  free space, the oldest one that fits goes first. Small files download up to 16 at a
  time, because a phone can take seconds before it starts sending each one; a new
  download starts only while those in progress are under 64 MiB together, so large
  files go one after the other.
- **A download that fails,** for example because the source can't read the file, doesn't hold
  up the others. It is tried again after 30 seconds, then 1 minute, 2 minutes and so on, up to once an hour,
  and at once if the source has a new version. The page shows how many files are failing, and the latest error.
- **Directories, symlinks and empty files** have no data to download. The buffer
  passes them on at once.
- **The direct path counts too.** If a sink gets a file directly from the source, the
  buffer doesn't download it, stops a download in progress, or drops its copy.
- **Waiting for the sink:** after the source connects, the buffer first wants to know
  what the sinks already have. It waits up to 30 seconds for a sink to connect, and
  up to 2 minutes for a connected sink to send its file list. An offline sink
  delays things by no more than that.

## When a file is delivered

With several sinks, the share's setting **A file is delivered when** decides:

| Setting | The buffer frees a file when | Choose it if |
|---|---|---|
| **any sink has it** (default) | one sink has it | the sinks are connected to each other and share the folder, so that the others get it from that one |
| **all sinks have it** | every sink has it | the sinks can't reach each other. One sink that stays offline then fills the quota |
| **2 (3, …) sinks have it** | that many have it | you want a minimum number of copies before the buffer lets go. It can't be more than the share's sinks |

A stricter setting applies to old files as well: the buffer downloads what a sink is
missing again, as long as the source still has it. With a large collection
that can be a lot of traffic.

The buffer looks for this exact file and version in the sink's own file list. It
doesn't use the percentage Syncthing shows for the sink, which stays below 100%
for good once the sink has ignored a delete.

## Deletes, renames and changes

| On the source | In the buffer | On a sink that ignores deletes |
|---|---|---|
| Deleted before the buffer has it | nothing to do, the file is gone | never arrives |
| Deleted while the buffer has it | kept and still offered to the sinks | arrives and stays, **unless the sink has heard of the delete** directly from the source, see below |
| Deleted after delivery | nothing | stays |
| Renamed | the new name is a new file | both names stay |
| Changed | the new version is downloaded and replaces the old one, which is lost if no sink had taken it yet | the new version; the old one goes to the sink's versioning |

**Delete on the source only when Pending and Cached are both 0.** A sink with a direct link to
the source may hear of the delete before it has taken the file from the buffer. It then no longer wants the
file, which is [stuck](#stuck-files).

**Pass source deletes on to sinks** is off by default. If it is on, the buffer
announces the source's deletes, and drops files that the source has deleted even if no
sink has them yet; nothing is kept as stuck then. Sinks set up as in the guide ignore those deletes anyway. Turn it
on only if a sink is meant to [mirror the source](syncthing-integration.md#sinks-that-mirror-the-source) and has no direct link to it.

## Stuck files

stbuffer speeds up a transfer. It is not where your files are safe: wait until they are on a
sink before you delete them on the source. If you delete one earlier, the sinks may not
want it any more ([why](syncthing-integration.md#a-direct-link-can-strand-deleted-files)).

A cached file counts as stuck when the source has deleted it, and every sink that lacks it

- has been connected for 10 minutes without doing anything in this share, and
- has heard of the delete. A sink tells this when it connects
  ([how](syncthing-integration.md#what-stbuffer-says-and-answers)). To ask it again, stbuffer
  closes the connection to a quiet sink once, and then at most once an hour. It is back within seconds
  to a minute, so a stuck file is cleared after about 20 minutes.

Otherwise the file stays Cached, because the sink may still take it: while the sink is offline,
or is not linked to the source, or has a problem of its own, such as a full disk.

If all sinks have applied the delete themselves, nothing has to be waited for: the
file leaves the buffer at once, unless **Keep stuck files** is on.

What happens to a stuck file that no sink has depends on the share's setting **Keep stuck files**:

| Keep stuck files | |
|---|---|
| **off** (default) | The file is dropped. The page shows how many were, until the next start or settings change; their names are in the program's log |
| **on** | The file is moved to the subdirectory `stuck` of the spool directory, under its original path and name |

For example, with the spool directory `/srv/stbuffer/camera`:

```
/srv/stbuffer/camera/stuck/DCIM/Camera/IMG_0042.jpg
/srv/stbuffer/camera/stuck/stuck.log
```

- `stuck.log` gets a line with the time and the name of each file.
- If the name is already taken, the time is added: `IMG_0042~20261216-100311.jpg`.
- Only complete files are kept. An unfinished download is always dropped.
- Kept files don't count for the quota, but they do use the disk. **Keep free on disk** still
  applies: if they fill the disk up to that limit, the buffer stops downloading until you make room.
- stbuffer never sends or deletes them. Move them where you want them, and delete the rest.
- A file you *renamed* on the source can also end up here, under its old name.

## Space and quota

Two limits apply, and the stricter one counts:

- **Quota**, per share: how much the share's spool may hold.
- **Keep free on disk**, for the whole buffer: the disk is never filled beyond this. If that is what
  holds up the next file, the page says *Waiting for disk space*. It also warns if a share's quota is
  larger than the disk allows.

The space for a file is reserved before its download starts, so the quota isn't
exceeded halfway. With several downloads at once, each has its own reservation.

**A full buffer is not an error.** Downloading stops, the rest stays Pending on the
source, and continues as soon as a sink has taken something.

**Files larger than the quota** can't pass through the buffer. They are counted as
*Too large for quota* and skipped. Only a direct connection from the source to a sink
can deliver them. Choose a quota well above your largest video.

**A large file that doesn't fit yet** is overtaken by smaller ones for at most 30 minutes. Then
nothing else is downloaded until there is room for it, and the page says so. This only holds for files that
would fit if the spool were empty, and whose download isn't failing.

## The status page

Per share:

| On the page | Meaning |
|---|---|
| **Pending** | files only the source has, with their total size. While it isn't 0, it's too early for the source to leave, or to delete files |
| **Cached** | complete in the buffer, not yet on a sink |
| **Delivered** | entries that enough sinks have. Directories count too, so it's a little more than the number of files |
| **Sent to sinks** | data sent since the last start or settings change |
| **Too large for quota** | skipped, see above |
| **Failing** | shown if there are any: Pending files whose download failed, and the latest error |
| **Making room for …** | a large file has waited for 30 minutes, see [above](#space-and-quota) |
| **Not taken by sink …** | Cached files that a sink hasn't taken, although it has been connected without doing anything for an hour. It may ignore them, be unable to store them, or have its own changed version. They stay Cached |
| **Waiting for disk space** | shown if even the smallest Pending file doesn't fit on the disk |
| **Stuck files** | shown if there are any: cached files that the source has deleted, files dropped, files kept, see [above](#stuck-files) |
| **Spool … used + … reserved** | complete files, and space set aside for the downloads in progress |
| **Fetching …** | the oldest download in progress, and how many there are if more than one |
| **Device table** | the source first, then the sinks. *Connected, but not sharing this folder* means the share is missing or paused on that device |
| **Speed, this share** | file data of this share only, averaged over 10 seconds: from the source (↓), to a sink (↑) |

Click a device's name to see its ID as a QR code. A device that tried to connect but
isn't configured is listed below the connections, with a button to add it.

For a few seconds after a start, the counters are 0 until the buffer has read its
state.

To limit speeds, use the rate limits of the source's or the sink's Syncthing for the
device `buffer`. stbuffer has none of its own. Inside a LAN, Syncthing applies its limits only
if `limitBandwidthInLan` is turned on.

### For scripts

| Request | |
|---|---|
| `GET /rest/status` | everything on the page, as JSON |
| `GET /rest/config` | the settings |
| `PUT /rest/config` | saves and applies them. Needs the header `X-Stbuffer: 1`. Name each share you leave out on purpose: `?removed=FOLDER-ID` |
| `GET /qr/?text=…` | a QR code as PNG |
| `GET /healthz` | answers `ok` while the program runs |

## What a settings change does to buffered files

Every **Save and apply** restarts all connections, and files being downloaded at
that moment start again from zero. Files that are **Cached** are treated like this:

| Change | Buffered files |
|---|---|
| Names, addresses, pause, another source | stay |
| Lower quota | stay; new downloads wait until there is room |
| **A file is delivered when** relaxed, or a sink removed | freed if enough of the remaining sinks already have them |
| **Pass source deletes on to sinks** turned on | freed if the file was already deleted on the source |
| **Keep stuck files** | stay; from then on it applies to every file that gets stuck |
| **Folder ID** changed | refused while files are buffered |
| **Spool directory** changed | refused while files are buffered, unless you stopped stbuffer and moved the files to the new directory yourself |
| **Remove share** | stay on disk, but are no longer sent. Add the share again with the same folder ID and spool directory to continue. Another share can't use that directory meanwhile |

The refusals are there because the buffer may hold the only copy of a file that the
source has already deleted. They also apply when `config.json` was edited by hand:
the share then doesn't start, and says why.

Other mistakes in `config.json`, such as requiring more sinks than the share has, keep stbuffer itself from
starting. The log names the share and the allowed values.

## Restarts and lost data

- **Restart or crash:** Cached files are still there, downloads in progress start again. At every start
  stbuffer checks that all Cached files are in the spool with their full size. One that isn't, such as after
  a power failure, is downloaded again if the source still has it.
- **`state.db` is lost:** the spool is emptied, because the buffer no longer knows
  which files are in it. Nothing happens to files on the sinks. What they
  don't have is downloaded again, if the source still has it.
- **The spool's disk is not mounted:** the share doesn't start, and says so. Mount the disk and restart.
- **The spool's disk is lost:** the files that were Cached are gone. Create an empty file
  `.stbuffer-spool` in the new spool directory and restart. What the source still has is downloaded again.

**The buffer is not a backup.** Between the source deleting a file and a sink
getting it, the buffer has the only copy. Delete on the source only when Pending
and Cached are both 0.

**The spool directory** belongs to stbuffer alone. It only uses a directory that was
empty or missing at first, and marks it with a file `.stbuffer-spool` that names the
share. Files in it have meaningless names; `.partial` holds the downloads in progress.
Don't change anything in there, except in `stuck`.

## Not supported

- More than one source for a share.
- **Encrypted sinks** (Syncthing's "untrusted devices", shares with an encryption password).
  The page says so if a device shares the folder that way, and the share then does nothing with it.
- Syncthing's discovery, relays, NAT traversal and QUIC. Peers connect to the buffer over TCP, or
  the buffer connects to a fixed `tcp://` address.
- Ignore patterns on the buffer. Set them on the source.
- A password for the web page.

## Inside the program

```
             ┌──────────────────────────── stbuffer ───────────────────────────┐
  source ◄──►│ connection ──► index ──► state.db ──► evaluate ──► fetch        │
             │                  ▲                    │  evict       │          │
             │                  │                    ▼              ▼          │
    sink ◄──►│ connection ──────┴──◄── announce ◄── own index     spool        │
             │      ▲                                                │         │
             │      └──────────────────── serve blocks ◄─────────────┘         │
             └───────────────────── web page, /rest/status ────────────────────┘
```

| Package | Task |
|---|---|
| `cmd/stbuffer` | flags, start and stop |
| `internal/engine` | connections, indexes, and for each share: what to fetch, announce, serve and evict |
| `internal/store` | the state, in a [bbolt](https://github.com/etcd-io/bbolt) database |
| `internal/config`, `internal/identity` | settings, device certificate |
| `internal/web` | the page and its API |

- **The database is the only truth.** It has the source's file list, a short record of
  every file on each sink, and the buffer's own list. The spool is never
  scanned to find out what the buffer has.
- **Large folders:** incoming file lists are collected, up to 16 MB or a few seconds,
  and written together. Then only the files mentioned in them are evaluated again. A
  full evaluation happens after a start, or when a peer sends its whole list anew. If the
  program is killed in between, the peer sends that part again.
- **Each peer has its own sender** for index messages, so that a sink behind a slow
  uplink doesn't delay anything else.
- **Many requests in flight.** A phone often answers in bursts: seconds of silence,
  then everything it was asked for at Wi-Fi speed, and the first answer for each file
  can take seconds. So a share keeps up to 32 MiB of block requests open at the
  source, spread over up to 16 files, and the waits overlap. On a Raspberry Pi 2 with
  100 Mbit/s this took photos from about 0.5 to 4–6 MiB/s.
