# Syncthing integration

How stbuffer fits into Syncthing's protocol: what it reuses, which rule it bends,
what it requires from the shares, and what that costs.

- [The problem in protocol terms](#the-problem-in-protocol-terms)
- [The path of a file](#the-path-of-a-file)
- [The trick: an index that forgets](#the-trick-an-index-that-forgets)
- [What stock nodes do, and what we rely on](#what-stock-nodes-do-and-what-we-rely-on)
- [What stbuffer says and answers](#what-stbuffer-says-and-answers)
- [Rules that keep it safe](#rules-that-keep-it-safe)
- [What is reused from Syncthing](#what-is-reused-from-syncthing)
- [What the shares must look like](#what-the-shares-must-look-like)
- [Limitations and drawbacks](#limitations-and-drawbacks)
- [Roads not taken](#roads-not-taken)
- [Why this can't be part of the stock client](#why-this-cant-be-part-of-the-stock-client)
- [References](#references)

## The problem in protocol terms

Syncthing devices talk the **Block Exchange Protocol** (BEP). For each shared folder a
device sends its **index**: an entry for every file it has or had, with a version, a
list of block hashes, and a running *sequence* number. From all indexes a device works
out the newest ("global") version of each file, and requests the blocks it lacks from
connected devices that announce that version.

Three consequences matter here:

1. **A file is fetched only from a device that announces it.** To serve a file while the
   source is away, the buffer has to have it in its own index.
2. **An entry doesn't go away.** When a file disappears from a normal device, the entry
   becomes a *delete* with a newer version, and the other devices delete the file too.
   Freeing disk space this way would destroy the files on the sink.
3. **A normal device wants everything.** There is no "keep this only until somebody else
   has it".

So a small device running ordinary Syncthing can't pass on more data than fits on it.

## The path of a file

```
 source (stock)                stbuffer                     sink (stock)
      │  index: photo, v1         │                              │
      ├──────────────────────────►│                              │
      │◄───────── block requests ─┤                              │
      ├─ blocks ─────────────────►│ checks every hash            │
      │                           │  index update: photo, v1     │
      │   (may leave now)         ├─────────────────────────────►│
      │                           │◄──────────── block requests ─┤
      │                           ├─ blocks ────────────────────►│
      │                           │   index update: photo, v1    │
      │                           │◄─────────────────────────────┤  = confirmation
      │                           │ deletes its copy             │
      │                           │  full index, without photo   │
      │                           ├─────────────────────────────►│  "the buffer doesn't
      │                           │                              │   have photo", keeps it
```

- **Announcing.** The entry the buffer sends is the source's own, unchanged: same
  version, same author, same block list. Only the sequence number is the buffer's. To the
  sink, the source's version is simply available in one more place.
- **Confirming.** A sink announces each file it has received, as every Syncthing device
  does. The buffer takes this as the receipt. It compares the version of this one file:
  the sink must have the same or a newer one. It doesn't matter where the sink got it.
- **Evicting** is the unusual part.

## The trick: an index that forgets

BEP has two messages for indexes. An **Index Update** adds to what was sent before. An
**Index** starts over: the receiver drops everything it knew about this device's files
and stores what the message contains.

Normally a full Index is only sent at the beginning. stbuffer also sends one to a sink after it has evicted something. The evicted files aren't in it. The
receiver then knows nothing about them on the buffer: neither that it has them, nor that
they were deleted. Nobody deletes anything, because nobody was told to.

It is in no hurry to do so. The sink has those files, so an entry too many does no harm, while a large
index would take time from the files on a slow uplink. So a sink gets a new Index when it has been quiet for
20 seconds, or after 10 minutes, or 1,000 evicted files. If another sink asks for a
file in the meantime, the buffer answers that it doesn't have it, and the sink looks elsewhere.

The index only lists what is in the spool right now, so it stays small.

This is the "hack". Every single message is valid BEP, and stock nodes handle it with
their normal code. But the index no longer means what it usually does, namely a complete
history of what the device has and had.

## What stock nodes do, and what we rely on

These facts were checked in the source of Syncthing v2.1.7 and by
[experiment](syncthing-experiments.md). **Check them again when Syncthing changes.**

| Fact | Where in Syncthing | What follows |
|---|---|---|
| A file is started only if a connected device has it in its index at the global version. Blocks from a device's unfinished downloads don't count | `pullerIteration` in `lib/model/folder_sendrecv.go`, `fileAvailability` in `lib/model/model.go` | the buffer must announce what it holds, with exactly the source's version |
| A full `Index` replaces what was known about that device's files, without creating deletes. So does a new index ID | `receive` in `lib/model/indexhandler.go` (`DropAllFiles`) | eviction; recovery after losing the database |
| `Index` may be sent at any time after `ClusterConfig` | `lib/protocol/protocol.go` | no reconnect is needed for an eviction |
| A folder with `ignoreDelete` skips deletes from every device | `lib/model/folder_sendrecv.go` | the sink keeps files that the source deletes |
| A device that ignored deletes is shown as less than 100% by the others | completion in `lib/model` | confirm per file, never by completion |
| Client name and version in the `Hello` are not checked; the certificate's name must be `syncthing` | `lib/connections/service.go` | a different program can be a peer |

## What stbuffer says and answers

**Connection.** TLS 1.3 with certificates on both sides, protocol name `bep/1.0`, over TCP.
The device ID is the hash of the certificate, as always in Syncthing. Unknown devices are
turned away before any folder is mentioned. stbuffer asks for a single connection per device.

**Cluster Config.** It presents itself as a *receive-only* member of the folder, and lists
itself and the peer, with the index ID and sequence of what it already has from that peer.
So the peer sends only what is new. That matters for a sink with a large index and a slow
link.

**Own index.** It sends its full index on every connection. Sinks then get an update when a file is
complete, and a full one [after evictions](#the-trick-an-index-that-forgets). The source gets nothing
more: it never fetches from the buffer, so it has no use for it. The percentage the phone
shows for the buffer therefore stands still until the next connection.

| Message received | From the source | From a sink |
|---|---|---|
| Index, Index Update | which files exist | which files have arrived: the confirmations |
| Request | refused: the source never needs anything back | answered from the spool, only for complete files, after checking the hash again |
| Cluster Config | whether it shares the folder | the same, and how much it knows of the other devices' indexes, see below |
| Download Progress | ignored | only shows that the sink is busy |

**Right after connecting** the buffer waits a little before it downloads, until it knows
what the sinks have
([details](product-details.md#the-life-of-a-file)). Otherwise it would download files
that reached a sink directly.

**Has a sink heard of a delete?** A sink's Cluster Config lists every device it shares the folder with,
and up to which sequence number it has that device's index. If that covers the source's entry for the delete,
the sink has heard of it and won't ask for the older version any more: the file is
[stuck](product-details.md#stuck-files). A sink that hears of the delete from another sink is recognised
the same way. The message only comes at the start of a connection, so stbuffer may reconnect to see a new one.

**If the buffer's database is lost,** it starts with a new index ID and an empty index.
Peers drop what they knew about it, by the same mechanism, and nothing is deleted.

## Rules that keep it safe

Anyone who changes stbuffer must keep these:

1. **Never scan the spool to build the index.** The database is the only truth. A scanner
   reports a missing file as deleted, and the sinks would delete it.
2. **Never create or change a version.** Pass on the source's entry as it is. Versions of
   the buffer's own would be conflicts.
3. **Never announce a delete on its own initiative.** At most pass on the source's, and
   only if the share is set to do so.
4. **Announce a file with data only when it is complete** and all hashes have been checked.
5. **Evict only by sending a full index.** No delete, no "invalid" flag. It may come later than the eviction itself.
6. **Evict only after enough sinks have confirmed** this file in this version.
7. **Never reuse a sequence number** under the same index ID.
8. **Serve no data that doesn't match the requested hash,** and none to the source.

## What is reused from Syncthing

stbuffer is written in Go and imports two of Syncthing's own packages:

| Package | Used for |
|---|---|
| `lib/protocol` | all of BEP: messages, compression, pings, request matching, device IDs, versions and their comparison, checks of incoming entries |
| `lib/tlsutil` | the certificate and TLS settings |

`lib/protocol` expects an object with one method per message (`ClusterConfig`, `Index`,
`IndexUpdate`, `Request`, `DownloadProgress`, `Closed`). In Syncthing that is the *model*
with its database, scanner and puller. stbuffer has its own, in
[`internal/engine`](../internal/engine), and that is where its different behaviour comes from.

Everything else is stbuffer's own: accepting and opening connections, the database, the
choice of what to fetch and evict, and the web page. Syncthing's `lib/model` and
`lib/connections` are not used, they only served as the reference for the right order of
steps.

Syncthing doesn't promise a stable Go API for these packages. So the version is pinned to
the commit of v2.1.7 in `go.mod` (by commit, because Syncthing's v2 tags don't use a `/v2`
module path).

## What the shares must look like

```
                     ┌──────────► sink 1 ◄─┐
 source ──► stbuffer ┤                     │ linked to each other
   │                 └──────────► sink 2 ◄─┘
   └─────── direct, optional ───────▲
```

- **One source per share.** With several writers, versions could conflict, and resolving that
  needs a device that has all files.
- **One or more sinks.** With several, link them to each other: the buffer lets go of a file
  as soon as one of them has it.
- **A direct link between source and sinks is optional.** It serves as a fallback away from home,
  with [one catch](#a-direct-link-can-strand-deleted-files).

| Setting | Source | Sink |
|---|---|---|
| **Folder type** | **Send Only** | **Receive Only** |
| **Ignore Delete** (Actions → Advanced → Folders) | off | **on** to keep what the source deletes, off to [mirror](#sinks-that-mirror-the-source) it |
| **File versioning** | none | **Trash can**, clean out after 0 days |
| Shared with | buffer, sinks | buffer, source, other sinks |
| Encryption password for the buffer | none | none |
| Ignore patterns | `.trashed-*`, `.pending-*`, `.thumbnails` | none |
| Run conditions | Wi-Fi, charging | always on |

Why:

- **Send Only:** the source is the only origin of changes, and can't pick up anything by
  mistake, such as files the sink kept.
- **Receive Only:** if you tidy up on the sink, those changes stay there.
- **Ignore Delete:** deleting on the source is how it gets space back. The sink has to keep
  the file, whichever way the delete arrives. This is the main protection. That the buffer
  doesn't pass deletes on is only the second one, and doesn't help with a direct link. (If you
  want the sink to delete too, see [below](#sinks-that-mirror-the-source).)
- **Versioning** then only acts when a file is *overwritten*. With photos that is rare and
  mostly unwanted, such as an edit saved over the original, or a damaged file. Trash can
  keeps the previous version. Other kinds of versioning work as well.
- **Clean out after 0** keeps these originals for good. The setting never touches files that
  were merely deleted on the source.
- **Ignore patterns:** Android's gallery renames a deleted photo to `.trashed-…` and removes it a
  month later, and the camera writes `.pending-…` while recording. Without the patterns, both
  would look like new files and end up on the sink. `.thumbnails` is a cache.

### Sinks that mirror the source

A sink can also follow the source's deletes. Leave **Ignore Delete** off on it, then:

- **With a direct link to the source,** nothing else is needed. The sink hears of each delete
  from the source itself, as in any Syncthing share. If the link is up only now and then, deletes
  arrive then.
- **Without one,** turn on **Pass source deletes on to sinks** for the share on the buffer.

The buffer's evictions are no deletes, so they never remove anything from such a sink either. This is
[tested](syncthing-experiments.md#tests-of-stbuffer-itself) both ways. Then the sink is no
protection against deleting something by mistake, apart from its versioning.

## Limitations and drawbacks

### A direct link can strand deleted files

If you delete a file on the source while it is still **Cached**, what happens depends on
whether the sink hears of the delete:

- Without a direct link, the sink never learns of it. The file is delivered as usual.
- With one, the sink may hear of the delete from the source first. For the sink the newest version
  of the file is now "deleted", which it ignores, and the older version that the buffer offers
  isn't wanted any more. The file is never fetched, also not after the source has disconnected.

A download that the sink had already started was finished in our test
([E4](syncthing-experiments.md#e4-deleted-on-the-source-while-still-in-the-buffer)).

So **delete on the source only when Pending and Cached are both 0.** The buffer is there for speed,
not as a safe place. It notices such stuck files and drops them, or keeps them in a separate
directory if you want: see [Stuck files](product-details.md#stuck-files).

### Others

- **Other devices show odd numbers.** The buffer appears as "Syncing" at a low percentage
  forever, because it lists only what it holds. The sink appears below 100% on the source
  and the buffer once it has ignored a delete. Both are harmless, but Syncthing's own
  display no longer tells you whether everything has arrived. Use stbuffer's page.
- **For a while the buffer has the only copy,** once the source has deleted the file. It is not a
  backup.
- **A version can be skipped.** If a file changes before its old version is delivered, only the
  new one arrives. Ordinary Syncthing does the same.
- **A rename is a new file.** It is transferred again, unless the sink can reuse the data
  it already has, and the old name stays on the sink.
- **Files larger than the quota** need a direct link.
- **Encrypted sinks are not supported** ("untrusted devices" with an encryption password). The
  buffer sees your files, and they lie unencrypted in the spool. stbuffer recognises such a share by the password token in
  the Cluster Config, doesn't use it, and says so on its page.
- **Addresses must be fixed.** There is no discovery, relay or NAT traversal.
- **It depends on Syncthing's internals.** If a future version no longer replaced the old
  index on a full `Index`, eviction would stop working. Run the
  [tests](build-and-deploy.md#run-the-tests) against a new version before you upgrade
  the sink.

## Roads not taken

| Idea | Why not |
|---|---|
| Ordinary Syncthing on the small box, deleting files after delivery | its scanner announces the deletes, and they would reach the sink (E2, control) |
| Announce nothing, and offer the blocks like those of an unfinished download | the sink doesn't start a file that no connected device has in its index, so nothing moves once the source has left (E1) |
| Evict by announcing a delete | the sink would delete the file, or with Ignore Delete never fetch it again |
| Evict by flagging entries as invalid | not needed, as the full index works. It would also let the index grow forever, and misuse a flag that means "temporarily unavailable" |
| Evict when the sink reaches 100% | with ignored deletes it never does |
| Allow no direct link | it would avoid the stranded files above, but away from home nothing would be backed up |

## Why this can't be part of the stock client

The scheme is sound only because of its narrow circumstances:

- **One source.** A buffer with several writers couldn't resolve conflicts, as it doesn't have
  the files.
- **Write-once files.** With files that change often, versions would be skipped all the time,
  and everything would go over the network twice.
- **A device that is never complete.** Syncthing's status, its completion figures and what users expect are
  all built on every device working towards the same state. A member that drops files on
  purpose looks broken in all of them.

A general-purpose client has to be right for every folder and every mix of devices. stbuffer only has to be right
for this one. Being separate, it also leaves your Syncthing
installations untouched: stop stbuffer, and the direct share works on as before.

A caching mode has come up before:
[Feature request: caching support](https://forum.syncthing.net/t/feature-request-caching-support/18845) in
Syncthing's forum, and [PR #9691](https://github.com/syncthing/syncthing/pull/9691), a virtual folder
type that was closed. git-annex knows the idea as its
[transfer group](https://git-annex.branchable.com/preferred_content/standard_groups/).

## References

Documentation:
[Block Exchange Protocol](https://docs.syncthing.net/specs/bep-v1.html) ·
[device IDs](https://docs.syncthing.net/dev/device-ids.html) ·
[how synchronization works](https://docs.syncthing.net/users/syncing.html) ·
[folder types](https://docs.syncthing.net/users/foldertypes.html) ·
[`lib/protocol` on pkg.go.dev](https://pkg.go.dev/github.com/syncthing/syncthing/lib/protocol)

Source code at v2.1.7:
[`protocol.go`](https://github.com/syncthing/syncthing/blob/v2.1.7/lib/protocol/protocol.go) ·
[`vector.go`](https://github.com/syncthing/syncthing/blob/v2.1.7/lib/protocol/vector.go) (versions) ·
[`connections/service.go`](https://github.com/syncthing/syncthing/blob/v2.1.7/lib/connections/service.go) ·
[`model.go`](https://github.com/syncthing/syncthing/blob/v2.1.7/lib/model/model.go) ·
[`indexhandler.go`](https://github.com/syncthing/syncthing/blob/v2.1.7/lib/model/indexhandler.go) ·
[`folder_sendrecv.go`](https://github.com/syncthing/syncthing/blob/v2.1.7/lib/model/folder_sendrecv.go)
