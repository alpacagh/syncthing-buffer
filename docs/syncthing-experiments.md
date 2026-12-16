# Syncthing experiments

stbuffer depends on how *stock* Syncthing nodes react to it. Before it was written, the
assumptions were tested with ordinary Syncthing nodes only. stbuffer itself is
covered by automated tests against real nodes.

| | Question | Answer |
|---|---|---|
| [E0](#e0-does-a-sink-need-the-source) | Can a sink get everything through a node in the middle? | yes |
| [E1](#e1-can-the-buffer-serve-files-without-announcing-them) | Can the buffer serve files without announcing them? | no |
| [E2](#e2-does-forgetting-a-file-delete-it) | Is a file safe on the sink when the buffer forgets it? | yes |
| [E3](#e3-does-the-sink-keep-files-that-the-source-deletes) | Does the sink keep files that the source deletes? | yes, with Ignore Delete |
| [E4](#e4-deleted-on-the-source-while-still-in-the-buffer) | Is a file delivered if the source deletes it too early? | **not always** |

## Setup

Three nodes on one machine, with static addresses on loopback, and without discovery and
relays:

```
 C (source) ◄──► B (in the middle) ◄──► A (sink)          C ◄──► A only where stated
```

E0 to E3 ran on 2026-12-15 with **Syncthing v2.1.7** on Linux. Here B was an ordinary Syncthing node
standing in for the buffer. The test data was a 300 MiB file, a small file in a subdirectory and an empty one.
E4 ran on 2026-12-16 with stbuffer as B and Syncthing v2.2.0 on macOS.

Raw output and scripts: [`results-2026-12-15`](results-2026-12-15),
[`results-2026-12-16`](results-2026-12-16).

What was observed, through Syncthing's REST API:

| Request | Shows |
|---|---|
| `/rest/db/file?folder=…&file=…` | a file's version, and in `availability` which connected devices have it |
| `/rest/folder/errors?folder=…` | why a file can't be fetched |
| `/rest/system/connections` | bytes received from each device |
| `/rest/events?since=0` | `ItemFinished` with the action `update` or `delete`. Ask without an event filter: a filtered subscription starts only with the first request, and misses everything before |

On loopback and in a LAN, Syncthing applies rate limits only with `limitBandwidthInLan` on.

## E0. Does a sink need the source?

**Hypothesis.** A sink connected only to a node in the middle gets both the metadata and
the data from it, with the source's version unchanged.

**Experiment.** C ↔ B ↔ A, where C and A don't know each other. B fetches everything, then C is shut
down, then A catches up.

**Result: confirmed.** A had all three files, identical to the originals, with the version and
the author of C. C's ID doesn't appear in A's log.
([`E0.txt`](results-2026-12-15/E0.txt))

**So** the source can leave as soon as the buffer has its files.

## E1. Can the buffer serve files without announcing them?

Syncthing devices also offer blocks of files they are still downloading. A buffer that
used only this would never have to take anything back from its index.

**Hypothesis.** It doesn't work: a sink won't *start* a file unless a connected device has it in
its index (a), though once one does, such blocks are used (b).

**Experiment.** All three linked. B downloads the 300 MiB file slowly from C and offers
its blocks. A knows the file, but its connection to C is paused.

**Result: confirmed.**

- (a) For 4 minutes A saw B's offer (33 progress messages), and reported `no connected device has
  the required version of this file`. It received 3 KB from B, all of it protocol
  traffic. ([`E1-step6.txt`](results-2026-12-15/E1-step6.txt))
- (b) With C connected again, though limited to 8 KiB/s, A took 188 MB from B within 45 seconds.
  For this, A had to fetch blocks in order. With the default order it first asked for parts that B didn't have
  yet. ([`E1-step7b.txt`](results-2026-12-15/E1-step7b.txt), [`E1-step8.txt`](results-2026-12-15/E1-step8.txt))

**So** the buffer has to announce each file it holds, and needs a way to take that back.

## E2. Does forgetting a file delete it?

This is the decisive one, since eviction rests on it.

**Hypothesis.** When a device sends a complete index without a file it had announced before, others stop
asking it for the file, and delete nothing.

**Experiment.** As in E0, with all files on A. B's folder is emptied and its database reset while
it is stopped. On its return it has a new index ID and an empty index, which runs the same
code in A as a full index during a connection.

**Result: confirmed.** A logged `Peer has a new index ID`. Its files, file count and size were
unchanged, nothing was moved to `.stversions`, and there were no delete events. B was no longer
listed as having the file.
([`E2-before.txt`](results-2026-12-15/E2-before.txt), [`E2-after.txt`](results-2026-12-15/E2-after.txt))

**Control: what if the buffer were an ordinary node?** With B's database intact, a file was
deleted from its disk. B's scanner announced the delete, and **A deleted its copy** (into
`.stversions`). ([`E2c.txt`](results-2026-12-15/E2c.txt))

**So** eviction by a full index is safe, and the buffer must never build its index from
what is on its disk.

## E3. Does the sink keep files that the source deletes?

**Hypothesis.** With Ignore Delete on, the sink keeps them whichever way the delete arrives.

**Experiment.** All three linked. A is receive-only, with Ignore Delete and versioning
(staggered in this run).

**Result: confirmed.**

| On the source | On the sink |
|---|---|
| Delete, sink linked to both, only to C, or only to B | the file stays |
| Change | new content; the old one is in `.stversions` |
| Rename | both names |
| Create a deleted file again, with other content | new content; the kept one is in `.stversions` |
| (Sink restarted) | nothing changes |

A's whole event log has no delete in it. A calls itself up to date, but B and C
show it at 95%, with one open delete for each one ignored.
([`ignoredelete-raw.txt`](results-2026-12-15/ignoredelete-raw.txt))

**So** a sink that is to keep deleted files needs Ignore Delete, and the buffer must check each file in the sink's index,
not its completion.

Not tested: deleting a whole directory, conflicting edits.

## E4. Deleted on the source while still in the buffer

**Hypothesis.** A file that the buffer holds is delivered even if the source deletes it first,
because the buffer doesn't pass the delete on.

**Experiment.** With stbuffer as B. The file is deleted on C once the buffer has it.

**Result: true only as long as the sink doesn't hear of the delete.**

| Case | Result |
|---|---|
| Sink not linked to the source | delivered |
| Sink hears of the delete from the source, then connects to the buffer | **not delivered.** The sink doesn't ask for it, also after the source has disconnected |
| Sink hears of the delete while downloading the file from the buffer | delivered |

In the second case the sink regards the delete as the newest version, ignores it, and doesn't want
the older one. ([`deleted-while-buffered.txt`](results-2026-12-16/deleted-while-buffered.txt),
[script](results-2026-12-16/deleted-while-buffered.sh))

**So** delete on the source only when nothing is Pending or Cached. At the time of this experiment such
files stayed in the buffer for good. Since then stbuffer recognises them, and drops or keeps them: see
[Stuck files](product-details.md#stuck-files).

## Tests of stbuffer itself

These run stbuffer between stock nodes and compare the files on the sink with the
originals. All pass with Syncthing v2.2.0. [How to run them](build-and-deploy.md#run-the-tests).

| Test | What it shows |
|---|---|
| [`smoke`](../test/integration/smoke.sh) | 120 MB of files pass through a 50 MB spool. The spool is empty afterwards. A delete on the source doesn't reach the sink |
| [`direct`](../test/integration/direct.sh) | With a direct link: files that went directly are not fetched, a running fetch is stopped, a held copy is dropped. A file above the quota arrives directly. The source leaves early; the sink is offline; a slow sink doesn't slow the source. No file is fetched twice |
| [`multisink`](../test/integration/multisink.sh) | Two sinks: with "any" (or 1), one sink is enough, and the other gets the file from it. With "all", the buffer waits for both. Switching between the two |
| [`large`](../test/integration/large.sh) | Joining a folder of 20,000 files that the sink already has: nothing is fetched. The same after the buffer is killed while receiving the indexes |
| [`stuck`](../test/integration/stuck.sh) | Files deleted on the source while buffered: dropped or kept once the sink has heard of it and been quiet, outside of the quota. Not while the sink is offline, still downloading, or has no way to know of the delete |
| [`robust`](../test/integration/robust.sh) | A file that can't be read on the source doesn't hold up others. Buffered files that vanish are noticed and fetched again. A spool disk that isn't mounted. A sink that stops sharing the folder, or shares it encrypted. Full indexes are sent rarely, and never to the source |
| [`mirror`](../test/integration/mirror.sh) | A sink with Ignore Delete off: it follows the source's deletes, over a direct link or passed on by the buffer. Evictions delete nothing, and a file deleted early doesn't come back |
| Unit tests | when a file counts as delivered, and when as stuck; protection of the spool directory and of buffered files on settings changes; evaluating only changed files gives the same result as evaluating all |

Not covered by an automated test: loss of the database with real peers, a file that changes
during its download, a broken connection in the middle of a file, symlinks and empty files, and the
free-space limit.

**Speed.** Taking in the indexes of 50,000 photos that the sink already has took about 2 seconds
in the benchmark, on a Mac.
