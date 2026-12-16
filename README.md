# stbuffer

**A small box at home that takes your phone's photos quickly and passes them on
to your far-away storage slowly, using nothing but Syncthing on both ends.**

```
   source                                                            sink
(send-only)                                                     (receive-only)
   phone ──home Wi-Fi, fast──► stbuffer (small disk) ──slow uplink──► storage
     └───────────── direct, when away from home ─────────────────────►
```

## Why

You back up a phone with [Syncthing](https://syncthing.net) to storage that is
somewhere else: at your parents' place, in a rented rack, at the office. The link
to it is slow. So the phone has to stay at home, awake and charging, until every
video has crept through, and you can't free space on it until then.

stbuffer is a Syncthing peer that stands in between:

- The phone hands everything over at Wi-Fi speed and can leave.
- The buffer sends it on at whatever speed the uplink allows.
- As soon as the storage has a file, the buffer deletes its own copy. A Raspberry
  Pi with a few spare gigabytes can pass on hundreds.
- Once the storage has your photos, you can delete them on the phone. The storage
  keeps them.

The phone and the storage run ordinary, unmodified Syncthing.

**It fits if** files are written once and rarely change (photos, videos,
recordings), come from **one** source, and go to one or more places that store
them. Each of these can keep what you delete on the source, or delete it too.
**It doesn't fit** two-way sync or several devices writing to one folder.

## Quick start

You need Syncthing on the source and the sink. Download stbuffer for Linux or macOS from the
[releases page](https://github.com/alpacagh/syncthing-buffer/releases/latest), unpack it and start it:

```sh
./stbuffer -home ~/.stbuffer                    # then open http://localhost:8390
```

Or build it yourself with Go 1.26.2 or newer: `bash build.sh` writes `bin/stbuffer`.

On the page, add the source and the sink by their Syncthing device IDs, then add a
share with the same folder ID they use. Add the buffer to both of them as well.

> If the sink should keep what you delete on the phone, set it to **ignore deletes**
> before you delete anything there. The page has **no password**, so keep it inside
> your network.

[Getting started](docs/getting-started.md) goes through all of it step by step,
including the Syncthing settings that matter.
[Build and deploy](docs/build-and-deploy.md) covers other machines and running
it as a service.

## How it works

stbuffer talks Syncthing's own protocol, using Syncthing's own protocol library,
but it bends one rule. A normal node announces everything it has and remembers
everything it ever had. stbuffer announces only the files it is holding at the
moment, and when the sink reports that it has one, stbuffer sends a new index
without it. Syncthing then takes the buffer as a device that doesn't have the
file. It doesn't take the file as deleted.

**Why isn't this a Syncthing feature?** Because it is safe only under narrow
conditions: a single source and files that are written once. Syncthing has to be
right for every folder of every user, and is built on each node working towards a
complete copy. stbuffer never has one, and looks
permanently out of sync to its peers. That is fine for a helper made for
one job, and wrong for a general client.

[Syncthing integration](docs/syncthing-integration.md) explains this in full, with
the limitations it brings, and
[the experiments](docs/syncthing-experiments.md) show that stock nodes really
behave this way.

## Documentation

| | |
|---|---|
| [Getting started](docs/getting-started.md) | set up the source, the sink and the buffer |
| [Build and deploy](docs/build-and-deploy.md) | build, cross-compile, run as a Linux service |
| [Product details](docs/product-details.md) | file states, quota, status page, settings, what happens on restart |
| [Syncthing integration](docs/syncthing-integration.md) | the protocol, how the buffer uses it, limitations |
| [Syncthing experiments](docs/syncthing-experiments.md) | hypotheses, experiments and tests |

Status: a young project, tested end to end against stock Syncthing v2.2.0.

## License

[MPL-2.0](LICENSE), the same as Syncthing, whose `lib/protocol` package stbuffer uses.
stbuffer is a separate project, not part of or endorsed by Syncthing.
