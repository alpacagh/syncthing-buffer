# Getting started

This guide takes you from nothing to a working phone backup through stbuffer.

```
   source                                                          sink
(send-only)                                                   (receive-only)
   phone ──home Wi-Fi, fast──► buffer (stbuffer) ──slow uplink──► storage
     └───────────── direct, when away from home ────────────────────►
```

You do it in two parts, and each part works on its own:

1. **Source and sink:** a normal Syncthing share between the two.
2. **Buffer:** add stbuffer to that share.

**Before you start,** stbuffer must be installed and running on the buffer: see
[Build and deploy](build-and-deploy.md).

If you already have the share from part 1, check its settings against steps 2
and 3, then go to part 2.

## What you need

- **Source (send-only):** the phone, with an Android app with run conditions, such as Syncthing-Fork.
- **Sink (receive-only):** the computer for long-term storage, with stock Syncthing and room for everything. The
  buffer must be able to reach it at a fixed address, for example
  `archive.example.org`, TCP port 22000. stbuffer does not use Syncthing's
  discovery or relays, so if the sink is behind a router, forward that port
  or use a VPN.
- **Buffer:** a small machine at home with stbuffer
  [installed and running](build-and-deploy.md). Give it a fixed LAN address in
  your router; this guide uses `192.168.1.50`.

Every device has a **device ID**, a long code. Two devices connect only after
each one has added the other's ID.

- Syncthing in a browser: **Actions → Show ID**.
- Android app: look for the device ID entry in its menu.
- stbuffer: at the top of its page.

Labels below are from Syncthing's web page. The Android app has the same
settings, but the wording and layout can differ a little.

## Part 1. Source and sink

### Step 1. Connect the two devices

1. **On the sink:** **Add Remote Device**, paste the phone's ID, name it
   `phone`, **Save**.
2. **On the phone:** add a device with the sink's ID, named `sink`. If the
   sink has a fixed address, enter it as `tcp://archive.example.org:22000`.
   Otherwise leave `dynamic`.

If one side is added first, the other shows a **New Device** notice; **Add
Device** there saves you pasting the ID. After a minute, each side should show
the other as connected.

### Step 2. Share the camera folder from the phone

On the phone, add a folder:

| Setting | Value |
|---|---|
| Folder path | the camera folder, usually `DCIM/Camera` |
| Folder ID | something short, such as `camera`. **Write it down**: all three devices must use exactly this ID |
| Folder type | **Send Only** |
| Shared with | `sink` |
| File versioning | none |
| Ignore patterns | the three lines below |

```
.trashed-*
.pending-*
.thumbnails
```

These patterns skip the gallery's recycle bin, videos still being recorded, and
thumbnails.

Set the app's run conditions to **Wi-Fi** and **while charging**.

### Step 3. Accept the folder on the sink

> Do this step completely before you delete anything on the phone. These
> settings are what stops a delete on the phone from deleting the files on the sink.
> (If you want the sink to delete them too, see
> [Sinks that mirror the source](syncthing-integration.md#sinks-that-mirror-the-source).)

1. The sink shows that `phone` wants to share the folder. Click **Add**.
2. **General:** choose the folder path on the big disk.
3. **File Versioning:** choose **Trash Can File Versioning**, with
   **Clean out after** = `0`.
4. **Advanced:** set **Folder Type** to **Receive Only**.
5. **Save**.
6. Open **Actions → Advanced → Folders →** your folder, tick **Ignore Delete**,
   and **Save**.

### Step 4. Check it

Take a photo, with the phone on Wi-Fi and charging. It should appear in the
sink's folder. Now delete that photo on the phone, wait until the phone has
rescanned, and make sure the sink **still has it**. If it's gone, go back to
step 3.

From now on the phone may show the sink as not fully in sync. That's
expected: the sink is ignoring the deletes.

## Part 2. Add the buffer

### Step 5. Introduce the buffer to the phone and the sink

Open stbuffer's page, `http://192.168.1.50:8390` (substitute proper address here), and copy the device ID at the
top.

1. **On the sink:** **Add Remote Device**, paste the buffer's ID, name it
   `buffer`. On the **Sharing** tab tick the camera folder, and leave the
   encryption password next to it empty (stbuffer doesn't support encrypted
   shares). Leave the address as `dynamic`: the buffer connects to the sink, not
   the other way round. **Save**.
2. **On the phone:** add a device with the buffer's ID (on stbuffer's page click
   **Show QR code** and scan it), named `buffer`, with the
   address `tcp://192.168.1.50:22000`. `dynamic` will not work here. Then open
   the camera folder's settings and share it with `buffer` too, keeping
   `sink`.

### Step 6. Use the buffer only at home

The phone should try to reach the buffer only on your home network. On the
phone, open the `buffer` device and set its own sync conditions (Syncthing-Fork
has these for each device) to your home Wi-Fi name only. Android asks for the
location permission, because apps need it to read the Wi-Fi name.

Leave `sink` without this limit, so that away from home the phone still backs
up directly.

If your app has no per-device conditions, it still works: away from home the
phone just keeps trying the buffer's home address and failing. Syncthing's
**Allowed Networks** setting does not help here. It checks the buffer's address,
not the network the phone is on.

### Step 7. Configure the buffer

On stbuffer's page, under **Settings**:

1. **Devices → Add device**, twice:

   | Name | Device ID | Addresses |
   |---|---|---|
   | `phone` | the phone's ID | `dynamic` (the phone connects to the buffer) |
   | `sink` | the sink's ID | `tcp://archive.example.org:22000` |

   If the phone has already tried to connect, stbuffer lists it as an unknown
   device, and **Add it** fills in the ID for you. Fill in both devices before
   you add the share, so that you can pick them by name.

2. **Shares → Add share**:

   | Setting | Value |
   |---|---|
   | Folder ID | exactly the ID from step 2, such as `camera` |
   | Label | any name |
   | Spool directory | a full path on the buffer's disk where stbuffer may write, such as `/srv/stbuffer/camera`. It must be new or empty, and used for this share only; stbuffer creates it if needed and refuses a directory that already has files in it |
   | Quota | how much disk it may use. It must be well above your largest video |
   | Source (send-only) | `phone` |
   | Sinks (receive-only) | tick `sink` |
   | A file is delivered when | `any sink has it` (see [Several sinks](#several-sinks)) |
   | Pass source deletes on to sinks | leave off |
   | Keep stuck files | off, or on if you want a second chance for photos deleted too early (see [Everyday use](#everyday-use)) |

3. **Save and apply**.

### Step 8. Check it

Both devices should appear under **Connections** within a minute. Photos the
sink already has are not copied again; they count as **Delivered** (folders are
counted too, so the number is a little higher than the number of photos).

Take a photo at home, with the phone on Wi-Fi and charging. On stbuffer's page it
goes through:

1. **Pending:** only the phone has it.
2. **Cached:** the buffer has it too. The phone can leave.
3. **Delivered:** the sink has it, and the buffer has freed the space.

A small photo can pass too quickly to see each state. It may also reach the
sink directly; then the buffer skips it.

After the phone connects, the buffer may wait up to 30 seconds for the sink
before it starts copying.

## Everyday use

**When can I leave home?** When **Pending** is 0. The sink collects the rest
from the buffer while you're away.

**When can I delete photos on the phone?** When **Pending** and **Cached** are
both 0, the sink has everything the buffer knows about. Check this while the
phone is listed under **Connections** and has finished scanning; the page can't
know about photos the phone hasn't announced yet.

Don't delete earlier. If the sink hears of the delete directly from the phone
before it has taken the photo from the buffer, it never will, and the buffer
drops the photo. With **Keep stuck files** it keeps such photos in a directory
of its own, see [Product details](product-details.md#stuck-files).

**The buffer is full. Is that a problem?** No. It continues as the sink
confirms files and space is freed.

## Several sinks

You can add more sinks to the same share: repeat steps 1, 3 and 5 for each, add
it on stbuffer's page, and tick it under **Sinks (receive-only)**.

The buffer only handles files that no sink has yet. As soon as **one** sink has a
file, the buffer doesn't fetch it, or drops its copy. The other sinks then get it
from that sink, so **connect the sinks to each other** and share the folder
between them. Otherwise a sink that was offline can miss files.

If your sinks can't reach each other, set **A file is delivered when** to
`all sinks have it`. The buffer then keeps each file until every sink has it,
which fills the quota while a sink is offline.

## Changing settings later

You can change most settings at any time. **Save and apply** restarts the
connections, and a file being downloaded at that moment starts again.

Be careful with a share's **folder ID** and **spool directory**. If you have already
deleted photos on the phone, the buffer may hold the only copy, so stbuffer
refuses to change these two while files are buffered. Wait until the share shows 0
**Cached**. For the same reason don't remove such a share, and never delete
`state.db`.

What each change does to buffered files:
[Product details](product-details.md#what-a-settings-change-does-to-buffered-files).

## If something doesn't work

| What you see | What to check |
|---|---|
| A device is missing under **Connections** | Were the IDs added on both sides? Is the address right? Is the phone on Wi-Fi and charging? |
| The sink never connects to the buffer | From the buffer, the sink's address and port must be reachable: `nc -vz archive.example.org 22000` |
| Both are connected, but nothing happens | Does the share on stbuffer's page say "connected, but not sharing this folder"? Is the folder ID identical on all three? Is the folder shared with `buffer` on the phone **and** on the sink? |
| **Too large for quota** is not 0 | Those files are larger than the quota. Raise it, or let them go directly to the sink |
| "listen: … address already in use" | Something else uses port 22000 on the buffer, often stock Syncthing. Stop it, or change **Listen address** and use the new port in step 5 |
| "create spool directory: … permission denied" | stbuffer's user can't write there. Choose a directory it owns, see [Build and deploy](build-and-deploy.md#run-as-a-service-on-linux) |
| "spool directory … is not empty" | stbuffer only uses a directory it created or found empty, so it can't delete your files. Choose a new one, for example a subdirectory |
| "… buffered files …" when saving | The change would lose files that are only in the buffer. See [Changing settings later](#changing-settings-later) |
| The phone or the sink shows the buffer as out of sync | Expected. The buffer only lists what it is holding right now |

stbuffer's page has no password. Keep it inside your home network, and don't
forward port 8390.

More detail: [what the buffer does with your files](product-details.md), and
[why Syncthing needs exactly these settings](syncthing-integration.md#what-the-shares-must-look-like).
