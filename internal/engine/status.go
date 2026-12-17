package engine

import (
	"path/filepath"
	"sort"
	"time"

	"github.com/syncthing/syncthing/lib/protocol"

	"github.com/alpacagh/syncthing-buffer/internal/config"
	"github.com/alpacagh/syncthing-buffer/internal/store"
)

// FolderStatus is the per-folder state shown in the UI.
//
// File states inside the buffer:
//   - Pending: a source has it, no sink has it, not (fully) in the spool
//   - Cached: fully in the spool and announced to the sinks
//   - Delivered: enough sinks hold this version (by default one); not in the spool
type FolderStatus struct {
	ID             string     `json:"id"`
	Label          string     `json:"label"`
	Paused         bool       `json:"paused"`
	PendingFiles   int        `json:"pendingFiles"`
	PendingBytes   int64      `json:"pendingBytes"` // held only by the source
	CachedFiles    int        `json:"cachedFiles"`
	CachedBytes    int64      `json:"cachedBytes"`
	Delivered      int        `json:"delivered"`
	UsedBytes      int64      `json:"usedBytes"`
	ReservedBytes  int64      `json:"reservedBytes"`
	QuotaBytes     int64      `json:"quotaBytes"`
	FreeBytes      int64      `json:"freeBytes"`
	TooLarge       int        `json:"tooLarge"`
	HoldingFor     string     `json:"holdingFor,omitempty"` // a pending file that has waited long for room; nothing overtakes it now
	WaitingForDisk bool       `json:"waitingForDisk"`       // nothing can be fetched until the disk has more free space
	MinFreeBytes   int64      `json:"minFreeBytes"`
	QuotaOverDisk  bool       `json:"quotaOverDisk"`          // the quota is larger than the disk allows, however empty it is
	FailingFiles   int        `json:"failingFiles"`           // pending files whose download failed, tried again later
	FailingError   string     `json:"failingError,omitempty"` // the latest of them
	GoneFiles      int        `json:"goneFiles"`              // cached entries that the source has deleted
	StuckDropped   int        `json:"stuckDropped"`           // of those, dropped since the start because no sink wanted them
	StuckFiles     int        `json:"stuckFiles"`             // or kept in StuckDir, outside of the quota
	StuckBytes     int64      `json:"stuckBytes"`
	StuckDir       string     `json:"stuckDir"`
	KeepStuck      bool       `json:"keepStuck"`
	ServedBytes    int64      `json:"servedBytes"`
	Fetching       *Fetching  `json:"fetching,omitempty"` // the oldest download in progress
	FetchingFiles  int        `json:"fetchingFiles"`      // how many are in progress
	Source         *PeerStat  `json:"source,omitempty"`
	Sinks          []SinkStat `json:"sinks"`
	LastError      string     `json:"lastError,omitempty"`
}

type Fetching struct {
	Name  string `json:"name"`
	Size  int64  `json:"size"`
	Done  int64  `json:"done"`
	Since string `json:"since"`
}

// PeerStat describes a share's link to one device.
type PeerStat struct {
	Device         string `json:"device"`
	Name           string `json:"name"`
	Connected      bool   `json:"connected"`
	Sharing        bool   `json:"sharing"`        // connected, and the share is running on both sides
	Encrypted      bool   `json:"encrypted"`      // shares the folder with us as an untrusted device, which is not supported
	BytesPerSecond int64  `json:"bytesPerSecond"` // file data of this share: received from the source, or sent to a sink
}

type SinkStat struct {
	PeerStat
	Files    int `json:"files"`    // entries in its index we know of
	NotTaken int `json:"notTaken"` // cached files that it has not taken although it has been connected and quiet for an hour
}

type ConnStatus struct {
	Device  string `json:"device"`
	Name    string `json:"name"`
	Address string `json:"address"`
	Client  string `json:"client"`
	Since   string `json:"since"`
	Role    string `json:"role"`
}

type Unknown struct {
	Device  string `json:"device"`
	Address string `json:"address"`
	Seen    string `json:"seen"`
}

type Status struct {
	MyID        string         `json:"myID"`
	Version     string         `json:"version"`
	Connections []ConnStatus   `json:"connections"`
	Folders     []FolderStatus `json:"folders"`
	Unknown     []Unknown      `json:"unknownDevices"`
	LastError   string         `json:"lastError,omitempty"`
}

func (e *Engine) Status() Status {
	cfg := e.currentConfig()
	st := Status{MyID: e.myID.String(), Version: Version}
	e.mu.Lock()
	e.pruneUnknown(time.Now())
	for id, pc := range e.conns {
		d, _ := cfg.Device(id)
		roles := ""
		for _, f := range cfg.Folders {
			if r := f.Role(id); r != "" && roles == "" {
				roles = r
			}
		}
		st.Connections = append(st.Connections, ConnStatus{
			Device: id.String(), Name: d.Name, Address: pc.info.RemoteAddr().String(),
			Client: pc.hello.ClientName + " " + pc.hello.ClientVersion,
			Since:  pc.info.established.Format(time.DateTime), Role: roles,
		})
	}
	for id, u := range e.unknown {
		st.Unknown = append(st.Unknown, Unknown{Device: id.String(), Address: u.Address, Seen: u.Seen.Format(time.DateTime)})
	}
	folders := make([]*folder, 0, len(e.folders))
	for _, f := range e.folders {
		folders = append(folders, f)
	}
	st.LastError = e.lastErr
	e.mu.Unlock()
	sort.Slice(st.Connections, func(i, j int) bool { return st.Connections[i].Device < st.Connections[j].Device })
	sort.Slice(folders, func(i, j int) bool { return folders[i].cfg.ID < folders[j].cfg.ID })
	for _, f := range folders {
		st.Folders = append(st.Folders, f.status(cfg))
	}
	return st
}

func (f *folder) status(cfg config.Config) FolderStatus {
	f.mu.Lock()
	fs := f.stats
	fs.LastError = f.lastErr
	fs.StuckDropped = f.dropped
	fs.FailingFiles = len(f.failed)
	notTaken := f.notTaken // replaced as a whole, never changed
	var latest time.Time
	for name, fl := range f.failed {
		if fl.at.After(latest) {
			latest = fl.at
			fs.FailingError = fl.at.Format(time.DateTime) + " " + name + ": " + fl.err + ". Next try at " + fl.next.Format(time.TimeOnly)
		}
	}
	var oldest *fetchState
	for _, x := range f.fetching {
		fs.FetchingFiles++
		if oldest == nil || x.started.Before(oldest.started) {
			oldest = x
		}
	}
	if oldest != nil {
		fs.Fetching = &Fetching{Name: oldest.fi.Name, Size: oldest.fi.Size, Done: oldest.done.Load(), Since: oldest.started.Format(time.DateTime)}
	}
	f.mu.Unlock()
	fs.ID, fs.Label, fs.Paused, fs.QuotaBytes = f.cfg.ID, f.cfg.Label, f.cfg.Paused, f.cfg.QuotaBytes
	fs.KeepStuck = f.cfg.KeepStuck
	fs.ServedBytes = f.servedBytes.Load()
	kept := f.keptStuck()
	fs.StuckFiles, fs.StuckBytes, fs.StuckDir = kept.files, kept.bytes, filepath.Join(f.cfg.SpoolDir, stuckDir)
	fs.FreeBytes, _ = freeBytes(f.cfg.SpoolDir)
	fs.MinFreeBytes = f.minFree
	if total, err := totalBytes(f.cfg.SpoolDir); err == nil {
		fs.QuotaOverDisk = f.cfg.QuotaBytes > total-f.minFree
	}
	peer := func(id protocol.DeviceID) PeerStat {
		d, _ := cfg.Device(id)
		ps := PeerStat{Device: id.String(), Name: d.Name}
		if pc := f.e.conn(id); pc != nil {
			ps.Connected, ps.Sharing = true, pc.isReady(f.cfg.ID)
			if ps.Encrypted = pc.isEncrypted(f.cfg.ID); ps.Encrypted {
				name := d.Name
				if name == "" {
					name = id.Short().String()
				}
				fs.LastError = string(f.cfg.Role(id)) + " " + name + " shares this folder encrypted (untrusted device), which is not supported. Remove the encryption password for this buffer there."
			}
			ps.BytesPerSecond = f.speeds[id].rate(time.Now())
		}
		return ps
	}
	if id, ok := f.cfg.Source(); ok {
		ps := peer(id)
		fs.Source = &ps
	}
	for _, id := range f.cfg.Sinks() {
		fs.Sinks = append(fs.Sinks, SinkStat{PeerStat: peer(id), Files: f.sinkCount(id), NotTaken: notTaken[id]})
	}
	return fs
}

// sinkCount returns the number of entries in a sink's index. Counting walks
// the whole index, so while it changes we count at most every 15 seconds.
func (f *folder) sinkCount(dev protocol.DeviceID) int {
	f.mu.Lock()
	c, ok := f.sinkFiles[dev]
	f.mu.Unlock()
	if ok && (!c.stale || time.Since(c.at) < 15*time.Second) {
		return c.n
	}
	c = sinkCount{at: time.Now()}
	f.mu.Lock()
	f.sinkFiles[dev] = c // a change from here on marks it stale again
	f.mu.Unlock()
	_ = f.e.st.View(f.cfg.ID, func(tx *store.Tx) error { c.n = tx.SinkCount(dev); return nil })
	f.mu.Lock()
	c.stale = f.sinkFiles[dev].stale
	f.sinkFiles[dev] = c
	f.mu.Unlock()
	return c.n
}
