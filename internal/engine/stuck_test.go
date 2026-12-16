package engine

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/syncthing/syncthing/lib/protocol"

	"github.com/alpacagh/syncthing-buffer/internal/config"
	"github.com/alpacagh/syncthing-buffer/internal/store"
)

func TestStuck(t *testing.T) {
	src, sink, sink2 := protocol.DeviceID{1}, protocol.DeviceID{2}, protocol.DeviceID{3}
	const name = "DCIM/IMG 1.jpg"
	type lab struct {
		f           *folder
		pc, pc2     *peerConn
		spool       string
		announce    func(name string, deleted bool)
		knows       func(age time.Duration, index map[protocol.DeviceID]store.PeerIndex) // what sink said when it connected
		sinkDeleted func(dev protocol.DeviceID, seq int64)
	}
	cases := []struct {
		name  string
		asked bool // reconnected to the sink, to hear what it knows
		keep  bool
		all   bool // two sinks, "all"
		two   bool // two sinks, "any"
		setup func(l *lab)
		gone  bool // no longer announced, nor in the spool
		kept  string
	}{
		{name: "dropped", gone: true},
		{name: "kept", keep: true, gone: true, kept: name},
		{name: "name taken", keep: true, gone: true, kept: "DCIM/IMG 1~", setup: func(l *lab) {
			write(t, filepath.Join(l.spool, stuckDir, name))
		}},
		{name: "deleted just now", setup: func(l *lab) { l.f.gone[name] = time.Now() }},
		{name: "sink offline", setup: func(l *lab) { delete(l.f.e.conns, sink) }},
		{name: "sink connected just now", setup: func(l *lab) { l.pc.readyAt["cam"] = time.Now() }},
		{name: "sink still sending its index", setup: func(l *lab) { l.pc.behind["cam"] = 99 }},
		{name: "sink active", setup: func(l *lab) { l.pc.noteActive("cam", 0) }},
		{name: "block on its way", setup: func(l *lab) {
			l.pc.noteActive("cam", 1)
			l.pc.activeAt["cam"] = time.Now().Add(-time.Hour)
		}},
		{name: "other files are waiting too", gone: true, setup: func(l *lab) { l.announce("other.jpg", false) }},
		{name: "sink not linked to the source", setup: func(l *lab) { l.knows(2*time.Hour, map[protocol.DeviceID]store.PeerIndex{}) }},
		{name: "sink linked, had not heard when it connected", setup: func(l *lab) {
			l.knows(30*time.Minute, map[protocol.DeviceID]store.PeerIndex{src: {IndexID: 7, MaxSeq: 4}})
		}},
		{name: "sink linked, connected before the delete", asked: true, setup: func(l *lab) {
			l.knows(2*time.Hour, map[protocol.DeviceID]store.PeerIndex{src: {IndexID: 7, MaxSeq: 4}})
		}},
		{name: "sink knows an older index of the source", setup: func(l *lab) {
			l.knows(30*time.Minute, map[protocol.DeviceID]store.PeerIndex{src: {IndexID: 6, MaxSeq: 99}})
		}},
		{name: "sink has the delete itself", gone: true, setup: func(l *lab) {
			l.knows(30*time.Minute, map[protocol.DeviceID]store.PeerIndex{})
			l.sinkDeleted(sink, 3)
		}},
		{name: "sink has the delete itself, to be kept", keep: true, gone: true, kept: name, setup: func(l *lab) {
			l.knows(30*time.Minute, map[protocol.DeviceID]store.PeerIndex{})
			l.sinkDeleted(sink, 3)
		}},
		{name: "heard from a sink that applies deletes", gone: true, two: true, setup: func(l *lab) {
			l.knows(30*time.Minute, map[protocol.DeviceID]store.PeerIndex{sink2: {IndexID: 8, MaxSeq: 3}})
			l.sinkDeleted(sink2, 3)
		}},
		{name: "not yet heard from such a sink", two: true, setup: func(l *lab) {
			l.knows(30*time.Minute, map[protocol.DeviceID]store.PeerIndex{sink2: {IndexID: 8, MaxSeq: 2}})
			l.sinkDeleted(sink2, 3)
		}},
		{name: "all: one sink has it, the other does not want it", keep: true, all: true, gone: true},
		{name: "all: one sink has it, the other is offline", keep: true, all: true, setup: func(l *lab) { delete(l.f.e.conns, sink) }},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			e := testEngine(t)
			spool := t.TempDir()
			fc := config.Folder{ID: "cam", SpoolDir: spool, QuotaBytes: 1 << 20, KeepStuck: c.keep, Devices: []config.FolderDevice{
				{ID: src.String(), Role: config.RoleSource}, {ID: sink.String(), Role: config.RoleSink}}}
			if c.all || c.two {
				if c.all {
					fc.Confirm = "all"
				}
				fc.Devices = append(fc.Devices, config.FolderDevice{ID: sink2.String(), Role: config.RoleSink})
			}
			f := newFolder(e, fc, 0)
			l := &lab{f: f, spool: spool}
			conn := func(id protocol.DeviceID) *peerConn {
				pc := &peerConn{id: id, ready: map[string]bool{"cam": true}, readyAt: map[string]time.Time{"cam": time.Now().Add(-time.Hour)},
					behind: map[string]int64{}, pending: map[string]bool{}, wake: make(chan struct{}, 1)}
				e.conns[id] = pc
				return pc
			}
			l.pc, l.pc2 = conn(sink), conn(sink2)
			l.knows = func(age time.Duration, index map[protocol.DeviceID]store.PeerIndex) {
				l.pc.knows = map[string]peerKnowledge{"cam": {at: time.Now().Add(-age), index: index}}
			}
			l.knows(2*time.Hour, map[protocol.DeviceID]store.PeerIndex{src: {IndexID: 7, MaxSeq: 5}})
			ver := func(v uint64) protocol.Vector {
				return protocol.Vector{Counters: []protocol.Counter{{ID: 1, Value: v}}}
			}
			l.announce = func(name string, deleted bool) {
				fi := protocol.FileInfo{Name: name, Size: 1, Version: ver(1), ModifiedS: 1700000000}
				write(t, f.spoolPath(fi))
				if err := e.st.Update("cam", func(tx *store.Tx) error {
					if err := tx.PutAnnounced(announceCopy(tx, fi)); err != nil {
						return err
					}
					if deleted {
						fi.Deleted, fi.Size, fi.Version, fi.Sequence = true, 0, ver(2), 5
					}
					return tx.PutSource(fi)
				}); err != nil {
					t.Fatal(err)
				}
				f.allDirty = true
			}
			l.sinkDeleted = func(dev protocol.DeviceID, seq int64) {
				_ = e.st.Update("cam", func(tx *store.Tx) error {
					return tx.PutSink(dev, name, store.SinkFile{Version: ver(2), Deleted: true, Seq: seq})
				})
			}
			_ = e.st.Update("cam", func(tx *store.Tx) error {
				_ = tx.SetPeer(sink2, store.PeerIndex{IndexID: 8, MaxSeq: 9})
				return tx.SetPeer(src, store.PeerIndex{IndexID: 7, MaxSeq: 9})
			})
			l.announce(name, true)
			if c.all {
				_ = e.st.Update("cam", func(tx *store.Tx) error { return tx.PutSink(sink2, name, store.SinkFile{Version: ver(1)}) })
			}
			f.iterate(context.Background())
			if f.stats.GoneFiles != 1 || f.stats.CachedFiles != 1 {
				t.Fatalf("after the delete: %+v", f.stats)
			}
			f.gone[name] = time.Now().Add(-time.Hour)
			if c.setup != nil {
				c.setup(l)
			}
			f.iterate(context.Background())

			inSpool := exists(f.spoolPath(protocol.FileInfo{Name: name, Version: ver(1)}))
			_, announced := f.held[name]
			if gone := !inSpool && !announced; gone != c.gone {
				t.Errorf("gone = %v, want %v (in the spool: %v)", gone, c.gone, inSpool)
			}
			if l.pc.asked != c.asked {
				t.Errorf("asked = %v, want %v", l.pc.asked, c.asked)
			}
			if c.gone && len(f.held) == 0 && f.stats.UsedBytes != 0 {
				t.Errorf("still counts for the quota: %d", f.stats.UsedBytes)
			}
			log, _ := os.ReadFile(filepath.Join(spool, stuckDir, stuckLog))
			if c.kept == "" {
				if len(log) > 0 {
					t.Errorf("unexpected log: %s", log)
				}
				return
			}
			found, _ := filepath.Glob(filepath.Join(spool, stuckDir, c.kept+"*"))
			if len(found) != 1 {
				t.Fatalf("kept files: %v", found)
			}
			if info, err := os.Stat(found[0]); err != nil || info.ModTime().Unix() != 1700000000 {
				t.Errorf("kept file: %v, %v", info, err)
			}
			if !strings.Contains(string(log), "\t"+name) || strings.Count(string(log), "\n") != 1 {
				t.Errorf("log: %q", log)
			}
		})
	}
}
