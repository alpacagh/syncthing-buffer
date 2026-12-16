package engine

import (
	"strings"
	"testing"
	"time"

	"github.com/syncthing/syncthing/lib/protocol"

	"github.com/alpacagh/syncthing-buffer/internal/config"
	"github.com/alpacagh/syncthing-buffer/internal/store"
)

type fakeConn struct {
	protocol.Connection
	id     protocol.DeviceID
	closed chan error
}

func (c fakeConn) Close(err error) { c.closed <- err }

func (c fakeConn) DeviceID() protocol.DeviceID { return c.id }

// A folder that is missing from a later ClusterConfig is no longer shared.
func TestClusterConfigFolderRemoved(t *testing.T) {
	e := testEngine(t)
	sink := protocol.DeviceID{2}
	for _, id := range []string{"cam", "docs"} {
		fc := config.Folder{ID: id, SpoolDir: t.TempDir(), Devices: []config.FolderDevice{{ID: sink.String(), Role: config.RoleSink}}}
		e.cfg.Folders = append(e.cfg.Folders, fc)
		e.folders[id] = newFolder(e, fc, 0)
	}
	pc := &peerConn{id: sink, ready: map[string]bool{}, readyAt: map[string]time.Time{}, behind: map[string]int64{}, pending: map[string]bool{}, wake: make(chan struct{}, 1)}
	e.conns[sink] = pc
	folder := func(id string, devs ...protocol.DeviceID) protocol.Folder {
		f := protocol.Folder{ID: id, StopReason: protocol.FolderStopReasonRunning}
		for _, d := range devs {
			f.Devices = append(f.Devices, protocol.Device{ID: d, IndexID: 5, MaxSequence: 10})
		}
		return f
	}
	send := func(folders ...protocol.Folder) {
		t.Helper()
		if err := e.ClusterConfig(fakeConn{id: sink}, &protocol.ClusterConfig{Folders: folders}); err != nil {
			t.Fatal(err)
		}
	}
	check := func(when string, cam, docs bool) {
		t.Helper()
		if pc.isReady("cam") != cam || pc.isReady("docs") != docs {
			t.Errorf("%s: ready %v, want cam=%v docs=%v", when, pc.ready, cam, docs)
		}
	}
	send(folder("cam", e.myID, sink), folder("docs", e.myID, sink))
	check("both shared", true, true)
	pc.pending = map[string]bool{}

	send(folder("docs", e.myID, sink))
	check("cam removed", false, true)
	if _, behind := pc.behind["cam"]; behind {
		t.Error("still waiting for the index of a removed folder")
	}
	if _, quiet := pc.quietSince("cam"); quiet {
		t.Error("a sink without the folder counts as quiet")
	}
	e.folders["cam"].sendUpdate()
	e.folders["cam"].replaceIndexes()
	if _, queued := pc.pending["cam"]; queued {
		t.Error("index queued for a removed folder")
	}

	send(folder("cam", e.myID, sink), folder("docs", e.myID, sink))
	check("shared again", true, true)
	if !pc.pending["cam"] {
		t.Error("no full index after sharing again")
	}
	send(folder("cam", sink), folder("docs", e.myID, sink))
	check("cam without us", false, true)
	send()
	check("nothing shared", false, false)
}

// A share that a peer offers to us as an untrusted device is not used, and
// works once the peer has removed the password.
func TestClusterConfigEncrypted(t *testing.T) {
	for _, role := range []string{config.RoleSource, config.RoleSink} {
		e := testEngine(t)
		peer := protocol.DeviceID{2}
		e.cfg.Devices = []config.Device{{ID: peer.String(), Name: "box"}}
		e.cfg.Folders = []config.Folder{{ID: "cam", SpoolDir: t.TempDir(), QuotaBytes: 100, Devices: []config.FolderDevice{{ID: peer.String(), Role: role}}}}
		f := newFolder(e, e.cfg.Folders[0], 0)
		e.folders["cam"] = f
		closed := make(chan error, 1)
		newConn := func() *peerConn {
			pc := &peerConn{id: peer, ready: map[string]bool{}, readyAt: map[string]time.Time{}, behind: map[string]int64{}, pending: map[string]bool{}, wake: make(chan struct{}, 1)}
			e.conns[peer] = pc
			return pc
		}
		pc := newConn()
		config := func(token []byte) {
			t.Helper()
			err := e.ClusterConfig(fakeConn{id: peer, closed: closed}, &protocol.ClusterConfig{Folders: []protocol.Folder{{ID: "cam", StopReason: protocol.FolderStopReasonRunning,
				Devices: []protocol.Device{{ID: e.myID, EncryptionPasswordToken: token}, {ID: peer, IndexID: 5, MaxSequence: 10}}}}})
			if err != nil {
				t.Fatal(err)
			}
		}
		index := func(name string, seq int64) {
			t.Helper()
			if err := f.receiveIndex(peer, []protocol.FileInfo{{Name: name, Size: 1, Version: ver(1), Sequence: seq}}, seq, true); err != nil {
				t.Fatal(err)
			}
			f.flushIndexes()
		}
		check := func(when string, names int, maxSeq int64, ready bool) {
			t.Helper()
			n := 0
			var pi store.PeerIndex
			_ = e.st.View("cam", func(tx *store.Tx) error {
				pi = tx.Peer(peer)
				for _, name := range []string{"x", "y", "z"} {
					_, src := tx.Source(name)
					_, sink := tx.Sink(peer, name)
					if src || sink {
						n++
					}
				}
				return nil
			})
			if n != names || pi.MaxSeq != maxSeq || pc.isReady("cam") != ready {
				t.Errorf("%s, %s: %d names, up to %d, ready %v", role, when, n, pi.MaxSeq, pc.isReady("cam"))
			}
		}
		config(nil)
		index("x", 10)
		check("plain", 1, 10, true)
		config([]byte("token"))
		index("y", 11)
		check("encrypted", 1, 10, false)
		if msg := f.status(e.cfg).LastError; !strings.Contains(msg, role+" box") || !strings.Contains(msg, "encrypted") {
			t.Errorf("%s: status says %q", role, msg)
		}
		config(nil) // the peer would go on after what it has sent: "y" would be missing
		select {
		case <-closed:
		case <-time.After(5 * time.Second):
			t.Fatalf("%s: not reconnected after the password was removed", role)
		}
		pc = newConn()
		config(nil)
		index("y", 11)
		check("plain again", 2, 11, true)
		if msg := f.status(e.cfg).LastError; msg != "" {
			t.Errorf("%s: status still says %q", role, msg)
		}
	}
}

func TestPruneUnknown(t *testing.T) {
	e := testEngine(t)
	now := time.Now()
	e.unknown[protocol.DeviceID{1, 1}] = unknownDevice{Seen: now.Add(-25 * time.Hour)}
	for i := range 30 {
		e.unknown[protocol.DeviceID{byte(i)}] = unknownDevice{Seen: now.Add(-time.Duration(i+1) * time.Minute)}
	}
	e.noteUnknown(protocol.DeviceID{99}, "1.2.3.4:5")
	if len(e.unknown) != unknownMax {
		t.Errorf("%d unknown devices kept", len(e.unknown))
	}
	for _, id := range []protocol.DeviceID{{99}, {0}, {18}} {
		if _, ok := e.unknown[id]; !ok {
			t.Errorf("recent device %v forgotten", id[0])
		}
	}
	e.pruneUnknown(now.Add(unknownKeep + time.Minute))
	if len(e.unknown) != 0 {
		t.Errorf("%d kept after a day", len(e.unknown))
	}
}

func TestForgetConnections(t *testing.T) {
	e := testEngine(t)
	a, b, fresh := &peerConn{id: protocol.DeviceID{1}}, &peerConn{id: protocol.DeviceID{2}}, &peerConn{id: protocol.DeviceID{2}}
	e.conns[a.id], e.conns[b.id] = a, fresh
	e.forget([]*peerConn{a, b})
	if e.conn(a.id) != nil || e.conn(b.id) != fresh {
		t.Errorf("left: %v", e.conns)
	}
}
