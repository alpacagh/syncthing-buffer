package engine

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/syncthing/syncthing/lib/protocol"

	"github.com/alpacagh/syncthing-buffer/internal/config"
	"github.com/alpacagh/syncthing-buffer/internal/store"
)

func ver(v uint64) protocol.Vector {
	return protocol.Vector{Counters: []protocol.Counter{{ID: 1, Value: v}}}
}

func TestRetryDelay(t *testing.T) {
	for count, want := range map[int]time.Duration{1: 30 * time.Second, 2: time.Minute, 3: 2 * time.Minute, 7: 32 * time.Minute, 8: time.Hour, 1000: time.Hour} {
		if got := retryDelay(count); got != want {
			t.Errorf("after %d failures: %v, want %v", count, got, want)
		}
	}
}

func TestFetchFailed(t *testing.T) {
	e := testEngine(t)
	src := protocol.DeviceID{1}
	f := newFolder(e, config.Folder{ID: "cam", SpoolDir: t.TempDir(), QuotaBytes: 1 << 20,
		Devices: []config.FolderDevice{{ID: src.String(), Role: config.RoleSource}}}, 0)
	put := func(fi protocol.FileInfo) {
		if err := e.st.Update("cam", func(tx *store.Tx) error { return tx.PutSource(fi) }); err != nil {
			t.Fatal(err)
		}
		f.dirty[fi.Name] = true
		f.iterate(context.Background())
	}
	a := protocol.FileInfo{Name: "a", Size: 1, Version: ver(1)}
	put(a)
	now := time.Now()
	f.fetchFailed(a, errors.New("no"), now)
	f.fetchFailed(a, errors.New("no"), now)
	if fl := f.failed["a"]; fl.count != 2 || !fl.next.Equal(now.Add(time.Minute)) {
		t.Fatalf("after two failures: %+v", fl)
	}
	put(a) // announced again, unchanged
	if f.failed["a"].count != 2 {
		t.Error("forgotten although the version is the same")
	}
	old := a
	a.Version = ver(2)
	put(a)
	if len(f.failed) != 0 {
		t.Errorf("new version does not start afresh: %+v", f.failed)
	}
	f.fetchFailed(old, errors.New("no"), now) // the old download ends only now
	if len(f.failed) != 0 {
		t.Error("failure of an old version counted for the new one")
	}
	f.fetchFailed(a, errors.New("no"), now)
	a.Deleted, a.Size, a.Version = true, 0, ver(3)
	put(a)
	if len(f.failed) != 0 {
		t.Error("still failing after the source deleted it")
	}
}

func TestDropLost(t *testing.T) {
	e := testEngine(t)
	f := newFolder(e, config.Folder{ID: "cam", SpoolDir: filepath.Join(t.TempDir(), "spool"), QuotaBytes: 1 << 20}, 0)
	if err := f.claimSpoolDir(); err != nil {
		t.Fatal(err)
	}
	files := map[string]protocol.FileInfo{}
	for _, name := range []string{"good", "missing", "short", "dir"} {
		fi := protocol.FileInfo{Name: name, Size: 1, Version: ver(1)}
		switch name {
		case "short":
			fi.Size = 2
		case "dir":
			fi.Type, fi.Size = protocol.FileInfoTypeDirectory, 0
		}
		if name == "good" || name == "short" {
			write(t, f.spoolPath(fi))
		}
		files[name] = fi
		if err := e.st.Update("cam", func(tx *store.Tx) error {
			_ = tx.PutSource(fi)
			return tx.PutAnnounced(announceCopy(tx, fi))
		}); err != nil {
			t.Fatal(err)
		}
	}
	f.checkHeld()
	f.iterate(context.Background())
	if len(f.held) != 2 || f.held["good"].size != 1 {
		t.Errorf("held: %v", f.held)
	}
	if _, ok := f.pending["missing"]; !ok || len(f.pending) != 2 {
		t.Errorf("pending: %v", f.pending)
	}
	if exists(f.spoolPath(files["short"])) {
		t.Error("incomplete file left in the spool")
	}

	// With its disk not mounted, the share must neither forget the files nor start.
	if err := os.RemoveAll(f.cfg.SpoolDir); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(f.cfg.SpoolDir, 0o755); err != nil {
		t.Fatal(err)
	}
	f.dropLost([]protocol.FileInfo{files["good"]})
	if _, ok := f.held["good"]; !ok {
		t.Error("file forgotten while the disk is not mounted")
	}
	if err := f.claimSpoolDir(); err == nil || hasMarker(f.cfg.SpoolDir) {
		t.Errorf("share starts although its disk is not mounted: %v", err)
	}
	write(t, filepath.Join(f.cfg.SpoolDir, spoolMarker)) // the way out given in the message
	if err := f.claimSpoolDir(); err != nil {
		t.Error(err)
	}
	f.checkHeld()
	if len(f.held) != 1 {
		t.Errorf("lost file still held: %v", f.held)
	}
}

func TestReplaceDue(t *testing.T) {
	now := time.Now()
	for _, c := range []struct {
		name                    string
		evicted, sending        int
		quietFor, sinceLastFull time.Duration
		want                    bool
	}{
		{"nothing evicted", 0, 0, time.Hour, time.Hour, false},
		{"idle", 1, 0, replaceIdle, time.Second, true},
		{"busy", 5, 0, time.Second, time.Minute, false},
		{"slow block on its way", 5, 1, time.Minute, time.Minute, false},
		{"busy for long", 1, 1, time.Second, replaceAfter, true},
		{"busy, many evicted", replaceEntries, 1, time.Second, time.Second, true},
	} {
		p := &peerConn{activeAt: map[string]time.Time{"cam": now.Add(-c.quietFor)}, sending: map[string]int{"cam": c.sending},
			fullAt: map[string]time.Time{"cam": now.Add(-c.sinceLastFull)}, stale: map[string]int{}}
		if got := p.replaceDue("cam", c.evicted, now); got != c.want {
			t.Errorf("%s: %v, want %v", c.name, got, c.want)
		}
	}
}

// A complete file is kept if the source deleted it during the last moments of
// the download, and discarded if the source has another version.
func TestStoreFetched(t *testing.T) {
	concurrent := protocol.Vector{Counters: []protocol.Counter{{ID: 2, Value: 1}}}
	for _, c := range []struct {
		name      string
		cur       *protocol.FileInfo
		propagate bool
		want      bool
	}{
		{"unchanged", &protocol.FileInfo{Version: ver(1), Size: 1}, false, true},
		{"deleted", &protocol.FileInfo{Version: ver(2), Deleted: true}, false, true},
		{"deleted, deletes are passed on", &protocol.FileInfo{Version: ver(2), Deleted: true}, true, false},
		{"concurrent delete", &protocol.FileInfo{Version: concurrent, Deleted: true}, false, false},
		{"newer version", &protocol.FileInfo{Version: ver(2), Size: 1}, false, false},
		{"concurrent version", &protocol.FileInfo{Version: concurrent, Size: 1}, false, false},
		{"not in the index", nil, false, false},
	} {
		t.Run(c.name, func(t *testing.T) {
			e := testEngine(t)
			f := newFolder(e, config.Folder{ID: "cam", SpoolDir: t.TempDir(), QuotaBytes: 1 << 20, PropagateDeletes: c.propagate}, 0)
			if err := e.st.Update("cam", func(tx *store.Tx) error {
				if c.cur == nil {
					return nil
				}
				c.cur.Name = "a"
				return tx.PutSource(*c.cur)
			}); err != nil {
				t.Fatal(err)
			}
			fi := protocol.FileInfo{Name: "a", Size: 1, Version: ver(1)}
			partial := filepath.Join(f.cfg.SpoolDir, partialDir, "a")
			write(t, partial)
			_, err := f.storeFetched(fi, partial)
			if c.want != (err == nil) || !c.want && !errors.Is(err, errStale) {
				t.Fatalf("err = %v, want kept = %v", err, c.want)
			}
			if exists(partial) || exists(f.spoolPath(fi)) != c.want {
				t.Errorf("partial left: %v, in the spool: %v", exists(partial), exists(f.spoolPath(fi)))
			}
			f.iterate(context.Background())
			if held := f.held["a"].size > 0; held != c.want { // an announced delete has no size
				t.Errorf("held = %v after the next round", held)
			}
			if gone := c.cur != nil && c.cur.Deleted && c.want; (f.stats.GoneFiles == 1) != gone {
				t.Errorf("%d files deleted on the source", f.stats.GoneFiles)
			}
		})
	}
}

func TestWaitsForDisk(t *testing.T) {
	for _, c := range []struct {
		name           string
		sizes          []int64
		used, diskRoom int64
		want           bool
	}{
		{"nothing pending", nil, 0, 0, false},
		{"enough room", []int64{50}, 0, 60, false},
		{"disk full", []int64{50, 80}, 0, 40, true},
		{"less free than to be kept", []int64{50}, 0, -10, true},
		{"a small one fits", []int64{50, 10}, 0, 40, false},
		{"quota full as well", []int64{50}, 60, 40, false},
		{"too large for the quota anyway", []int64{200}, 0, 40, false},
	} {
		f := newFolder(testEngine(t), config.Folder{ID: "cam", QuotaBytes: 100}, 0)
		for i, size := range c.sizes {
			f.pending[string(rune('a'+i))] = pendingFile{size: size}
		}
		if got := f.waitsForDisk(c.used, c.diskRoom); got != c.want {
			t.Errorf("%s: %v, want %v", c.name, got, c.want)
		}
	}
}

// Small files overtake a large one that does not fit, but not forever.
func TestChooseNext(t *testing.T) {
	f := newFolder(testEngine(t), config.Folder{ID: "cam", QuotaBytes: 100}, 0)
	now := time.Now()
	const roomy = 1 << 40
	var busy map[string]*fetchState // being fetched
	check := func(when string, used, diskRoom int64, after time.Duration, next, hold string) {
		t.Helper()
		n, h := f.chooseNext(used, diskRoom, busy, now.Add(after))
		if n != next || h != hold {
			t.Errorf("%s: next %q, hold %q; want %q, %q", when, n, h, next, hold)
		}
	}
	f.pending = map[string]pendingFile{"huge": {size: 101, modifiedS: 1}, "big": {size: 80, modifiedS: 2}, "small": {size: 10, modifiedS: 3}, "small2": {size: 5, modifiedS: 4}}
	check("empty spool", 0, roomy, 0, "big", "")
	check("does not fit", 50, roomy, 0, "small", "")
	check("still overtaken", 50, roomy, 29*time.Minute, "small", "")
	check("waited long enough", 50, roomy, 30*time.Minute, "", "big")
	check("fits now", 20, roomy, 31*time.Minute, "big", "")
	busy = map[string]*fetchState{"big": {}}
	check("files being fetched are left out", 20, roomy, 31*time.Minute, "small", "")
	busy = nil

	f.failed["big"] = failure{next: now.Add(2 * time.Hour)}
	check("failing files don't hold up others", 50, roomy, time.Hour, "small", "")
	delete(f.failed, "big")
	check("nor files that cannot fit on the disk", 50, 20, time.Hour, "small", "")
	check("but they do if emptying the spool helps", 50, 30, time.Hour, "", "big")

	delete(f.pending, "big")
	check("large one gone", 50, roomy, time.Hour, "small", "")
	f.pending["big"] = pendingFile{size: 80, modifiedS: 2}
	check("waits afresh when it is back", 50, roomy, 2*time.Hour, "small", "")

	f.pending["older"] = pendingFile{size: 60, modifiedS: 1}
	check("an even older one starts its own wait", 50, roomy, 150*time.Minute, "small", "")
	delete(f.pending, "older")
	check("the first one kept its time", 50, roomy, 150*time.Minute, "", "big")
}

func TestCountNotTaken(t *testing.T) {
	now := time.Now()
	for _, c := range []struct {
		name        string
		quiet, held time.Duration
		sf          *store.SinkFile
		gone        bool
		want        int
	}{
		{"not taken", 2 * time.Hour, 2 * time.Hour, nil, false, 1},
		{"changed on the sink", 2 * time.Hour, 2 * time.Hour, &store.SinkFile{Version: ver(1), Invalid: true}, false, 1},
		{"sink has been busy", time.Minute, 2 * time.Hour, nil, false, 0},
		{"file is new", 2 * time.Hour, time.Minute, nil, false, 0},
		{"sink has it", 2 * time.Hour, 2 * time.Hour, &store.SinkFile{Version: ver(1)}, false, 0},
		{"deleted on the source", 2 * time.Hour, 2 * time.Hour, nil, true, 0},
	} {
		e := testEngine(t)
		sink := protocol.DeviceID{2}
		f := newFolder(e, config.Folder{ID: "cam", SpoolDir: t.TempDir(), QuotaBytes: 100, Devices: []config.FolderDevice{{ID: sink.String(), Role: config.RoleSink}}}, 0)
		e.conns[sink] = &peerConn{id: sink, ready: map[string]bool{"cam": true}, readyAt: map[string]time.Time{"cam": now.Add(-c.quiet)}, behind: map[string]int64{}}
		if err := e.st.Update("cam", func(tx *store.Tx) error {
			if c.sf != nil {
				_ = tx.PutSink(sink, "a", *c.sf)
			}
			return tx.PutAnnounced(protocol.FileInfo{Name: "a", Size: 1, Version: ver(1), Sequence: 1})
		}); err != nil {
			t.Fatal(err)
		}
		f.held["a"] = heldFile{seq: 1, size: 1, at: now.Add(-c.held)}
		if c.gone {
			f.gone["a"] = now
		}
		f.countNotTaken(now)
		if got := f.notTaken[sink]; got != c.want {
			t.Errorf("%s: %d, want %d", c.name, got, c.want)
		}
	}
}
