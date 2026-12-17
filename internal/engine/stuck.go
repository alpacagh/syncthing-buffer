package engine

import (
	"errors"
	"fmt"
	"io/fs"
	"log/slog"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"
	"unicode"

	"github.com/syncthing/syncthing/lib/protocol"

	"github.com/alpacagh/syncthing-buffer/internal/store"
)

// A buffered file gets stuck when the source deletes it and the sinks hear of
// that before they have taken the file from us: to them the delete is the
// newest version, so they never ask for the older one. Whether a sink has heard
// of a delete shows in its ClusterConfig, which says how much of every other
// device's index it has. As it only comes when the sink connects, we may have to
// reconnect to find out. A sink that has been quiet for a while is not
// downloading the file any more either.

const (
	stuckDir = "stuck"     // below the spool directory
	stuckLog = "stuck.log" // in stuckDir
)

// stuckAfter is how long the sinks must have been quiet. The environment
// variable is for tests.
var stuckAfter = func() time.Duration {
	if d, err := time.ParseDuration(os.Getenv("STBUFFER_STUCK_AFTER")); err == nil && d > 0 {
		return d
	}
	return 10 * time.Minute
}()

// stuckAsk is how often we reconnect to a sink to ask again.
const stuckAsk = time.Hour

// peerKnowledge is what a peer said when it connected: up to which sequence it
// has the indexes of the other devices in the folder.
type peerKnowledge struct {
	at    time.Time
	index map[protocol.DeviceID]store.PeerIndex
}

// heard reports whether the sink is known to have heard that the source
// deleted the file. ask is true if it may have heard since it connected.
func (f *folder) heard(tx *store.Tx, sink protocol.DeviceID, k peerKnowledge, del protocol.FileInfo, since, now time.Time) (heard, ask bool) {
	deleted := func(sf store.SinkFile, ok bool) bool {
		return ok && sf.Deleted && !sf.Invalid && sf.Version.GreaterEqual(del.Version)
	}
	if deleted(tx.Sink(sink, del.Name)) {
		return true, false
	}
	linked := false
	has := func(dev protocol.DeviceID, seq int64) bool {
		theirs, ok := k.index[dev]
		linked = linked || ok
		return ok && seq > 0 && theirs.IndexID != 0 && theirs.IndexID == tx.Peer(dev).IndexID && theirs.MaxSeq >= seq
	}
	if src, ok := f.cfg.Source(); ok && has(src, del.Sequence) {
		return true, false
	}
	// Another sink that applies deletes passes them on.
	for _, other := range f.cfg.Sinks() {
		if sf, ok := tx.Sink(other, del.Name); other != sink && deleted(sf, ok) && has(other, sf.Seq) {
			return true, false
		}
	}
	return false, linked && (k.at.Before(since) || now.Sub(k.at) >= stuckAsk)
}

// reconnect closes a sink's connection if nothing is going on there in any
// share. It comes back within seconds, and says what it knows.
func (e *Engine) reconnect(pc *peerConn, now time.Time) {
	e.mu.Lock()
	for _, f := range e.folders {
		f.mu.Lock()
		busy := false
		for _, fs := range f.fetching {
			busy = busy || fs.source == pc.id
		}
		f.mu.Unlock()
		if busy {
			e.mu.Unlock()
			return
		}
	}
	e.mu.Unlock()
	pc.mu.Lock()
	if pc.asked {
		pc.mu.Unlock()
		return
	}
	for id, at := range pc.activeAt {
		if pc.sending[id] > 0 || now.Sub(at) < min(scaled(time.Minute), stuckAfter) {
			pc.mu.Unlock()
			return
		}
	}
	pc.asked = true
	pc.mu.Unlock()
	slog.Info("reconnecting to ask the sink what it knows", "device", pc.id.Short())
	if pc.conn != nil {
		go pc.conn.Close(errAsk)
	}
}

var errAsk = errors.New("reconnecting for a new cluster config")

// noteActive records that the peer is doing something in the folder. sending
// is 1 when it has asked for a block, and -1 when that block has gone out.
func (p *peerConn) noteActive(folder string, sending int) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.activeAt == nil {
		p.activeAt, p.sending = map[string]time.Time{}, map[string]int{}
	}
	p.activeAt[folder] = time.Now()
	p.sending[folder] += sending
}

// quietSince returns since when the peer, with the folder running and its
// index received, has not been doing anything in it. ok is false if it is busy
// or not there.
func (p *peerConn) quietSince(folder string) (since time.Time, ok bool) {
	readyAt, ready, caughtUp := p.indexState(folder)
	if !ready || !caughtUp {
		return time.Time{}, false
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if at := p.activeAt[folder]; at.After(readyAt) {
		readyAt = at
	}
	return readyAt, p.sending[folder] == 0
}

// noteGone keeps track of announced entries that the source has deleted.
func (f *folder) noteGone(name string, gone bool, since map[string]time.Time) {
	if !gone {
		delete(f.gone, name)
	} else if at, ok := since[name]; ok {
		f.gone[name] = at
	} else {
		f.gone[name] = time.Now()
	}
}

// stuck returns the names of stuck entries; true means that a sink has it.
func (f *folder) stuck(now time.Time) map[string]bool {
	sinks := f.cfg.Sinks()
	if len(f.gone) == 0 || len(sinks) == 0 {
		return nil
	}
	knows := map[protocol.DeviceID]peerKnowledge{} // of the quiet sinks
	conns := map[protocol.DeviceID]*peerConn{}
	ask := map[protocol.DeviceID]bool{}
	for _, s := range sinks {
		if pc := f.e.conn(s); pc != nil {
			if since, ok := pc.quietSince(f.cfg.ID); ok && now.Sub(since) >= stuckAfter {
				pc.mu.Lock()
				knows[s], conns[s] = pc.knows[f.cfg.ID], pc
				pc.mu.Unlock()
			}
		}
	}
	res := map[string]bool{}
	_ = f.e.st.View(f.cfg.ID, func(tx *store.Tx) error {
		for name, since := range f.gone {
			if now.Sub(since) < stuckAfter {
				continue
			}
			ann, ok := tx.AnnouncedMeta(name)
			if !ok {
				continue
			}
			src, ok := tx.SourceMeta(name)
			if !ok || !src.IsDeleted() {
				continue
			}
			onSink, all := false, true
			for _, s := range sinks {
				sf, ok := tx.Sink(s, name)
				if confirmedBy(sf, ok, ann) {
					onSink = true
				} else if !f.cfg.KeepStuck && supersededBy(sf, ok, ann) {
					onSink = true // it followed the delete, so nothing is lost there
				} else if k, quiet := knows[s]; !quiet {
					all = false // it may still take the file
				} else if heard, again := f.heard(tx, s, k, src, since, now); !heard {
					all = false
					ask[s] = ask[s] || again
				}
			}
			if all {
				res[name] = onSink
			}
		}
		return nil
	})
	for s := range ask {
		if ask[s] {
			f.e.reconnect(conns[s], now)
		}
	}
	return res
}

// clearStuck removes stuck entries from our index and frees their quota. Files
// that no sink has are moved to the stuck directory if the share is set to
// keep them, and dropped otherwise. It returns how many entries it removed.
func (f *folder) clearStuck(now time.Time) int {
	f.annMu.Lock()
	defer f.annMu.Unlock()
	stuck := f.stuck(now)
	if len(stuck) == 0 {
		return 0
	}
	var remove []string // spool files
	var names []string
	dropped := 0
	for name, onSink := range stuck {
		var fi protocol.FileInfo
		_ = f.e.st.View(f.cfg.ID, func(tx *store.Tx) error { fi, _ = tx.AnnouncedMeta(name); return nil })
		switch {
		case !needsData(fi): // a directory or the like: nothing to keep
		case onSink:
			remove = append(remove, f.spoolPath(fi))
		case f.cfg.KeepStuck:
			// Moving takes no extra space. The file no longer counts for the
			// quota, but it does take disk space, so "keep free on disk" holds.
			to, err := f.keepStuck(fi, now)
			if err != nil {
				f.setErr("keep stuck file %s: %v", name, err)
				continue // stays cached, try again
			}
			slog.Warn("no sink wants this file, deleted on the source: kept it", "folder", f.cfg.ID, "file", name, "as", to)
		default:
			slog.Warn("no sink wants this file, deleted on the source: dropped it", "folder", f.cfg.ID, "file", name)
			remove = append(remove, f.spoolPath(fi))
			dropped++
		}
		names = append(names, name)
	}
	if len(names) == 0 {
		return 0
	}
	err := f.e.st.Update(f.cfg.ID, func(tx *store.Tx) error {
		for _, name := range names {
			if err := tx.DeleteAnnounced(name); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		f.setErr("clear stuck files: %v", err)
		return 0
	}
	f.mu.Lock()
	for _, name := range names {
		delete(f.held, name)
		delete(f.gone, name)
		f.dirty[name] = true
	}
	f.dropped += dropped
	f.kept.at = time.Time{} // count again
	f.mu.Unlock()
	for _, p := range remove {
		_ = os.Remove(p)
	}
	return len(names)
}

// keepStuck moves a file from the spool to the stuck directory, under its own
// name, and notes it in the log there. It returns the path below that directory.
func (f *folder) keepStuck(fi protocol.FileInfo, now time.Time) (string, error) {
	from := f.spoolPath(fi)
	if _, err := os.Stat(from); err != nil {
		if os.IsNotExist(err) { // moved already, but we were stopped before noting it
			return "", nil
		}
		return "", err
	}
	name := filepath.FromSlash(fi.Name)
	if !filepath.IsLocal(name) {
		return "", fmt.Errorf("unsafe file name")
	}
	root := filepath.Join(f.cfg.SpoolDir, stuckDir)
	if err := os.MkdirAll(filepath.Join(root, filepath.Dir(name)), 0o755); err != nil {
		return "", err
	}
	// Opened first, so that a file called like the log gets another name.
	log, err := os.OpenFile(filepath.Join(root, stuckLog), os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o644)
	if err != nil {
		return "", err
	}
	defer log.Close()
	name = freeName(root, name, now)
	to := filepath.Join(root, name)
	if err := os.Rename(from, to); err != nil {
		return "", err
	}
	_ = os.Chtimes(to, time.Time{}, fi.ModTime())
	line := now.Format(time.RFC3339) + "\t" + printable(fi.Name)
	if kept := filepath.ToSlash(name); kept != fi.Name {
		line += "\tkept as " + printable(kept)
	}
	if _, err := log.WriteString(line + "\n"); err != nil {
		slog.Warn("cannot write the log of stuck files", "folder", f.cfg.ID, "err", err)
	}
	return name, nil
}

// freeName returns name, or if that is taken, name with the time added.
func freeName(root, name string, now time.Time) string {
	ext := filepath.Ext(name)
	base := strings.TrimSuffix(name, ext) + "~" + now.Format("20060102-150405")
	for i := 1; ; i++ {
		if _, err := os.Lstat(filepath.Join(root, name)); err != nil {
			return name
		}
		name = base + ext
		if i > 1 {
			name = base + "-" + strconv.Itoa(i) + ext
		}
	}
}

// printable keeps a name on one line of the log.
func printable(name string) string {
	if strings.ContainsFunc(name, unicode.IsControl) {
		return strconv.Quote(name)
	}
	return name
}

type keptCount struct {
	files int
	bytes int64
	at    time.Time
}

// keptStuck counts the files in the stuck directory, at most every 30 seconds.
// The user may remove them at any time.
func (f *folder) keptStuck() keptCount {
	f.mu.Lock()
	k := f.kept
	f.mu.Unlock()
	if time.Since(k.at) < scaled(30*time.Second) {
		return k
	}
	k = keptCount{at: time.Now()}
	root := filepath.Join(f.cfg.SpoolDir, stuckDir)
	_ = filepath.WalkDir(root, func(path string, d fs.DirEntry, err error) error {
		if err != nil || !d.Type().IsRegular() || path == filepath.Join(root, stuckLog) {
			return nil
		}
		if info, err := d.Info(); err == nil {
			k.files++
			k.bytes += info.Size()
		}
		return nil
	})
	f.mu.Lock()
	f.kept = k
	f.mu.Unlock()
	return k
}
