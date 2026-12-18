package engine

import (
	"errors"
	"io/fs"
	"log/slog"
	"os"
	"path/filepath"
	"time"

	"github.com/syncthing/syncthing/lib/protocol"

	"github.com/alpacagh/syncthing-buffer/internal/store"
)

// --- files that cannot be fetched ---

var fetchRetryMin = scaled(30 * time.Second)

const fetchRetryMax = time.Hour

// failure is a file whose download failed. Until next, other files go first.
type failure struct {
	version protocol.Vector
	count   int
	at      time.Time
	next    time.Time
	err     string
}

func retryDelay(count int) time.Duration {
	d := fetchRetryMin
	for i := 1; i < count && d < fetchRetryMax; i++ {
		d *= 2
	}
	return min(d, fetchRetryMax)
}

// fetchFailed notes that a download failed, unless the source has another
// version by now: that one deserves a fresh start.
func (f *folder) fetchFailed(fi protocol.FileInfo, err error, now time.Time) {
	current := false
	_ = f.e.st.View(f.cfg.ID, func(tx *store.Tx) error {
		src, ok := tx.SourceMeta(fi.Name)
		current = ok && src.Version.Equal(fi.Version)
		return nil
	})
	if !current {
		slog.Info("fetch failed, the source has changed the file", "folder", f.cfg.ID, "file", fi.Name, "err", err)
		return
	}
	f.mu.Lock()
	fl := f.failed[fi.Name]
	if !fl.version.Equal(fi.Version) {
		fl = failure{version: fi.Version}
	}
	fl.count++
	fl.at, fl.next, fl.err = now, now.Add(retryDelay(fl.count)), err.Error()
	f.failed[fi.Name] = fl
	f.mu.Unlock()
	slog.Warn("fetch failed, trying again later", "folder", f.cfg.ID, "file", fi.Name, "err", err, "failures", fl.count, "retry", fl.next.Format(time.DateTime))
}

// --- files that are missing from the spool ---

// spoolFileOK reports whether the spool has the whole file. Its content was
// checked when it was downloaded, and is checked again when it is served.
func (f *folder) spoolFileOK(fi protocol.FileInfo) (bool, error) {
	info, err := os.Stat(f.spoolPath(fi))
	if errors.Is(err, fs.ErrNotExist) {
		return false, nil
	}
	if err != nil {
		return false, err // cannot tell
	}
	return info.Mode().IsRegular() && info.Size() == fi.Size, nil
}

// checkHeld looks for all files that we announce and forgets those that are
// not (completely) in the spool, for example after a power failure. They are
// fetched again if the source still has them.
func (f *folder) checkHeld() {
	var lost []protocol.FileInfo
	_ = f.e.st.View(f.cfg.ID, func(tx *store.Tx) error {
		tx.EachAnnouncedMeta(func(fi protocol.FileInfo) {
			if needsData(fi) {
				lost = append(lost, fi) // sorted out by dropLost
			}
		})
		return nil
	})
	f.dropLost(lost)
}

// dropLost removes those of the files from our index that are not in the spool.
func (f *folder) dropLost(files []protocol.FileInfo) {
	f.annMu.Lock()
	defer f.annMu.Unlock()
	// Without our marker this is not our directory: its disk is not mounted.
	if _, err := os.Stat(filepath.Join(f.cfg.SpoolDir, spoolMarker)); err != nil {
		f.setErr("spool directory not available: %v", err)
		return
	}
	var lost []protocol.FileInfo
	for _, fi := range files {
		if ok, err := f.spoolFileOK(fi); err != nil {
			f.setErr("check %s: %v", fi.Name, err)
		} else if !ok {
			lost = append(lost, fi)
		}
	}
	if len(lost) == 0 {
		return
	}
	var dropped []protocol.FileInfo
	err := f.e.st.Update(f.cfg.ID, func(tx *store.Tx) error {
		for _, fi := range lost {
			// It may have been evicted or replaced meanwhile.
			if ann, ok := tx.AnnouncedMeta(fi.Name); !ok || !ann.Version.Equal(fi.Version) {
				continue
			}
			if err := tx.DeleteAnnounced(fi.Name); err != nil {
				return err
			}
			dropped = append(dropped, fi)
		}
		return nil
	})
	if err != nil {
		f.setErr("forget lost files: %v", err)
		return
	}
	if len(dropped) == 0 {
		return
	}
	f.mu.Lock()
	for _, fi := range dropped {
		delete(f.held, fi.Name)
		f.dirty[fi.Name] = true
	}
	f.mu.Unlock()
	for _, fi := range dropped {
		slog.Warn("buffered file is missing or incomplete in the spool, fetching it again if the source has it", "folder", f.cfg.ID, "file", fi.Name)
		_ = os.Remove(f.spoolPath(fi))
	}
	f.replaceIndexes() // the sinks must stop asking for them
	f.kickNow()
}
