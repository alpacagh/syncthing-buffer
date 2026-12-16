package engine

import (
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"

	"github.com/syncthing/syncthing/lib/protocol"

	"github.com/alpacagh/syncthing-buffer/internal/config"
	"github.com/alpacagh/syncthing-buffer/internal/store"
)

// spoolMarker marks a directory as a spool owned by stbuffer. The spool is
// cleaned up on every start, so we only ever use a directory that was empty
// when we took it, never one with somebody's files in it.
const spoolMarker = ".stbuffer-spool"

const spoolMarkerText = "This directory is managed by stbuffer. It deletes cached files here on its own; keep nothing else in it.\n"

// spoolName matches the names made by folder.spoolPath.
var spoolName = regexp.MustCompile(`^[0-9a-f]{32}$`)

// CheckSpoolDir reports whether dir can be used as a spool: it carries our
// marker, is empty, or does not exist yet. It changes nothing.
func CheckSpoolDir(dir string) error {
	ents, err := os.ReadDir(dir)
	if errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("spool directory: %w", err)
	}
	if len(ents) == 0 {
		return nil
	}
	for _, de := range ents {
		if de.Name() == spoolMarker && de.Type().IsRegular() {
			return nil
		}
	}
	return fmt.Errorf("spool directory %s is not empty and was not created by stbuffer; choose a new or empty directory", dir)
}

// claimSpoolDir checks the folder's spool directory and prepares it, creating
// and marking it if needed.
func (f *folder) claimSpoolDir() error {
	if err := f.e.checkShare(f.cfg); err != nil {
		return err
	}
	dir := f.cfg.SpoolDir
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return fmt.Errorf("create spool directory: %w", err)
	}
	if owner, ok := spoolOwner(dir); !ok || owner != f.cfg.ID {
		text := spoolMarkerText + ownerPrefix + strconv.Quote(f.cfg.ID) + "\n"
		if err := os.WriteFile(filepath.Join(dir, spoolMarker), []byte(text), 0o644); err != nil {
			return fmt.Errorf("mark spool directory: %w", err)
		}
	}
	if err := os.MkdirAll(filepath.Join(dir, partialDir), 0o755); err != nil {
		return fmt.Errorf("create spool directory: %w", err)
	}
	return f.e.st.Update(f.cfg.ID, func(tx *store.Tx) error {
		if tx.SpoolDir() == dir {
			return nil
		}
		return tx.SetSpoolDir(dir)
	})
}

func hasMarker(dir string) bool {
	info, err := os.Lstat(filepath.Join(dir, spoolMarker))
	return err == nil && info.Mode().IsRegular()
}

const ownerPrefix = "Share: "

// spoolOwner returns the folder ID noted in dir's marker. Markers written by
// older versions have none.
func spoolOwner(dir string) (id string, ok bool) {
	bs, err := os.ReadFile(filepath.Join(dir, spoolMarker))
	if err != nil {
		return "", false
	}
	for line := range strings.Lines(string(bs)) {
		if q, found := strings.CutPrefix(strings.TrimSpace(line), ownerPrefix); found {
			id, err := strconv.Unquote(q)
			return id, err == nil
		}
	}
	return "", false
}

// spoolFiles counts the cached files in dir.
func spoolFiles(dir string) (n int) {
	ents, _ := os.ReadDir(dir)
	for _, de := range ents {
		if de.Type().IsRegular() && spoolName.MatchString(de.Name()) {
			n++
		}
	}
	return n
}

// CheckConfig reports whether the configuration can be applied without losing
// files the buffer holds, which may exist nowhere else. removed lists the
// shares that the user removed on purpose; a share that is merely missing may
// have had its folder ID changed.
func (e *Engine) CheckConfig(c config.Config, removed []string) error {
	for _, old := range e.currentConfig().Folders {
		if _, ok := findFolder(c, old.ID); ok || slices.Contains(removed, old.ID) {
			continue
		}
		if held := e.heldFiles(old); len(held) > 0 {
			return fmt.Errorf("share %s still has %s, which would be lost with another folder ID. Wait until they are delivered", old.ID, countFiles(len(held)))
		}
	}
	for _, fc := range c.Folders {
		if !filepath.IsAbs(fc.SpoolDir) {
			continue // reported by the config validation
		}
		fc.SpoolDir = filepath.Clean(fc.SpoolDir)
		if err := e.checkShare(fc); err != nil {
			return fmt.Errorf("share %s: %w", fc.ID, err)
		}
	}
	return nil
}

// checkShare checks that the share can use its spool directory: the directory
// is ours, holds no files of another share, and has this share's files in it.
func (e *Engine) checkShare(fc config.Folder) error {
	dir := fc.SpoolDir
	if err := CheckSpoolDir(dir); err != nil {
		return err
	}
	var usedDir string
	var known bool
	_ = e.st.View(fc.ID, func(tx *store.Tx) error {
		usedDir, known = tx.SpoolDir(), tx.IndexID() != 0
		return nil
	})
	if n := spoolFiles(dir); n > 0 {
		if owner, ok := spoolOwner(dir); ok && owner != fc.ID {
			return fmt.Errorf("spool directory %s still has %s of share %s. Choose another directory, or add that share again to have them delivered", dir, countFiles(n), owner)
		} else if !ok && !known {
			return fmt.Errorf("spool directory %s still has %s of another share. Choose another directory", dir, countFiles(n))
		}
	}
	if usedDir == dir {
		// Our marker is gone, so these are not the files' contents: most likely
		// the disk is not mounted. Starting anyway would forget the files.
		if held := len(e.heldFiles(fc)); held > 0 && !hasMarker(dir) {
			return fmt.Errorf("spool directory %s is empty, but should have %s. Is its disk mounted? If they are lost, create an empty file %s in it to continue without them", dir, countFiles(held), spoolMarker)
		}
	}
	if usedDir == "" || usedDir == dir {
		return nil
	}
	// Moving the files along by hand is fine.
	missing := 0
	for _, name := range e.heldFiles(fc) {
		if _, err := os.Stat(filepath.Join(dir, name)); err != nil {
			missing++
		}
	}
	if missing > 0 {
		return fmt.Errorf("%s in the spool directory %s are not in %s. Wait until they are delivered, or keep the directory", countFiles(missing), usedDir, dir)
	}
	return nil
}

// heldFiles returns the names in the spool of all files the share holds.
func (e *Engine) heldFiles(fc config.Folder) (names []string) {
	f := folder{cfg: fc}
	_ = e.st.View(fc.ID, func(tx *store.Tx) error {
		tx.EachAnnouncedMeta(func(fi protocol.FileInfo) {
			if needsData(fi) {
				names = append(names, filepath.Base(f.spoolPath(fi)))
			}
		})
		return nil
	})
	return names
}

func countFiles(n int) string {
	if n == 1 {
		return "1 buffered file"
	}
	return fmt.Sprintf("%d buffered files", n)
}
