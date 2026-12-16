package engine

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/syncthing/syncthing/lib/protocol"

	"github.com/alpacagh/syncthing-buffer/internal/config"
	"github.com/alpacagh/syncthing-buffer/internal/store"
)

func write(t *testing.T, path string) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte("x"), 0o644); err != nil {
		t.Fatal(err)
	}
}

func exists(path string) bool { _, err := os.Lstat(path); return err == nil }

func TestClaimSpoolDir(t *testing.T) {
	base := t.TempDir()
	e := testEngine(t)
	claimSpoolDir := func(dir string) error {
		return newFolder(e, config.Folder{ID: filepath.Base(dir), SpoolDir: dir}, 0).claimSpoolDir()
	}

	fresh := filepath.Join(base, "a", "fresh")
	if err := CheckSpoolDir(fresh); err != nil {
		t.Fatalf("missing directory refused: %v", err)
	}
	if exists(fresh) {
		t.Fatal("check must not create the directory")
	}
	empty := filepath.Join(base, "empty")
	if err := os.Mkdir(empty, 0o755); err != nil {
		t.Fatal(err)
	}
	for _, dir := range []string{fresh, empty} {
		if err := claimSpoolDir(dir); err != nil {
			t.Fatalf("claim %s: %v", dir, err)
		}
		write(t, filepath.Join(dir, strings.Repeat("a", 32)))
		if err := claimSpoolDir(dir); err != nil {
			t.Fatalf("own spool refused on restart: %v", err)
		}
	}

	// Foreign directories are refused and left exactly as they were.
	for _, name := range []string{"photo.jpg", ".hidden", "sub/file", ".partial/file", strings.Repeat("b", 32)} {
		dir := filepath.Join(base, "foreign-"+strings.ReplaceAll(name, "/", "_"))
		write(t, filepath.Join(dir, name))
		if err := claimSpoolDir(dir); err == nil {
			t.Errorf("directory containing %s accepted", name)
		}
		if !exists(filepath.Join(dir, name)) || exists(filepath.Join(dir, spoolMarker)) {
			t.Errorf("refused directory with %s was changed", name)
		}
	}

	file := filepath.Join(base, "file")
	write(t, file)
	if err := claimSpoolDir(file); err == nil {
		t.Error("a plain file accepted as spool directory")
	}
}

func TestCleanupSpool(t *testing.T) {
	e := testEngine(t)
	dir := filepath.Join(t.TempDir(), "spool")
	f := newFolder(e, config.Folder{ID: "cam", SpoolDir: dir}, 0)
	if err := f.claimSpoolDir(); err != nil {
		t.Fatal(err)
	}
	held := protocol.FileInfo{Name: "held.jpg", Size: 1, Sequence: 1}
	if err := e.st.Update("cam", func(tx *store.Tx) error { return tx.PutAnnounced(held) }); err != nil {
		t.Fatal(err)
	}
	orphan := filepath.Join(dir, strings.Repeat("a", 32))
	partial := filepath.Join(dir, partialDir, strings.Repeat("b", 32))
	user := filepath.Join(dir, "notes.txt")
	userDir := filepath.Join(dir, strings.Repeat("c", 32), "file")
	for _, p := range []string{f.spoolPath(held), orphan, partial, user, userDir} {
		write(t, p)
	}
	f.cleanupSpool()
	for p, want := range map[string]bool{
		f.spoolPath(held): true, orphan: false, partial: false, user: true, userDir: true,
		filepath.Join(dir, spoolMarker): true, filepath.Join(dir, partialDir): true,
	} {
		if exists(p) != want {
			t.Errorf("%s: exists=%v, want %v", p, !want, want)
		}
	}
}

// TestConfigKeepsBufferedFiles: a settings change must not lose files that may
// exist only in the spool.
func TestConfigKeepsBufferedFiles(t *testing.T) {
	type C = config.Config
	for _, tc := range []struct {
		name    string
		empty   bool // nothing is buffered
		legacy  bool // marker written by an older version
		removed []string
		change  func(c *C, other string)
		refused string
	}{
		{name: "no change", change: func(*C, string) {}},
		{name: "other settings", change: func(c *C, _ string) { c.Folders[0].QuotaBytes, c.Folders[0].Paused = 1, true }},
		{name: "folder ID", change: func(c *C, _ string) { c.Folders[0].ID = "new" }, refused: "share cam still has 1 buffered file"},
		{name: "folder ID and directory", change: func(c *C, o string) { c.Folders[0].ID, c.Folders[0].SpoolDir = "new", o }, refused: "share cam still has 1 buffered file"},
		{name: "folder ID, nothing buffered", empty: true, change: func(c *C, _ string) { c.Folders[0].ID = "new" }},
		{name: "directory", change: func(c *C, o string) { c.Folders[0].SpoolDir = o }, refused: "keep the directory"},
		{name: "directory, nothing buffered", empty: true, change: func(c *C, o string) { c.Folders[0].SpoolDir = o }},
		{name: "directory, files moved along", change: func(c *C, o string) {
			_ = os.Rename(c.Folders[0].SpoolDir, o)
			c.Folders[0].SpoolDir = o
		}},
		{name: "removed", removed: []string{"cam"}, change: func(c *C, _ string) { c.Folders = nil }},
		{name: "removed, directory reused", removed: []string{"cam"}, change: func(c *C, _ string) { c.Folders[0].ID = "new" }, refused: "of share cam"},
		{name: "removed, directory reused, old marker", legacy: true, removed: []string{"cam"}, change: func(c *C, _ string) { c.Folders[0].ID = "new" }, refused: "of another share"},
		{name: "old marker, no change", legacy: true, change: func(*C, string) {}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := testEngine(t)
			base := t.TempDir()
			dir := filepath.Join(base, "spool")
			e.cfg = C{Folders: []config.Folder{{ID: "cam", SpoolDir: dir, QuotaBytes: 100}}}
			f := newFolder(e, e.cfg.Folders[0], 0)
			if err := f.claimSpoolDir(); err != nil {
				t.Fatal(err)
			}
			held := protocol.FileInfo{Name: "a.jpg", Size: 1, Sequence: 1}
			if !tc.empty {
				write(t, f.spoolPath(held))
			}
			if err := e.st.Update("cam", func(tx *store.Tx) error {
				tx.IndexID()
				if tc.empty {
					return nil
				}
				return tx.PutAnnounced(held)
			}); err != nil {
				t.Fatal(err)
			}
			if tc.legacy {
				if err := os.WriteFile(filepath.Join(dir, spoolMarker), []byte(spoolMarkerText), 0o644); err != nil {
					t.Fatal(err)
				}
			}
			c := C{Folders: []config.Folder{e.cfg.Folders[0]}}
			tc.change(&c, filepath.Join(base, "other"))
			err := e.CheckConfig(c, tc.removed)
			if tc.refused == "" && err != nil {
				t.Errorf("refused: %v", err)
			}
			if tc.refused != "" && (err == nil || !strings.Contains(err.Error(), tc.refused)) {
				t.Errorf("err = %v, want %q", err, tc.refused)
			}
			// The same holds when config.json was edited by hand: the share
			// either starts or leaves everything as it was.
			for _, fc := range c.Folders {
				g := newFolder(e, fc, 0)
				if g.claimSpoolDir() == nil {
					g.cleanupSpool()
				}
			}
			kept := exists(f.spoolPath(held)) || exists(filepath.Join(base, "other", filepath.Base(f.spoolPath(held))))
			if !tc.empty && !kept {
				t.Error("the buffered file is gone")
			}
		})
	}
}
