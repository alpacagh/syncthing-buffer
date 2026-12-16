package config

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/syncthing/syncthing/lib/protocol"
)

func TestConfirm(t *testing.T) {
	for _, c := range []struct {
		confirm string
		sinks   int
		want    string // "" = refused
	}{
		{"", 1, "any"}, {"any", 1, "any"}, {"any", 0, "any"}, {"all", 0, "all"}, {"all", 2, "all"},
		{"1", 1, "any"}, {"1", 0, "any"}, {"2", 2, "2"}, {"2", 3, "2"}, {"02", 3, "2"},
		{"2", 1, ""}, {"4", 3, ""}, {"0", 1, ""}, {"-1", 1, ""}, {"most", 2, ""}, {"1.5", 2, ""}, {"2", 0, ""},
	} {
		cfg := Default()
		f := Folder{ID: "cam", SpoolDir: "/spool", QuotaBytes: 1, Confirm: c.confirm}
		for i := range c.sinks {
			id := protocol.DeviceID{byte(i + 1)}.String()
			cfg.Devices = append(cfg.Devices, Device{ID: id})
			f.Devices = append(f.Devices, FolderDevice{ID: id, Role: RoleSink})
		}
		cfg.Folders = []Folder{f}
		err := cfg.Validate()
		switch {
		case c.want == "" && err == nil:
			t.Errorf("%q with %d sinks accepted", c.confirm, c.sinks)
		case c.want == "":
			if msg := err.Error(); !strings.Contains(msg, "share cam") || !strings.Contains(msg, `"any"`) || !strings.Contains(msg, `"all"`) {
				t.Errorf("unhelpful message: %s", msg)
			}
		case err != nil:
			t.Errorf("%q with %d sinks: %v", c.confirm, c.sinks, err)
		case cfg.Folders[0].Confirm != c.want:
			t.Errorf("%q with %d sinks became %q, want %q", c.confirm, c.sinks, cfg.Folders[0].Confirm, c.want)
		}
	}
}

func TestSave(t *testing.T) {
	path := filepath.Join(t.TempDir(), "config.json")
	if err := os.WriteFile(path+".tmp", []byte(strings.Repeat("x", 10000)), 0o600); err != nil { // left from a crash
		t.Fatal(err)
	}
	s, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	c := s.Get()
	c.DeviceName = "box"
	if err := s.Set(c); err != nil {
		t.Fatal(err)
	}
	s, err = Open(path)
	if err != nil || s.Get().DeviceName != "box" {
		t.Errorf("read back: %v", err)
	}
	if info, err := os.Stat(path); err != nil || info.Mode().Perm() != 0o600 {
		t.Errorf("%v, %v", info, err)
	}
	if _, err := os.Stat(path + ".tmp"); err == nil {
		t.Error("temporary file left")
	}
}
