// Package config holds stbuffer's configuration. It is stored as JSON in the
// home directory and edited through the web UI.
package config

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"

	"github.com/syncthing/syncthing/lib/protocol"
)

const (
	RoleSource = "source" // send-only node (a phone) we fetch from
	RoleSink   = "sink"   // receive-only node (long-term storage) we deliver to
)

type Device struct {
	ID        string   `json:"id"`
	Name      string   `json:"name"`
	Addresses []string `json:"addresses"` // e.g. "tcp://1.2.3.4:22000" or "dynamic"
}

type FolderDevice struct {
	ID   string `json:"id"`
	Role string `json:"role"` // RoleSource or RoleSink
}

type Folder struct {
	ID               string         `json:"id"`
	Label            string         `json:"label"`
	SpoolDir         string         `json:"spoolDir"`
	QuotaBytes       int64          `json:"quotaBytes"`
	Devices          []FolderDevice `json:"devices"`
	Confirm          string         `json:"confirm"` // how many sinks must have a file before we drop it: "any" (default), "all" or a number
	PropagateDeletes bool           `json:"propagateDeletes"`
	KeepStuck        bool           `json:"keepStuck"` // keep files that no sink wants any more, instead of dropping them
	Paused           bool           `json:"paused"`
}

type Config struct {
	DeviceName    string   `json:"deviceName"`
	ListenAddress string   `json:"listenAddress"` // tcp://0.0.0.0:22000
	MinFreeBytes  int64    `json:"minFreeBytes"`
	Devices       []Device `json:"devices"`
	Folders       []Folder `json:"folders"`
}

func Default() Config {
	host, _ := os.Hostname()
	if host == "" {
		host = "stbuffer"
	}
	return Config{
		DeviceName:    host,
		ListenAddress: "tcp://0.0.0.0:22000",
		MinFreeBytes:  1 << 30,
	}
}

func (c Config) Device(id protocol.DeviceID) (Device, bool) {
	for _, d := range c.Devices {
		if did, err := protocol.DeviceIDFromString(d.ID); err == nil && did == id {
			return d, true
		}
	}
	return Device{}, false
}

func (f Folder) Role(id protocol.DeviceID) string {
	for _, d := range f.Devices {
		if did, err := protocol.DeviceIDFromString(d.ID); err == nil && did == id {
			return d.Role
		}
	}
	return ""
}

func (f Folder) Sinks() []protocol.DeviceID {
	var res []protocol.DeviceID
	for _, d := range f.Devices {
		if d.Role == RoleSink {
			if did, err := protocol.DeviceIDFromString(d.ID); err == nil {
				res = append(res, did)
			}
		}
	}
	return res
}

func (f Folder) Source() (protocol.DeviceID, bool) {
	for _, d := range f.Devices {
		if d.Role == RoleSource {
			if did, err := protocol.DeviceIDFromString(d.ID); err == nil {
				return did, true
			}
		}
	}
	return protocol.EmptyDeviceID, false
}

// Validate checks the config and normalizes device IDs.
func (c *Config) Validate() error {
	if !strings.HasPrefix(c.ListenAddress, "tcp://") {
		return fmt.Errorf("listen address must start with tcp://")
	}
	seen := map[protocol.DeviceID]bool{}
	for i := range c.Devices {
		id, err := protocol.DeviceIDFromString(strings.TrimSpace(c.Devices[i].ID))
		if err != nil {
			return fmt.Errorf("device %q: %w", c.Devices[i].ID, err)
		}
		if seen[id] {
			return fmt.Errorf("device %s listed twice", id.Short())
		}
		seen[id] = true
		c.Devices[i].ID = id.String()
		if len(c.Devices[i].Addresses) == 0 {
			c.Devices[i].Addresses = []string{"dynamic"}
		}
	}
	fids := map[string]bool{}
	spools := map[string]string{}
	for i := range c.Folders {
		f := &c.Folders[i]
		if f.ID == "" || fids[f.ID] {
			return fmt.Errorf("folder ID %q empty or duplicate", f.ID)
		}
		fids[f.ID] = true
		if f.SpoolDir == "" || !filepath.IsAbs(f.SpoolDir) {
			return fmt.Errorf("folder %s: spool dir must be an absolute path", f.ID)
		}
		f.SpoolDir = filepath.Clean(f.SpoolDir)
		if other, ok := spools[f.SpoolDir]; ok {
			return fmt.Errorf("folder %s: spool dir is already used by folder %s", f.ID, other)
		}
		spools[f.SpoolDir] = f.ID
		if f.QuotaBytes <= 0 {
			return fmt.Errorf("folder %s: quota must be positive", f.ID)
		}
		sources := 0
		for j := range f.Devices {
			id, err := protocol.DeviceIDFromString(f.Devices[j].ID)
			if err != nil || !seen[id] {
				return fmt.Errorf("folder %s: unknown device %q", f.ID, f.Devices[j].ID)
			}
			f.Devices[j].ID = id.String()
			switch f.Devices[j].Role {
			case RoleSource:
				sources++
			case RoleSink:
			default:
				return fmt.Errorf("folder %s: bad role %q", f.ID, f.Devices[j].Role)
			}
		}
		if sources > 1 {
			return fmt.Errorf("folder %s: only one source device is supported", f.ID)
		}
		if err := f.checkConfirm(); err != nil {
			return err
		}
	}
	return nil
}

// checkConfirm checks how many sinks must have a file. A number above the number
// of sinks could never be reached, and nothing would ever leave the buffer.
func (f *Folder) checkConfirm() error {
	switch f.Confirm {
	case "", "1": // "1" is how older versions saved it
		f.Confirm = "any"
		return nil
	case "any", "all":
		return nil
	}
	sinks := len(f.Sinks())
	n, err := strconv.Atoi(f.Confirm)
	if err == nil && n >= 1 && n <= sinks {
		f.Confirm = strconv.Itoa(n)
		return nil
	}
	allowed := `"any" or "all"`
	if sinks > 0 {
		allowed = fmt.Sprintf(`"any", "all" or a number from 1 to %d (its number of sinks)`, sinks)
	}
	return fmt.Errorf("share %s: \"a file is delivered when\" (confirm) is %q, but must be %s", f.ID, f.Confirm, allowed)
}

// Store loads and saves the config file and notifies subscribers on change.
type Store struct {
	path string
	mu   sync.Mutex
	cfg  Config
	subs []chan struct{}
}

func Open(path string) (*Store, error) {
	s := &Store{path: path, cfg: Default()}
	bs, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return s, s.save()
	}
	if err != nil {
		return nil, err
	}
	if err := json.Unmarshal(bs, &s.cfg); err != nil {
		return nil, fmt.Errorf("parse %s: %w", path, err)
	}
	if err := s.cfg.Validate(); err != nil {
		return nil, fmt.Errorf("%s: %w", path, err)
	}
	return s, nil
}

func (s *Store) Get() Config {
	s.mu.Lock()
	defer s.mu.Unlock()
	bs, _ := json.Marshal(s.cfg) // deep copy
	var c Config
	_ = json.Unmarshal(bs, &c)
	return c
}

func (s *Store) Set(c Config) error {
	if err := c.Validate(); err != nil {
		return err
	}
	s.mu.Lock()
	s.cfg = c
	err := s.save()
	subs := append([]chan struct{}(nil), s.subs...)
	s.mu.Unlock()
	if err != nil {
		return err
	}
	for _, ch := range subs {
		select {
		case ch <- struct{}{}:
		default:
		}
	}
	return nil
}

func (s *Store) Subscribe() <-chan struct{} {
	ch := make(chan struct{}, 1)
	s.mu.Lock()
	s.subs = append(s.subs, ch)
	s.mu.Unlock()
	return ch
}

func (s *Store) save() error {
	bs, err := json.MarshalIndent(s.cfg, "", "  ")
	if err != nil {
		return err
	}
	tmp := s.path + ".tmp"
	if err := writeSynced(tmp, bs); err != nil {
		return err
	}
	if err := os.Rename(tmp, s.path); err != nil {
		return err
	}
	return syncDir(filepath.Dir(s.path))
}

// writeSynced writes a file and waits until it is on the disk. Otherwise a
// power failure after the rename could leave an empty file under the new name.
func writeSynced(path string, bs []byte) error {
	f, err := os.OpenFile(path, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0o600)
	if err != nil {
		return err
	}
	if _, err := f.Write(bs); err != nil {
		f.Close()
		return err
	}
	if err := f.Sync(); err != nil {
		f.Close()
		return err
	}
	return f.Close()
}

// syncDir makes renames in a directory survive a power failure.
func syncDir(path string) error {
	d, err := os.Open(path)
	if err != nil {
		return err
	}
	defer d.Close()
	return d.Sync()
}
