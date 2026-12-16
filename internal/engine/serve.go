package engine

import (
	"bytes"
	"crypto/sha256"
	"errors"
	"io/fs"
	"log/slog"
	"os"
	"time"

	"github.com/syncthing/syncthing/lib/protocol"

	"github.com/alpacagh/syncthing-buffer/internal/config"
	"github.com/alpacagh/syncthing-buffer/internal/store"
)

type response struct {
	data []byte
	done chan struct{}
	sent func() // called once, when the data has gone out
}

func (r *response) Data() []byte { return r.data }
func (r *response) Close() {
	select {
	case <-r.done:
	default:
		close(r.done)
		r.sent()
	}
}
func (r *response) Wait() { <-r.done }

// serve answers a block request from a sink, only from fully held files
// and only with data that matches the requested hash. done is called when the
// data has gone out, but not after an error.
func (f *folder) serve(dev protocol.DeviceID, req *protocol.Request, done func()) (protocol.RequestResponse, error) {
	if f.cfg.Role(dev) != config.RoleSink || req.FromTemporary {
		return nil, protocol.ErrNoSuchFile
	}
	var fi protocol.FileInfo
	var ok bool
	_ = f.e.st.View(f.cfg.ID, func(tx *store.Tx) error {
		fi, ok = tx.Announced(req.Name)
		return nil
	})
	if !ok || !needsData(fi) {
		return nil, protocol.ErrNoSuchFile
	}
	if req.Size <= 0 || req.Offset < 0 || req.Offset+int64(req.Size) > fi.Size {
		return nil, protocol.ErrInvalid
	}
	fd, err := os.Open(f.spoolPath(fi))
	if errors.Is(err, fs.ErrNotExist) { // evicted just now, or lost
		go f.dropLost([]protocol.FileInfo{fi})
		return nil, protocol.ErrNoSuchFile
	}
	if err != nil {
		f.setErr("serve %s: %v", fi.Name, err)
		return nil, protocol.ErrGeneric
	}
	defer fd.Close()
	buf := make([]byte, req.Size)
	if _, err := fd.ReadAt(buf, req.Offset); err != nil {
		f.setErr("serve %s: %v", fi.Name, err)
		return nil, protocol.ErrGeneric
	}
	if len(req.Hash) > 0 {
		if h := sha256.Sum256(buf); !bytes.Equal(h[:], req.Hash) {
			slog.Warn("spool data does not match requested hash", "folder", f.cfg.ID, "file", fi.Name, "offset", req.Offset)
			return nil, protocol.ErrGeneric
		}
	}
	f.servedBytes.Add(int64(len(buf)))
	// Count for the speed when the block has been sent, not now: on a slow
	// uplink the two are far apart.
	sent := func() { f.speeds[dev].add(len(buf), time.Now()); done() }
	return &response{data: buf, done: make(chan struct{}), sent: sent}, nil
}
