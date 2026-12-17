package engine

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"time"

	"github.com/syncthing/syncthing/lib/protocol"

	"github.com/alpacagh/syncthing-buffer/internal/store"
)

const (
	// How many bytes a share may have requested from its source and not yet
	// received. A phone answers in bursts: it can go silent for seconds and
	// then send all it has been asked for at Wi-Fi speed, so a lot must be
	// asked for at a time.
	requestBudget = 32 << 20

	// How many files may be fetched at once, and how large they may be
	// together before no further one starts (one always may). See startFetch.
	maxFetchFiles = 16
	maxFetchBytes = 64 << 20
)

type fetchState struct {
	fi      protocol.FileInfo
	source  protocol.DeviceID
	cancel  context.CancelFunc
	started time.Time
	done    atomic.Int64 // bytes fetched
}

// fetch downloads one file from the source into the spool, verifying every
// block hash, then announces it (verbatim FileInfo, new local sequence).
func (f *folder) fetch(ctx context.Context, pc *peerConn, fs *fetchState) {
	fi := fs.fi
	defer func() {
		fs.cancel()
		f.mu.Lock()
		delete(f.fetching, fi.Name)
		f.mu.Unlock()
		f.kickNow()
	}()
	partial := filepath.Join(f.cfg.SpoolDir, partialDir, filepath.Base(f.spoolPath(fi)))
	slog.Info("fetching", "folder", f.cfg.ID, "file", fi.Name, "size", fi.Size)

	if err := f.fetchBlocks(ctx, pc, fs, partial); err != nil {
		_ = os.Remove(partial)
		select {
		case <-pc.conn.Closed():
			fs.cancel()
		default:
		}
		if ctx.Err() == nil {
			f.fetchFailed(fi, err, time.Now())
		} else {
			slog.Info("fetch aborted", "folder", f.cfg.ID, "file", fi.Name)
		}
		return
	}

	announced, err := f.storeFetched(fi, partial)
	if errors.Is(err, errStale) {
		slog.Info("source has another version, discarding fetched copy", "folder", f.cfg.ID, "file", fi.Name)
		return
	} else if err != nil {
		f.fetchFailed(fi, fmt.Errorf("finish: %w", err), time.Now())
		return
	}
	slog.Info("cached", "folder", f.cfg.ID, "file", fi.Name, "seq", announced.Sequence, "took", time.Since(fs.started).Round(time.Millisecond))
	f.sendUpdate()
}

// storeFetched moves a complete, verified file into place and announces it. If
// that fails, the file is removed.
func (f *folder) storeFetched(fi protocol.FileInfo, partial string) (announced protocol.FileInfo, err error) {
	final := f.spoolPath(fi)
	var oldPath string
	f.annMu.Lock()
	defer f.annMu.Unlock()
	err = f.e.st.Update(f.cfg.ID, func(tx *store.Tx) error {
		cur, ok := tx.Source(fi.Name)
		if !ok || !f.stillWanted(cur, fi) {
			return errStale
		}
		if old, ok := tx.Announced(fi.Name); ok && needsData(old) && !old.Version.Equal(fi.Version) {
			oldPath = f.spoolPath(old)
		}
		if err := os.Rename(partial, final); err != nil {
			return err
		}
		announced = announceCopy(tx, fi)
		return tx.PutAnnounced(announced)
	})
	if err != nil {
		_ = os.Remove(partial)
		if !errors.Is(err, errStale) {
			_ = os.Remove(final)
		}
		return announced, err
	}
	f.mu.Lock()
	f.held[fi.Name] = heldInfo(announced)
	f.dirty[fi.Name] = true
	f.mu.Unlock()
	if oldPath != "" {
		_ = os.Remove(oldPath)
	}
	return announced, nil
}

// stillWanted reports whether a file that has just been fetched is worth
// announcing, given the source's current entry: it has not changed, or it has
// been deleted meanwhile, which we treat like a delete after the fetch.
func (f *folder) stillWanted(cur, fetched protocol.FileInfo) bool {
	if cur.IsDeleted() {
		return !f.cfg.PropagateDeletes && cur.Version.GreaterEqual(fetched.Version)
	}
	return cur.Version.Equal(fetched.Version)
}

var errStale = errors.New("stale version")

func (f *folder) fetchBlocks(ctx context.Context, pc *peerConn, fs *fetchState, partial string) error {
	fi := fs.fi
	out, err := os.OpenFile(partial, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0o644)
	if err != nil {
		return err
	}
	defer out.Close()
	if err := out.Truncate(fi.Size); err != nil {
		return err
	}

	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	var wg sync.WaitGroup
	var once sync.Once
	var firstErr error
	setErr := func(err error) {
		once.Do(func() { firstErr = err; cancel() })
	}
	for i, b := range fi.Blocks {
		n := min(int64(b.Size), requestBudget)
		if f.requests.Acquire(ctx, n) != nil {
			break
		}
		wg.Add(1)
		go func() {
			defer func() { f.requests.Release(n); wg.Done() }()
			data, err := pc.conn.Request(ctx, &protocol.Request{
				Folder:  f.cfg.ID,
				Name:    fi.Name,
				Offset:  b.Offset,
				Size:    b.Size,
				Hash:    b.Hash,
				BlockNo: i,
			})
			if err != nil {
				setErr(fmt.Errorf("block %d: %w", i, err))
				return
			}
			if h := sha256.Sum256(data); !bytes.Equal(h[:], b.Hash) {
				setErr(fmt.Errorf("block %d: hash mismatch (file changed on the source?)", i))
				return
			}
			if _, err := out.WriteAt(data, b.Offset); err != nil {
				setErr(err)
				return
			}
			fs.done.Add(int64(len(data)))
			f.speeds[fs.source].add(len(data), time.Now())
		}()
	}
	wg.Wait()
	if firstErr != nil {
		return firstErr
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := out.Sync(); err != nil {
		return err
	}
	return out.Close()
}
