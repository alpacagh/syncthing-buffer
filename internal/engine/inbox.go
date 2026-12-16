package engine

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/syncthing/syncthing/lib/protocol"

	"github.com/alpacagh/syncthing-buffer/internal/config"
	"github.com/alpacagh/syncthing-buffer/internal/store"
)

// Index messages are collected and written together. Each write is synced to
// disk and rewrites every database page it touches, so writing a large index
// message by message costs many times its size, which an SD card feels.
//
// Nothing is lost if we stop with messages still collected: how far we hold a
// peer's index is saved in the same write as the entries, and the peer sends
// the rest again when it reconnects.
const (
	inboxMaxBytes = 16 << 20

	// How long to wait for more messages before writing.
	inboxIdle, inboxWait         = 100 * time.Millisecond, time.Second
	inboxBulkIdle, inboxBulkWait = time.Second, 5 * time.Second // while a peer is sending its whole index
	inboxEntryOverhead           = 150                          // rough memory use per entry besides its data
)

var errIndexNotStored = errors.New("index could not be stored")

// indexMsg is a received index message, reduced to what we store.
type indexMsg struct {
	pc      *peerConn // nil in tests
	dev     protocol.DeviceID
	update  bool
	entries []indexEntry
	maxSeq  int64 // highest sequence among the entries
	lastSeq int64 // as stated in the message
}

type indexEntry struct {
	name string
	raw  []byte         // from a source: the encoded FileInfo
	sink store.SinkFile // from a sink
}

type inbox struct {
	mu    sync.Mutex
	msgs  []indexMsg
	bytes int
	more  chan struct{} // a message was added
	space chan struct{} // the inbox was emptied

	write sync.Mutex // held while messages are being written, to keep their order
}

func newInbox() *inbox {
	return &inbox{more: make(chan struct{}, 1), space: make(chan struct{}, 1)}
}

func signal(ch chan struct{}) {
	select {
	case ch <- struct{}{}:
	default:
	}
}

func (b *inbox) full() bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.bytes >= inboxMaxBytes
}

// receiveIndex takes an index message from a peer. It blocks while the inbox
// is full, which makes the peer wait.
func (f *folder) receiveIndex(dev protocol.DeviceID, files []protocol.FileInfo, lastSeq int64, update bool) error {
	role := f.cfg.Role(dev)
	if role == "" {
		return nil
	}
	pc := f.e.conn(dev)
	if pc != nil && pc.isEncrypted(f.cfg.ID) {
		return nil
	}
	m := indexMsg{pc: pc, dev: dev, update: update, lastSeq: lastSeq, entries: make([]indexEntry, 0, len(files))}
	size := 0
	for _, fi := range files {
		en := indexEntry{name: fi.Name}
		if role == config.RoleSource {
			raw, err := store.Encode(fi)
			if err != nil {
				f.setErr("store index from %s: %v", dev.Short(), err)
				return err
			}
			en.raw = raw
		} else {
			en.sink = store.SinkFile{Version: fi.Version, Deleted: fi.IsDeleted(), Invalid: fi.IsInvalid()}
			if fi.IsDeleted() {
				en.sink.Seq = fi.Sequence
			}
		}
		m.entries = append(m.entries, en)
		m.maxSeq = max(m.maxSeq, fi.Sequence)
		size += len(en.raw) + len(en.name) + inboxEntryOverhead
	}

	if m.pc != nil {
		m.pc.noteActive(f.cfg.ID, 0)
	}
	b := f.inbox
	for b.full() {
		select {
		case <-b.space:
		case <-f.stopped:
			return nil
		}
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if m.pc != nil && m.pc.indexFailed.Load() {
		return errIndexNotStored
	}
	b.msgs = append(b.msgs, m)
	b.bytes += size
	signal(b.more)
	if b.bytes < inboxMaxBytes {
		signal(b.space) // pass it on to another waiting peer
	}
	return nil
}

// writeIndexes writes collected messages until ctx is done.
func (f *folder) writeIndexes(ctx context.Context) {
	defer close(f.stopped)
	for {
		select {
		case <-ctx.Done():
			return
		case <-f.inbox.more:
		}
		idle, wait := inboxIdle, inboxWait
		if f.indexArriving() {
			idle, wait = inboxBulkIdle, inboxBulkWait
		}
		deadline := time.After(wait)
	collect:
		for !f.inbox.full() {
			select {
			case <-ctx.Done():
				return
			case <-f.inbox.more:
			case <-time.After(idle):
				break collect
			case <-deadline:
				break collect
			}
		}
		f.flushIndexes()
	}
}

// indexArriving reports whether a peer is still sending the index it
// announced when it connected.
func (f *folder) indexArriving() bool {
	for _, pc := range f.e.readyPeers(f.cfg.ID) {
		if _, _, caughtUp := pc.indexState(f.cfg.ID); !caughtUp {
			return true
		}
	}
	return false
}

// flushIndexes writes all collected messages in one transaction.
func (f *folder) flushIndexes() {
	b := f.inbox
	b.write.Lock()
	defer b.write.Unlock()
	b.mu.Lock()
	msgs := b.msgs
	b.msgs, b.bytes = nil, 0
	b.mu.Unlock()
	signal(b.space)
	if len(msgs) == 0 {
		return
	}

	err := f.e.st.Update(f.cfg.ID, func(tx *store.Tx) error {
		for _, m := range msgs {
			if err := f.storeIndex(tx, m); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		// Storing a later message after this would leave a gap nobody notices.
		// Drop what came from these connections and have the peers start over
		// from what we do hold.
		f.setErr("store index: %v", err)
		b.mu.Lock()
		failed := map[*peerConn]bool{}
		for _, m := range msgs {
			if m.pc != nil {
				m.pc.indexFailed.Store(true)
				failed[m.pc] = true
			}
		}
		kept := b.msgs[:0]
		for _, m := range b.msgs {
			if !failed[m.pc] {
				kept = append(kept, m)
			}
		}
		b.msgs = kept
		b.mu.Unlock()
		for pc := range failed {
			go pc.conn.Close(errIndexNotStored)
		}
		return
	}

	f.mu.Lock()
	for _, m := range msgs {
		if m.update {
			for _, en := range m.entries {
				f.dirty[en.name] = true
			}
		} else {
			f.allDirty = true
		}
		f.sinkChanged(m.dev)
	}
	f.mu.Unlock()
	for _, m := range msgs {
		if m.pc != nil {
			m.pc.noteReceived(f.cfg.ID, max(m.lastSeq, m.maxSeq))
		}
	}
	f.kickNow()
}

func (f *folder) storeIndex(tx *store.Tx, m indexMsg) error {
	source := f.cfg.Role(m.dev) == config.RoleSource
	pi := tx.Peer(m.dev)
	if !m.update {
		clear := func() error { return tx.ClearSink(m.dev) }
		if source {
			clear = tx.ClearSource
		}
		if err := clear(); err != nil {
			return err
		}
		pi.MaxSeq = 0
	}
	for _, en := range m.entries {
		var err error
		if source {
			err = tx.PutSourceRaw(en.name, en.raw)
		} else {
			err = tx.PutSink(m.dev, en.name, en.sink)
		}
		if err != nil {
			return err
		}
	}
	pi.MaxSeq = max(pi.MaxSeq, m.maxSeq)
	return tx.SetPeer(m.dev, pi)
}
