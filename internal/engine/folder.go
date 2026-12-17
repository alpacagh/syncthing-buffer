package engine

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"log/slog"
	"maps"
	"math"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/syncthing/syncthing/lib/protocol"
	"golang.org/x/sync/semaphore"

	"github.com/alpacagh/syncthing-buffer/internal/config"
	"github.com/alpacagh/syncthing-buffer/internal/store"
)

const (
	indexBatchFiles = 1000
	kickDebounce    = 500 * time.Millisecond
	partialDir      = ".partial"

	// When to replace our index at a sink after evictions. The sink already has
	// those files, so an entry too many does no harm, while on a slow uplink a
	// large index takes time away from file data.
	replaceAfter   = 10 * time.Minute // since the last full index
	replaceEntries = 1000             // evicted entries that the sink still sees
)

var (
	replaceIdle = scaled(20 * time.Second) // the sink has been quiet for this long

	// Before fetching, give the sinks a chance to say what they already
	// have (files can reach them directly from the source). A sink that
	// stays offline must not block the source, so the waits are bounded.
	sinkConnectGrace = scaled(30 * time.Second) // after the source connects; longer than the dial backoff
	sinkIndexGrace   = scaled(2 * time.Minute)  // after the sink connects, while its index arrives

	recheckEvery = scaled(30 * time.Second) // look again even if nothing happened
)

type folder struct {
	e       *Engine
	cfg     config.Folder
	minFree int64

	kick    chan struct{}
	inbox   *inbox
	stopped chan struct{} // closed when index messages are no longer written

	annMu sync.Mutex // held while announced entries change, so that held matches the database

	mu          sync.Mutex
	fetching    map[string]*fetchState // downloads in progress, by file name
	requests    *semaphore.Weighted    // bytes requested from the source, see requestBudget
	tooLarge    map[string]bool        // files already reported as larger than the quota
	dirty       map[string]bool        // files to re-evaluate in the next round
	allDirty    bool                   // re-evaluate everything: after start or a replaced index
	held        map[string]heldFile
	sinkFiles   map[protocol.DeviceID]sinkCount
	lastErr     string
	dropped     int                       // stuck files dropped since the start
	kept        keptCount                 // stuck files in the stuck directory
	notTaken    map[protocol.DeviceID]int // cached files that a sink does not take
	failed      map[string]failure        // files whose download failed
	stats       FolderStatus
	servedBytes atomic.Int64
	speeds      map[protocol.DeviceID]*meter // file data from the source or to a sink; the map itself never changes

	// Used only by iterate. Derived from the database and kept up to date by
	// re-evaluating dirty files, so the cost of a round depends on what changed
	// and not on the size of the folder.
	pending   map[string]pendingFile
	delivered map[string]struct{}
	gone      map[string]time.Time // announced, but deleted on the source; since when
	noRoom    map[string]time.Time // pending files that were the oldest and did not fit; since when
	sinkTimer *time.Timer          // ends the wait for the sinks before fetching
}

// heldFile describes an announced entry.
type heldFile struct {
	seq  int64
	size int64     // bytes in the spool; 0 for directories and the like
	at   time.Time // since when, or since the start
}

type pendingFile struct {
	size      int64
	modifiedS int64
}

type sinkCount struct {
	n     int
	stale bool
	at    time.Time
}

func sourceOf(fc config.Folder) []protocol.DeviceID {
	if id, ok := fc.Source(); ok {
		return []protocol.DeviceID{id}
	}
	return nil
}

func newFolder(e *Engine, fc config.Folder, minFree int64) *folder {
	speeds := map[protocol.DeviceID]*meter{}
	for _, d := range append(fc.Sinks(), sourceOf(fc)...) {
		speeds[d] = &meter{}
	}
	return &folder{
		speeds:   speeds,
		e:        e,
		cfg:      fc,
		minFree:  minFree,
		kick:     make(chan struct{}, 1),
		inbox:    newInbox(),
		stopped:  make(chan struct{}),
		fetching: map[string]*fetchState{},
		requests: semaphore.NewWeighted(requestBudget),
		tooLarge: map[string]bool{},
		dirty:    map[string]bool{},
		allDirty: true,

		sinkFiles: map[protocol.DeviceID]sinkCount{},
		pending:   map[string]pendingFile{},
		delivered: map[string]struct{}{},
		gone:      map[string]time.Time{},
		noRoom:    map[string]time.Time{},
		failed:    map[string]failure{},
		held:      map[string]heldFile{},
	}
}

func (f *folder) kickNow() {
	select {
	case f.kick <- struct{}{}:
	default:
	}
}

func (f *folder) setErr(format string, args ...any) {
	msg := fmt.Sprintf(format, args...)
	slog.Warn(msg, "folder", f.cfg.ID)
	f.mu.Lock()
	f.lastErr = time.Now().Format(time.DateTime) + " " + msg
	f.mu.Unlock()
}

func (f *folder) spoolPath(fi protocol.FileInfo) string {
	h := sha256.Sum256([]byte(fi.Name + "\x00" + fi.Version.String()))
	return filepath.Join(f.cfg.SpoolDir, hex.EncodeToString(h[:16]))
}

func (f *folder) run(ctx context.Context) {
	if err := f.claimSpoolDir(); err != nil {
		f.setErr("share stopped: %v", err)
		return
	}
	f.cleanupSpool()
	f.checkHeld()
	if f.cfg.Paused {
		<-ctx.Done()
		return
	}
	f.kickNow()
	ticker := time.NewTicker(recheckEvery)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			f.mu.Lock()
			for _, fs := range f.fetching {
				fs.cancel()
			}
			f.mu.Unlock()
			return
		case <-f.kick:
		case <-ticker.C:
		}
		select { // debounce bursts of index updates
		case <-ctx.Done():
			continue
		case <-time.After(kickDebounce):
		}
		f.iterate(ctx)
	}
}

// cleanupSpool removes partial files and any spool file that is not in our
// announced set. It only touches files named like ours, and never adds
// anything to the index. The directory must have been claimed before.
func (f *folder) cleanupSpool() {
	_ = os.RemoveAll(filepath.Join(f.cfg.SpoolDir, partialDir))
	_ = os.MkdirAll(filepath.Join(f.cfg.SpoolDir, partialDir), 0o755)
	keep := map[string]bool{}
	_ = f.e.st.View(f.cfg.ID, func(tx *store.Tx) error {
		tx.EachAnnounced(func(fi protocol.FileInfo) bool {
			keep[filepath.Base(f.spoolPath(fi))] = true
			return true
		})
		return nil
	})
	ents, _ := os.ReadDir(f.cfg.SpoolDir)
	for _, de := range ents {
		if !de.Type().IsRegular() || !spoolName.MatchString(de.Name()) || keep[de.Name()] {
			continue
		}
		slog.Info("removing orphan spool file", "folder", f.cfg.ID, "file", de.Name())
		_ = os.Remove(filepath.Join(f.cfg.SpoolDir, de.Name()))
	}
}

// --- index reception ---

// peerIndexID drops our copy of the peer's index if its index ID changed, and
// returns the sequence up to which we hold that index.
func (f *folder) peerIndexID(dev protocol.DeviceID, theirIdx protocol.IndexID) (int64, error) {
	f.flushIndexes() // messages from an earlier connection come first
	role := f.cfg.Role(dev)
	var have int64
	dropped := false
	err := f.e.st.Update(f.cfg.ID, func(tx *store.Tx) error {
		pi := tx.Peer(dev)
		if pi.IndexID == theirIdx {
			have = pi.MaxSeq
			return nil
		}
		slog.Info("peer has a new index ID, dropping our copy of its index", "folder", f.cfg.ID, "device", dev.Short())
		if role == config.RoleSource {
			if err := tx.ClearSource(); err != nil {
				return err
			}
		} else if err := tx.ClearSink(dev); err != nil {
			return err
		}
		dropped = true
		return tx.SetPeer(dev, store.PeerIndex{IndexID: theirIdx})
	})
	if dropped {
		f.markAllDirty(dev)
	}
	return have, err
}

func (f *folder) markAllDirty(dev protocol.DeviceID) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.allDirty = true
	f.sinkChanged(dev)
}

// sinkChanged expires the cached file count of a sink. Needs f.mu.
func (f *folder) sinkChanged(dev protocol.DeviceID) {
	if c, ok := f.sinkFiles[dev]; ok {
		c.stale = true
		f.sinkFiles[dev] = c
	}
}

func (f *folder) peerClosed(dev protocol.DeviceID) {
	f.mu.Lock()
	for _, fs := range f.fetching {
		if fs.source == dev {
			fs.cancel()
		}
	}
	f.mu.Unlock()
}

// --- decisions ---

// confirmedBy reports whether the sink holds this exact file version (or a
// newer one). Only per-file records count, never the sink's overall
// completion: with ignoreDelete the sink is never "100%".
func confirmedBy(sf store.SinkFile, ok bool, fi protocol.FileInfo) bool {
	if !ok || sf.Invalid || sf.Deleted != fi.IsDeleted() {
		return false
	}
	return sf.Version.GreaterEqual(fi.Version)
}

// supersededBy reports whether the sink has a delete that is newer than this
// version of the file. It will never take the file, and does not want it.
func supersededBy(sf store.SinkFile, ok bool, fi protocol.FileInfo) bool {
	return ok && sf.Deleted && !sf.Invalid && !fi.IsDeleted() && sf.Version.GreaterEqual(fi.Version)
}

// confirmed reports whether enough sinks have this version, so that we neither
// fetch nor keep it. By default one sink is enough: the others can get the file
// from that sink, and our small spool is for files that no sink has yet.
//
// A sink that has deleted the file for good counts as well. But the others can't
// get it there: as long as no sink really has the file, it must be all sinks.
func (f *folder) confirmed(tx *store.Tx, fi protocol.FileInfo) bool {
	sinks := f.cfg.Sinks()
	if len(sinks) == 0 {
		return false
	}
	n, superseded := 0, 0
	for _, s := range sinks {
		sf, ok := tx.Sink(s, fi.Name)
		if confirmedBy(sf, ok, fi) {
			n++
		} else if supersededBy(sf, ok, fi) {
			superseded++
		}
	}
	if n == 0 && superseded > 0 {
		if superseded < len(sinks) {
			return false
		}
		// No sink has it and none will. If the source has deleted it too and the
		// share keeps such files, clearStuck moves it to the stuck directory.
		if src, ok := tx.SourceMeta(fi.Name); f.cfg.KeepStuck && ok && src.IsDeleted() {
			return false
		}
	}
	n += superseded
	switch f.cfg.Confirm {
	case "", "any":
		return n >= 1
	case "all":
		return n == len(sinks)
	default:
		want, err := strconv.Atoi(f.cfg.Confirm)
		if err != nil || want < 1 {
			want = len(sinks)
		}
		return n >= want
	}
}

func needsData(fi protocol.FileInfo) bool {
	return fi.Type == protocol.FileInfoTypeFile && !fi.IsDeleted() && fi.Size > 0
}

// announce prepares a verbatim copy of the source's FileInfo with our sequence.
func announceCopy(tx *store.Tx, src protocol.FileInfo) protocol.FileInfo {
	fi := src
	fi.Sequence = tx.NextSequence()
	fi.LocalFlags = 0
	return fi
}

// fileState is what has to happen to a file, judging by the indexes we hold.
type fileState int

const (
	stateNone      fileState = iota // nothing to do, e.g. deleted on the source
	stateDelivered                  // enough sinks have it
	stateHeld                       // announced at the source's version
	statePending                    // has to be fetched
	stateAnnounce                   // no data to fetch, to be announced as is
)

// evaluate decides about one file from the database alone. evict means that
// our announced entry is delivered and has to go, whatever the new state is.
func (f *folder) evaluate(tx *store.Tx, name string) (state fileState, src protocol.FileInfo, evict bool) {
	ann, haveAnn := tx.AnnouncedMeta(name)
	if haveAnn && f.confirmed(tx, ann) {
		haveAnn, evict = false, true
	}
	src, ok := tx.SourceMeta(name)
	switch {
	case !ok || src.IsInvalid():
		return stateNone, src, evict
	case haveAnn && ann.Version.Equal(src.Version) && ann.IsDeleted() == src.IsDeleted():
		return stateHeld, src, evict
	case f.confirmed(tx, src):
		return stateDelivered, src, evict
	case src.IsDeleted():
		if f.cfg.PropagateDeletes {
			return stateAnnounce, src, evict
		}
		return stateNone, src, evict // keep any announced older version until delivered
	case !needsData(src):
		return stateAnnounce, src, evict // directory, symlink, empty file
	default:
		return statePending, src, evict
	}
}

// takeDirty returns the files to re-evaluate, and whether that is all of them.
func (f *folder) takeDirty() (names []string, all bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if all = f.allDirty; !all {
		for n := range f.dirty {
			names = append(names, n)
		}
		sort.Strings(names) // database order
	}
	f.allDirty, f.dirty = false, map[string]bool{}
	return names, all
}

// refresh re-evaluates the dirty files. Most rounds change nothing in the
// database, so they only read it; a write costs a sync to disk.
func (f *folder) refresh() (evicted, announced int, err error) {
	f.annMu.Lock()
	defer f.annMu.Unlock()
	names, all := f.takeDirty()
	defer func() {
		if err != nil { // try again in the next round
			f.mu.Lock()
			f.allDirty = true
			f.mu.Unlock()
		}
	}()
	var change []string
	since := f.gone // when each deletion was first seen
	err = f.e.st.View(f.cfg.ID, func(tx *store.Tx) error {
		if all {
			clear(f.pending)
			clear(f.delivered)
			f.gone = map[string]time.Time{}
			seen := map[string]bool{}
			add := func(n string) {
				if !seen[n] {
					seen[n] = true
					names = append(names, n)
				}
			}
			tx.SourceNames(add)
			held := map[string]heldFile{}
			tx.EachAnnounced(func(fi protocol.FileInfo) bool {
				held[fi.Name] = heldInfo(fi)
				add(fi.Name)
				return true
			})
			f.mu.Lock()
			for name, h := range held {
				if old, ok := f.held[name]; ok && old.seq == h.seq {
					h.at = old.at
					held[name] = h
				}
			}
			f.held = held
			f.mu.Unlock()
		}
		for _, name := range names {
			state, src, evict := f.evaluate(tx, name)
			if evict || state == stateAnnounce {
				change = append(change, name)
			}
			delete(f.pending, name)
			delete(f.delivered, name)
			f.mu.Lock()
			if fl, ok := f.failed[name]; ok && (state != statePending || !fl.version.Equal(src.Version)) {
				delete(f.failed, name)
			}
			f.mu.Unlock()
			_, haveAnn := tx.AnnouncedMeta(name)
			f.noteGone(name, haveAnn && !evict && state == stateNone && src.IsDeleted() && !src.IsInvalid(), since)
			switch state {
			case statePending:
				f.pending[name] = pendingFile{size: src.Size, modifiedS: src.ModifiedS}
			case stateDelivered:
				f.delivered[name] = struct{}{}
			}
		}
		if all { // names that are gone from the source's index were not looked at
			f.mu.Lock()
			for name := range f.failed {
				if _, ok := f.pending[name]; !ok {
					delete(f.failed, name)
				}
			}
			f.mu.Unlock()
		}
		return nil
	})
	if err != nil || len(change) == 0 {
		return 0, 0, err
	}

	// Decide again inside the write: the indexes may have moved on meanwhile.
	// If so the file is dirty again and the next round sorts out the rest.
	var removeFiles []string
	gone := map[string]bool{}
	added := map[string]heldFile{}
	err = f.e.st.Update(f.cfg.ID, func(tx *store.Tx) error {
		for _, name := range change {
			state, _, evict := f.evaluate(tx, name)
			old, haveOld := tx.AnnouncedMeta(name)
			if evict {
				if err := tx.DeleteAnnounced(name); err != nil {
					return err
				}
				gone[name] = true
				evicted++
			}
			if state == stateAnnounce {
				src, ok := tx.Source(name)
				if !ok {
					continue
				}
				fi := announceCopy(tx, src)
				if err := tx.PutAnnounced(fi); err != nil {
					return err
				}
				added[name] = heldInfo(fi)
				announced++
			}
			if haveOld && needsData(old) && (evict || state == stateAnnounce) {
				removeFiles = append(removeFiles, f.spoolPath(old))
			}
		}
		return nil
	})
	if err != nil {
		return 0, 0, err
	}
	f.mu.Lock()
	for n := range gone {
		delete(f.held, n)
	}
	for n, h := range added {
		f.held[n] = h
	}
	f.mu.Unlock()
	for _, p := range removeFiles {
		_ = os.Remove(p)
	}
	return evicted, announced, nil
}

func heldInfo(fi protocol.FileInfo) heldFile {
	h := heldFile{seq: fi.Sequence, at: time.Now()}
	if needsData(fi) {
		h.size = fi.Size
	}
	return h
}

// iterate runs one round of: evict confirmed, announce metadata-only entries,
// start the next fetch, refresh status.
func (f *folder) iterate(ctx context.Context) {
	f.mu.Lock()
	fetching := maps.Clone(f.fetching)
	f.mu.Unlock()

	evicted, announced, err := f.refresh()
	if err != nil {
		f.setErr("iterate: %v", err)
		return
	}
	// A sink may get a file directly while we are still fetching it.
	for _, fs := range fetching {
		if f.isConfirmed(fs.fi) {
			slog.Info("sink already has the file, stopping the fetch", "folder", f.cfg.ID, "file", fs.fi.Name)
			fs.cancel()
		}
	}

	// Send new metadata entries as an update; evictions need a full index.
	if announced > 0 {
		f.sendUpdate()
	}
	stuck := f.clearStuck(time.Now())
	if evicted > 0 {
		slog.Info("evicted confirmed files", "folder", f.cfg.ID, "count", evicted)
	}
	f.replaceOldIndexes(evicted+stuck, time.Now())
	f.countNotTaken(time.Now())

	// Status and fetch.
	var st FolderStatus
	st.Delivered = len(f.delivered)
	f.mu.Lock()
	for _, h := range f.held {
		if h.size > 0 {
			st.CachedFiles++
			st.CachedBytes += h.size
		}
	}
	f.mu.Unlock()
	st.UsedBytes = st.CachedBytes
	st.GoneFiles = len(f.gone)
	tooLarge := map[string]bool{} // rebuilt each round: a sink may get such a file directly
	for name, c := range f.pending {
		st.PendingFiles++
		st.PendingBytes += c.size
		if c.size > f.cfg.QuotaBytes {
			tooLarge[name] = true
			if !f.tooLarge[name] {
				slog.Warn("file larger than quota, skipping", "folder", f.cfg.ID, "file", name, "size", c.size)
			}
		}
	}
	f.tooLarge = tooLarge
	st.TooLarge = len(tooLarge)
	// Use the fetch state from the start of this round. A fetch that finished
	// since then may still be in pending, so it must not start again; its end
	// kicks the next round anyway.
	if len(fetching) == 0 {
		st.WaitingForDisk = f.waitsForDisk(st.UsedBytes, f.diskRoom())
	}
	f.startFetch(ctx, st.UsedBytes, fetching, &st)
	f.mu.Lock()
	f.stats = st
	f.mu.Unlock()
}

// isConfirmed is confirmed outside of a transaction.
func (f *folder) isConfirmed(fi protocol.FileInfo) (ok bool) {
	_ = f.e.st.View(f.cfg.ID, func(tx *store.Tx) error {
		ok = f.confirmed(tx, fi)
		return nil
	})
	return ok
}

// isAnnounced reports whether we hold and announce exactly this version.
func (f *folder) isAnnounced(fi protocol.FileInfo) bool {
	found := false
	_ = f.e.st.View(f.cfg.ID, func(tx *store.Tx) error {
		ann, ok := tx.AnnouncedMeta(fi.Name)
		found = ok && ann.Version.Equal(fi.Version)
		return nil
	})
	return found
}

// sinkWait returns how much longer to hold off fetching because a sink
// has not yet told us what it has. Without this, right after a (re)connect we
// would fetch files the sink already got directly from the source.
func (f *folder) sinkWait(source *peerConn, now time.Time) time.Duration {
	sourceReady, _, _ := source.indexState(f.cfg.ID)
	var wait time.Duration
	for _, s := range f.cfg.Sinks() {
		until := sourceReady.Add(sinkConnectGrace)
		if pc := f.e.conn(s); pc != nil {
			if readyAt, ready, caughtUp := pc.indexState(f.cfg.ID); ready {
				if caughtUp {
					continue
				}
				until = readyAt.Add(sinkIndexGrace)
			}
		}
		wait = max(wait, until.Sub(now))
	}
	return wait
}

// startFetch starts fetching the oldest pending files that fit, next to the
// ones in busy, which it adds to. A source can take seconds to start sending a
// file (a phone does) and then send it in a fraction of a second, so small
// files are fetched several at a time. A further file starts only while the
// files in progress are small together: big ones go one after the other, as a
// failed download starts again from the beginning.
func (f *folder) startFetch(ctx context.Context, used int64, busy map[string]*fetchState, st *FolderStatus) {
	diskRoom := f.diskRoom()
	var inFlight int64
	for _, fs := range busy {
		inFlight += fs.fi.Size
		if !f.isAnnounced(fs.fi) {
			st.ReservedBytes += fs.fi.Size
			diskRoom -= max(0, fs.fi.Size-fs.done.Load())
		}
	}
	used += st.ReservedBytes
	src, ok := f.cfg.Source()
	if !ok || len(f.pending) == 0 || len(busy) >= maxFetchFiles || inFlight >= maxFetchBytes {
		return
	}
	pc := f.e.conn(src)
	if pc == nil || !pc.isReady(f.cfg.ID) {
		return
	}
	if wait := f.sinkWait(pc, time.Now()); wait > 0 {
		slog.Debug("waiting for the sink's index before fetching", "folder", f.cfg.ID, "max", wait)
		if f.sinkTimer == nil {
			f.sinkTimer = time.AfterFunc(wait, f.kickNow) // an index arriving earlier kicks us too
		} else {
			f.sinkTimer.Reset(wait)
		}
		return
	}
	for len(busy) < maxFetchFiles && inFlight < maxFetchBytes {
		room := min(f.cfg.QuotaBytes-used, diskRoom)
		next, hold := f.chooseNext(used, diskRoom, busy, time.Now())
		if hold != "" {
			st.HoldingFor = hold
		}
		if next == "" {
			return
		}
		var fi protocol.FileInfo
		_ = f.e.st.View(f.cfg.ID, func(tx *store.Tx) error {
			fi, ok = tx.Source(next)
			return nil
		})
		// The source's index may have changed since this round looked at it; then
		// the file is dirty and the next round decides.
		if !ok || !needsData(fi) || fi.Size > room {
			return
		}
		fctx, cancel := context.WithCancel(ctx)
		fs := &fetchState{fi: fi, source: src, cancel: cancel, started: time.Now()}
		f.mu.Lock()
		f.fetching[fi.Name] = fs
		f.mu.Unlock()
		busy[fi.Name] = fs
		used += fi.Size
		diskRoom -= fi.Size
		inFlight += fi.Size
		st.ReservedBytes += fi.Size
		go f.fetch(fctx, pc, fs)
	}
}

// gapFill is how long smaller files may overtake one that does not fit yet.
const gapFill = 30 * time.Minute

// chooseNext returns the file to fetch next, leaving out the ones in busy: the
// oldest one, or while that does not fit, the oldest one that does. But once a file has been waiting for
// room for a while, nothing overtakes it any more, or a steady stream of small
// files would keep it out forever; hold is then its name.
func (f *folder) chooseNext(used, diskRoom int64, busy map[string]*fetchState, now time.Time) (next, hold string) {
	for name := range f.noRoom {
		if _, ok := f.pending[name]; !ok {
			delete(f.noRoom, name)
		}
	}
	room := min(f.cfg.QuotaBytes-used, diskRoom)
	mostRoom := min(f.cfg.QuotaBytes, diskRoom+min(used, math.MaxInt64-diskRoom)) // with an empty spool
	wait := f.waitingForRetry()
	oldest := ""
	older := func(a, b string) bool {
		x := f.pending[a]
		y, ok := f.pending[b]
		return !ok || x.modifiedS < y.modifiedS || (x.modifiedS == y.modifiedS && a < b)
	}
	for name, c := range f.pending {
		if wait[name] || busy[name] != nil || c.size > mostRoom {
			continue
		}
		if older(name, oldest) {
			oldest = name
		}
		if c.size <= room && older(name, next) {
			next = name
		}
	}
	if oldest == next {
		return next, ""
	}
	since, ok := f.noRoom[oldest]
	if !ok {
		f.noRoom[oldest] = now
	} else if now.Sub(since) >= gapFill {
		return "", oldest
	}
	return next, ""
}

// notTakenAfter is how long a sink must have been quiet before we say that it
// does not take a file.
const notTakenAfter = time.Hour

// countNotTaken counts, per sink, the cached files that the sink has had every
// chance to take and did not. The sink may ignore them, be unable to store
// them, or have changed them itself. This is only for the status page.
func (f *folder) countNotTaken(now time.Time) {
	res := map[protocol.DeviceID]int{}
	for _, s := range f.cfg.Sinks() {
		pc := f.e.conn(s)
		if pc == nil {
			continue
		}
		if since, ok := pc.quietSince(f.cfg.ID); !ok || now.Sub(since) < notTakenAfter {
			continue
		}
		var names []string
		f.mu.Lock()
		for name, h := range f.held {
			if h.size > 0 && now.Sub(h.at) >= notTakenAfter {
				names = append(names, name)
			}
		}
		f.mu.Unlock()
		_ = f.e.st.View(f.cfg.ID, func(tx *store.Tx) error {
			for _, name := range names {
				if _, gone := f.gone[name]; gone {
					continue // see stuck.go
				}
				ann, have := tx.AnnouncedMeta(name)
				if sf, ok := tx.Sink(s, name); have && !confirmedBy(sf, ok, ann) && !supersededBy(sf, ok, ann) {
					res[s]++
				}
			}
			return nil
		})
	}
	f.mu.Lock()
	f.notTaken = res
	f.mu.Unlock()
}

// --- sending our index ---

func (f *folder) announcedSorted() []protocol.FileInfo {
	var all []protocol.FileInfo
	_ = f.e.st.View(f.cfg.ID, func(tx *store.Tx) error {
		tx.EachAnnounced(func(fi protocol.FileInfo) bool {
			all = append(all, fi)
			return true
		})
		return nil
	})
	sort.Slice(all, func(i, j int) bool { return all[i].Sequence < all[j].Sequence })
	return all
}

// sendFullIndex replaces our index at the peer. The receiver drops
// everything it had from us (DropAllFiles) and stores this set; nothing is
// deleted on its side.
func (f *folder) sendFullIndex(pc *peerConn) {
	all := f.announcedSorted()
	ctx := context.Background()
	first := true
	var prev int64
	for len(all) > 0 || first {
		n := min(len(all), indexBatchFiles)
		batch := all[:n]
		all = all[n:]
		var last int64
		if n > 0 {
			last = batch[n-1].Sequence
		}
		var err error
		if first {
			err = pc.conn.Index(ctx, &protocol.Index{Folder: f.cfg.ID, Files: batch, LastSequence: last})
			first = false
		} else {
			err = pc.conn.IndexUpdate(ctx, &protocol.IndexUpdate{Folder: f.cfg.ID, Files: batch, PrevSequence: prev, LastSequence: last})
		}
		if err != nil {
			f.setErr("send index to %s: %v", pc.id.Short(), err)
			return
		}
		prev = last
	}
	pc.mu.Lock()
	pc.setSentSeq(f.cfg.ID, prev)
	pc.mu.Unlock()
}

// readySinks returns the connected sinks. The source only gets our index when
// it connects: it never fetches anything from us.
func (f *folder) readySinks() []*peerConn {
	return slices.DeleteFunc(f.e.readyPeers(f.cfg.ID), func(pc *peerConn) bool { return f.cfg.Role(pc.id) != config.RoleSink })
}

// sendUpdate queues newly announced entries for all connected sinks.
func (f *folder) sendUpdate() {
	for _, pc := range f.readySinks() {
		pc.queueIndex(f.cfg.ID, false)
	}
}

// sendUpdateTo sends announced entries newer than what the peer has seen.
// For simplicity we track the highest sequence sent per peer.
func (f *folder) sendUpdateTo(pc *peerConn) {
	pc.mu.Lock()
	sent := pc.sentSeq(f.cfg.ID)
	pc.mu.Unlock()
	var names []string
	f.mu.Lock()
	for name, h := range f.held {
		if h.seq > sent {
			names = append(names, name)
		}
	}
	f.mu.Unlock()
	var batch []protocol.FileInfo
	_ = f.e.st.View(f.cfg.ID, func(tx *store.Tx) error {
		for _, name := range names {
			if fi, ok := tx.Announced(name); ok && fi.Sequence > sent {
				batch = append(batch, fi)
			}
		}
		return nil
	})
	sort.Slice(batch, func(i, j int) bool { return batch[i].Sequence < batch[j].Sequence })
	if len(batch) == 0 {
		return
	}
	last := batch[len(batch)-1].Sequence
	err := pc.conn.IndexUpdate(context.Background(), &protocol.IndexUpdate{Folder: f.cfg.ID, Files: batch, PrevSequence: sent, LastSequence: last})
	if err != nil {
		f.setErr("send index update to %s: %v", pc.id.Short(), err)
		return
	}
	pc.mu.Lock()
	pc.setSentSeq(f.cfg.ID, last)
	pc.mu.Unlock()
}

// replaceOldIndexes sends a full index to each sink that still sees entries we
// have evicted, once that is worth it. evicted is how many have just been added.
func (f *folder) replaceOldIndexes(evicted int, now time.Time) {
	for _, pc := range f.readySinks() {
		if pc.replaceDue(f.cfg.ID, evicted, now) {
			slog.Info("replacing index", "folder", f.cfg.ID, "device", pc.id.Short())
			pc.queueIndex(f.cfg.ID, true)
		}
	}
}

// replaceDue adds to the number of evicted entries the sink still sees, and
// reports whether it should get a full index now.
func (p *peerConn) replaceDue(folder string, evicted int, now time.Time) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.stale == nil {
		p.stale = map[string]int{}
	}
	p.stale[folder] += evicted
	n := p.stale[folder]
	if n == 0 {
		return false
	}
	idle := p.sending[folder] == 0 && now.Sub(p.activeAt[folder]) >= replaceIdle
	return idle || n >= replaceEntries || now.Sub(p.fullAt[folder]) >= replaceAfter
}

// replaceIndexes sends a full index to all connected sinks right away.
func (f *folder) replaceIndexes() {
	for _, pc := range f.readySinks() {
		pc.queueIndex(f.cfg.ID, true)
	}
}

// diskRoom returns how much more may be put on the disk.
func (f *folder) diskRoom() int64 {
	free, err := freeBytes(f.cfg.SpoolDir)
	if err != nil {
		return math.MaxInt64 // writing will tell
	}
	return free - f.minFree
}

// waitingForRetry returns the files whose download failed a short while ago.
func (f *folder) waitingForRetry() map[string]bool {
	wait := map[string]bool{}
	f.mu.Lock()
	defer f.mu.Unlock()
	for name, fl := range f.failed {
		wait[name] = time.Now().Before(fl.next)
	}
	return wait
}

// waitsForDisk reports whether no pending file can be fetched because of the
// disk: even the smallest one fits the quota, but not the free space.
func (f *folder) waitsForDisk(used, diskRoom int64) bool {
	wait := f.waitingForRetry()
	smallest := int64(-1)
	for name, c := range f.pending {
		if !wait[name] && (smallest < 0 || c.size < smallest) {
			smallest = c.size
		}
	}
	return smallest >= 0 && smallest <= f.cfg.QuotaBytes-used && smallest > diskRoom
}
