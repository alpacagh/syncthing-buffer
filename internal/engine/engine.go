// Package engine implements the buffer node: connections to stock Syncthing
// peers, the BEP model callbacks, and per-folder fetch / announce / evict.
package engine

import (
	"context"
	"crypto/tls"
	"errors"
	"log/slog"
	"slices"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/syncthing/syncthing/lib/protocol"

	"github.com/alpacagh/syncthing-buffer/internal/config"
	"github.com/alpacagh/syncthing-buffer/internal/store"
)

type peerConn struct {
	id    protocol.DeviceID
	conn  protocol.Connection
	info  *connInfo
	hello protocol.Hello

	indexFailed atomic.Bool // an index message could not be stored; the connection is being closed

	mu        sync.Mutex
	ready     map[string]bool      // folders the peer has confirmed in its ClusterConfig
	readyAt   map[string]time.Time // when each folder became ready
	behind    map[string]int64     // peer's sequence we still have to reach, per folder; absent = caught up
	sent      map[string]int64     // highest sequence of ours sent, per folder
	pending   map[string]bool      // folders with index changes to send; true = replace the whole index
	activeAt  map[string]time.Time // when the peer last did something, per folder
	sending   map[string]int       // blocks it has asked for that have not gone out yet, per folder
	fullAt    map[string]time.Time // when we last queued a full index, per folder
	stale     map[string]int       // entries evicted since then, which the peer still sees
	knows     map[string]peerKnowledge
	encrypted map[string]bool // folders it shares with us as an untrusted device
	asked     bool            // being closed, to have the peer say again what it knows
	wake      chan struct{}   // signals sendIndexes that pending is not empty
}

// queueIndex asks for the folder's index changes to be sent to this peer and
// returns at once. Sending can take long: on a slow uplink the message waits
// behind file data already queued for the sink, and that must not hold up
// fetching from the source.
func (p *peerConn) queueIndex(folder string, full bool) {
	p.mu.Lock()
	p.pending[folder] = full || p.pending[folder]
	if full {
		if p.fullAt == nil {
			p.fullAt, p.stale = map[string]time.Time{}, map[string]int{}
		}
		p.fullAt[folder], p.stale[folder] = time.Now(), 0
	}
	p.mu.Unlock()
	select {
	case p.wake <- struct{}{}:
	default:
	}
}

// sendIndexes sends queued index changes until the connection closes. It is
// the only sender on this connection, which keeps the messages in order.
func (e *Engine) sendIndexes(p *peerConn) {
	for {
		select {
		case <-p.conn.Closed():
			return
		case <-p.wake:
		}
		p.mu.Lock()
		pending := p.pending
		p.pending = map[string]bool{}
		p.mu.Unlock()
		for id, full := range pending {
			f := e.folder(id)
			if f == nil || !p.isReady(id) { // it gets a full index when it is ready again
				continue
			}
			if full {
				f.sendFullIndex(p)
			} else {
				f.sendUpdateTo(p)
			}
		}
	}
}

func (p *peerConn) sentSeq(folder string) int64 { return p.sent[folder] }
func (p *peerConn) setSentSeq(folder string, s int64) {
	if p.sent == nil {
		p.sent = map[string]int64{}
	}
	p.sent[folder] = s
}

func (p *peerConn) isReady(folder string) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.ready[folder]
}

// notReady records that the peer does not share the folder with us now.
func (p *peerConn) notReady(folder string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.ready[folder] {
		slog.Info("peer no longer shares the folder", "device", p.id.Short(), "folder", folder)
	}
	delete(p.ready, folder)
	delete(p.behind, folder)
	delete(p.pending, folder)
	delete(p.knows, folder)
}

var errDecrypted = errors.New("reconnecting for a complete index")

// setEncrypted returns the value before.
func (p *peerConn) setEncrypted(folder string, encrypted bool) (was bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.encrypted == nil {
		p.encrypted = map[string]bool{}
	}
	was = p.encrypted[folder]
	p.encrypted[folder] = encrypted
	return was
}

func (p *peerConn) isEncrypted(folder string) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.encrypted[folder]
}

// noteReceived records that the peer's index has been received up to seq.
func (p *peerConn) noteReceived(folder string, seq int64) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if want, ok := p.behind[folder]; ok && seq >= want {
		delete(p.behind, folder)
	}
}

// indexState reports since when the folder has been ready on this connection
// and whether we have received everything the peer had at that moment.
func (p *peerConn) indexState(folder string) (readyAt time.Time, ready, caughtUp bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	_, behind := p.behind[folder]
	return p.readyAt[folder], p.ready[folder], !behind
}

type Engine struct {
	cfgStore *config.Store
	st       *store.Store
	cert     tls.Certificate
	myID     protocol.DeviceID
	keyGen   *protocol.KeyGenerator

	mu      sync.Mutex
	cfg     config.Config
	conns   map[protocol.DeviceID]*peerConn
	folders map[string]*folder
	lastErr string
	unknown map[protocol.DeviceID]unknownDevice
}

// How many unknown devices to show, and for how long.
const (
	unknownMax  = 20
	unknownKeep = 24 * time.Hour
)

type unknownDevice struct {
	Address string
	Seen    time.Time
}

func New(cfgStore *config.Store, st *store.Store, cert tls.Certificate, myID protocol.DeviceID) *Engine {
	return &Engine{
		cfgStore: cfgStore,
		st:       st,
		cert:     cert,
		myID:     myID,
		keyGen:   protocol.NewKeyGenerator(),
		conns:    map[protocol.DeviceID]*peerConn{},
		folders:  map[string]*folder{},
		unknown:  map[protocol.DeviceID]unknownDevice{},
	}
}

func (e *Engine) MyID() protocol.DeviceID { return e.myID }

// Run runs until ctx is done. A config change restarts everything except
// the state database.
func (e *Engine) Run(ctx context.Context) {
	changed := e.cfgStore.Subscribe()
	for {
		genCtx, cancel := context.WithCancel(ctx)
		var wg sync.WaitGroup
		e.startGeneration(genCtx, &wg)
		select {
		case <-ctx.Done():
		case <-changed:
			slog.Info("configuration changed, restarting")
		}
		cancel()
		e.closeAll()
		wg.Wait()
		if ctx.Err() != nil {
			return
		}
	}
}

func (e *Engine) startGeneration(ctx context.Context, wg *sync.WaitGroup) {
	cfg := e.cfgStore.Get()
	e.mu.Lock()
	e.cfg = cfg
	e.lastErr = ""
	e.folders = map[string]*folder{}
	for _, fc := range cfg.Folders {
		e.folders[fc.ID] = newFolder(e, fc, cfg.MinFreeBytes)
	}
	folders := e.folders
	e.mu.Unlock()

	// What we know about shares that are no longer configured stays in the
	// database: adding one again continues where it stopped.

	for _, f := range folders {
		wg.Add(2)
		go func() { defer wg.Done(); f.run(ctx) }()
		go func() { defer wg.Done(); f.writeIndexes(ctx) }() // also for a paused or refused share
	}
	wg.Add(2)
	go func() { defer wg.Done(); e.listen(ctx, cfg.ListenAddress) }()
	go func() { defer wg.Done(); e.dialLoop(ctx) }()
}

func (e *Engine) currentConfig() config.Config {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.cfg
}

func (e *Engine) setError(s string) {
	e.mu.Lock()
	e.lastErr = s
	e.mu.Unlock()
}

func (e *Engine) noteUnknown(id protocol.DeviceID, addr string) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.unknown[id] = unknownDevice{Address: addr, Seen: time.Now()}
	e.pruneUnknown(time.Now())
}

// pruneUnknown forgets unknown devices not seen for a day, and all but the
// most recent ones: anyone can connect with any number of IDs. Needs e.mu.
func (e *Engine) pruneUnknown(now time.Time) {
	ids := make([]protocol.DeviceID, 0, len(e.unknown))
	for id, u := range e.unknown {
		if now.Sub(u.Seen) >= unknownKeep {
			delete(e.unknown, id)
		} else {
			ids = append(ids, id)
		}
	}
	if len(ids) <= unknownMax {
		return
	}
	sort.Slice(ids, func(i, j int) bool { return e.unknown[ids[i]].Seen.After(e.unknown[ids[j]].Seen) })
	for _, id := range ids[unknownMax:] {
		delete(e.unknown, id)
	}
}

func (e *Engine) isConnected(id protocol.DeviceID) bool {
	e.mu.Lock()
	defer e.mu.Unlock()
	_, ok := e.conns[id]
	return ok
}

func (e *Engine) conn(id protocol.DeviceID) *peerConn {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.conns[id]
}

func (e *Engine) folder(id string) *folder {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.folders[id]
}

func (e *Engine) closeAll() {
	e.mu.Lock()
	conns := make([]*peerConn, 0, len(e.conns))
	for _, c := range e.conns {
		conns = append(conns, c)
	}
	e.mu.Unlock()
	for _, c := range conns {
		c.conn.Close(errRestart)
	}
	// Wait briefly for Closed callbacks.
	for i := 0; i < 50; i++ {
		e.mu.Lock()
		n := len(e.conns)
		e.mu.Unlock()
		if n == 0 {
			return
		}
		time.Sleep(100 * time.Millisecond)
	}
	e.forget(conns)
}

// forget removes connections that did not report being closed, so that they
// don't get in the way of new ones.
func (e *Engine) forget(conns []*peerConn) {
	e.mu.Lock()
	defer e.mu.Unlock()
	for _, c := range conns {
		if e.conns[c.id] == c { // otherwise there is a new one already
			slog.Warn("connection did not close in time", "device", c.id.Short())
			delete(e.conns, c.id)
		}
	}
}

type restartErr struct{}

func (restartErr) Error() string { return "configuration changed" }

var errRestart = restartErr{}

func (e *Engine) addConnection(id protocol.DeviceID, tc *tls.Conn, info *connInfo, hello protocol.Hello) error {
	pc := &peerConn{id: id, info: info, hello: hello, ready: map[string]bool{}, readyAt: map[string]time.Time{}, behind: map[string]int64{}, pending: map[string]bool{}, wake: make(chan struct{}, 1)}
	pc.conn = protocol.NewConnection(id, tc, tc, tc, e, info, protocol.CompressionMetadata, e.keyGen) // does nothing until started
	e.mu.Lock()
	if _, ok := e.conns[id]; ok {
		e.mu.Unlock()
		tc.Close()
		return errAlreadyConnected
	}
	e.conns[id] = pc
	delete(e.unknown, id)
	e.mu.Unlock()

	pc.conn.Start()
	go e.sendIndexes(pc)
	pc.conn.ClusterConfig(e.clusterConfigFor(id), nil)
	slog.Info("connected", "device", id.Short(), "name", hello.DeviceName, "client", hello.ClientName+" "+hello.ClientVersion, "conn", info.String())
	return nil
}

type alreadyConnected struct{}

func (alreadyConnected) Error() string { return "already connected" }

var errAlreadyConnected = alreadyConnected{}

// clusterConfigFor builds our ClusterConfig for a peer: every folder the
// peer participates in, announced as receive-only, listing us and the peer.
func (e *Engine) clusterConfigFor(peer protocol.DeviceID) *protocol.ClusterConfig {
	cfg := e.currentConfig()
	cc := &protocol.ClusterConfig{}
	for _, fc := range cfg.Folders {
		if fc.Role(peer) == "" {
			continue
		}
		var myIdx protocol.IndexID
		var mySeq int64
		var pi store.PeerIndex
		_ = e.st.Update(fc.ID, func(tx *store.Tx) error {
			myIdx = tx.IndexID()
			mySeq = tx.MaxSequence()
			pi = tx.Peer(peer)
			return nil
		})
		stop := protocol.FolderStopReasonRunning
		if fc.Paused {
			stop = protocol.FolderStopReasonPaused
		}
		pd, _ := cfg.Device(peer)
		cc.Folders = append(cc.Folders, protocol.Folder{
			ID:         fc.ID,
			Label:      fc.Label,
			Type:       protocol.FolderTypeReceiveOnly,
			StopReason: stop,
			Devices: []protocol.Device{
				{ID: e.myID, Name: cfg.DeviceName, IndexID: myIdx, MaxSequence: mySeq, Compression: protocol.CompressionMetadata},
				{ID: peer, Name: pd.Name, Addresses: pd.Addresses, IndexID: pi.IndexID, MaxSequence: pi.MaxSeq, Compression: protocol.CompressionMetadata},
			},
		})
	}
	return cc
}

// --- protocol.Model ---

func (e *Engine) ClusterConfig(conn protocol.Connection, cc *protocol.ClusterConfig) error {
	id := conn.DeviceID()
	pc := e.conn(id)
	if pc == nil {
		return nil
	}
	cfg := e.currentConfig()
	// The message lists all folders the peer shares with us. One that is no
	// longer there was removed or unshared: sending an index for it would make
	// the peer close the connection.
	shared := map[string]bool{}
	for _, rf := range cc.Folders {
		shared[rf.ID] = slices.ContainsFunc(rf.Devices, func(d protocol.Device) bool { return d.ID == e.myID })
	}
	for _, fc := range cfg.Folders {
		if fc.Role(id) != "" && !shared[fc.ID] {
			pc.notReady(fc.ID)
		}
	}
	for _, rf := range cc.Folders {
		fc, ok := findFolder(cfg, rf.ID)
		if !ok || fc.Role(id) == "" {
			slog.Info("peer offers a folder we don't share with it", "device", id.Short(), "folder", rf.ID)
			continue
		}
		f := e.folder(fc.ID)
		if f == nil {
			continue
		}
		var theirIdx protocol.IndexID
		var theirSeq int64
		knows := peerKnowledge{at: time.Now(), index: map[protocol.DeviceID]store.PeerIndex{}}
		for _, d := range rf.Devices {
			if d.ID != id && d.ID != e.myID {
				knows.index[d.ID] = store.PeerIndex{IndexID: d.IndexID, MaxSeq: d.MaxSequence}
			}
			if d.ID == id {
				theirIdx = d.IndexID
				theirSeq = d.MaxSequence
			}
		}
		// An encrypted share would bring us encrypted names and other versions,
		// which match nothing, so its index is not stored (see receiveIndex).
		encrypted := slices.ContainsFunc(rf.Devices, func(d protocol.Device) bool { return d.ID == e.myID && len(d.EncryptionPasswordToken) > 0 })
		was := pc.setEncrypted(fc.ID, encrypted)
		if encrypted {
			slog.Warn("peer shares the folder encrypted (untrusted device), which is not supported", "device", id.Short(), "folder", fc.ID)
			pc.notReady(fc.ID)
			f.kickNow()
			continue
		}
		if was {
			// The peer thinks that we have what it sent meanwhile. Only a new
			// connection makes it start from what we do have.
			slog.Info("peer no longer shares the folder encrypted, reconnecting", "device", id.Short(), "folder", fc.ID)
			go conn.Close(errDecrypted)
			return nil
		}
		haveSeq, err := f.peerIndexID(id, theirIdx)
		if err != nil {
			return err
		}
		ready := rf.StopReason == protocol.FolderStopReasonRunning && !fc.Paused && shared[fc.ID]
		pc.mu.Lock()
		if pc.knows == nil {
			pc.knows = map[string]peerKnowledge{}
		}
		pc.knows[fc.ID] = knows
		wasReady := pc.ready[fc.ID]
		pc.ready[fc.ID] = ready
		if !ready {
			delete(pc.behind, fc.ID)
		}
		if ready && !wasReady {
			pc.pending[fc.ID] = true // before anyone can queue a mere update
			pc.readyAt[fc.ID] = time.Now()
			if theirSeq > haveSeq {
				pc.behind[fc.ID] = theirSeq
			}
		}
		pc.mu.Unlock()
		if ready && !wasReady {
			pc.queueIndex(fc.ID, true)
		}
		f.kickNow()
	}
	return nil
}

func (e *Engine) Index(conn protocol.Connection, idx *protocol.Index) error {
	f := e.folder(idx.Folder)
	if f == nil {
		return nil
	}
	return f.receiveIndex(conn.DeviceID(), idx.Files, idx.LastSequence, false)
}

func (e *Engine) IndexUpdate(conn protocol.Connection, idx *protocol.IndexUpdate) error {
	f := e.folder(idx.Folder)
	if f == nil {
		return nil
	}
	return f.receiveIndex(conn.DeviceID(), idx.Files, idx.LastSequence, true)
}

func (e *Engine) Request(conn protocol.Connection, req *protocol.Request) (protocol.RequestResponse, error) {
	f := e.folder(req.Folder)
	if f == nil {
		return nil, protocol.ErrNoSuchFile
	}
	pc := e.conn(conn.DeviceID())
	if pc == nil {
		return f.serve(conn.DeviceID(), req, func() {})
	}
	pc.noteActive(req.Folder, 1)
	resp, err := f.serve(conn.DeviceID(), req, func() { pc.noteActive(req.Folder, -1) })
	if err != nil {
		pc.noteActive(req.Folder, -1)
	}
	return resp, err
}

// DownloadProgress only tells us that the peer is busy downloading.
func (e *Engine) DownloadProgress(conn protocol.Connection, p *protocol.DownloadProgress) error {
	if pc := e.conn(conn.DeviceID()); pc != nil {
		pc.noteActive(p.Folder, 0)
	}
	return nil
}

func (e *Engine) Closed(conn protocol.Connection, err error) {
	id := conn.DeviceID()
	e.mu.Lock()
	if pc, ok := e.conns[id]; ok && pc.conn == conn {
		delete(e.conns, id)
	}
	folders := make([]*folder, 0, len(e.folders))
	for _, f := range e.folders {
		folders = append(folders, f)
	}
	e.mu.Unlock()
	slog.Info("disconnected", "device", id.Short(), "err", err)
	for _, f := range folders {
		f.peerClosed(id)
	}
}

func findFolder(cfg config.Config, id string) (config.Folder, bool) {
	for _, f := range cfg.Folders {
		if f.ID == id {
			return f, true
		}
	}
	return config.Folder{}, false
}

// readyPeers returns connected peers that have the folder running.
func (e *Engine) readyPeers(folder string) []*peerConn {
	e.mu.Lock()
	defer e.mu.Unlock()
	var res []*peerConn
	for _, pc := range e.conns {
		if pc.isReady(folder) {
			res = append(res, pc)
		}
	}
	sort.Slice(res, func(i, j int) bool { return res[i].id.Compare(res[j].id) < 0 })
	return res
}
