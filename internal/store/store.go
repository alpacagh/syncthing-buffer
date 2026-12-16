// Package store is stbuffer's persistent state, kept in a bbolt database.
// It is the single source of truth: the buffer never derives its index from
// the contents of the spool directory.
package store

import (
	"encoding/binary"
	"encoding/json"
	"errors"
	"time"

	"github.com/syncthing/syncthing/lib/protocol"
	bolt "go.etcd.io/bbolt"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
)

var (
	bMeta = []byte("meta")
	bSrc  = []byte("src")  // name -> source's FileInfo (wire bytes)
	bAnn  = []byte("ann")  // name -> our announced FileInfo (wire bytes)
	bPeer = []byte("peer") // device -> PeerIndex (json)
	kIdx  = []byte("indexID")
	kSeq  = []byte("nextSeq")
	kDir  = []byte("spoolDir")
)

type Store struct{ db *bolt.DB }

// PeerIndex records how much of a peer's index we hold (for delta indexes).
type PeerIndex struct {
	IndexID protocol.IndexID `json:"indexID"`
	MaxSeq  int64            `json:"maxSeq"`
}

// SinkFile is the compact record of a sink's file.
type SinkFile struct {
	Version protocol.Vector `json:"v"`
	Deleted bool            `json:"d,omitempty"`
	Invalid bool            `json:"i,omitempty"`
	Seq     int64           `json:"s,omitempty"` // sequence in the sink's index; only for deleted entries
}

func Open(path string) (*Store, error) {
	db, err := bolt.Open(path, 0o600, &bolt.Options{Timeout: 5 * time.Second})
	if err != nil {
		return nil, err
	}
	return &Store{db: db}, nil
}

func (s *Store) Close() error { return s.db.Close() }

// WriteStats returns the number of commits' page bytes written so far and the
// number of disk writes, for benchmarks.
func (s *Store) WriteStats() (bytes, writes int64) {
	st := s.db.Stats()
	return st.TxStats.GetPageAlloc(), st.TxStats.GetWrite()
}

func folderKey(folder string) []byte { return []byte("folder:" + folder) }
func sinkKey(dev protocol.DeviceID) []byte {
	return []byte("sink:" + dev.String())
}

// Tx is a read-write or read-only view of one folder.
type Tx struct {
	tx *bolt.Tx
	fb *bolt.Bucket
}

func (s *Store) Update(folder string, fn func(*Tx) error) error {
	return s.db.Update(func(tx *bolt.Tx) error {
		fb, err := tx.CreateBucketIfNotExists(folderKey(folder))
		if err != nil {
			return err
		}
		for _, k := range [][]byte{bMeta, bSrc, bAnn, bPeer} {
			if _, err := fb.CreateBucketIfNotExists(k); err != nil {
				return err
			}
		}
		return fn(&Tx{tx: tx, fb: fb})
	})
}

func (s *Store) View(folder string, fn func(*Tx) error) error {
	return s.db.View(func(tx *bolt.Tx) error {
		fb := tx.Bucket(folderKey(folder))
		if fb == nil {
			return fn(&Tx{tx: tx})
		}
		return fn(&Tx{tx: tx, fb: fb})
	})
}

// DropFolder removes all state of a folder.
func (s *Store) DropFolder(folder string) error {
	return s.db.Update(func(tx *bolt.Tx) error {
		err := tx.DeleteBucket(folderKey(folder))
		if errors.Is(err, bolt.ErrBucketNotFound) {
			return nil
		}
		return err
	})
}

func (t *Tx) b(name []byte) *bolt.Bucket {
	if t.fb == nil {
		return nil
	}
	return t.fb.Bucket(name)
}

// IndexID returns our index ID for the folder, creating one if needed.
func (t *Tx) IndexID() protocol.IndexID {
	if b := t.b(bMeta); b != nil {
		if v := b.Get(kIdx); len(v) == 8 {
			return protocol.IndexID(binary.BigEndian.Uint64(v))
		}
		if t.tx.Writable() {
			id := protocol.NewIndexID()
			_ = b.Put(kIdx, binary.BigEndian.AppendUint64(nil, uint64(id)))
			return id
		}
	}
	return 0
}

// SpoolDir returns the spool directory the folder last used, or "".
func (t *Tx) SpoolDir() string {
	if b := t.b(bMeta); b != nil {
		return string(b.Get(kDir))
	}
	return ""
}

func (t *Tx) SetSpoolDir(dir string) error { return t.b(bMeta).Put(kDir, []byte(dir)) }

// NextSequence allocates the next local sequence number.
func (t *Tx) NextSequence() int64 {
	b := t.b(bMeta)
	var cur int64
	if v := b.Get(kSeq); len(v) == 8 {
		cur = int64(binary.BigEndian.Uint64(v))
	}
	cur++
	_ = b.Put(kSeq, binary.BigEndian.AppendUint64(nil, uint64(cur)))
	return cur
}

func (t *Tx) MaxSequence() int64 {
	if b := t.b(bMeta); b != nil {
		if v := b.Get(kSeq); len(v) == 8 {
			return int64(binary.BigEndian.Uint64(v))
		}
	}
	return 0
}

// --- FileInfo buckets ---

// Encode returns a FileInfo the way it is stored.
func Encode(fi protocol.FileInfo) ([]byte, error) { return marshalFI(fi) }

func marshalFI(fi protocol.FileInfo) ([]byte, error) {
	return proto.Marshal(fi.ToWire(true))
}

func unmarshalFI(bs []byte) (protocol.FileInfo, error) {
	w := (&protocol.FileInfo{}).ToWire(true) // typed *bep.FileInfo
	proto.Reset(w)
	if err := proto.Unmarshal(bs, w); err != nil {
		return protocol.FileInfo{}, err
	}
	return protocol.FileInfoFromWire(w), nil
}

const blocksField = 16 // FileInfo.blocks in bep.proto

// unmarshalMeta decodes a FileInfo without its block list. The list is by far
// the largest part, and only fetching and announcing need it.
func unmarshalMeta(bs []byte) (protocol.FileInfo, error) {
	head := make([]byte, 0, 256)
	for len(bs) > 0 {
		num, typ, n := protowire.ConsumeTag(bs)
		if n < 0 {
			return protocol.FileInfo{}, protowire.ParseError(n)
		}
		m := protowire.ConsumeFieldValue(num, typ, bs[n:])
		if m < 0 {
			return protocol.FileInfo{}, protowire.ParseError(m)
		}
		if num != blocksField {
			head = append(head, bs[:n+m]...)
		}
		bs = bs[n+m:]
	}
	return unmarshalFI(head)
}

func (t *Tx) getMeta(bucket []byte, name string) (protocol.FileInfo, bool) {
	b := t.b(bucket)
	if b == nil {
		return protocol.FileInfo{}, false
	}
	v := b.Get([]byte(name))
	if v == nil {
		return protocol.FileInfo{}, false
	}
	fi, err := unmarshalMeta(v)
	return fi, err == nil
}

func (t *Tx) names(bucket []byte, fn func(string)) {
	if b := t.b(bucket); b != nil {
		c := b.Cursor()
		for k, _ := c.First(); k != nil; k, _ = c.Next() {
			fn(string(k))
		}
	}
}

func (t *Tx) getFI(bucket []byte, name string) (protocol.FileInfo, bool) {
	b := t.b(bucket)
	if b == nil {
		return protocol.FileInfo{}, false
	}
	v := b.Get([]byte(name))
	if v == nil {
		return protocol.FileInfo{}, false
	}
	fi, err := unmarshalFI(v)
	return fi, err == nil
}

func (t *Tx) putFI(bucket []byte, fi protocol.FileInfo) error {
	bs, err := marshalFI(fi)
	if err != nil {
		return err
	}
	return t.b(bucket).Put([]byte(fi.Name), bs)
}

func (t *Tx) eachFI(bucket []byte, fn func(protocol.FileInfo) bool) {
	b := t.b(bucket)
	if b == nil {
		return
	}
	c := b.Cursor()
	for k, v := c.First(); k != nil; k, v = c.Next() {
		fi, err := unmarshalFI(v)
		if err != nil {
			continue
		}
		if !fn(fi) {
			return
		}
	}
}

func (t *Tx) Source(name string) (protocol.FileInfo, bool) { return t.getFI(bSrc, name) }
func (t *Tx) PutSource(fi protocol.FileInfo) error         { return t.putFI(bSrc, fi) }

// SourceMeta is Source without the block list.
func (t *Tx) SourceMeta(name string) (protocol.FileInfo, bool) { return t.getMeta(bSrc, name) }

// SourceNames calls fn for every file in the source's index.
func (t *Tx) SourceNames(fn func(string)) { t.names(bSrc, fn) }

// PutSourceRaw stores a FileInfo made by Encode.
func (t *Tx) PutSourceRaw(name string, raw []byte) error { return t.b(bSrc).Put([]byte(name), raw) }
func (t *Tx) ClearSource() error                         { return t.clear(bSrc) }

func (t *Tx) Announced(name string) (protocol.FileInfo, bool) { return t.getFI(bAnn, name) }

// AnnouncedMeta is Announced without the block list.
func (t *Tx) AnnouncedMeta(name string) (protocol.FileInfo, bool) { return t.getMeta(bAnn, name) }

// EachAnnouncedMeta is EachAnnounced without the block lists.
func (t *Tx) EachAnnouncedMeta(fn func(protocol.FileInfo)) {
	t.names(bAnn, func(name string) {
		if fi, ok := t.AnnouncedMeta(name); ok {
			fn(fi)
		}
	})
}
func (t *Tx) PutAnnounced(fi protocol.FileInfo) error       { return t.putFI(bAnn, fi) }
func (t *Tx) DeleteAnnounced(name string) error             { return t.b(bAnn).Delete([]byte(name)) }
func (t *Tx) EachAnnounced(fn func(protocol.FileInfo) bool) { t.eachFI(bAnn, fn) }

func (t *Tx) clear(name []byte) error {
	if err := t.fb.DeleteBucket(name); err != nil && !errors.Is(err, bolt.ErrBucketNotFound) {
		return err
	}
	_, err := t.fb.CreateBucket(name)
	return err
}

// --- peers ---

func (t *Tx) Peer(dev protocol.DeviceID) PeerIndex {
	var p PeerIndex
	if b := t.b(bPeer); b != nil {
		if v := b.Get([]byte(dev.String())); v != nil {
			_ = json.Unmarshal(v, &p)
		}
	}
	return p
}

func (t *Tx) SetPeer(dev protocol.DeviceID, p PeerIndex) error {
	bs, _ := json.Marshal(p)
	return t.b(bPeer).Put([]byte(dev.String()), bs)
}

// --- sinks ---

func (t *Tx) Sink(dev protocol.DeviceID, name string) (SinkFile, bool) {
	if t.fb == nil {
		return SinkFile{}, false
	}
	b := t.fb.Bucket(sinkKey(dev))
	if b == nil {
		return SinkFile{}, false
	}
	v := b.Get([]byte(name))
	if v == nil {
		return SinkFile{}, false
	}
	var sf SinkFile
	if err := json.Unmarshal(v, &sf); err != nil {
		return SinkFile{}, false
	}
	return sf, true
}

func (t *Tx) PutSink(dev protocol.DeviceID, name string, sf SinkFile) error {
	b, err := t.fb.CreateBucketIfNotExists(sinkKey(dev))
	if err != nil {
		return err
	}
	bs, _ := json.Marshal(sf)
	return b.Put([]byte(name), bs)
}

func (t *Tx) ClearSink(dev protocol.DeviceID) error {
	err := t.fb.DeleteBucket(sinkKey(dev))
	if errors.Is(err, bolt.ErrBucketNotFound) {
		return nil
	}
	return err
}

func (t *Tx) SinkCount(dev protocol.DeviceID) int {
	if t.fb == nil {
		return 0
	}
	if b := t.fb.Bucket(sinkKey(dev)); b != nil {
		return b.Stats().KeyN
	}
	return 0
}
