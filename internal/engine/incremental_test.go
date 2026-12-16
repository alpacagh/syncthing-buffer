package engine

import (
	"context"
	"fmt"
	"maps"
	"math/rand"
	"path/filepath"
	"reflect"
	"testing"

	"github.com/syncthing/syncthing/lib/protocol"

	"github.com/alpacagh/syncthing-buffer/internal/config"
	"github.com/alpacagh/syncthing-buffer/internal/store"
)

// TestIncrementalMatchesFull feeds random index changes to a folder and checks
// after every round that what it keeps in memory is what a folder starting
// from the same database works out.
func TestIncrementalMatchesFull(t *testing.T) {
	for _, confirm := range []string{"any", "all"} {
		for _, deletes := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/deletes=%v", confirm, deletes), func(t *testing.T) {
				st, err := store.Open(filepath.Join(t.TempDir(), "state.db"))
				if err != nil {
					t.Fatal(err)
				}
				defer st.Close()
				src, sinks := protocol.DeviceID{1}, []protocol.DeviceID{{2}, {3}}
				fc := config.Folder{ID: "cam", SpoolDir: t.TempDir(), QuotaBytes: 1 << 30, Confirm: confirm, PropagateDeletes: deletes,
					Devices: []config.FolderDevice{{ID: src.String(), Role: config.RoleSource},
						{ID: sinks[0].String(), Role: config.RoleSink}, {ID: sinks[1].String(), Role: config.RoleSink}}}
				e := New(nil, st, testCert(), protocol.DeviceID{9})
				f := newFolder(e, fc, 0)
				rnd := rand.New(rand.NewSource(7))
				seq := int64(0)
				version := map[string]uint64{}
				entry := func(dev protocol.DeviceID) protocol.FileInfo {
					n := rnd.Intn(40)
					seq++
					fi := protocol.FileInfo{Name: fmt.Sprintf("f%02d", n), Size: int64(1000 + n), Sequence: seq, ModifiedS: int64(n)}
					if n%4 == 0 { // announced without fetching
						fi.Type, fi.Size = protocol.FileInfoTypeDirectory, 0
					}
					if dev == src && rnd.Intn(3) == 0 || version[fi.Name] == 0 {
						version[fi.Name]++
					}
					fi.Version = protocol.Vector{Counters: []protocol.Counter{{ID: 1, Value: version[fi.Name]}}}
					if rnd.Intn(6) == 0 {
						fi.Deleted, fi.Size = true, 0
					}
					return fi
				}
				for round := range 400 {
					for range 1 + rnd.Intn(3) {
						dev := append([]protocol.DeviceID{src}, sinks...)[rnd.Intn(3)]
						var fis []protocol.FileInfo
						for range rnd.Intn(6) {
							fis = append(fis, entry(dev))
						}
						if err := f.receiveIndex(dev, fis, seq, rnd.Intn(25) > 0); err != nil {
							t.Fatal(err)
						}
					}
					f.flushIndexes()
					f.iterate(context.Background())

					full := newFolder(e, fc, 0)
					full.iterate(context.Background())
					if !maps.Equal(f.pending, full.pending) || !maps.Equal(f.delivered, full.delivered) || !maps.EqualFunc(f.held, full.held, func(a, b heldFile) bool { return a.seq == b.seq && a.size == b.size }) {
						t.Fatalf("round %d:\npending   %v\nfull      %v\ndelivered %v\nfull      %v\nheld      %v\nfull      %v", round,
							f.pending, full.pending, f.delivered, full.delivered, f.held, full.held)
					}
					if !reflect.DeepEqual(f.stats, full.stats) {
						t.Fatalf("round %d: stats %+v, full %+v", round, f.stats, full.stats)
					}
				}
			})
		}
	}
}
