package engine

import (
	"context"
	"fmt"
	"math/rand"
	"os"
	"path/filepath"
	"strconv"
	"syscall"
	"testing"
	"time"

	"github.com/syncthing/syncthing/lib/protocol"

	"github.com/alpacagh/syncthing-buffer/internal/config"
	"github.com/alpacagh/syncthing-buffer/internal/store"
)

func cpuTime() time.Duration {
	var ru syscall.Rusage
	_ = syscall.Getrusage(syscall.RUSAGE_SELF, &ru)
	return time.Duration(ru.Utime.Nano() + ru.Stime.Nano())
}

// photoIndex makes the index of a camera folder: photos of 3-10 MB in 128 KiB
// blocks, with the sequence unrelated to the name order.
func photoIndex(files int) []protocol.FileInfo {
	rnd := rand.New(rand.NewSource(1))
	fis := make([]protocol.FileInfo, files)
	for i, n := range rnd.Perm(files) {
		size := 3_000_000 + rnd.Int63n(7_000_000)
		fi := protocol.FileInfo{Name: fmt.Sprintf("DCIM/Camera/IMG_%08d.jpg", n), Size: size, Sequence: int64(i + 1),
			ModifiedS: int64(n), RawBlockSize: 1 << 17, Version: protocol.Vector{Counters: []protocol.Counter{{ID: 1, Value: 1}}}}
		for off := int64(0); off < size; off += 1 << 17 {
			h := make([]byte, 32)
			rnd.Read(h)
			fi.Blocks = append(fi.Blocks, protocol.BlockInfo{Offset: off, Size: int(min(1<<17, size-off)), Hash: h})
		}
		fis[i] = fi
	}
	return fis
}

// TestLargeIndex replays what happens when a large folder that a sink already
// has is connected: both indexes arrive in messages of about 250 KB, and the
// folder is evaluated after each write. Writes happen when the inbox is full,
// as on a machine whose disk is slower than the network.
// SCALE_FILES=50000 and -v give a benchmark.
func TestLargeIndex(t *testing.T) {
	files, fresh := 3000, 5
	if v, err := strconv.Atoi(os.Getenv("SCALE_FILES")); err == nil {
		files = v
	}
	path := filepath.Join(t.TempDir(), "state.db")
	st, err := store.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	srcID, sinkID := protocol.DeviceID{1}, protocol.DeviceID{2}
	fc := config.Folder{ID: "cam", SpoolDir: t.TempDir(), QuotaBytes: 1 << 30, Devices: []config.FolderDevice{
		{ID: srcID.String(), Role: config.RoleSource}, {ID: sinkID.String(), Role: config.RoleSink}}}
	f := newFolder(New(nil, st, testCert(), protocol.DeviceID{9}), fc, 0)
	index := photoIndex(files + fresh)

	check := func(when string) {
		t.Helper()
		if f.stats.Delivered != files || f.stats.PendingFiles != fresh {
			t.Errorf("%s: delivered %d, pending %d; want %d, %d", when, f.stats.Delivered, f.stats.PendingFiles, files, fresh)
		}
	}
	measure := func(what string, fn func()) {
		b0, w0 := st.WriteStats()
		start, cpu := time.Now(), cpuTime()
		fn()
		b, w := st.WriteStats()
		t.Logf("%-14s %8v wall %8v cpu %6d MB written in %d writes", what, time.Since(start).Round(time.Millisecond),
			(cpuTime() - cpu).Round(time.Millisecond), (b-b0)>>20, w-w0)
	}
	const perMessage = 120
	for _, p := range []struct {
		name  string
		dev   protocol.DeviceID
		files []protocol.FileInfo
	}{{"sink index", sinkID, index[:files]}, {"source index", srcID, index}} {
		measure(p.name, func() {
			for i := 0; i < len(p.files); i += perMessage {
				m := p.files[i:min(i+perMessage, len(p.files))]
				if err := f.receiveIndex(p.dev, m, m[len(m)-1].Sequence, i > 0); err != nil {
					t.Fatal(err)
				}
				if f.inbox.full() || i+perMessage >= len(p.files) {
					f.flushIndexes()
					f.iterate(context.Background())
				}
			}
		})
	}
	f.iterate(context.Background())
	check("after the exchange")
	measure("idle round", func() { f.iterate(context.Background()) })
	f2 := newFolder(f.e, fc, 0)
	measure("restart", func() { f2.iterate(context.Background()) })
	f = f2
	check("after a restart")
	if fi, err := os.Stat(path); err == nil {
		t.Logf("database %d MB", fi.Size()>>20)
	}
}
