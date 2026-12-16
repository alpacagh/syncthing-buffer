package engine

import (
	"path/filepath"
	"testing"

	"github.com/syncthing/syncthing/lib/protocol"

	"github.com/alpacagh/syncthing-buffer/internal/config"
	"github.com/alpacagh/syncthing-buffer/internal/store"
)

func TestConfirmed(t *testing.T) {
	st, err := store.Open(filepath.Join(t.TempDir(), "state.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()

	ids := []protocol.DeviceID{{1}, {2}, {3}}
	ver := func(n uint64) protocol.Vector {
		return protocol.Vector{Counters: []protocol.Counter{{ID: 42, Value: n}}}
	}
	fi := protocol.FileInfo{Name: "a.jpg", Size: 1, Version: ver(5)}
	has := &store.SinkFile{Version: ver(5)}
	newer := &store.SinkFile{Version: ver(6)}
	older := &store.SinkFile{Version: ver(4)}
	deleted := &store.SinkFile{Version: ver(6), Deleted: true}
	invalid := &store.SinkFile{Version: ver(5), Invalid: true}

	for _, tc := range []struct {
		name  string
		sinks []*store.SinkFile // nil = the sink doesn't know the file
		want  map[string]bool   // per confirm setting
	}{
		{"no sinks", nil, map[string]bool{"": false, "any": false, "1": false, "all": false, "2": false}},
		{"nobody has it", []*store.SinkFile{nil, nil, nil}, map[string]bool{"": false, "any": false, "1": false, "all": false, "2": false}},
		{"one has it", []*store.SinkFile{nil, has, nil}, map[string]bool{"": true, "any": true, "1": true, "all": false, "2": false}},
		{"two have it", []*store.SinkFile{has, newer, nil}, map[string]bool{"": true, "any": true, "1": true, "all": false, "2": true}},
		{"all have it", []*store.SinkFile{has, has, has}, map[string]bool{"": true, "any": true, "1": true, "all": true, "2": true}},
		{"old, deleted or invalid does not count", []*store.SinkFile{older, deleted, invalid}, map[string]bool{"": false, "any": false, "1": false, "all": false, "2": false}},
		{"newer delete on the only sink", []*store.SinkFile{deleted}, map[string]bool{"": true, "any": true, "all": true}},
		{"newer delete on all sinks", []*store.SinkFile{deleted, deleted}, map[string]bool{"any": true, "all": true, "2": true}},
		{"newer delete on one sink, the other may still take it", []*store.SinkFile{deleted, nil}, map[string]bool{"any": false, "all": false}},
		{"one has it, one has a newer delete", []*store.SinkFile{has, deleted}, map[string]bool{"any": true, "all": true, "2": true}},
		{"older delete", []*store.SinkFile{{Version: ver(4), Deleted: true}}, map[string]bool{"any": false}},
		{"concurrent delete", []*store.SinkFile{{Version: protocol.Vector{Counters: []protocol.Counter{{ID: 7, Value: 1}}}, Deleted: true}}, map[string]bool{"any": false}},
		{"invalid delete", []*store.SinkFile{{Version: ver(6), Deleted: true, Invalid: true}}, map[string]bool{"any": false}},
		{"single sink", []*store.SinkFile{has}, map[string]bool{"": true, "any": true, "1": true, "all": true}},
	} {
		for confirm, want := range tc.want {
			fc := config.Folder{ID: tc.name, Confirm: confirm}
			var got bool
			err := st.Update(fc.ID, func(tx *store.Tx) error {
				for i, sf := range tc.sinks {
					fc.Devices = append(fc.Devices, config.FolderDevice{ID: ids[i].String(), Role: config.RoleSink})
					if sf != nil {
						if err := tx.PutSink(ids[i], fi.Name, *sf); err != nil {
							return err
						}
					}
				}
				got = newFolder(&Engine{st: st}, fc, 0).confirmed(tx, fi)
				return nil
			})
			if err != nil {
				t.Fatal(err)
			}
			if got != want {
				t.Errorf("%s, confirm=%q: got %v, want %v", tc.name, confirm, got, want)
			}
		}
	}
}
