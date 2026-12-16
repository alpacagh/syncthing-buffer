package engine

import (
	"crypto/tls"
	"path/filepath"
	"testing"

	"github.com/syncthing/syncthing/lib/protocol"

	"github.com/alpacagh/syncthing-buffer/internal/store"
)

func testCert() tls.Certificate { return tls.Certificate{} }

func testEngine(t *testing.T) *Engine {
	t.Helper()
	st, err := store.Open(filepath.Join(t.TempDir(), "state.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.Close() })
	return New(nil, st, testCert(), protocol.DeviceID{9})
}
