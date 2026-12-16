// Package identity loads or creates the device certificate. Like stock
// Syncthing, the certificate's common name is "syncthing" and the device ID
// is the SHA-256 of the certificate.
package identity

import (
	"crypto/tls"
	"errors"
	"os"
	"path/filepath"

	"github.com/syncthing/syncthing/lib/protocol"
	"github.com/syncthing/syncthing/lib/tlsutil"
)

const (
	CommonName   = "syncthing"
	lifetimeDays = 20 * 365
)

func LoadOrCreate(home string) (tls.Certificate, protocol.DeviceID, error) {
	certFile := filepath.Join(home, "cert.pem")
	keyFile := filepath.Join(home, "key.pem")
	cert, err := tls.LoadX509KeyPair(certFile, keyFile)
	if errors.Is(err, os.ErrNotExist) {
		cert, err = tlsutil.NewCertificate(certFile, keyFile, CommonName, lifetimeDays, false)
	}
	if err != nil {
		return tls.Certificate{}, protocol.EmptyDeviceID, err
	}
	return cert, protocol.NewDeviceID(cert.Certificate[0]), nil
}
