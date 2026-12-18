package engine

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/url"
	"runtime/debug"
	"time"

	"github.com/syncthing/syncthing/lib/protocol"
	"github.com/syncthing/syncthing/lib/tlsutil"

	"github.com/alpacagh/syncthing-buffer/internal/identity"
)

const (
	bepProtocolName = "bep/1.0"
	clientName      = "stbuffer"
)

// Version is set at build time by build.sh.
var Version string

func init() {
	if Version != "" {
		return
	}
	Version = "dev"
	if info, ok := debug.ReadBuildInfo(); ok && info.Main.Version != "" {
		Version = info.Main.Version // with "go install"
	}
}

func (e *Engine) tlsConfig() *tls.Config {
	c := tlsutil.SecureDefaultTLS13()
	c.Certificates = []tls.Certificate{e.cert}
	c.NextProtos = []string{bepProtocolName}
	c.ClientAuth = tls.RequestClientCert
	c.SessionTicketsDisabled = true
	c.InsecureSkipVerify = true
	return c
}

// connInfo implements protocol.ConnectionInfo.
type connInfo struct {
	conn        *tls.Conn
	typ         string
	established time.Time
	id          string
}

func (c *connInfo) Type() string         { return c.typ }
func (c *connInfo) Transport() string    { return "tcp" }
func (c *connInfo) IsLocal() bool        { return isLAN(c.conn.RemoteAddr()) }
func (c *connInfo) RemoteAddr() net.Addr { return c.conn.RemoteAddr() }
func (c *connInfo) Priority() int        { return 10 }
func (c *connInfo) String() string {
	return fmt.Sprintf("%s-%s/%s", c.conn.LocalAddr(), c.conn.RemoteAddr(), c.typ)
}
func (c *connInfo) Crypto() string           { return "TLS1.3" }
func (c *connInfo) EstablishedAt() time.Time { return c.established }
func (c *connInfo) ConnectionID() string     { return c.id }

func isLAN(a net.Addr) bool {
	ta, ok := a.(*net.TCPAddr)
	return ok && (ta.IP.IsPrivate() || ta.IP.IsLoopback() || ta.IP.IsLinkLocalUnicast())
}

func (e *Engine) listen(ctx context.Context, addr string) {
	u, err := url.Parse(addr)
	if err != nil {
		slog.Error("bad listen address", "addr", addr, "err", err)
		return
	}
	lc := net.ListenConfig{}
	ln, err := lc.Listen(ctx, "tcp", u.Host)
	if err != nil {
		slog.Error("listen failed", "addr", addr, "err", err)
		e.setError("listen: " + err.Error())
		return
	}
	slog.Info("listening", "addr", ln.Addr().String())
	go func() {
		<-ctx.Done()
		ln.Close()
	}()
	for {
		c, err := ln.Accept()
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			time.Sleep(100 * time.Millisecond)
			continue
		}
		go e.handshake(ctx, tls.Server(c, e.tlsConfig()), "tcp-server")
	}
}

func (e *Engine) dialLoop(ctx context.Context) {
	backoff := map[protocol.DeviceID]time.Time{}
	tick := time.NewTicker(scaled(5 * time.Second))
	defer tick.Stop()
	for {
		cfg := e.currentConfig()
		for _, d := range cfg.Devices {
			id, err := protocol.DeviceIDFromString(d.ID)
			if err != nil || e.isConnected(id) || time.Now().Before(backoff[id]) {
				continue
			}
			for _, a := range d.Addresses {
				if a == "dynamic" || a == "" {
					continue
				}
				u, err := url.Parse(a)
				if err != nil || u.Scheme != "tcp" {
					continue
				}
				dialer := &net.Dialer{Timeout: 10 * time.Second}
				c, err := dialer.DialContext(ctx, "tcp", u.Host)
				if err != nil {
					slog.Debug("dial failed", "device", id.Short(), "addr", a, "err", err)
					continue
				}
				tc := tls.Client(c, e.tlsConfig())
				if err := e.handshake(ctx, tc, "tcp-client"); err == nil {
					break
				}
			}
			if !e.isConnected(id) {
				backoff[id] = time.Now().Add(scaled(20 * time.Second))
			}
		}
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
		}
	}
}

func (e *Engine) handshake(ctx context.Context, tc *tls.Conn, typ string) error {
	fail := func(err error) error {
		slog.Debug("handshake failed", "remote", tc.RemoteAddr().String(), "err", err)
		tc.Close()
		return err
	}
	_ = tc.SetDeadline(time.Now().Add(20 * time.Second))
	if err := tc.HandshakeContext(ctx); err != nil {
		return fail(err)
	}
	cs := tc.ConnectionState()
	if len(cs.PeerCertificates) != 1 {
		return fail(errors.New("expected exactly one peer certificate"))
	}
	remoteCert := cs.PeerCertificates[0]
	remoteID := protocol.NewDeviceID(remoteCert.Raw)
	if remoteID == e.myID {
		return fail(errors.New("connected to myself"))
	}
	cfg := e.currentConfig()
	if _, ok := cfg.Device(remoteID); !ok {
		slog.Info("rejecting unknown device; add it in the web UI to allow it", "device", remoteID.String(), "remote", tc.RemoteAddr().String())
		e.noteUnknown(remoteID, tc.RemoteAddr().String())
		return fail(errors.New("unknown device"))
	}
	if err := checkCertName(remoteCert); err != nil {
		return fail(err)
	}
	if e.isConnected(remoteID) {
		return fail(errors.New("already connected"))
	}
	now := time.Now()
	hello, err := protocol.ExchangeHello(tc, protocol.Hello{
		DeviceName:     cfg.DeviceName,
		ClientName:     clientName,
		ClientVersion:  Version,
		NumConnections: 1,
		Timestamp:      now.UnixNano(),
	})
	if err != nil {
		return fail(err)
	}
	_ = tc.SetDeadline(time.Time{})
	info := &connInfo{conn: tc, typ: typ, established: now, id: fmt.Sprintf("%x", now.UnixNano())}
	return e.addConnection(remoteID, tc, info, hello)
}

func checkCertName(c *x509.Certificate) error {
	if c.Subject.CommonName == identity.CommonName {
		return nil
	}
	return c.VerifyHostname(identity.CommonName)
}
