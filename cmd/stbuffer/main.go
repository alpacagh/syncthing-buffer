// Command stbuffer is a small-disk buffer node between a Syncthing source
// (send-only, such as a phone) and one or more sinks (receive-only).
package main

import (
	"context"
	"flag"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"syscall"
	"time"

	"github.com/alpacagh/syncthing-buffer/internal/config"
	"github.com/alpacagh/syncthing-buffer/internal/engine"
	"github.com/alpacagh/syncthing-buffer/internal/identity"
	"github.com/alpacagh/syncthing-buffer/internal/store"
	"github.com/alpacagh/syncthing-buffer/internal/web"
)

func main() {
	home := flag.String("home", defaultHome(), "directory for certificate, config and state")
	gui := flag.String("gui", "0.0.0.0:8390", "web UI listen address (no authentication: keep it on the LAN)")
	debug := flag.Bool("debug", false, "verbose logging")
	showID := flag.Bool("device-id", false, "print this device's ID and exit")
	version := flag.Bool("version", false, "print version and exit")
	flag.Parse()

	if *version {
		fmt.Println("stbuffer", engine.Version)
		return
	}
	level := slog.LevelInfo
	if *debug {
		level = slog.LevelDebug
	}
	slog.SetDefault(slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: level})))

	if err := os.MkdirAll(*home, 0o700); err != nil {
		fatal("create home", err)
	}
	cert, myID, err := identity.LoadOrCreate(*home)
	if err != nil {
		fatal("identity", err)
	}
	if *showID {
		fmt.Println(myID)
		return
	}
	cfg, err := config.Open(filepath.Join(*home, "config.json"))
	if err != nil {
		fatal("config", err)
	}
	st, err := store.Open(filepath.Join(*home, "state.db"))
	if err != nil {
		fatal("state database", err)
	}
	defer st.Close()

	slog.Info("starting stbuffer", "version", engine.Version, "deviceID", myID.String(), "home", *home)
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	eng := engine.New(cfg, st, cert, myID)
	srv := &http.Server{Addr: *gui, Handler: web.New(cfg, eng).Handler(), ReadHeaderTimeout: 10 * time.Second}
	go func() {
		slog.Info("web UI", "addr", "http://"+*gui)
		if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			fatal("web UI", err)
		}
	}()
	eng.Run(ctx)
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = srv.Shutdown(shutdownCtx)
	slog.Info("stopped")
}

func defaultHome() string {
	if h, err := os.UserHomeDir(); err == nil {
		return filepath.Join(h, ".stbuffer")
	}
	return ".stbuffer"
}

func fatal(what string, err error) {
	slog.Error(what, "err", err)
	os.Exit(1)
}
