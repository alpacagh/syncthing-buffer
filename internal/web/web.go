// Package web serves stbuffer's status page and configuration UI. There is no
// authentication: bind it to a LAN address only.
package web

import (
	"embed"
	"encoding/json"
	"log/slog"
	"net/http"

	"rsc.io/qr"

	"github.com/alpacagh/syncthing-buffer/internal/config"
	"github.com/alpacagh/syncthing-buffer/internal/engine"
)

//go:embed index.html
var assets embed.FS

type Server struct {
	cfg *config.Store
	eng *engine.Engine
}

func New(cfg *config.Store, eng *engine.Engine) *Server { return &Server{cfg: cfg, eng: eng} }

func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /{$}", func(w http.ResponseWriter, r *http.Request) {
		bs, _ := assets.ReadFile("index.html")
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		_, _ = w.Write(bs)
	})
	mux.HandleFunc("GET /rest/status", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, s.eng.Status())
	})
	mux.HandleFunc("GET /rest/config", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, s.cfg.Get())
	})
	mux.HandleFunc("PUT /rest/config", func(w http.ResponseWriter, r *http.Request) {
		var c config.Config
		if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<20)).Decode(&c); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		if err := s.eng.CheckConfig(c, r.URL.Query()["removed"]); err != nil {
			http.Error(w, err.Error(), http.StatusConflict)
			return
		}
		if err := s.cfg.Set(c); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		slog.Info("configuration saved from web UI", "remote", r.RemoteAddr)
		writeJSON(w, s.cfg.Get())
	})
	// Same as in Syncthing: /qr/?text=...
	mux.HandleFunc("GET /qr/", func(w http.ResponseWriter, r *http.Request) {
		text := r.FormValue("text")
		if text == "" || len(text) > 512 {
			http.Error(w, "text must have 1 to 512 bytes", http.StatusBadRequest)
			return
		}
		code, err := qr.Encode(text, qr.M)
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		w.Header().Set("Content-Type", "image/png")
		_, _ = w.Write(code.PNG())
	})
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte("ok\n"))
	})
	return sameOriginOnly(mux)
}

// sameOriginOnly blocks cross-site writes (a page on the internet posting to
// the LAN UI from your browser). It is not authentication.
func sameOriginOnly(h http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet && r.Method != http.MethodHead {
			if r.Header.Get("X-Stbuffer") != "1" {
				http.Error(w, "missing X-Stbuffer header", http.StatusForbidden)
				return
			}
		}
		h.ServeHTTP(w, r)
	})
}

func writeJSON(w http.ResponseWriter, v any) {
	w.Header().Set("Content-Type", "application/json")
	enc := json.NewEncoder(w)
	enc.SetIndent("", "  ")
	_ = enc.Encode(v)
}
