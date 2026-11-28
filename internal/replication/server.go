// Package replication serves a local Ollama model store to peers over HTTP
// and moves models between peers: pulling (downloading) blobs concurrently,
// or pushing (uploading) blobs and manifests when the operator enables it.
package replication

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"

	"github.com/Jamnic98/fluffy-umbrella/internal/modelstore"
)

const manifestMediaType = "application/vnd.ollama.image.manifest.v1+json"

// Option configures a Handler.
type Option func(*config)

type config struct {
	allowPush        bool
	maxBlobBytes     int64
	maxManifestBytes int64
}

// WithPush enables the PUT endpoints so peers (including a self-replicating
// model) can upload blobs and manifests into the store. It is disabled by
// default; enable it only on stores you intend to receive pushes.
func WithPush() Option {
	return func(c *config) { c.allowPush = true }
}

// WithMaxBlobBytes overrides the maximum accepted blob upload size
// (default 32 GiB).
func WithMaxBlobBytes(n int64) Option {
	return func(c *config) { c.maxBlobBytes = n }
}

// NewHandler returns an http.Handler that exposes st to peers:
//
//	GET  /api/models            list model references in the store
//	GET  /api/manifest?model=X  return the raw manifest for X
//	GET  /api/blobs/{digest}    stream a content-addressed blob (Range supported)
//	PUT  /api/blobs/{digest}    upload a blob (only with WithPush; digest-verified)
//	PUT  /api/manifest?model=X  upload a manifest (only with WithPush)
//
// net/http serves each request on its own goroutine, so peers can transfer
// many blobs in parallel. Digest and model-reference validation in
// modelstore keeps requests from escaping the store directory.
func NewHandler(st *modelstore.Store, opts ...Option) http.Handler {
	cfg := &config{maxBlobBytes: 32 << 30, maxManifestBytes: 1 << 20}
	for _, o := range opts {
		o(cfg)
	}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /api/models", func(w http.ResponseWriter, r *http.Request) {
		models, err := st.ListModels()
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		writeJSON(w, models)
	})
	mux.HandleFunc("GET /api/manifest", func(w http.ResponseWriter, r *http.Request) {
		ref := r.URL.Query().Get("model")
		if ref == "" {
			http.Error(w, "missing ?model= query parameter", http.StatusBadRequest)
			return
		}
		p, err := st.ManifestPath(ref)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		data, err := os.ReadFile(p)
		if err != nil {
			if errors.Is(err, os.ErrNotExist) {
				http.Error(w, "model not found: "+ref, http.StatusNotFound)
			} else {
				http.Error(w, err.Error(), http.StatusInternalServerError)
			}
			return
		}
		w.Header().Set("Content-Type", manifestMediaType)
		_, _ = w.Write(data)
	})
	mux.HandleFunc("GET /api/blobs/{digest}", func(w http.ResponseWriter, r *http.Request) {
		digest := r.PathValue("digest")
		p, err := st.BlobPath(digest)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		f, err := os.Open(p)
		if err != nil {
			if errors.Is(err, os.ErrNotExist) {
				http.Error(w, "blob not found: "+digest, http.StatusNotFound)
			} else {
				http.Error(w, err.Error(), http.StatusInternalServerError)
			}
			return
		}
		defer f.Close()
		info, err := f.Stat()
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		w.Header().Set("Content-Type", "application/octet-stream")
		http.ServeContent(w, r, filepath.Base(p), info.ModTime(), f)
	})
	mux.HandleFunc("PUT /api/blobs/{digest}", func(w http.ResponseWriter, r *http.Request) {
		if !cfg.allowPush {
			http.Error(w, "push disabled: restart serve with --allow-push", http.StatusMethodNotAllowed)
			return
		}
		digest := r.PathValue("digest")
		if _, err := st.BlobPath(digest); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		r.Body = http.MaxBytesReader(w, r.Body, cfg.maxBlobBytes)
		n, err := st.PutBlob(digest, r.Body)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		w.WriteHeader(http.StatusCreated)
		fmt.Fprintf(w, "stored %s (%d bytes)\n", digest, n)
	})
	mux.HandleFunc("PUT /api/manifest", func(w http.ResponseWriter, r *http.Request) {
		if !cfg.allowPush {
			http.Error(w, "push disabled: restart serve with --allow-push", http.StatusMethodNotAllowed)
			return
		}
		ref := r.URL.Query().Get("model")
		if ref == "" {
			http.Error(w, "missing ?model= query parameter", http.StatusBadRequest)
			return
		}
		if _, err := st.ManifestPath(ref); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		r.Body = http.MaxBytesReader(w, r.Body, cfg.maxManifestBytes)
		raw, err := io.ReadAll(r.Body)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		var m modelstore.Manifest
		if err := json.Unmarshal(raw, &m); err != nil {
			http.Error(w, "invalid manifest JSON: "+err.Error(), http.StatusBadRequest)
			return
		}
		if err := st.WriteManifest(ref, raw); err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		w.WriteHeader(http.StatusCreated)
		fmt.Fprintf(w, "stored manifest for %s\n", ref)
	})
	return mux
}

func writeJSON(w http.ResponseWriter, v any) {
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(v)
}
