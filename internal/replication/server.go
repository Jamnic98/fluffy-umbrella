// Package replication serves a local Ollama model store to peers over HTTP
// and pulls models from peers, downloading blobs concurrently.
package replication

import (
	"encoding/json"
	"errors"
	"net/http"
	"os"
	"path/filepath"

	"github.com/Jamnic98/fluffy-umbrella/internal/modelstore"
)

const manifestMediaType = "application/vnd.ollama.image.manifest.v1+json"

// NewHandler returns an http.Handler that exposes st to peers:
//
//	GET /api/models            list model references in the store
//	GET /api/manifest?model=X  return the raw manifest for X
//	GET /api/blobs/{digest}    stream a content-addressed blob (Range supported)
//
// net/http serves each request on its own goroutine, so peers can download
// many blobs in parallel. Digest and model-reference validation in
// modelstore keeps requests from escaping the store directory.
func NewHandler(st *modelstore.Store) http.Handler {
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
	return mux
}

func writeJSON(w http.ResponseWriter, v any) {
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(v)
}
