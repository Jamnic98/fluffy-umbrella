package replication

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Jamnic98/fluffy-umbrella/internal/modelstore"
)

func digestOf(data []byte) string {
	sum := sha256.Sum256(data)
	return "sha256:" + hex.EncodeToString(sum[:])
}

type testModel struct {
	store       *modelstore.Store
	manifest    *modelstore.Manifest
	rawManifest []byte
	blobs       map[string][]byte
}

func newTestModel(t *testing.T, dir string, nLayers, blobSize int) *testModel {
	t.Helper()
	st := modelstore.New(dir)
	tm := &testModel{store: st, blobs: map[string][]byte{}}
	cfg := []byte(`{"architecture":"test"}`)
	cfgDigest := digestOf(cfg)
	tm.blobs[cfgDigest] = cfg
	m := &modelstore.Manifest{
		SchemaVersion: 2,
		MediaType:     "application/vnd.ollama.image.manifest.v1+json",
		Config:        modelstore.Descriptor{MediaType: "application/vnd.ollama.image.config.v1+json", Digest: cfgDigest, Size: int64(len(cfg))},
	}
	for i := 0; i < nLayers; i++ {
		data := make([]byte, blobSize)
		if _, err := rand.Read(data); err != nil {
			t.Fatal(err)
		}
		d := digestOf(data)
		tm.blobs[d] = data
		m.Layers = append(m.Layers, modelstore.Descriptor{MediaType: "application/vnd.ollama.image.model.v1+json", Digest: d, Size: int64(len(data))})
	}
	raw, err := json.Marshal(m)
	if err != nil {
		t.Fatal(err)
	}
	tm.manifest = m
	tm.rawManifest = raw
	if err := st.WriteManifest("testmodel:0.1b", raw); err != nil {
		t.Fatal(err)
	}
	for d, data := range tm.blobs {
		if _, err := st.PutBlob(d, bytes.NewReader(data)); err != nil {
			t.Fatal(err)
		}
	}
	return tm
}

func TestHandlerServesManifestBlobsAndModelList(t *testing.T) {
	tm := newTestModel(t, t.TempDir(), 3, 1024)
	srv := httptest.NewServer(NewHandler(tm.store))
	defer srv.Close()

	resp, err := http.Get(srv.URL + "/api/manifest?model=testmodel:0.1b")
	if err != nil {
		t.Fatal(err)
	}
	body, err := io.ReadAll(resp.Body)
	resp.Body.Close()
	if err != nil {
		t.Fatal(err)
	}
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("manifest status = %d, body %q", resp.StatusCode, body)
	}
	if !bytes.Equal(bytes.TrimSpace(body), bytes.TrimSpace(tm.rawManifest)) {
		t.Error("manifest bytes mismatch")
	}
	var m modelstore.Manifest
	if err := json.Unmarshal(body, &m); err != nil {
		t.Fatal(err)
	}
	if len(m.Layers) != 3 {
		t.Errorf("manifest layers = %d, want 3", len(m.Layers))
	}

	var digest string
	for d := range tm.blobs {
		digest = d
		break
	}
	resp, err = http.Get(srv.URL + "/api/blobs/" + digest)
	if err != nil {
		t.Fatal(err)
	}
	data, err := io.ReadAll(resp.Body)
	resp.Body.Close()
	if err != nil {
		t.Fatal(err)
	}
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("blob status = %d", resp.StatusCode)
	}
	if !bytes.Equal(data, tm.blobs[digest]) {
		t.Error("blob content mismatch")
	}

	resp, err = http.Get(srv.URL + "/api/manifest?model=nope:latest")
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusNotFound {
		t.Errorf("missing manifest status = %d, want 404", resp.StatusCode)
	}

	resp, err = http.Get(srv.URL + "/api/blobs/sha256:zz")
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusBadRequest {
		t.Errorf("invalid digest status = %d, want 400", resp.StatusCode)
	}

	resp, err = http.Get(srv.URL + "/api/manifest")
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusBadRequest {
		t.Errorf("missing model param status = %d, want 400", resp.StatusCode)
	}

	resp, err = http.Get(srv.URL + "/api/models")
	if err != nil {
		t.Fatal(err)
	}
	var models []string
	if err := json.NewDecoder(resp.Body).Decode(&models); err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if len(models) != 1 || models[0] != "testmodel:0.1b" {
		t.Errorf("models = %v, want [testmodel:0.1b]", models)
	}
}

func TestHandlerRejectsPathTraversal(t *testing.T) {
	tm := newTestModel(t, t.TempDir(), 1, 16)
	srv := httptest.NewServer(NewHandler(tm.store))
	defer srv.Close()
	client := &http.Client{
		CheckRedirect: func(req *http.Request, via []*http.Request) error { return http.ErrUseLastResponse },
	}
	for _, path := range []string{"/api/blobs/..%2f..%2f..%2fetc%2fpasswd", "/api/blobs/sha256-..%2f..%2fsecret"} {
		resp, err := client.Get(srv.URL + path)
		if err != nil {
			t.Fatal(err)
		}
		body, _ := io.ReadAll(resp.Body)
		resp.Body.Close()
		if resp.StatusCode == http.StatusOK || strings.Contains(string(body), "root:") {
			t.Errorf("path %s leaked content: status=%d body=%.40q", path, resp.StatusCode, body)
		}
	}
}

func TestPullReplicatesModel(t *testing.T) {
	src := newTestModel(t, t.TempDir(), 8, 64*1024)
	srv := httptest.NewServer(NewHandler(src.store))
	defer srv.Close()

	dst := modelstore.New(t.TempDir())
	c := &Client{BaseURL: srv.URL}
	sum, err := c.Pull(context.Background(), dst, "testmodel:0.1b", 4)
	if err != nil {
		t.Fatal(err)
	}
	wantLayers := len(src.manifest.Layers) + 1
	if sum.Layers != wantLayers {
		t.Errorf("summary.Layers = %d, want %d (layers + config)", sum.Layers, wantLayers)
	}
	var wantBytes int64
	for _, data := range src.blobs {
		wantBytes += int64(len(data))
	}
	if sum.Bytes != wantBytes {
		t.Errorf("summary.Bytes = %d, want %d", sum.Bytes, wantBytes)
	}
	if sum.Model != "testmodel:0.1b" {
		t.Errorf("summary.Model = %q, want testmodel:0.1b", sum.Model)
	}

	m, err := dst.ReadManifest("testmodel:0.1b")
	if err != nil {
		t.Fatalf("manifest not replicated: %v", err)
	}
	if len(m.Layers) != len(src.manifest.Layers) {
		t.Fatalf("replicated manifest layers = %d, want %d", len(m.Layers), len(src.manifest.Layers))
	}
	for _, d := range m.AllDescriptors() {
		p, err := dst.BlobPath(d.Digest)
		if err != nil {
			t.Fatal(err)
		}
		got, err := os.ReadFile(p)
		if err != nil {
			t.Errorf("blob %s missing in destination: %v", d.Digest, err)
			continue
		}
		if !bytes.Equal(got, src.blobs[d.Digest]) {
			t.Errorf("blob %s content mismatch", d.Digest)
		}
		if err := modelstore.VerifyBlob(d.Digest, bytes.NewReader(got)); err != nil {
			t.Errorf("blob %s does not verify: %v", d.Digest, err)
		}
	}
}

func TestPullDownloadsConcurrently(t *testing.T) {
	const n = 8
	const delay = 100 * time.Millisecond
	src := newTestModel(t, t.TempDir(), n, 4*1024)
	var inflight, maxInflight atomic.Int64
	base := NewHandler(src.store)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasPrefix(r.URL.Path, "/api/blobs/") {
			cur := inflight.Add(1)
			defer inflight.Add(-1)
			for {
				m := maxInflight.Load()
				if cur <= m || maxInflight.CompareAndSwap(m, cur) {
					break
				}
			}
			time.Sleep(delay)
		}
		base.ServeHTTP(w, r)
	}))
	defer srv.Close()

	dst := modelstore.New(t.TempDir())
	c := &Client{BaseURL: srv.URL}
	start := time.Now()
	if _, err := c.Pull(context.Background(), dst, "testmodel:0.1b", n); err != nil {
		t.Fatal(err)
	}
	elapsed := time.Since(start)
	if got := maxInflight.Load(); got < 2 {
		t.Errorf("expected concurrent blob downloads, max in-flight = %d", got)
	}
	if serial := time.Duration(n+1) * delay; elapsed > serial/2 {
		t.Errorf("pull took %v; serial would take >= %v, concurrency not effective", elapsed, serial)
	}
}

func TestPullFailsOnCorruptedBlob(t *testing.T) {
	src := newTestModel(t, t.TempDir(), 2, 1024)
	var layerDigest string
	for _, l := range src.manifest.Layers {
		layerDigest = l.Digest
		break
	}
	p, err := src.store.BlobPath(layerDigest)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(p, []byte("corrupted!"), 0o644); err != nil {
		t.Fatal(err)
	}

	srv := httptest.NewServer(NewHandler(src.store))
	defer srv.Close()
	dst := modelstore.New(t.TempDir())
	c := &Client{BaseURL: srv.URL}
	_, err = c.Pull(context.Background(), dst, "testmodel:0.1b", 2)
	if err == nil {
		t.Fatal("expected pull to fail on corrupted blob")
	}
	if !strings.Contains(err.Error(), layerDigest) {
		t.Errorf("error should mention digest %s, got: %v", layerDigest, err)
	}
	dp, _ := dst.BlobPath(layerDigest)
	if _, statErr := os.Stat(dp); !errors.Is(statErr, os.ErrNotExist) {
		t.Error("corrupted blob must not be committed to the destination store")
	}
	mp, err := dst.ManifestPath("testmodel:0.1b")
	if err != nil {
		t.Fatal(err)
	}
	if _, statErr := os.Stat(mp); !errors.Is(statErr, os.ErrNotExist) {
		t.Error("manifest must not be written when any layer fails")
	}
}

func TestPullUnknownModel(t *testing.T) {
	src := newTestModel(t, t.TempDir(), 1, 16)
	srv := httptest.NewServer(NewHandler(src.store))
	defer srv.Close()
	c := &Client{BaseURL: srv.URL}
	_, err := c.Pull(context.Background(), modelstore.New(t.TempDir()), "ghost:latest", 2)
	if err == nil || !strings.Contains(err.Error(), "ghost:latest") {
		t.Fatalf("expected not-found error mentioning ghost:latest, got %v", err)
	}
}

func TestClientListModels(t *testing.T) {
	src := newTestModel(t, t.TempDir(), 1, 16)
	srv := httptest.NewServer(NewHandler(src.store))
	defer srv.Close()
	c := &Client{BaseURL: srv.URL}
	models, err := c.ListModels(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if len(models) != 1 || models[0] != "testmodel:0.1b" {
		t.Errorf("ListModels = %v, want [testmodel:0.1b]", models)
	}
}
