package replication

import (
	"bytes"
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"testing"

	"github.com/Jamnic98/fluffy-umbrella/internal/modelstore"
)

func TestPushDisabledByDefault(t *testing.T) {
	src := newTestModel(t, t.TempDir(), 1, 64)
	srv := httptest.NewServer(NewHandler(src.store))
	defer srv.Close()

	var digest string
	for d := range src.blobs {
		digest = d
	}
	req, err := http.NewRequest(http.MethodPut, srv.URL+"/api/blobs/"+digest, bytes.NewReader(src.blobs[digest]))
	if err != nil {
		t.Fatal(err)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusMethodNotAllowed {
		t.Errorf("PUT blob with push disabled: status = %d, want 405", resp.StatusCode)
	}

	req, err = http.NewRequest(http.MethodPut, srv.URL+"/api/manifest?model=testmodel:0.1b", bytes.NewReader(src.rawManifest))
	if err != nil {
		t.Fatal(err)
	}
	resp, err = http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusMethodNotAllowed {
		t.Errorf("PUT manifest with push disabled: status = %d, want 405", resp.StatusCode)
	}
}

func TestPushBlobAndManifestRoundTrip(t *testing.T) {
	src := newTestModel(t, t.TempDir(), 3, 2048)
	dst := modelstore.New(t.TempDir())
	srv := httptest.NewServer(NewHandler(dst, WithPush()))
	defer srv.Close()

	c := &Client{BaseURL: srv.URL}
	ctx := context.Background()
	for d, data := range src.blobs {
		if err := c.PushBlob(ctx, d, bytes.NewReader(data)); err != nil {
			t.Fatalf("PushBlob %s: %v", d, err)
		}
	}
	if err := c.PushManifest(ctx, "testmodel:0.1b", src.rawManifest); err != nil {
		t.Fatalf("PushManifest: %v", err)
	}

	if err := dst.VerifyModel("testmodel:0.1b"); err != nil {
		t.Fatalf("pushed model does not verify: %v", err)
	}
	m, raw, err := c.FetchManifest(ctx, "testmodel:0.1b")
	if err != nil {
		t.Fatal(err)
	}
	if len(m.Layers) != 3 || !bytes.Equal(raw, src.rawManifest) {
		t.Errorf("FetchManifest mismatch: layers=%d rawEqual=%v", len(m.Layers), bytes.Equal(raw, src.rawManifest))
	}
	if err := c.CheckBlob(ctx, m.Layers[0].Digest); err != nil {
		t.Errorf("CheckBlob: %v", err)
	}
	if err := c.CheckBlob(ctx, digestOf([]byte("nope"))); err == nil {
		t.Error("CheckBlob on a missing blob should fail")
	}
}

func TestPushRejectsCorruptedBlob(t *testing.T) {
	dst := modelstore.New(t.TempDir())
	srv := httptest.NewServer(NewHandler(dst, WithPush()))
	defer srv.Close()
	c := &Client{BaseURL: srv.URL}

	digest := digestOf([]byte("real content"))
	err := c.PushBlob(context.Background(), digest, bytes.NewReader([]byte("tampered")))
	if err == nil {
		t.Fatal("expected error pushing a mismatched blob")
	}
	p, err := dst.BlobPath(digest)
	if err != nil {
		t.Fatal(err)
	}
	if _, statErr := os.Stat(p); !errors.Is(statErr, os.ErrNotExist) {
		t.Error("corrupted blob must not be stored")
	}
}

func TestPushRejectsBadRequests(t *testing.T) {
	dst := modelstore.New(t.TempDir())
	srv := httptest.NewServer(NewHandler(dst, WithPush()))
	defer srv.Close()

	put := func(url string, body []byte) int {
		req, err := http.NewRequest(http.MethodPut, url, bytes.NewReader(body))
		if err != nil {
			t.Fatal(err)
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		return resp.StatusCode
	}
	if code := put(srv.URL+"/api/blobs/sha256:zz", []byte("x")); code != http.StatusBadRequest {
		t.Errorf("invalid digest: status = %d, want 400", code)
	}
	if code := put(srv.URL+"/api/manifest?model=../../evil", []byte("{}")); code != http.StatusBadRequest {
		t.Errorf("traversal model ref: status = %d, want 400", code)
	}
	if code := put(srv.URL+"/api/manifest?model=demo:latest", []byte("not json")); code != http.StatusBadRequest {
		t.Errorf("invalid manifest JSON: status = %d, want 400", code)
	}
	if code := put(srv.URL+"/api/manifest", []byte("{}")); code != http.StatusBadRequest {
		t.Errorf("missing model param: status = %d, want 400", code)
	}
}
