package cli

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"net"
	"net/http"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/Jamnic98/fluffy-umbrella/internal/modelstore"
)

func digestOf(data []byte) string {
	sum := sha256.Sum256(data)
	return "sha256:" + hex.EncodeToString(sum[:])
}

func seedStore(t *testing.T, dir, model string, nLayers int) map[string][]byte {
	t.Helper()
	st := modelstore.New(dir)
	blobs := map[string][]byte{}
	cfg := []byte(`{"architecture":"test"}`)
	blobs[digestOf(cfg)] = cfg
	m := &modelstore.Manifest{
		SchemaVersion: 2,
		MediaType:     "application/vnd.ollama.image.manifest.v1+json",
		Config:        modelstore.Descriptor{Digest: digestOf(cfg), Size: int64(len(cfg))},
	}
	for i := 0; i < nLayers; i++ {
		data := make([]byte, 8*1024)
		if _, err := rand.Read(data); err != nil {
			t.Fatal(err)
		}
		d := digestOf(data)
		blobs[d] = data
		m.Layers = append(m.Layers, modelstore.Descriptor{Digest: d, Size: int64(len(data))})
	}
	raw, err := json.Marshal(m)
	if err != nil {
		t.Fatal(err)
	}
	if err := st.WriteManifest(model, raw); err != nil {
		t.Fatal(err)
	}
	for d, data := range blobs {
		if _, err := st.PutBlob(d, bytes.NewReader(data)); err != nil {
			t.Fatal(err)
		}
	}
	return blobs
}

func TestRunList(t *testing.T) {
	dir := t.TempDir()
	seedStore(t, dir, "demo:latest", 1)
	var out, errOut bytes.Buffer
	code := Run(context.Background(), []string{"list", "--model-dir", dir}, &out, &errOut)
	if code != 0 {
		t.Fatalf("list exit = %d, stderr = %s", code, errOut.String())
	}
	if !strings.Contains(out.String(), "demo:latest") {
		t.Errorf("list output = %q, want it to contain demo:latest", out.String())
	}
}

func TestRunServeAndPullEndToEnd(t *testing.T) {
	srcDir := t.TempDir()
	seedStore(t, srcDir, "demo:latest", 5)

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := ln.Addr().String()
	if err := ln.Close(); err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	var serveOut, serveErr bytes.Buffer
	serveDone := make(chan int, 1)
	go func() {
		serveDone <- Run(ctx, []string{"serve", "--addr", addr, "--model-dir", srcDir}, &serveOut, &serveErr)
	}()

	base := "http://" + addr
	deadline := time.Now().Add(5 * time.Second)
	for {
		resp, err := http.Get(base + "/api/models")
		if err == nil {
			resp.Body.Close()
			break
		}
		if time.Now().After(deadline) {
			cancel()
			t.Fatalf("server did not come up on %s", base)
		}
		time.Sleep(20 * time.Millisecond)
	}

	dstDir := t.TempDir()
	var out, errOut bytes.Buffer
	code := Run(context.Background(), []string{"pull", "--from", base, "--model", "demo:latest", "--model-dir", dstDir, "--concurrency", "3"}, &out, &errOut)
	if code != 0 {
		t.Fatalf("pull exit = %d, stderr = %s", code, errOut.String())
	}
	if !strings.Contains(out.String(), "demo:latest") {
		t.Errorf("pull output = %q, want it to mention demo:latest", out.String())
	}
	dst := modelstore.New(dstDir)
	m, err := dst.ReadManifest("demo:latest")
	if err != nil {
		t.Fatalf("manifest not replicated: %v", err)
	}
	for _, d := range m.AllDescriptors() {
		p, err := dst.BlobPath(d.Digest)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := os.Stat(p); err != nil {
			t.Errorf("blob %s not replicated: %v", d.Digest, err)
		}
	}

	cancel()
	if code := <-serveDone; code != 0 {
		t.Errorf("serve exit = %d after shutdown, stderr = %s", code, serveErr.String())
	}
}

func TestRunVerify(t *testing.T) {
	dir := t.TempDir()
	blobs := seedStore(t, dir, "demo:latest", 2)
	var out, errOut bytes.Buffer
	code := Run(context.Background(), []string{"verify", "--model", "demo:latest", "--model-dir", dir}, &out, &errOut)
	if code != 0 {
		t.Fatalf("verify exit = %d on intact store, stderr = %s", code, errOut.String())
	}

	var layerDigest string
	for d := range blobs {
		layerDigest = d
	}
	p, err := modelstore.New(dir).BlobPath(layerDigest)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(p, []byte("tampered"), 0o644); err != nil {
		t.Fatal(err)
	}
	code = Run(context.Background(), []string{"verify", "--model", "demo:latest", "--model-dir", dir}, &out, &errOut)
	if code == 0 {
		t.Fatal("verify exit = 0 on tampered store, want non-zero")
	}
}

func TestRunUnknownCommand(t *testing.T) {
	var out, errOut bytes.Buffer
	if code := Run(context.Background(), []string{"frobnicate"}, &out, &errOut); code == 0 {
		t.Fatal("expected non-zero exit for unknown command")
	}
}

func TestRunPullRequiresFlags(t *testing.T) {
	var out, errOut bytes.Buffer
	if code := Run(context.Background(), []string{"pull"}, &out, &errOut); code == 0 {
		t.Fatal("expected non-zero exit when --from/--model are missing")
	}
}

func TestRunHelp(t *testing.T) {
	var out, errOut bytes.Buffer
	if code := Run(context.Background(), []string{"help"}, &out, &errOut); code != 0 {
		t.Fatalf("help exit = %d", code)
	}
	if !strings.Contains(out.String(), "serve") || !strings.Contains(out.String(), "pull") {
		t.Errorf("help output missing commands: %q", out.String())
	}
}
