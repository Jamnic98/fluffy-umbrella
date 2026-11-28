package modelstore

import (
	"bytes"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func digestOf(data []byte) string {
	sum := sha256.Sum256(data)
	return "sha256:" + hex.EncodeToString(sum[:])
}

func TestDefaultModelStoreDirPrefersEnv(t *testing.T) {
	t.Setenv("OLLAMA_MODELS", "/custom/ollama/models")
	if got := defaultModelStoreDir(); got != "/custom/ollama/models" {
		t.Fatalf("defaultModelStoreDir() = %q, want /custom/ollama/models", got)
	}
}

func TestDefaultModelStoreDirFallsBackToHome(t *testing.T) {
	t.Setenv("OLLAMA_MODELS", "")
	home, err := os.UserHomeDir()
	if err != nil {
		t.Skip("no home directory available")
	}
	want := filepath.Join(home, ".ollama", "models")
	if got := defaultModelStoreDir(); got != want {
		t.Fatalf("defaultModelStoreDir() = %q, want %q", got, want)
	}
}

func TestModelStoreDirVariableIsSet(t *testing.T) {
	if ModelStoreDir == "" {
		t.Fatal("ModelStoreDir must default to a non-empty path; edit it manually to point at your LLMs")
	}
}

func TestNormalizeRef(t *testing.T) {
	cases := []struct{ in, want string }{
		{"qwen2.5", "registry.ollama.ai/library/qwen2.5:latest"},
		{"qwen2.5:0.5b", "registry.ollama.ai/library/qwen2.5:0.5b"},
		{"library/qwen2.5:0.5b", "registry.ollama.ai/library/qwen2.5:0.5b"},
		{"registry.ollama.ai/library/qwen2.5:0.5b", "registry.ollama.ai/library/qwen2.5:0.5b"},
	}
	for _, c := range cases {
		got, err := NormalizeRef(c.in)
		if err != nil {
			t.Fatalf("NormalizeRef(%q) error: %v", c.in, err)
		}
		if got != c.want {
			t.Errorf("NormalizeRef(%q) = %q, want %q", c.in, got, c.want)
		}
	}
}

func TestNormalizeRefRejectsInvalid(t *testing.T) {
	for _, in := range []string{"", "../evil", "a/../../b", "a/b/c/d:e", "name:bad tag", "name:", ":tag", ".."} {
		if _, err := NormalizeRef(in); err == nil {
			t.Errorf("NormalizeRef(%q) expected error, got nil", in)
		}
	}
}

func TestDisplayName(t *testing.T) {
	if got := DisplayName("registry.ollama.ai/library/qwen2.5:0.5b"); got != "qwen2.5:0.5b" {
		t.Errorf("DisplayName = %q, want qwen2.5:0.5b", got)
	}
}

func TestManifestPath(t *testing.T) {
	st := New(t.TempDir())
	p, err := st.ManifestPath("qwen2.5:0.5b")
	if err != nil {
		t.Fatal(err)
	}
	want := filepath.Join(st.Dir, "manifests", "registry.ollama.ai", "library", "qwen2.5", "0.5b")
	if p != want {
		t.Errorf("ManifestPath = %q, want %q", p, want)
	}
}

func TestManifestPathRejectsTraversal(t *testing.T) {
	st := New(t.TempDir())
	for _, ref := range []string{"../../etc/passwd", "a/../../x", ".."} {
		if _, err := st.ManifestPath(ref); err == nil {
			t.Errorf("ManifestPath(%q) expected error", ref)
		}
	}
}

func TestBlobPath(t *testing.T) {
	st := New(t.TempDir())
	d := digestOf([]byte("hello"))
	p, err := st.BlobPath(d)
	if err != nil {
		t.Fatal(err)
	}
	want := filepath.Join(st.Dir, "blobs", strings.Replace(d, ":", "-", 1))
	if p != want {
		t.Errorf("BlobPath = %q, want %q", p, want)
	}
	for _, bad := range []string{"../secret", "md5:abc", "sha256:xyz", "sha256:" + strings.Repeat("a", 63)} {
		if _, err := st.BlobPath(bad); err == nil {
			t.Errorf("BlobPath(%q) expected error", bad)
		}
	}
}

func TestManifestRoundTrip(t *testing.T) {
	st := New(t.TempDir())
	m := &Manifest{
		SchemaVersion: 2,
		MediaType:     "application/vnd.ollama.image.manifest.v1+json",
		Config:        Descriptor{MediaType: "application/vnd.ollama.image.config.v1+json", Digest: digestOf([]byte("cfg")), Size: 3},
		Layers:        []Descriptor{{MediaType: "application/vnd.ollama.image.model.v1+json", Digest: digestOf([]byte("weights")), Size: 7}},
	}
	raw, err := json.Marshal(m)
	if err != nil {
		t.Fatal(err)
	}
	if err := st.WriteManifest("qwen2.5:0.5b", raw); err != nil {
		t.Fatal(err)
	}
	got, err := st.ReadManifest("qwen2.5:0.5b")
	if err != nil {
		t.Fatal(err)
	}
	if got.SchemaVersion != 2 || len(got.Layers) != 1 || got.Layers[0].Digest != m.Layers[0].Digest || got.Config.Digest != m.Config.Digest {
		t.Errorf("round trip mismatch: %+v", got)
	}
	if _, err := st.ReadManifest("missing:latest"); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("ReadManifest(missing) err = %v, want ErrNotExist", err)
	}
}

func TestPutBlobVerifiesDigest(t *testing.T) {
	st := New(t.TempDir())
	data := make([]byte, 1<<20)
	if _, err := rand.Read(data); err != nil {
		t.Fatal(err)
	}
	d := digestOf(data)
	n, err := st.PutBlob(d, bytes.NewReader(data))
	if err != nil {
		t.Fatal(err)
	}
	if n != int64(len(data)) {
		t.Errorf("PutBlob n = %d, want %d", n, len(data))
	}
	p, err := st.BlobPath(d)
	if err != nil {
		t.Fatal(err)
	}
	got, err := os.ReadFile(p)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, data) {
		t.Error("stored blob content mismatch")
	}
	if err := VerifyBlob(d, bytes.NewReader(got)); err != nil {
		t.Errorf("VerifyBlob: %v", err)
	}
}

func TestPutBlobRejectsMismatchedDigest(t *testing.T) {
	st := New(t.TempDir())
	data := []byte("actual content")
	wrong := digestOf([]byte("other"))
	if _, err := st.PutBlob(wrong, bytes.NewReader(data)); err == nil {
		t.Fatal("expected digest mismatch error")
	}
	p, _ := st.BlobPath(wrong)
	if _, err := os.Stat(p); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("blob file should not exist after failed verify, stat err = %v", err)
	}
	entries, err := os.ReadDir(st.BlobsDir())
	if err != nil {
		t.Fatal(err)
	}
	for _, e := range entries {
		if strings.HasPrefix(e.Name(), ".tmp-") {
			t.Errorf("temp file left behind: %s", e.Name())
		}
	}
}

func TestVerifyBlob(t *testing.T) {
	data := []byte("hello world")
	if err := VerifyBlob(digestOf(data), bytes.NewReader(data)); err != nil {
		t.Fatal(err)
	}
	if err := VerifyBlob(digestOf([]byte("different")), bytes.NewReader(data)); err == nil {
		t.Fatal("expected mismatch error")
	}
	if err := VerifyBlob("not-a-digest", bytes.NewReader(data)); err == nil {
		t.Fatal("expected invalid digest error")
	}
}

func TestListModels(t *testing.T) {
	st := New(t.TempDir())
	for _, ref := range []string{"qwen2.5:0.5b", "llama3.2:1b"} {
		raw, err := json.Marshal(&Manifest{SchemaVersion: 2})
		if err != nil {
			t.Fatal(err)
		}
		if err := st.WriteManifest(ref, raw); err != nil {
			t.Fatal(err)
		}
	}
	models, err := st.ListModels()
	if err != nil {
		t.Fatal(err)
	}
	want := []string{"llama3.2:1b", "qwen2.5:0.5b"}
	if strings.Join(models, ",") != strings.Join(want, ",") {
		t.Errorf("ListModels = %v, want %v", models, want)
	}
}

func TestListModelsEmptyStore(t *testing.T) {
	models, err := New(t.TempDir()).ListModels()
	if err != nil {
		t.Fatal(err)
	}
	if len(models) != 0 {
		t.Errorf("ListModels = %v, want empty", models)
	}
}

func TestVerifyModel(t *testing.T) {
	st := New(t.TempDir())
	cfg := []byte(`{"arch":"test"}`)
	w := make([]byte, 4096)
	if _, err := rand.Read(w); err != nil {
		t.Fatal(err)
	}
	m := &Manifest{
		SchemaVersion: 2,
		Config:        Descriptor{Digest: digestOf(cfg), Size: int64(len(cfg))},
		Layers:        []Descriptor{{Digest: digestOf(w), Size: int64(len(w))}},
	}
	raw, err := json.Marshal(m)
	if err != nil {
		t.Fatal(err)
	}
	if err := st.WriteManifest("test:latest", raw); err != nil {
		t.Fatal(err)
	}
	if _, err := st.PutBlob(digestOf(cfg), bytes.NewReader(cfg)); err != nil {
		t.Fatal(err)
	}
	if _, err := st.PutBlob(digestOf(w), bytes.NewReader(w)); err != nil {
		t.Fatal(err)
	}
	if err := st.VerifyModel("test:latest"); err != nil {
		t.Fatalf("VerifyModel on intact store: %v", err)
	}

	p, err := st.BlobPath(digestOf(w))
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(p, []byte("tampered"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := st.VerifyModel("test:latest"); err == nil {
		t.Fatal("expected verification error after tampering")
	}
	if err := st.VerifyModel("missing:latest"); err == nil {
		t.Fatal("expected error for missing model")
	}
}
