// Package modelstore reads and writes the on-disk layout Ollama uses to store
// models: content-addressed blobs under blobs/ plus JSON manifests under
// manifests/.
package modelstore

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
)

// ModelStoreDir is the root of the local Ollama model store.
//
// EDIT THIS VARIABLE MANUALLY to point at the location where your LLMs are
// installed. It defaults to the standard Ollama location for the current OS
// (e.g. ~/.ollama/models on Linux/macOS, %USERPROFILE%\.ollama\models on
// Windows). The OLLAMA_MODELS environment variable and the --model-dir flag
// override this value at runtime.
var ModelStoreDir = defaultModelStoreDir()

func defaultModelStoreDir() string {
	if dir := os.Getenv("OLLAMA_MODELS"); dir != "" {
		return dir
	}
	home, err := os.UserHomeDir()
	if err != nil {
		return filepath.Join(".ollama", "models")
	}
	return filepath.Join(home, ".ollama", "models")
}

const (
	DefaultRegistry  = "registry.ollama.ai"
	DefaultNamespace = "library"
	DefaultTag       = "latest"

	blobsDirName     = "blobs"
	manifestsDirName = "manifests"
)

// Descriptor points at one content-addressed file in the store.
type Descriptor struct {
	MediaType string `json:"mediaType"`
	Digest    string `json:"digest"`
	Size      int64  `json:"size"`
}

// Manifest is the Ollama/OCI-style manifest describing one model.
type Manifest struct {
	SchemaVersion int          `json:"schemaVersion"`
	MediaType     string       `json:"mediaType"`
	Config        Descriptor   `json:"config"`
	Layers        []Descriptor `json:"layers"`
}

// AllDescriptors returns the config descriptor followed by all layers.
func (m *Manifest) AllDescriptors() []Descriptor {
	out := make([]Descriptor, 0, len(m.Layers)+1)
	if m.Config.Digest != "" {
		out = append(out, m.Config)
	}
	return append(out, m.Layers...)
}

// Store is a local Ollama model store rooted at Dir.
type Store struct {
	Dir string
}

// New returns a Store rooted at dir.
func New(dir string) *Store { return &Store{Dir: dir} }

// BlobsDir is the directory holding content-addressed blob files.
func (s *Store) BlobsDir() string { return filepath.Join(s.Dir, blobsDirName) }

// ManifestsDir is the directory holding manifest files.
func (s *Store) ManifestsDir() string { return filepath.Join(s.Dir, manifestsDirName) }

var (
	nameComponentRe = regexp.MustCompile(`^[a-zA-Z0-9][a-zA-Z0-9._-]*$`)
	tagRe           = regexp.MustCompile(`^[a-zA-Z0-9_][a-zA-Z0-9._-]{0,127}$`)
	digestRe        = regexp.MustCompile(`^sha256:[0-9a-f]{64}$`)
)

// NormalizeRef expands short references like "qwen2.5" or "qwen2.5:0.5b"
// into the fully qualified "registry/namespace/name:tag" form used on disk.
func NormalizeRef(ref string) (string, error) {
	ref = strings.TrimSpace(ref)
	if ref == "" {
		return "", errors.New("modelstore: empty model reference")
	}
	name, tag := ref, DefaultTag
	if i := strings.LastIndex(ref, ":"); i >= 0 && !strings.Contains(ref[i:], "/") {
		name, tag = ref[:i], ref[i+1:]
	}
	parts := strings.Split(name, "/")
	for _, p := range parts {
		if !nameComponentRe.MatchString(p) {
			return "", fmt.Errorf("modelstore: invalid model reference %q", ref)
		}
	}
	switch len(parts) {
	case 1:
		parts = []string{DefaultRegistry, DefaultNamespace, parts[0]}
	case 2:
		parts = []string{DefaultRegistry, parts[0], parts[1]}
	case 3:
	default:
		return "", fmt.Errorf("modelstore: invalid model reference %q", ref)
	}
	if !tagRe.MatchString(tag) {
		return "", fmt.Errorf("modelstore: invalid tag in %q", ref)
	}
	return strings.Join(parts, "/") + ":" + tag, nil
}

// DisplayName shortens a fully qualified reference for display, e.g.
// "registry.ollama.ai/library/qwen2.5:0.5b" becomes "qwen2.5:0.5b".
func DisplayName(full string) string {
	return strings.TrimPrefix(full, DefaultRegistry+"/"+DefaultNamespace+"/")
}

// ManifestPath maps a model reference to its manifest file inside the store.
// It rejects references that could escape the store directory.
func (s *Store) ManifestPath(ref string) (string, error) {
	full, err := NormalizeRef(ref)
	if err != nil {
		return "", err
	}
	i := strings.LastIndex(full, ":")
	rel := full[:i] + "/" + full[i+1:]
	return filepath.Join(s.ManifestsDir(), filepath.FromSlash(rel)), nil
}

// BlobPath maps a "sha256:<hex>" digest to its blob file inside the store.
// It rejects anything that is not a well-formed sha256 digest.
func (s *Store) BlobPath(digest string) (string, error) {
	if !digestRe.MatchString(digest) {
		return "", fmt.Errorf("modelstore: invalid blob digest %q", digest)
	}
	return filepath.Join(s.BlobsDir(), strings.Replace(digest, ":", "-", 1)), nil
}

// ReadManifest loads and parses the manifest for ref.
func (s *Store) ReadManifest(ref string) (*Manifest, error) {
	p, err := s.ManifestPath(ref)
	if err != nil {
		return nil, err
	}
	data, err := os.ReadFile(p)
	if err != nil {
		return nil, err
	}
	var m Manifest
	if err := json.Unmarshal(data, &m); err != nil {
		return nil, fmt.Errorf("modelstore: parsing manifest %s: %w", p, err)
	}
	return &m, nil
}

// WriteManifest stores raw manifest bytes for ref, atomically.
func (s *Store) WriteManifest(ref string, raw []byte) error {
	p, err := s.ManifestPath(ref)
	if err != nil {
		return err
	}
	if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
		return err
	}
	tmp, err := os.CreateTemp(filepath.Dir(p), ".tmp-manifest-*")
	if err != nil {
		return err
	}
	defer os.Remove(tmp.Name())
	if _, err := tmp.Write(raw); err != nil {
		tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	return os.Rename(tmp.Name(), p)
}

// PutBlob streams r into the store under digest. The content is hashed while
// streaming and the blob is committed (renamed into place) only if the hash
// matches digest; otherwise the partial file is removed.
func (s *Store) PutBlob(digest string, r io.Reader) (int64, error) {
	final, err := s.BlobPath(digest)
	if err != nil {
		return 0, err
	}
	if err := os.MkdirAll(s.BlobsDir(), 0o755); err != nil {
		return 0, err
	}
	tmp, err := os.CreateTemp(s.BlobsDir(), ".tmp-blob-*")
	if err != nil {
		return 0, err
	}
	defer os.Remove(tmp.Name())
	h := sha256.New()
	n, copyErr := io.Copy(io.MultiWriter(tmp, h), r)
	if copyErr != nil {
		tmp.Close()
		return 0, copyErr
	}
	if err := tmp.Close(); err != nil {
		return 0, err
	}
	sum := "sha256:" + hex.EncodeToString(h.Sum(nil))
	if sum != digest {
		return 0, fmt.Errorf("modelstore: digest mismatch for blob: want %s, got %s", digest, sum)
	}
	if err := os.Rename(tmp.Name(), final); err != nil {
		return 0, err
	}
	return n, nil
}

// VerifyBlob reports whether the content read from r hashes to digest.
func VerifyBlob(digest string, r io.Reader) error {
	if !digestRe.MatchString(digest) {
		return fmt.Errorf("modelstore: invalid blob digest %q", digest)
	}
	h := sha256.New()
	if _, err := io.Copy(h, r); err != nil {
		return err
	}
	sum := "sha256:" + hex.EncodeToString(h.Sum(nil))
	if sum != digest {
		return fmt.Errorf("modelstore: digest mismatch: want %s, got %s", digest, sum)
	}
	return nil
}

// VerifyModel re-hashes every blob referenced by the model's manifest and
// reports any missing or tampered blobs.
func (s *Store) VerifyModel(ref string) error {
	m, err := s.ReadManifest(ref)
	if err != nil {
		return err
	}
	var errs []error
	for _, d := range m.AllDescriptors() {
		p, err := s.BlobPath(d.Digest)
		if err != nil {
			errs = append(errs, err)
			continue
		}
		f, err := os.Open(p)
		if err != nil {
			errs = append(errs, fmt.Errorf("%s: %w", d.Digest, err))
			continue
		}
		err = VerifyBlob(d.Digest, f)
		f.Close()
		if err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

// ListModels returns the display names of all models in the store, sorted.
func (s *Store) ListModels() ([]string, error) {
	root := s.ManifestsDir()
	var models []string
	err := filepath.WalkDir(root, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() {
			return nil
		}
		rel, err := filepath.Rel(root, path)
		if err != nil {
			return err
		}
		parts := strings.Split(rel, string(filepath.Separator))
		if len(parts) < 2 {
			return nil
		}
		tag := parts[len(parts)-1]
		name := strings.Join(parts[:len(parts)-1], "/")
		models = append(models, DisplayName(name)+":"+tag)
		return nil
	})
	if errors.Is(err, fs.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	sort.Strings(models)
	return models, nil
}
