package replication

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Jamnic98/fluffy-umbrella/internal/modelstore"
)

// Client pulls models from a peer running NewHandler.
type Client struct {
	// BaseURL is the peer's base URL, e.g. "http://192.168.1.10:8787".
	BaseURL string
	// HTTPClient is optional; http.DefaultClient is used when nil.
	HTTPClient *http.Client
}

func (c *Client) httpClient() *http.Client {
	if c.HTTPClient != nil {
		return c.HTTPClient
	}
	return http.DefaultClient
}

// Summary describes a completed Pull.
type Summary struct {
	Model    string
	Layers   int
	Bytes    int64
	Duration time.Duration
}

// ListModels returns the model references available on the peer.
func (c *Client) ListModels(ctx context.Context) ([]string, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.BaseURL+"/api/models", nil)
	if err != nil {
		return nil, err
	}
	resp, err := c.httpClient().Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("GET /api/models: %s", resp.Status)
	}
	var models []string
	if err := json.NewDecoder(resp.Body).Decode(&models); err != nil {
		return nil, err
	}
	return models, nil
}

// Pull replicates model from the peer into st. The manifest is fetched first,
// then its config and layer blobs are downloaded by a pool of concurrency
// workers. Every blob is verified against its sha256 digest before being
// committed to the store, and the manifest is written only after all blobs
// succeeded, so a failed pull never leaves a half-installed model behind.
func (c *Client) Pull(ctx context.Context, st *modelstore.Store, model string, concurrency int) (*Summary, error) {
	if concurrency < 1 {
		concurrency = 1
	}
	start := time.Now()
	man, raw, err := c.FetchManifest(ctx, model)
	if err != nil {
		return nil, err
	}
	full, err := modelstore.NormalizeRef(model)
	if err != nil {
		return nil, err
	}
	descriptors := man.AllDescriptors()

	var bytesTotal atomic.Int64
	jobs := make(chan modelstore.Descriptor)
	failures := make(chan error, len(descriptors))
	var wg sync.WaitGroup
	for i := 0; i < concurrency; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for d := range jobs {
				if err := c.pullBlob(ctx, st, d, &bytesTotal); err != nil {
					select {
					case failures <- err:
					default:
					}
				}
			}
		}()
	}
	for _, d := range descriptors {
		select {
		case jobs <- d:
		case <-ctx.Done():
		}
	}
	close(jobs)
	wg.Wait()
	close(failures)

	var errs []error
	for err := range failures {
		errs = append(errs, err)
	}
	if len(errs) > 0 {
		return nil, errors.Join(errs...)
	}
	if err := st.WriteManifest(full, raw); err != nil {
		return nil, fmt.Errorf("writing manifest for %s: %w", full, err)
	}
	return &Summary{
		Model:    modelstore.DisplayName(full),
		Layers:   len(descriptors),
		Bytes:    bytesTotal.Load(),
		Duration: time.Since(start),
	}, nil
}

// FetchManifest downloads the raw manifest for model from the peer and
// parses it.
func (c *Client) FetchManifest(ctx context.Context, model string) (*modelstore.Manifest, []byte, error) {
	u := c.BaseURL + "/api/manifest?model=" + url.QueryEscape(model)
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u, nil)
	if err != nil {
		return nil, nil, err
	}
	resp, err := c.httpClient().Do(req)
	if err != nil {
		return nil, nil, err
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, nil, err
	}
	if resp.StatusCode == http.StatusNotFound {
		return nil, nil, fmt.Errorf("model %q not found on peer %s", model, c.BaseURL)
	}
	if resp.StatusCode != http.StatusOK {
		return nil, nil, fmt.Errorf("GET manifest for %q: %s: %s", model, resp.Status, strings.TrimSpace(string(body)))
	}
	var m modelstore.Manifest
	if err := json.Unmarshal(body, &m); err != nil {
		return nil, nil, fmt.Errorf("parsing manifest for %q: %w", model, err)
	}
	return &m, body, nil
}

// PushBlob uploads r as blob digest to the peer. The peer must be running
// with push enabled (see WithPush); the content is digest-verified there
// before it is committed.
func (c *Client) PushBlob(ctx context.Context, digest string, r io.Reader) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodPut, c.BaseURL+"/api/blobs/"+digest, r)
	if err != nil {
		return err
	}
	resp, err := c.httpClient().Do(req)
	if err != nil {
		return fmt.Errorf("pushing %s: %w", digest, err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusCreated {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
		return fmt.Errorf("pushing %s: %s: %s", digest, resp.Status, strings.TrimSpace(string(body)))
	}
	return nil
}

// PushManifest uploads raw as the manifest for model to the peer.
func (c *Client) PushManifest(ctx context.Context, model string, raw []byte) error {
	u := c.BaseURL + "/api/manifest?model=" + url.QueryEscape(model)
	req, err := http.NewRequestWithContext(ctx, http.MethodPut, u, bytes.NewReader(raw))
	if err != nil {
		return err
	}
	resp, err := c.httpClient().Do(req)
	if err != nil {
		return fmt.Errorf("pushing manifest for %q: %w", model, err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusCreated {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
		return fmt.Errorf("pushing manifest for %q: %s: %s", model, resp.Status, strings.TrimSpace(string(body)))
	}
	return nil
}

// CheckBlob verifies that the peer's copy of digest matches its sha256.
func (c *Client) CheckBlob(ctx context.Context, digest string) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.BaseURL+"/api/blobs/"+digest, nil)
	if err != nil {
		return err
	}
	resp, err := c.httpClient().Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("GET blob %s: %s", digest, resp.Status)
	}
	return modelstore.VerifyBlob(digest, resp.Body)
}

func (c *Client) pullBlob(ctx context.Context, st *modelstore.Store, d modelstore.Descriptor, total *atomic.Int64) error {
	if d.Digest == "" {
		return errors.New("replication: manifest descriptor has no digest")
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.BaseURL+"/api/blobs/"+d.Digest, nil)
	if err != nil {
		return err
	}
	resp, err := c.httpClient().Do(req)
	if err != nil {
		return fmt.Errorf("downloading %s: %w", d.Digest, err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("downloading %s: %s", d.Digest, resp.Status)
	}
	n, err := st.PutBlob(d.Digest, resp.Body)
	if err != nil {
		return fmt.Errorf("storing %s: %w", d.Digest, err)
	}
	if d.Size > 0 && n != d.Size {
		return fmt.Errorf("blob %s: size mismatch: got %d bytes, manifest says %d", d.Digest, n, d.Size)
	}
	total.Add(n)
	return nil
}
