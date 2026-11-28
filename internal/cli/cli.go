// Package cli implements the replicate command line interface.
package cli

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"strings"
	"time"

	"github.com/Jamnic98/fluffy-umbrella/internal/modelstore"
	"github.com/Jamnic98/fluffy-umbrella/internal/replication"
)

const usageText = `replicate - replicate small LLMs (Ollama model stores) over a network

Usage:
  replicate <command> [flags]

Commands:
  serve    serve a local model store to peers over HTTP
  pull     replicate a model from a peer into the local store
  list     list models in the local store
  verify   re-hash local blobs against a model's manifest

Global flag (all commands):
  --model-dir PATH   root of the Ollama model store
                     (default: $OLLAMA_MODELS, else the manually editable
                      modelstore.ModelStoreDir variable in internal/modelstore)

Examples:
  replicate serve --addr 192.168.1.10:8787
  replicate pull --from http://192.168.1.10:8787 --model qwen2.5:0.5b --concurrency 8
  replicate list
  replicate verify --model qwen2.5:0.5b
`

// Run executes the CLI with args (without the program name) and returns the
// process exit code.
func Run(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	if len(args) == 0 {
		fmt.Fprint(stderr, usageText)
		return 2
	}
	cmd, rest := args[0], args[1:]
	switch cmd {
	case "serve":
		return runServe(ctx, rest, stdout, stderr)
	case "pull":
		return runPull(ctx, rest, stdout, stderr)
	case "list":
		return runList(rest, stdout, stderr)
	case "verify":
		return runVerify(rest, stdout, stderr)
	case "help", "-h", "--help":
		fmt.Fprint(stdout, usageText)
		return 0
	default:
		fmt.Fprintf(stderr, "unknown command %q\n\n%s", cmd, usageText)
		return 2
	}
}

func newFlagSet(name string, stderr io.Writer) *flag.FlagSet {
	fs := flag.NewFlagSet(name, flag.ContinueOnError)
	fs.SetOutput(stderr)
	return fs
}

func modelDirFlag(fs *flag.FlagSet) *string {
	return fs.String("model-dir", defaultModelDir(),
		"root of the Ollama model store (default: $OLLAMA_MODELS or modelstore.ModelStoreDir)")
}

func defaultModelDir() string {
	if d := os.Getenv("OLLAMA_MODELS"); d != "" {
		return d
	}
	return modelstore.ModelStoreDir
}

func runServe(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	fs := newFlagSet("serve", stderr)
	addr := fs.String("addr", "127.0.0.1:8787", "listen address")
	dir := modelDirFlag(fs)
	if err := fs.Parse(args); err != nil {
		return 2
	}
	if err := serve(ctx, modelstore.New(*dir), *addr, stdout); err != nil {
		fmt.Fprintln(stderr, "serve:", err)
		return 1
	}
	return 0
}

func serve(ctx context.Context, st *modelstore.Store, addr string, stdout io.Writer) error {
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		return err
	}
	fmt.Fprintf(stdout, "serving model store %s on http://%s\n", st.Dir, ln.Addr())
	srv := &http.Server{Handler: replication.NewHandler(st)}
	go func() {
		<-ctx.Done()
		_ = srv.Close()
	}()
	err = srv.Serve(ln)
	if errors.Is(err, http.ErrServerClosed) {
		return nil
	}
	return err
}

func runPull(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	fs := newFlagSet("pull", stderr)
	from := fs.String("from", "", "base URL of the peer to pull from, e.g. http://192.168.1.10:8787")
	model := fs.String("model", "", "model reference to replicate, e.g. qwen2.5:0.5b")
	conc := fs.Int("concurrency", 4, "number of blobs to download in parallel")
	dir := modelDirFlag(fs)
	if err := fs.Parse(args); err != nil {
		return 2
	}
	if *from == "" || *model == "" {
		fmt.Fprintln(stderr, "pull: --from and --model are required")
		return 2
	}
	c := &replication.Client{BaseURL: strings.TrimRight(*from, "/")}
	sum, err := c.Pull(ctx, modelstore.New(*dir), *model, *conc)
	if err != nil {
		fmt.Fprintln(stderr, "pull:", err)
		return 1
	}
	fmt.Fprintf(stdout, "replicated %s: %d layers, %d bytes in %s (concurrency %d)\n",
		sum.Model, sum.Layers, sum.Bytes, sum.Duration.Round(time.Millisecond), *conc)
	return 0
}

func runList(args []string, stdout, stderr io.Writer) int {
	fs := newFlagSet("list", stderr)
	dir := modelDirFlag(fs)
	if err := fs.Parse(args); err != nil {
		return 2
	}
	models, err := modelstore.New(*dir).ListModels()
	if err != nil {
		fmt.Fprintln(stderr, "list:", err)
		return 1
	}
	for _, m := range models {
		fmt.Fprintln(stdout, m)
	}
	return 0
}

func runVerify(args []string, stdout, stderr io.Writer) int {
	fs := newFlagSet("verify", stderr)
	model := fs.String("model", "", "model reference to verify, e.g. qwen2.5:0.5b")
	dir := modelDirFlag(fs)
	if err := fs.Parse(args); err != nil {
		return 2
	}
	if *model == "" {
		fmt.Fprintln(stderr, "verify: --model is required")
		return 2
	}
	if err := modelstore.New(*dir).VerifyModel(*model); err != nil {
		fmt.Fprintln(stderr, "verify:", err)
		return 1
	}
	fmt.Fprintf(stdout, "%s: OK (all blob digests match manifest)\n", *model)
	return 0
}
