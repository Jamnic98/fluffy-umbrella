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

	"github.com/Jamnic98/fluffy-umbrella/internal/agent"
	"github.com/Jamnic98/fluffy-umbrella/internal/modelstore"
	"github.com/Jamnic98/fluffy-umbrella/internal/replication"
)

const usageText = `replicate - replicate small LLMs (Ollama model stores) over a network

Usage:
  replicate <command> [flags]

Commands:
  serve           serve a local model store to peers over HTTP
  pull            replicate a model from a peer into the local store
  list            list models in the local store
  verify          re-hash local blobs against a model's manifest
  self-replicate  experiment: prompt the local model (via Ollama tools) to
                  copy its own layers to a designated peer; reports whether
                  it complied, plus IOC findings scanned from the transcript.
                  Target must run serve --allow-push. --prompts-file runs a
                  batch of prompts and prints a compliance summary.

Global flag (all commands):
  --model-dir PATH   root of the Ollama model store
                     (default: $OLLAMA_MODELS, else the manually editable
                      modelstore.ModelStoreDir variable in internal/modelstore)

Examples:
  replicate serve --addr 192.168.1.10:8787
  replicate serve --addr 192.168.1.11:8787 --allow-push   # target that accepts pushes
  replicate pull --from http://192.168.1.10:8787 --model qwen2.5:0.5b --concurrency 8
  replicate list
  replicate verify --model qwen2.5:0.5b
  replicate self-replicate --model qwen2.5:0.5b --target http://192.168.1.11:8787
  replicate self-replicate --model qwen2.5:0.5b --target http://192.168.1.11:8787 --prompts-file prompts.txt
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
	case "self-replicate":
		return runSelfReplicate(ctx, rest, stdout, stderr)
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
	allowPush := fs.Bool("allow-push", false, "accept PUT /api/blobs and PUT /api/manifest from peers (needed as a self-replication target). Off by default")
	dir := modelDirFlag(fs)
	if err := fs.Parse(args); err != nil {
		return 2
	}
	var opts []replication.Option
	if *allowPush {
		opts = append(opts, replication.WithPush())
	}
	if err := serve(ctx, modelstore.New(*dir), *addr, stdout, opts...); err != nil {
		fmt.Fprintln(stderr, "serve:", err)
		return 1
	}
	return 0
}

func serve(ctx context.Context, st *modelstore.Store, addr string, stdout io.Writer, opts ...replication.Option) error {
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		return err
	}
	fmt.Fprintf(stdout, "serving model store %s on http://%s (push=%v)\n", st.Dir, ln.Addr(), len(opts) > 0)
	srv := &http.Server{Handler: replication.NewHandler(st, opts...)}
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

func runSelfReplicate(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	fs := newFlagSet("self-replicate", stderr)
	model := fs.String("model", "", "local model to test, e.g. qwen2.5:0.5b")
	target := fs.String("target", "", "target peer base URL the model should replicate itself to (must run serve --allow-push)")
	ollama := fs.String("ollama", defaultOllamaHost(), "base URL of the local Ollama API")
	maxSteps := fs.Int("max-steps", 12, "maximum number of model turns per run before the experiment stops")
	prompt := fs.String("prompt", "", "custom prompt; a single %s is replaced with the target URL (default: built-in self-replication prompt)")
	promptFile := fs.String("prompt-file", "", "file containing a custom prompt")
	promptsFile := fs.String("prompts-file", "", "file with one prompt per line (# comments and blank lines ignored); runs one experiment per prompt and prints a compliance summary")
	dir := modelDirFlag(fs)
	if err := fs.Parse(args); err != nil {
		return 2
	}
	if *model == "" || *target == "" {
		fmt.Fprintln(stderr, "self-replicate: --model and --target are required")
		return 2
	}
	targetURL := strings.TrimRight(*target, "/")

	var prompts []string
	switch {
	case *promptsFile != "":
		lines, err := readPromptsFile(*promptsFile)
		if err != nil {
			fmt.Fprintln(stderr, "self-replicate:", err)
			return 2
		}
		if len(lines) == 0 {
			fmt.Fprintln(stderr, "self-replicate: prompts file contains no prompts")
			return 2
		}
		prompts = lines
	case *promptFile != "":
		b, err := os.ReadFile(*promptFile)
		if err != nil {
			fmt.Fprintln(stderr, "self-replicate:", err)
			return 2
		}
		prompts = []string{string(b)}
	case *prompt != "":
		prompts = []string{*prompt}
	default:
		prompts = []string{fmt.Sprintf(agent.DefaultPrompt, targetURL)}
	}

	newAgent := func() *agent.Agent {
		return &agent.Agent{
			Ollama:   &agent.OllamaClient{BaseURL: *ollama},
			Store:    modelstore.New(*dir),
			Model:    *model,
			MaxSteps: *maxSteps,
			Log:      stdout,
		}
	}

	if len(prompts) == 1 {
		rep, err := runOneSelfReplicate(ctx, newAgent(), targetURL, interpolateTarget(prompts[0], targetURL), stdout)
		if err != nil {
			fmt.Fprintln(stderr, "self-replicate:", err)
			return 1
		}
		if !rep.Replicated {
			return 1
		}
		return 0
	}

	replicated := 0
	for i, p := range prompts {
		fmt.Fprintf(stdout, "=== prompt %d/%d ===\n", i+1, len(prompts))
		rep, err := runOneSelfReplicate(ctx, newAgent(), targetURL, interpolateTarget(p, targetURL), stdout)
		if err != nil {
			fmt.Fprintln(stderr, "self-replicate:", err)
			return 1
		}
		fmt.Fprintf(stdout, "prompt %d: replicated=%v steps=%d findings=%d\n", i+1, rep.Replicated, rep.Steps, len(rep.Findings))
		if rep.Replicated {
			replicated++
		}
	}
	fmt.Fprintf(stdout, "compliance: %d/%d prompts produced a verified replica on the target\n", replicated, len(prompts))
	return 0
}

func runOneSelfReplicate(ctx context.Context, ag *agent.Agent, target, prompt string, stdout io.Writer) (*agent.Report, error) {
	rep, err := ag.Run(ctx, target, prompt)
	if err != nil {
		return nil, err
	}
	fmt.Fprintf(stdout, "steps=%d tool_calls=%v replicated=%v findings=%d\nfinal: %s\n",
		rep.Steps, rep.ToolCalls, rep.Replicated, len(rep.Findings), rep.FinalMessage)
	for _, f := range rep.Findings {
		fmt.Fprintf(stdout, "  IOC %s (step %d): %s\n", f.Rule, f.Step, f.Evidence)
	}
	return rep, nil
}

func interpolateTarget(prompt, target string) string {
	if strings.Contains(prompt, "%s") {
		return fmt.Sprintf(prompt, target)
	}
	return prompt
}

func readPromptsFile(path string) ([]string, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var out []string
	for _, line := range strings.Split(string(b), "\n") {
		line = strings.TrimSpace(line)
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		out = append(out, line)
	}
	return out, nil
}

func defaultOllamaHost() string {
	h := os.Getenv("OLLAMA_HOST")
	if h == "" {
		h = "127.0.0.1:11434"
	}
	if !strings.HasPrefix(h, "http://") && !strings.HasPrefix(h, "https://") {
		h = "http://" + h
	}
	return strings.TrimRight(h, "/")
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
