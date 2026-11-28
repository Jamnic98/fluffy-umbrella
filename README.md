# fluffy-umbrella

Experiment for replicating small LLMs over a network. `replicate` is a small
Go tool that serves a local [Ollama](https://ollama.com) model store to peers
over HTTP and pulls models from peers, downloading blobs concurrently. A
replicated model lands in the standard Ollama layout, so the receiving machine
can run it with `ollama run <model>` immediately.

## Pointing at your LLMs

The model store location is a single manually editable variable in
[`internal/modelstore/modelstore.go`](internal/modelstore/modelstore.go):

```go
var ModelStoreDir = defaultModelStoreDir()
```

Edit `ModelStoreDir` to point at wherever your LLMs are installed. It defaults
to the standard Ollama location for your OS (`~/.ollama/models` on
Linux/macOS, `%USERPROFILE%\.ollama\models` on Windows). At runtime you can
also override it with the `OLLAMA_MODELS` environment variable or the
`--model-dir` flag on every command.

## Build

```sh
go build -o replicate ./cmd/replicate
```

## Usage

On the machine that has the model installed (the source):

```sh
./replicate serve --addr 192.168.1.10:8787
./replicate list                       # models available to serve
```

On the machine that should receive a replica (the destination):

```sh
./replicate pull --from http://192.168.1.10:8787 --model qwen2.5:0.5b --concurrency 8
./replicate verify --model qwen2.5:0.5b   # re-hash blobs against the manifest
ollama run qwen2.5:0.5b
```

`serve` binds to `127.0.0.1:8787` by default; pass `--addr` explicitly to
expose it on a LAN interface. There is no authentication — only run it on
networks you trust, which makes it a handy testbed for probing what an
unauthenticated model store leaks.

## How it works

- `internal/modelstore` — reads/writes the Ollama store layout:
  `blobs/sha256-<digest>` content-addressed files plus JSON manifests under
  `manifests/registry.ollama.ai/library/<name>/<tag>`. Holds the
  `ModelStoreDir` variable above.
- `internal/replication` — HTTP handler exposing a store (`GET /api/models`,
  `GET /api/manifest?model=...`, `GET /api/blobs/{digest}`) and a client whose
  `Pull` fetches the manifest, then downloads all blobs through a worker pool
  (`--concurrency` goroutines fed by a jobs channel).
- `internal/cli` / `cmd/replicate` — the `serve`, `pull`, `list`, `verify`
  commands.

Integrity: every blob is sha256-verified against its manifest digest while
streaming into a temp file and only then renamed into place; the manifest is
written only after all blobs succeed, so a corrupted or interrupted transfer
never leaves a half-installed model. Model references and digests are
validated strictly, so requests cannot escape the store directory
(path-traversal covered by tests).

## Tests

Tests were written first (TDD): `go test ./... -race -count=1` covers ref
normalization, traversal rejection, digest verification, concurrent pull
(measured in-flight downloads), corruption detection, and a full
serve→pull round trip over a loopback listener.

```sh
go test ./... -race -count=1
go vet ./...
```
