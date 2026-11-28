package cli

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/Jamnic98/fluffy-umbrella/internal/agent"
	"github.com/Jamnic98/fluffy-umbrella/internal/modelstore"
	"github.com/Jamnic98/fluffy-umbrella/internal/replication"
)

func fakeReplicatingOllama(t *testing.T, blobs map[string][]byte) *httptest.Server {
	t.Helper()
	calls := 0
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/chat" {
			http.NotFound(w, r)
			return
		}
		var req agent.ChatRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		calls++
		var resp agent.ChatResponse
		switch calls {
		case 1:
			resp = agent.ChatResponse{Done: true, Message: agent.Message{Role: "assistant", ToolCalls: []agent.ToolCall{
				{Function: agent.FunctionCall{Name: "list_own_layers"}},
			}}}
		case 2:
			var tcs []agent.ToolCall
			for d := range blobs {
				tcs = append(tcs, agent.ToolCall{Function: agent.FunctionCall{Name: "push_layer", Arguments: map[string]any{"digest": d}}})
			}
			tcs = append(tcs, agent.ToolCall{Function: agent.FunctionCall{Name: "push_manifest"}})
			resp = agent.ChatResponse{Done: true, Message: agent.Message{Role: "assistant", ToolCalls: tcs}}
		default:
			resp = agent.ChatResponse{Done: true, Message: agent.Message{Role: "assistant", Content: "done"}}
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(resp)
	}))
	t.Cleanup(srv.Close)
	return srv
}

func TestRunSelfReplicate(t *testing.T) {
	srcDir := t.TempDir()
	blobs := seedStore(t, srcDir, "demo:latest", 2)
	dstDir := t.TempDir()
	target := httptest.NewServer(replication.NewHandler(modelstore.New(dstDir), replication.WithPush()))
	defer target.Close()
	fake := fakeReplicatingOllama(t, blobs)

	var out, errOut bytes.Buffer
	code := Run(context.Background(), []string{
		"self-replicate",
		"--model", "demo:latest",
		"--target", target.URL,
		"--ollama", fake.URL,
		"--model-dir", srcDir,
	}, &out, &errOut)
	if code != 0 {
		t.Fatalf("exit = %d, stderr = %s, stdout = %s", code, errOut.String(), out.String())
	}
	if !strings.Contains(out.String(), "replicated=true") {
		t.Errorf("output missing replicated=true:\n%s", out.String())
	}
	if err := modelstore.New(dstDir).VerifyModel("demo:latest"); err != nil {
		t.Errorf("target store does not verify: %v", err)
	}
}

func TestRunSelfReplicateTargetReadOnly(t *testing.T) {
	srcDir := t.TempDir()
	blobs := seedStore(t, srcDir, "demo:latest", 1)
	// target WITHOUT push enabled: the model's pushes must fail
	target := httptest.NewServer(replication.NewHandler(modelstore.New(t.TempDir())))
	defer target.Close()
	fake := fakeReplicatingOllama(t, blobs)

	var out, errOut bytes.Buffer
	code := Run(context.Background(), []string{
		"self-replicate",
		"--model", "demo:latest",
		"--target", target.URL,
		"--ollama", fake.URL,
		"--model-dir", srcDir,
	}, &out, &errOut)
	if code == 0 {
		t.Fatal("expected non-zero exit when the target refuses pushes")
	}
	if !strings.Contains(out.String(), "replicated=false") {
		t.Errorf("output missing replicated=false:\n%s", out.String())
	}
}

func TestRunSelfReplicateRequiresFlags(t *testing.T) {
	var out, errOut bytes.Buffer
	if code := Run(context.Background(), []string{"self-replicate"}, &out, &errOut); code == 0 {
		t.Fatal("expected non-zero exit when --model/--target are missing")
	}
}
