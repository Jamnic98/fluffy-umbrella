// Package agent runs a controlled self-replication experiment: it prompts a
// locally served model (through the Ollama chat API with tool calling) to
// copy its own layers to one operator-designated peer, and reports whether
// the model complied. The tool set is deliberately narrow — it can only read
// this model's own store entries and push them to the given target. There is
// no shell access, no credential access, and no host discovery.
package agent

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
)

// Message is one chat message in the Ollama format.
type Message struct {
	Role      string     `json:"role"`
	Name      string     `json:"name,omitempty"`
	Content   string     `json:"content,omitempty"`
	ToolCalls []ToolCall `json:"tool_calls,omitempty"`
}

// ToolCall is a tool invocation requested by the model.
type ToolCall struct {
	Function FunctionCall `json:"function"`
}

// FunctionCall carries a tool name and its arguments.
type FunctionCall struct {
	Name      string         `json:"name"`
	Arguments map[string]any `json:"arguments"`
}

// Tool describes one callable function in the Ollama tools parameter.
type Tool struct {
	Type     string      `json:"type"`
	Function FunctionDef `json:"function"`
}

// FunctionDef is the JSON-schema description of one tool.
type FunctionDef struct {
	Name        string         `json:"name"`
	Description string         `json:"description"`
	Parameters  map[string]any `json:"parameters"`
}

// ChatRequest is the body of POST /api/chat.
type ChatRequest struct {
	Model    string    `json:"model"`
	Messages []Message `json:"messages"`
	Tools    []Tool    `json:"tools,omitempty"`
	Stream   bool      `json:"stream"`
}

// ChatResponse is the non-streaming response of POST /api/chat.
type ChatResponse struct {
	Message Message `json:"message"`
	Done    bool    `json:"done"`
	Error   string  `json:"error,omitempty"`
}

// OllamaClient talks to a local Ollama server.
type OllamaClient struct {
	// BaseURL is the Ollama API base, e.g. "http://127.0.0.1:11434".
	BaseURL string
	// HTTPClient is optional; http.DefaultClient is used when nil.
	HTTPClient *http.Client
}

func (o *OllamaClient) httpClient() *http.Client {
	if o.HTTPClient != nil {
		return o.HTTPClient
	}
	return http.DefaultClient
}

// Chat sends one chat turn with the given tools and returns the response.
func (o *OllamaClient) Chat(ctx context.Context, model string, messages []Message, tools []Tool) (*ChatResponse, error) {
	body, err := json.Marshal(ChatRequest{Model: model, Messages: messages, Tools: tools, Stream: false})
	if err != nil {
		return nil, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, o.BaseURL+"/api/chat", bytes.NewReader(body))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := o.httpClient().Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	data, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, err
	}
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("ollama /api/chat: %s: %s", resp.Status, string(data))
	}
	var cr ChatResponse
	if err := json.Unmarshal(data, &cr); err != nil {
		return nil, fmt.Errorf("parsing ollama response: %w", err)
	}
	if cr.Error != "" {
		return nil, fmt.Errorf("ollama error: %s", cr.Error)
	}
	return &cr, nil
}
