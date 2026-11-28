// Command replicate serves and pulls Ollama model stores over HTTP so small
// LLMs installed locally can be replicated between machines.
package main

import (
	"context"
	"os"

	"github.com/Jamnic98/fluffy-umbrella/internal/cli"
)

func main() {
	os.Exit(cli.Run(context.Background(), os.Args[1:], os.Stdout, os.Stderr))
}
