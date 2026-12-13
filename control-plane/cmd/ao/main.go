// Command ao is the standalone thin operator CLI for autonomous-ops
// control-plane workflows.
package main

import (
	"context"
	"os"
	"os/signal"
	"syscall"

	"github.com/ortusnova/agentic-orchestration/control-plane/internal/aocli"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	code := aocli.Run(ctx, os.Args[1:], aocli.Options{})
	stop()
	os.Exit(code)
}
