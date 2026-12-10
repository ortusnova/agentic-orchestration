// acp-gateway-relay bridges Sortie's ACP stdio protocol (behind acp-broker and
// in front of `sortie stdio-bridge <session.sock>`) to centralized acp-gateway
// while preserving sortie-stdio/2 `.sortie` file synchronization and
// seamlessly replaying buffered handshake/prompt state onto the in-sandbox
// fallback agent when acp-gateway signals quota/auth fallback.
package main

import (
	"context"
	"os"
	"os/signal"
	"syscall"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	os.Exit(runMain(ctx, os.Args[1:], os.Getenv, os.Stdin, os.Stdout, os.Stderr))
}
