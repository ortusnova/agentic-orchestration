package broker

import (
	"context"
	"errors"
	"sync"
	"testing"

	"github.com/ortusnova/agentic-orchestration/acp-broker/internal/transcript"
)

// flaky is a transcript store whose next Append fails once.
type flaky struct {
	t     *testing.T
	Store transcript.Store
	mu    sync.Mutex
	fails int
}

func (f *flaky) SaveMetadata(ctx context.Context, meta transcript.Metadata) error {
	return f.Store.SaveMetadata(ctx, meta)
}

func (f *flaky) Append(ctx context.Context, ws, id string, events ...transcript.Event) error {
	f.mu.Lock()
	if f.fails == 0 {
		f.fails++
		f.mu.Unlock()
		return errors.New("store is briefly unavailable")
	}
	f.mu.Unlock()
	return f.Store.Append(ctx, ws, id, events...)
}

func (f *flaky) Load(ctx context.Context, ws, id string) (transcript.Session, error) {
	return f.Store.Load(ctx, ws, id)
}

func (f *flaky) ListByWorkstream(ctx context.Context, ws string) ([]transcript.Metadata, error) {
	return f.Store.ListByWorkstream(ctx, ws)
}
