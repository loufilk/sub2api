package httputil

import (
	"context"
	"sync/atomic"
)

type bufferedSSECompletionKey struct{}

// WithBufferedSSECompletion lets the application confirm a verified terminal
// event to the transport. HTTP 200 alone never means a stream is complete.
func WithBufferedSSECompletion(ctx context.Context) (context.Context, *atomic.Bool) {
	done := new(atomic.Bool)
	return context.WithValue(ctx, bufferedSSECompletionKey{}, done), done
}

func BufferedSSECompletion(ctx context.Context) *atomic.Bool {
	done, _ := ctx.Value(bufferedSSECompletionKey{}).(*atomic.Bool)
	return done
}
