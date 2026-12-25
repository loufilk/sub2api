//go:build unit

package serverless

import (
	"context"
	"errors"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

type slowConfigStore struct {
	memoryStore
	calls   atomic.Int32
	started chan struct{}
	resume  chan struct{}
}

func (s *slowConfigStore) Load(ctx context.Context) (Config, error) {
	if s.calls.Add(1) == 2 {
		close(s.started)
		select {
		case <-s.resume:
			return Config{}, errors.New("load failure")
		case <-ctx.Done():
			return Config{}, ctx.Err()
		}
	}
	return s.memoryStore.Load(ctx)
}

func TestConfigRefreshStandaloneDoesNotBlockOrBypassBindings(t *testing.T) {
	for _, bound := range []bool{false, true} {
		store := &slowConfigStore{started: make(chan struct{}), resume: make(chan struct{})}
		store.config.Established = bound
		m, err := New(Runtime{}, nil, store)
		require.NoError(t, err)
		cfg, err := m.Config(t.Context())
		require.NoError(t, err)
		require.Equal(t, bound, cfg.Established)
		m.mu.Lock()
		m.expires = time.Time{}
		m.mu.Unlock()
		ctx, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
		_, err = m.Config(ctx)
		cancel()
		if bound {
			require.ErrorIs(t, err, context.DeadlineExceeded)
		} else {
			require.NoError(t, err)
		}
		<-store.started
		m.mu.Lock()
		wait := m.refreshing
		m.mu.Unlock()
		close(store.resume)
		<-wait
		_, err = m.Config(t.Context())
		if bound {
			require.Error(t, err)
		} else {
			require.NoError(t, err)
		}
		require.EqualValues(t, 2, store.calls.Load())
		m.Stop()
	}
}

func TestConfigSaveWinsInFlightRefresh(t *testing.T) {
	store := &slowConfigStore{started: make(chan struct{}), resume: make(chan struct{})}
	m, err := New(Runtime{Secret: strings.Repeat("s", 32)}, cacheFor(t), store)
	require.NoError(t, err)
	defer m.Stop()
	_, err = m.Config(t.Context())
	require.NoError(t, err)
	m.mu.Lock()
	m.expires = time.Time{}
	m.mu.Unlock()
	done := make(chan error, 1)
	go func() {
		cfg, err := m.Config(t.Context())
		if err == nil && !cfg.Enabled {
			err = errors.New("observed old config")
		}
		done <- err
	}()
	<-store.started
	require.NoError(t, m.Save(t.Context(), routeConfig("http://127.0.0.1:8080")))
	close(store.resume)
	require.NoError(t, <-done)
}
