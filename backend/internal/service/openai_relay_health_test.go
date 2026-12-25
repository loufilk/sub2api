//go:build unit

package service

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/config"
	"github.com/stretchr/testify/require"
)

func TestRelayHTTP2IsolationAndProbe(t *testing.T) {
	svc := &OpenAIGatewayService{}
	a := &Account{ID: 388, Platform: PlatformGateway, Type: AccountTypeGateway}
	peer := &Account{ID: 389, Platform: PlatformGateway, Type: AccountTypeGateway}
	key, _ := relayKey(a, "astra")
	health := &svc.relayHealth
	settings := resolveOpenAIProxyStreamCircuitSettings(svc)
	now := time.Now()
	old, _ := health.begin(key, now)
	// Multiplexed losses from one connection count as one incident.
	for range 8 {
		active, probe := health.begin(key, now)
		require.Same(t, old, active)
		require.False(t, probe)
	}
	for range 8 {
		health.finish(key, old, false, settings, nil, upstreamResponseFailure("Upstream HTTP/2 stream failed"), now)
	}
	require.Equal(t, 1, old.incidents)
	require.False(t, health.unavailable(peer, "astra", now))
	require.False(t, health.unavailable(a, "sol", now))
	now = now.Add(11 * time.Second)
	state, probe := health.begin(key, now)
	require.NotNil(t, state)
	require.False(t, probe)
	failure := newOpenAIUpstreamStreamReadError(errors.New("stream error: stream ID 7; INTERNAL_ERROR; received from peer"))
	health.finish(key, state, probe, settings, nil, failure, now)
	require.True(t, health.unavailable(a, "astra", now))
	require.True(t, svc.isOpenAIAccountRequestRuntimeBlocked(a, "astra", false))
	health.finish(key, old, false, settings, &OpenAIForwardResult{}, nil, now)
	require.True(t, health.unavailable(a, "astra", now))
	now = now.Add(16 * time.Second)
	var granted atomic.Int32
	var group sync.WaitGroup
	for range 32 {
		group.Go(func() {
			if lease, isProbe := health.begin(key, now); lease != nil && isProbe {
				granted.Add(1)
			}
		})
	}
	group.Wait()
	require.EqualValues(t, 1, granted.Load())
	health.finish(key, state, true, settings, nil, context.Canceled, now)
	probeState, isProbe := health.begin(key, now)
	require.True(t, isProbe)
	health.finish(key, probeState, true, settings, nil, failure, now)
	require.True(t, health.unavailable(a, "astra", now.Add(20*time.Second)))
	now = now.Add(31 * time.Second)
	probeState, isProbe = health.begin(key, now)
	require.True(t, isProbe)
	health.finish(key, probeState, true, settings, &OpenAIForwardResult{}, nil, now)
	require.False(t, health.unavailable(a, "astra", now))
}

func TestRelayHTTP2NoReplayOrFalsePenalty(t *testing.T) {
	svc := &OpenAIGatewayService{cfg: &config.Config{}}
	svc.cfg.Gateway.OpenAIProxyStreamCircuit.FailureThreshold = 1
	key := &APIKey{ID: 8, UserID: 5}
	a := &Account{ID: 4, Platform: PlatformGateway, Type: AccountTypeGateway}
	var calls int
	send := func(err error) error {
		_, ret := svc.ForwardWithWalletIntent(t.Context(), key, nil, a, "sol", time.Time{}, func() (*OpenAIForwardResult, error) {
			calls++
			return &OpenAIForwardResult{}, err
		})
		return ret
	}
	for _, ignored := range []error{context.Canceled, context.DeadlineExceeded, denyOpenAITurn("account_ineligible"), errors.New("Upstream HTTP/2 stream failed"), errors.New("untrusted error: stream error: stream ID 2; CANCEL; received from peer")} {
		require.ErrorIs(t, send(ignored), ignored)
	}
	require.Equal(t, 5, calls)
	failure := upstreamResponseFailure("Upstream HTTP/2 stream failed")
	require.ErrorIs(t, send(failure), failure)
	require.False(t, IsOpenAIInitialAdmissionRejection(failure))
	require.Equal(t, 6, calls)
	require.True(t, IsOpenAIInitialAdmissionRejection(send(nil)))
	require.Equal(t, 6, calls)
}

func TestRelaySlowFirstOutputLimitsConcurrentAttempts(t *testing.T) {
	a := &Account{ID: 8, Type: AccountTypeGateway}
	k, _ := relayKey(a, "sol")
	now := time.Now()
	health := &relayHealth{}
	slow := 31000
	for range 4 {
		state, probe := health.begin(k, now)
		health.finish(k, state, probe, resolveOpenAIProxyStreamCircuitSettings(nil), &OpenAIForwardResult{FirstTokenMs: &slow}, nil, now)
	}
	state, _ := health.begin(k, now)
	require.NotNil(t, state)
	require.True(t, health.unavailable(a, k.model, now))
	require.False(t, health.unavailable(a, k.model, now.Add(11*time.Second)))
}
