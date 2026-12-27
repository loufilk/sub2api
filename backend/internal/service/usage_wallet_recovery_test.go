//go:build unit

package service

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

type pagedWalletJournal struct {
	walletJournalStub
	limits  []int
	writes  [][]WalletMutation
	batches [][]*WalletReplay
	mu      sync.Mutex
	failACK bool
	onClaim func()
	onBatch func([]*WalletReplay)
}

func (s *pagedWalletJournal) ClaimWalletBatch(_ context.Context, limit int) ([]WalletTicket, error) {
	if len(s.limits) != len(s.writes) {
		return nil, errors.New("claim before ack")
	}
	s.limits = append(s.limits, limit)
	n := min(limit, len(s.due))
	out := s.due[:n]
	s.due = s.due[n:]
	if s.onClaim != nil {
		s.onClaim()
	}
	return out, nil
}
func (s *pagedWalletJournal) ApplyWalletReplays(_ context.Context, calls []*WalletReplay) {
	s.mu.Lock()
	s.batches = append(s.batches, calls)
	s.mu.Unlock()
	if s.onBatch != nil {
		s.onBatch(calls)
		return
	}
	for _, c := range calls {
		c.Receipt = &UsageBillingRecovery{Settled: true}
	}
}
func (s *pagedWalletJournal) PersistWalletBatch(_ context.Context, ops []WalletMutation) ([]WalletMutationResult, error) {
	s.writes = append(s.writes, ops)
	if s.failACK {
		return nil, errors.New("ack unavailable")
	}
	out := make([]WalletMutationResult, len(ops))
	for i, v := range ops {
		out[i] = WalletMutationResult{ID: v.ID, Changed: true}
	}
	return out, nil
}
func recoveryFixture(t *testing.T, n int) (*usageOutbox, *pagedWalletJournal) {
	t.Helper()
	j := &pagedWalletJournal{}
	for i := range n {
		c, u := outboxInput()
		c.RequestID = fmt.Sprintf("batch-ticket-%d", i)
		u.RequestID = c.RequestID
		c.UserID += int64(i % 2)
		u.UserID = c.UserID
		c.Normalize()
		raw, err := json.Marshal(newWalletEnvelope(&c, &u))
		require.NoError(t, err)
		j.due = append(j.due, WalletTicket{ID: int64(i + 1), RequestID: c.RequestID, APIKeyID: c.APIKeyID, Fingerprint: c.RequestFingerprint, Payload: raw, CreatedMS: time.Now().UnixMilli()})
	}
	o, err := openWalletJournal(j)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, o.close()) })
	return o, j
}

func TestWalletRecoveryPagesByOwnerAndACK(t *testing.T) {
	o, j := recoveryFixture(t, 133)
	o.recoverPostgres(t.Context(), nil, nil)
	require.Equal(t, []int{32, 32, 32, 32}, j.limits)
	require.Len(t, j.due, 5)
	require.Len(t, j.writes, 4)
	require.Len(t, j.batches, 8)
	for _, b := range j.batches {
		require.Len(t, b, 16)
		for _, c := range b {
			require.Equal(t, b[0].Event.Command.UserID, c.Event.Command.UserID)
			require.True(t, c.Event.Usage.SLAExcluded)
		}
	}
	for page, writes := range j.writes {
		require.Len(t, writes, 32)
		for i, w := range writes {
			require.EqualValues(t, page*32+i+1, w.ID)
			require.Equal(t, outboxDone, w.State)
		}
	}
	require.EqualValues(t, 128, o.stats().Recovered)
	require.EqualValues(t, 128, o.stats().Claimed)
	require.EqualValues(t, 4, o.stats().RecoveryPages)
	require.EqualValues(t, 5, o.stats().Pending)
}

func TestWalletRecoveryPartialFailuresAndCacheOnly(t *testing.T) {
	o, j := recoveryFixture(t, 10)
	j.due[0].State = outboxCacheOnly
	j.due[1].Fingerprint = "broken"
	j.due[2].Attempts = outboxMaxAttempts
	j.onBatch = func(b []*WalletReplay) {
		for _, c := range b {
			switch c.Event.Command.RequestID {
			case "batch-ticket-3":
				c.Err = ErrUsageBillingRequestConflict
			case "batch-ticket-4":
				c.Err = BillingCommitFailure(errors.New("lost"), false)
			case "batch-ticket-5":
				c.Err = BillingCommitFailure(errors.New("confirmed"), true)
			case "batch-ticket-6":
				c.Receipt = &UsageBillingRecovery{Settled: false}
			default:
				c.Receipt = &UsageBillingRecovery{Settled: true}
			}
		}
	}
	o.recoverPostgres(t.Context(), nil, nil)
	require.Len(t, j.writes, 1)
	want := []int{outboxDone, outboxBlocked, outboxBlocked, outboxBlocked, outboxPending, outboxDone, outboxBlocked, outboxDone, outboxDone, outboxDone}
	require.Len(t, j.writes[0], len(want))
	for i, w := range j.writes[0] {
		require.Equal(t, want[i], w.State)
	}
	require.Len(t, j.batches, 2)
	require.Equal(t, 7, len(j.batches[0])+len(j.batches[1]))
	require.EqualValues(t, 4, o.stats().Blocked)
	require.EqualValues(t, 1, o.stats().Pending)
	require.EqualValues(t, 1, o.stats().RetryErrors)
}

func TestWalletRecoveryLeasesAndDeadlines(t *testing.T) {
	t.Run("failed ack stops further claims", func(t *testing.T) {
		o, j := recoveryFixture(t, 100)
		j.failACK = true
		o.recoverPostgres(t.Context(), nil, nil)
		require.Len(t, j.limits, 1)
		require.EqualValues(t, 32, o.stats().AckErrors)
		require.EqualValues(t, 100, o.stats().Pending)
		require.Zero(t, o.stats().Recovered)
	})
	t.Run("cancel after claim preserves unstarted leases", func(t *testing.T) {
		o, j := recoveryFixture(t, 60)
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		j.onClaim = cancel
		o.recoverPostgres(ctx, nil, nil)
		require.Len(t, j.limits, 1)
		require.Empty(t, j.writes)
		require.Empty(t, j.batches)
		require.EqualValues(t, 60, o.stats().Pending)
	})
	t.Run("small budget", func(t *testing.T) {
		o, j := recoveryFixture(t, 20)
		ctx, cancel := context.WithTimeout(t.Context(), 1500*time.Millisecond)
		defer cancel()
		o.recoverPostgres(ctx, nil, nil)
		require.Equal(t, []int{16, 16}, j.limits)
		require.EqualValues(t, 20, o.stats().Recovered)
	})
	t.Run("reserve ack time", func(t *testing.T) {
		o, j := recoveryFixture(t, 20)
		ctx, cancel := context.WithTimeout(t.Context(), 200*time.Millisecond)
		defer cancel()
		o.recoverPostgres(ctx, nil, nil)
		require.Empty(t, j.limits)
	})
}

type alwaysFailWalletAuth struct {
	APIKeyAuthCacheInvalidator
	calls atomic.Int64
}

func (a *alwaysFailWalletAuth) InvalidateAuthCacheByUserIDChecked(context.Context, int64) error {
	a.calls.Add(1)
	return errors.New("cache offline")
}

func TestWalletRecoveryFailedCacheNeverReapplies(t *testing.T) {
	o, j := recoveryFixture(t, 4)
	for i := range j.due {
		j.due[i].State = outboxCacheOnly
		var e outboxEnvelope
		require.NoError(t, json.Unmarshal(j.due[i].Payload, &e))
		e.Command.APIKeyQuotaCost = 1
		var err error
		j.due[i].Payload, err = json.Marshal(e)
		require.NoError(t, err)
	}
	auth := &alwaysFailWalletAuth{}
	o.recoverPostgres(t.Context(), nil, auth)
	require.Empty(t, j.batches)
	require.EqualValues(t, 4, auth.calls.Load())
	require.Len(t, j.writes, 1)
	for _, w := range j.writes[0] {
		require.Equal(t, outboxCacheOnly, w.State)
	}
}
