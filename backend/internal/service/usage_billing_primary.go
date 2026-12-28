package service

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/config"
)

// WalletJournal is a transient PostgreSQL inbox, separate from the legacy
// usage_billing_events consumer. The latter has different lease, cache and
// balance semantics. All money still goes through UsageSettlementRepository.
type WalletJournal interface {
	UsageSettlementRepository
	PersistWalletBatch(context.Context, []WalletMutation) ([]WalletMutationResult, error)
	ClaimWalletBatch(context.Context, int) ([]WalletTicket, error)
	WalletBacklog(context.Context) (pending, blocked int64, err error)
	Close() error
}

type WalletJournalProvider interface {
	OpenWalletJournal(*config.Config) (WalletJournal, error)
}

// A nil Insert denotes a state change for exactly one immutable ticket ID.
// State uses 0=pending, 1=cache only, 2=manual review, -1=remove.
type WalletMutation struct {
	Insert *WalletTicket
	ID     int64
	State  int
	DueMS  int64
}

type WalletMutationResult struct {
	ID      int64
	Changed bool
	Err     error
}

type WalletTicket struct {
	ID              int64
	State, Attempts int
	CreatedMS       int64
	RequestID       string
	APIKeyID        int64
	Fingerprint     string
	Payload         []byte
}

var currentWalletJournal atomic.Pointer[usageOutbox]

func openWalletJournal(store WalletJournal) (*usageOutbox, error) {
	o := &usageOutbox{pg: store}
	ctx, cancel := context.WithTimeout(context.Background(), outboxWriteTimeout)
	defer cancel()
	if err := o.refresh(ctx); err != nil {
		_ = store.Close()
		return nil, fmt.Errorf("check PostgreSQL wallet journal: %w", err)
	}
	o.startWriter()
	return o, nil
}

func (o *usageOutbox) commitPostgres(ctx context.Context, batch []*outboxWrite) error {
	ops := make([]WalletMutation, len(batch))
	for i, x := range batch {
		ops[i] = WalletMutation{ID: x.id, State: x.state, DueMS: x.due}
		if t := x.insert; t != nil {
			ops[i].Insert = &WalletTicket{RequestID: t.request, APIKeyID: t.apiKey, Fingerprint: t.fingerprint, Payload: t.payload, CreatedMS: t.created}
		}
	}
	results, err := o.pg.PersistWalletBatch(ctx, ops)
	if err != nil {
		return err
	}
	if len(results) != len(batch) {
		return errors.New("wallet journal result count mismatch")
	}
	for i, result := range results {
		x := batch[i]
		x.id, x.changed, x.err = result.ID, result.Changed, result.Err
		if !x.changed {
			continue
		}
		if x.insert != nil {
			o.staged.Add(1)
			o.pending.Add(1)
		} else if x.state == outboxDone || x.state == outboxBlocked {
			o.pending.Add(-1)
			if x.state == outboxBlocked {
				o.blocked.Add(1)
			}
		}
	}
	return nil
}

// WalletReplay is owned by the recovery worker until the synchronous call
// returns. Only validated, pending tickets for one user enter this interface.
type WalletReplay struct {
	Event   *UsageBillingEvent
	Receipt *UsageBillingRecovery
	Err     error
}

type walletReplayBatcher interface {
	ApplyWalletReplays(context.Context, []*WalletReplay)
}

const walletRecoveryPage = 32

// Limit leases to one page. Complete its durable ACK before claiming more.
// A failed ACK or an abandoned claim remains protected by the existing lease.
func (o *usageOutbox) recoverPostgres(ctx context.Context, cache *BillingCacheService, auth APIKeyAuthCacheInvalidator) {
	parallelism := 8
	if limited, ok := o.pg.(interface{ RecoveryParallelism() int }); ok {
		parallelism = max(1, min(parallelism, limited.RecoveryParallelism()))
	}
	for claimed := 0; claimed < outboxBatchLimit && ctx.Err() == nil; {
		limit := min(walletRecoveryPage, outboxBatchLimit-claimed)
		if deadline, ok := ctx.Deadline(); ok {
			remaining := time.Until(deadline)
			if remaining < 500*time.Millisecond {
				return
			}
			if remaining < 2*time.Second {
				limit = min(limit, 16)
			}
		}
		tickets, err := o.pg.ClaimWalletBatch(ctx, limit)
		if err != nil {
			if ctx.Err() == nil {
				o.storageError(err)
			}
			return
		}
		if len(tickets) == 0 {
			return
		}
		claimed += len(tickets)
		o.recovery.pages.Add(1)
		o.recovery.claimed.Add(uint64(len(tickets)))
		if !o.recoverWalletPage(ctx, tickets, parallelism, cache, auth) || len(tickets) < limit {
			return
		}
	}
}

// Share the same eligibility, receipt and cache-only state machine as the
// SQLite fallback. Batch-capable repositories join the live per-wallet lane.
func (o *usageOutbox) recoverWalletPage(ctx context.Context, tickets []WalletTicket, parallelism int, cache *BillingCacheService, auth APIKeyAuthCacheInvalidator) bool {
	type work struct {
		ticket   outboxTicket
		envelope *outboxEnvelope
		call     WalletReplay
	}
	page := make([]work, len(tickets))
	changes := make([]*outboxWrite, len(tickets))
	batches := make([][]*WalletReplay, 0, len(tickets))
	byUser := make(map[int64]int)
	batcher, canBatch := o.pg.(walletReplayBatcher)
	for i, t := range tickets {
		w := &page[i]
		w.ticket = outboxTicket{id: t.ID, state: t.State, attempts: t.Attempts, created: t.CreatedMS, request: t.RequestID, apiKey: t.APIKeyID, fingerprint: t.Fingerprint, payload: t.Payload}
		w.envelope = decodeWalletTicket(w.ticket)
		if w.envelope == nil {
			o.settledReceipts.Delete(t.ID)
			changes[i] = outboxTransition(t.ID, outboxBlocked, 0)
			continue
		}
		if t.State == outboxCacheOnly {
			continue
		}
		w.call.Event = &w.envelope.UsageBillingEvent
		user := w.call.Event.Command.UserID
		idx, found := byUser[user]
		if !found || !canBatch {
			idx = len(batches)
			byUser[user] = idx
			batches = append(batches, nil)
		}
		batches[idx] = append(batches[idx], &w.call)
	}
	runWalletWork(parallelism, len(batches), func(i int) {
		calls := batches[i]
		if ctx.Err() != nil {
			// Never release or increment an unstarted lease without an owner token.
			for _, c := range calls {
				c.Event = nil
			}
			return
		}
		if canBatch && len(calls) > 1 {
			batcher.ApplyWalletReplays(ctx, calls)
			return
		}
		c := calls[0]
		c.Receipt, c.Err = o.pg.ApplyUsage(ctx, &c.Event.Command, &c.Event.Usage)
	})
	runWalletWork(parallelism, len(page), func(i int) {
		w := &page[i]
		if changes[i] != nil {
			return
		}
		if w.call.Event == nil && (w.ticket.state == outboxPending || ctx.Err() != nil) {
			return
		}
		changes[i] = o.completeWalletReplay(ctx, w.ticket, w.envelope, w.call.Receipt, w.call.Err, o.pg, cache, auth)
	})
	ready := changes[:0]
	for _, x := range changes {
		if x != nil {
			ready = append(ready, x)
		}
	}
	return o.finishReplays(ready)
}

func runWalletWork(parallelism, count int, f func(int)) {
	var next atomic.Int64
	var workers sync.WaitGroup
	for range min(parallelism, count) {
		workers.Go(func() {
			for {
				i := int(next.Add(1)) - 1
				if i >= count {
					return
				}
				f(i)
			}
		})
	}
	workers.Wait()
}
