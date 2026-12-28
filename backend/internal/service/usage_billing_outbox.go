package service

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/config"
	"github.com/Wei-Shaw/sub2api/internal/pkg/logger"
	_ "modernc.org/sqlite"
)

// The primary journal is in PostgreSQL. Only a failed durable intake falls
// back to the independent SQLite file. Entries contain no request bodies,
// authentication material or relation objects.
type usageOutbox struct {
	// Cache-only retries never reapply money. Keep only quota decisions, keyed
	// by the immutable journal ticket, until completion or quarantine.
	settledReceipts sync.Map // ticket ID -> *outboxReceipt
	// Kept on the primary so its lifetime follows the recovery worker.
	reserve                                       *usageOutbox
	intakePausedUntil                             atomic.Int64
	intentFailures                                atomic.Uint64
	pg                                            WalletJournal
	fallbacks                                     atomic.Uint64
	writer                                        outboxWriter
	recovery                                      walletRecoveryMetrics
	db                                            *sql.DB
	staged, recovered, storageErrors, retryErrors atomic.Uint64
	pending, blocked                              atomic.Int64
}

const (
	outboxPending = iota
	outboxCacheOnly
	outboxBlocked
)

const outboxDone = -1

const (
	outboxWriteTimeout = 2 * time.Second
	outboxMaxAge       = 24 * time.Hour
	outboxMaxAttempts  = 24
)

var currentUsageOutbox atomic.Pointer[usageOutbox]

type UsageOutboxStats struct {
	SQL               *WalletSQLStats      `json:"sql,omitempty"`
	Queue             *WalletQueueSnapshot `json:"queue,omitempty"`
	RecoveryPages     uint64               `json:"recovery_pages"`
	Claimed           uint64               `json:"claimed"`
	IntakeErrors      uint64               `json:"intake_errors"`
	AckErrors         uint64               `json:"ack_errors"`
	HandoffNS         int64                `json:"handoff_ns"`
	CollectNS         int64                `json:"collect_ns"`
	CompletionNS      int64                `json:"completion_ns"`
	Fallbacks         uint64               `json:"fallbacks"`
	WriteTransactions uint64               `json:"write_transactions"`
	WriteOperations   uint64               `json:"write_operations"`
	MaxBatchSize      uint64               `json:"max_batch_size"`
	Enabled           bool                 `json:"enabled"`
	Pending           int64                `json:"pending"`
	Blocked           int64                `json:"blocked"`
	Staged            uint64               `json:"staged"`
	Recovered         uint64               `json:"recovered"`
	StorageErrors     uint64               `json:"storage_errors"`
	RetryErrors       uint64               `json:"retry_errors"`
}

func (o *usageOutbox) stats() UsageOutboxStats {
	if o == nil {
		return UsageOutboxStats{}
	}
	var sqlStats *WalletSQLStats
	if s, ok := o.pg.(interface{ WalletSQLStats() WalletSQLStats }); ok {
		snapshot := s.WalletSQLStats()
		sqlStats = &snapshot
	}
	return UsageOutboxStats{
		SQL: sqlStats, Queue: o.recovery.last.Load(),
		RecoveryPages: o.recovery.pages.Load(), Claimed: o.recovery.claimed.Load(),
		IntakeErrors: o.writer.intakeErrors.Load(), AckErrors: o.writer.ackErrors.Load() + o.recovery.failures.Load(),
		HandoffNS: o.writer.handoff.Load(), CollectNS: o.writer.collect.Load(), CompletionNS: o.writer.completion.Load(),
		Fallbacks: o.fallbacks.Load(),
		Enabled:   true, Pending: o.pending.Load(), Blocked: o.blocked.Load(), Staged: o.staged.Load(),
		Recovered: o.recovered.Load(), StorageErrors: o.storageErrors.Load(), RetryErrors: o.retryErrors.Load(),
		WriteTransactions: o.writer.transactions.Load(), WriteOperations: o.writer.operations.Load(), MaxBatchSize: o.writer.largest.Load(),
	}
}

// Use a persistent local volume per deployment. Two processes may share it
// during graceful replacement. Different database targets use distinct files.
func usageOutboxDir(dir string) string {
	if dir == "" {
		dir = strings.TrimSpace(os.Getenv("DATA_DIR"))
		if dir == "" {
			dir = "./data"
			if info, err := os.Stat("/app/data"); err == nil && info.IsDir() {
				dir = "/app/data"
			}
		}
		dir = filepath.Join(dir, "billing-outbox")
	}
	return dir
}

func openUsageOutbox(dir string, target config.DatabaseConfig) (*usageOutbox, error) {
	dir, err := filepath.Abs(usageOutboxDir(dir))
	if err != nil {
		return nil, err
	}
	if err = os.MkdirAll(dir, 0700); err != nil {
		return nil, err
	}
	scope := sha256.Sum256([]byte(fmt.Sprintf("%s\n%d\n%s", target.Host, target.Port, target.DBName)))
	path := filepath.Join(dir, fmt.Sprintf("usage-%x.sqlite", scope[:12]))
	file, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE, 0600)
	if err != nil {
		return nil, err
	}
	if err = file.Close(); err != nil {
		return nil, err
	}
	db, err := sql.Open("sqlite", filepath.ToSlash(path)+"?_pragma=busy_timeout(1000)&_pragma=journal_mode(WAL)&_pragma=synchronous(FULL)")
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(1)
	db.SetMaxIdleConns(1)
	o := &usageOutbox{db: db}
	if err = o.init(); err != nil {
		_ = db.Close()
		return nil, err
	}
	o.startWriter()
	return o, nil
}

func (o *usageOutbox) init() error {
	_, err := o.db.Exec(`
CREATE TABLE IF NOT EXISTS usage_outbox (
 id INTEGER PRIMARY KEY AUTOINCREMENT,
 request_id TEXT NOT NULL, api_key_id INTEGER NOT NULL,
 fingerprint TEXT NOT NULL, payload BLOB NOT NULL,
 created_ms INTEGER NOT NULL, due_ms INTEGER NOT NULL,
 state INTEGER NOT NULL DEFAULT 0, attempts INTEGER NOT NULL DEFAULT 0,
 UNIQUE(request_id,api_key_id)
);
CREATE INDEX IF NOT EXISTS usage_outbox_due ON usage_outbox(due_ms,id) WHERE state IN (0,1);`)
	if err != nil {
		return err
	}
	return o.refresh(context.Background())
}

func (o *usageOutbox) refresh(ctx context.Context) error {
	var pending, blocked int64
	var err error
	if o.pg != nil {
		pending, blocked, err = o.pg.WalletBacklog(ctx)
	} else {
		err = o.db.QueryRowContext(ctx, "SELECT count(*) FILTER (WHERE state IN (0,1)), count(*) FILTER (WHERE state=2) FROM usage_outbox").Scan(&pending, &blocked)
	}
	if err != nil {
		return err
	}
	o.pending.Store(pending)
	o.blocked.Store(blocked)
	return nil
}

// Keep lease-backed payments, subscriptions, media and agents on their
// dedicated settlement paths. Never invent a charge for missing usage.
func ordinaryWalletUsage(c *UsageBillingCommand, u *UsageLog) bool {
	return c != nil && u != nil && c.TeamID == nil && c.FundingLeaseID == "" && c.SubscriptionID == nil && c.SubscriptionCost == 0 &&
		c.AgentPricing == nil && u.AgentPricing == nil && c.BillingType == BillingTypeBalance && c.BalanceCost > 0 &&
		c.QuotedActualCost != nil && c.ImageCount == 0 && c.MediaType == "" && u.ImageCount == 0 && u.VideoCount == 0 && u.MediaType == nil &&
		(u.BillingMode == nil || *u.BillingMode == string(BillingModeToken))
}

type outboxEnvelope struct {
	UsageBillingEvent
	SLAExcluded bool
}

func newWalletEnvelope(cmd *UsageBillingCommand, usage *UsageLog) outboxEnvelope {
	e := outboxEnvelope{UsageBillingEvent: UsageBillingEvent{Version: 1, Command: *cmd, Usage: *usage}, SLAExcluded: usage.SLAExcluded}
	u := &e.Usage
	u.User, u.APIKey, u.Account, u.Group, u.Subscription = nil, nil, nil, nil, nil
	u.UserAgent, u.IPAddress, u.SessionID = nil, nil, nil
	if u.CreatedAt.IsZero() {
		u.CreatedAt = time.Now().UTC()
	}
	return e
}

func (e *outboxEnvelope) matches(id string, keyID int64, fp string) bool {
	c, u := &e.Command, &e.Usage
	return e.Version == 1 && id != "" && keyID > 0 && fp != "" &&
		c.RequestID == id && c.APIKeyID == keyID && c.RequestFingerprint == fp &&
		u.RequestID == id && u.APIKeyID == keyID && u.UserID > 0 && u.UserID == c.UserID && u.AccountID > 0 && u.AccountID == c.AccountID &&
		u.User == nil && u.APIKey == nil && u.Account == nil && u.Group == nil && u.Subscription == nil &&
		!u.CreatedAt.IsZero() && ordinaryWalletUsage(c, u) && QuantizeUsageBillingAmount(u.ActualCost) == c.BalanceCost
}

// A ticket is scoped to one insertion, not just the request ID. A late ACK
// cannot remove a newer delivery of the same idempotency key.
type outboxTicket struct {
	id          int64
	state       int
	attempts    int
	created     int64
	request     string
	apiKey      int64
	fingerprint string
	payload     []byte
}

func (o *usageOutbox) stage(parent context.Context, c *UsageBillingCommand, u *UsageLog) (int64, error) {
	c.Normalize()
	e := newWalletEnvelope(c, u)
	if !e.matches(c.RequestID, c.APIKeyID, c.RequestFingerprint) {
		return 0, ErrUsageBillingRequestConflict
	}
	raw, err := json.Marshal(e)
	if err != nil {
		return 0, err
	}
	now := time.Now()
	x := &outboxWrite{
		insert: &outboxTicket{request: c.RequestID, apiKey: c.APIKeyID, fingerprint: c.RequestFingerprint, payload: raw, created: now.UnixMilli()},
		due:    now.Add(time.Minute).UnixMilli(),
	}
	if err := o.write(x); err != nil {
		return 0, err
	}
	return x.id, nil
}

func (o *usageOutbox) storageError(err error) {
	if n := o.storageErrors.Add(1); n == 1 || n%100 == 0 {
		source := "sqlite"
		if o.pg != nil {
			source = "postgres"
		}
		logger.LegacyPrintf("usage_billing.outbox", "durable storage unavailable (errors=%d, type=%T, store=%s)", n, err, source)
	}
}

func outboxTransition(id int64, state int, delay time.Duration) *outboxWrite {
	return &outboxWrite{id: id, state: state, due: time.Now().Add(delay).UnixMilli()}
}

func (o *usageOutbox) update(id int64, state int, delay time.Duration) bool {
	x := outboxTransition(id, state, delay)
	if err := o.write(x); err != nil {
		o.storageError(err)
		return false
	}
	return x.changed
}

// Old and new workers may briefly overlap during a graceful reload. Claim
// only due work; if the owner stops mid-batch a new process can resume it.
// The PostgreSQL request key remains the final at-most-once authority.
func (o *usageOutbox) claimBatch(ctx context.Context, tickets []outboxTicket) ([]outboxTicket, error) {
	if len(tickets) == 0 {
		return nil, nil
	}
	tx, err := o.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	stmt, err := tx.PrepareContext(ctx, "UPDATE usage_outbox SET due_ms=? WHERE id=? AND state=? AND attempts=? AND due_ms<=?")
	if err != nil {
		return nil, err
	}
	now := time.Now()
	claimed := make([]outboxTicket, 0, len(tickets))
	for _, t := range tickets {
		res, err := stmt.ExecContext(ctx, now.Add(30*time.Second).UnixMilli(), t.id, t.state, t.attempts, now.UnixMilli())
		if err != nil {
			return nil, err
		}
		n, err := res.RowsAffected()
		if err != nil {
			return nil, err
		}
		if n == 1 {
			claimed = append(claimed, t)
		}
	}
	if err := tx.Commit(); err != nil {
		return nil, err
	}
	return claimed, nil
}

// A validated ordinary quote is journaled BEFORE entering the settlement
// transaction. Once a durable owner exists we never create a second journal
// for a payment failure. A lost intake COMMIT can leave two recovery tickets;
// the primary request key and fingerprint remain authoritative in both cases.
func (r *upstreamUsageBillingLanes) ApplyUsage(ctx context.Context, cmd *UsageBillingCommand, u *UsageLog) (*UsageBillingRecovery, error) {
	if !ordinaryWalletUsage(cmd, u) || (r.primary == nil && r.outbox == nil) {
		return r.UsageSettlementRepository.ApplyUsage(ctx, cmd, u)
	}
	var storageErr error
	if pg := r.primary; pg != nil {
		id, err := pg.stage(ctx, cmd, u)
		if err == nil {
			ackWalletIntent(ctx, cmd)
			return settleJournalTicket(ctx, pg.pg, pg, id, cmd, u)
		}
		if isTicketConflict(err) {
			return nil, AtBillingStage(BillingStageOutbox, err)
		}
		pg.storageError(err)
		storageErr = err
	}
	if local := r.outbox; local != nil {
		id, err := local.stage(ctx, cmd, u)
		if err == nil {
			ackWalletIntent(ctx, cmd)
			if r.primary != nil {
				r.primary.fallbacks.Add(1)
			}
			return settleJournalTicket(ctx, r.UsageSettlementRepository, local, id, cmd, u)
		}
		if isTicketConflict(err) {
			return nil, AtBillingStage(BillingStageOutbox, err)
		}
		local.storageError(err)
		storageErr = errors.Join(storageErr, err)
	}
	// Preserve the priced command on a separate writer before attempting
	// the last direct transaction. A timeout may still have committed either
	// prior ticket. All replays use the original key and fingerprint.
	if r.primary != nil && r.primary.reserve != nil {
		reserve := r.primary.reserve
		reserve.pauseIntake()
		id, err := reserve.stage(ctx, cmd, u)
		if err == nil {
			ackWalletIntent(ctx, cmd)
			reserve.fallbacks.Add(1)
			return settleJournalTicket(ctx, r.UsageSettlementRepository, reserve, id, cmd, u)
		}
		if isTicketConflict(err) {
			return nil, AtBillingStage(BillingStageOutbox, err)
		}
		reserve.storageError(err)
		storageErr = errors.Join(storageErr, err)
	}
	// Even if all journals failed, try the original atomic transaction.
	// A double failure remains visible; never manufacture a successful receipt.
	rec, err := r.UsageSettlementRepository.ApplyUsage(ctx, cmd, u)
	if BillingReceiptConfirmed(err) || (err == nil && rec != nil && rec.Settled) {
		ackWalletIntent(ctx, cmd)
	} else {
		recordUnownedBill(ctx, cmd, u)
		if err == nil {
			err = ErrUsageBillingOutcomeUnknown
		}
	}
	if err != nil {
		return nil, errors.Join(err, AtBillingStage(BillingStageOutbox, storageErr))
	}
	return rec, nil
}

func isTicketConflict(err error) bool {
	return errors.Is(err, ErrUsageBillingRequestConflict) || errors.Is(err, ErrUsageBillingOutcomeUnknown)
}

func settleJournalTicket(ctx context.Context, repo UsageSettlementRepository, o *usageOutbox, id int64, cmd *UsageBillingCommand, u *UsageLog) (*UsageBillingRecovery, error) {
	rec, err := repo.ApplyUsage(ctx, cmd, u)
	switch {
	case err == nil && rec != nil && rec.Settled:
		// Persist the cache-only state before returning the receipt. A crash
		// during finalization leaves a short lease and no monetary replay.
		if rec.Result.PlatformQuotaEvaluated || rec.Result.APIKeyQuotaExhausted {
			o.settledReceipts.Store(id, &outboxReceipt{result: rec.Result, at: time.Now()})
		}
		o.update(id, outboxCacheOnly, 15*time.Second)
		rec.cacheAck = func(cacheErr error) {
			if cacheErr != nil {
				o.update(id, outboxCacheOnly, 2*time.Second)
			} else if o.update(id, outboxDone, 0) {
				o.settledReceipts.Delete(id)
			}
		}
	case BillingReceiptConfirmed(err):
		o.update(id, outboxCacheOnly, 0)
	case errors.Is(err, ErrUsageBillingRequestConflict) || err == nil:
		// An archived claim alone does not authorize a new debit.
		o.update(id, outboxBlocked, 0)
	default:
		o.update(id, outboxPending, 2*time.Second)
	}
	return rec, err
}

func (o *usageOutbox) due(ctx context.Context) ([]outboxTicket, error) {
	rows, err := o.db.QueryContext(ctx, "SELECT id,state,attempts,created_ms,request_id,api_key_id,fingerprint,payload FROM usage_outbox WHERE state IN (0,1) AND due_ms<=? ORDER BY due_ms,id LIMIT ?", time.Now().UnixMilli(), localRecoveryPageSize)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []outboxTicket
	for rows.Next() {
		var t outboxTicket
		if err = rows.Scan(&t.id, &t.state, &t.attempts, &t.created, &t.request, &t.apiKey, &t.fingerprint, &t.payload); err != nil {
			return nil, err
		}
		out = append(out, t)
	}
	return out, rows.Err()
}

func (r *upstreamUsageBillingLanes) HasPlatformQuotaHistory(ctx context.Context, user int64, platform string) (bool, error) {
	if checker, ok := r.UsageSettlementRepository.(PlatformQuotaHitChecker); ok {
		return checker.HasPlatformQuotaHistory(ctx, user, platform)
	}
	if r.primary != nil {
		if checker, ok := r.primary.pg.(PlatformQuotaHitChecker); ok {
			return checker.HasPlatformQuotaHistory(ctx, user, platform)
		}
	}
	return false, nil
}

// Soft-deleted quota rows still identify wallets where a lost receipt
// could have recorded quota usage.
type PlatformQuotaHitChecker interface {
	HasPlatformQuotaHistory(context.Context, int64, string) (bool, error)
}

// Restore the exact original command through ApplyUsage: the primary
// transaction checks both hot and archived claims and owns the wallet merge,
// token quote, quota changes, and usage insert. No re-pricing on recovery.
func (o *usageOutbox) replay(ctx context.Context, t outboxTicket, repo UsageSettlementRepository, cache *BillingCacheService, auth APIKeyAuthCacheInvalidator) *outboxWrite {
	e := decodeWalletTicket(t)
	if e == nil {
		o.settledReceipts.Delete(t.id)
		return outboxTransition(t.id, outboxBlocked, 0)
	}
	var rec *UsageBillingRecovery
	var err error
	if t.state == outboxPending {
		rec, err = repo.ApplyUsage(ctx, &e.Command, &e.Usage)
	}
	return o.completeWalletReplay(ctx, t, e, rec, err, repo, cache, auth)
}

func decodeWalletTicket(t outboxTicket) *outboxEnvelope {
	var e outboxEnvelope
	if (t.state != outboxPending && t.state != outboxCacheOnly) || json.Unmarshal(t.payload, &e) != nil || !e.matches(t.request, t.apiKey, t.fingerprint) ||
		t.attempts >= outboxMaxAttempts || time.Since(time.UnixMilli(t.created)) >= outboxMaxAge {
		return nil
	}
	e.Usage.SLAExcluded = e.SLAExcluded
	return &e
}

func (o *usageOutbox) completeWalletReplay(ctx context.Context, t outboxTicket, e *outboxEnvelope, rec *UsageBillingRecovery, err error, repo UsageSettlementRepository, cache *BillingCacheService, auth APIKeyAuthCacheInvalidator) *outboxWrite {
	state := t.state
	result := UsageBillingApplyResult{APIKeyQuotaExhausted: e.Command.APIKeyQuotaCost > 0}
	var failure error
	if state == outboxPending {
		// Bypass the local writer, never nest tickets. Ownership and fingerprint
		// conflicts require reconciliation rather than endless replay.
		switch {
		case BillingReceiptConfirmed(err), err == nil && rec != nil && rec.Settled:
			state = outboxCacheOnly
			if err == nil && rec != nil {
				result.PlatformQuotaEvaluated = rec.Result.PlatformQuotaEvaluated
				result.PlatformQuotaApplied = rec.Result.PlatformQuotaApplied
				result.APIKeyQuotaExhausted = result.APIKeyQuotaExhausted || rec.Result.APIKeyQuotaExhausted
			}
		case errors.Is(err, ErrUsageBillingRequestConflict), err == nil:
			o.settledReceipts.Delete(t.id)
			return outboxTransition(t.id, outboxBlocked, 0)
		default:
			failure = err
		}
	}
	if state == outboxCacheOnly {
		// A previous process may already have updated the cache. Only invalidate,
		// even if the durable settlement succeeds for the first time here.
		if stored, ok := o.settledReceipts.Load(t.id); ok {
			result = stored.(*outboxReceipt).result
		}
		var historyErr error
		if checker, ok := repo.(PlatformQuotaHitChecker); ok && e.Command.PlatformQuotaCost > 0 && !result.PlatformQuotaEvaluated && !result.PlatformQuotaApplied {
			result.PlatformQuotaApplied, historyErr = checker.HasPlatformQuotaHistory(ctx, e.Command.UserID, e.Command.PlatformQuotaPlatform)
		}
		failure = errors.Join(historyErr, invalidateDurableUsageBilling(ctx, &UsageBillingRecovery{Event: e.UsageBillingEvent, Result: result, Settled: true, NeedsCache: true}, cache, auth))
	}
	if failure != nil {
		if state == outboxCacheOnly && (result.PlatformQuotaEvaluated || result.APIKeyQuotaExhausted) {
			o.settledReceipts.LoadOrStore(t.id, &outboxReceipt{result: result, at: time.Now()})
		}
		o.retryErrors.Add(1)
		delay := time.Second << min(t.attempts, 8)
		return outboxTransition(t.id, state, delay)
	}
	o.settledReceipts.Delete(t.id)
	return outboxTransition(t.id, outboxDone, 0)
}

func (o *usageOutbox) finishReplays(changes []*outboxWrite) bool {
	if len(changes) == 0 {
		return true
	}
	if err := o.commitWrites(changes); err != nil {
		o.recovery.failures.Add(uint64(len(changes)))
		o.storageError(err)
		return false
	}
	for _, x := range changes {
		if x.state == outboxDone && x.changed {
			o.recovered.Add(1)
		}
	}
	return true
}

type outboxReceipt struct {
	result UsageBillingApplyResult
	at     time.Time
}

func (o *usageOutbox) sweepReceipts(now time.Time) {
	o.settledReceipts.Range(func(id, value any) bool {
		if now.Sub(value.(*outboxReceipt).at) > 15*time.Minute {
			o.settledReceipts.CompareAndDelete(id, value)
		}
		return true
	})
}

const localRecoveryPageSize = 32

// Catch up after a storage outage without monopolizing the writer or the
// settlement pool. A partial page, no claim, an error or cancellation yields
// to the next tick. Unprocessed claims expire with the existing lease.
func (o *usageOutbox) recoverBatch(ctx context.Context, repo UsageSettlementRepository, cache *BillingCacheService, auth APIKeyAuthCacheInvalidator) {
	for scanned := 0; scanned < outboxBatchLimit && ctx.Err() == nil; scanned += localRecoveryPageSize {
		list, err := o.due(ctx)
		if err != nil {
			if ctx.Err() == nil {
				o.storageError(err)
			}
			return
		}
		if len(list) == 0 {
			return
		}
		claimed, err := o.claimBatch(ctx, list)
		if err != nil {
			if ctx.Err() == nil {
				o.storageError(err)
			}
			return
		}
		if len(claimed) == 0 {
			return
		}
		changes := make([]*outboxWrite, 0, len(claimed))
		for _, t := range claimed {
			if ctx.Err() != nil {
				break
			}
			changes = append(changes, o.replay(ctx, t, repo, cache, auth))
		}
		if !o.finishReplays(changes) || len(list) < localRecoveryPageSize {
			return
		}
	}
}

func (p *UsageRecordWorkerPool) startUsageOutbox(ctx context.Context, r *upstreamUsageBillingLanes, cache *BillingCacheService, auth APIKeyAuthCacheInvalidator) {
	p.primary, p.outbox = r.primary, r.outbox
	if r.primary != nil && r.primary.reserve != nil {
		p.startJournalRecovery(ctx, r.primary.reserve, r.UsageSettlementRepository, cache, auth)
	}
	p.startJournalRecovery(ctx, r.primary, r.UsageSettlementRepository, cache, auth)
	p.startJournalRecovery(ctx, r.outbox, r.UsageSettlementRepository, cache, auth)
}

func (p *UsageRecordWorkerPool) startJournalRecovery(ctx context.Context, o *usageOutbox, repo UsageSettlementRepository, cache *BillingCacheService, auth APIKeyAuthCacheInvalidator) {
	if o == nil {
		return
	}
	p.lifecycleWg.Add(1)
	go func() {
		defer p.lifecycleWg.Done()
		tick := time.NewTicker(time.Second)
		defer tick.Stop()
		cycles := 0
		for {
			o.sweepReceipts(time.Now())
			cycle, stop := context.WithTimeout(ctx, 5*time.Second)
			if o.pg != nil {
				o.recoverPostgres(cycle, cache, auth)
				if cycle.Err() == nil {
					o.observeBacklog(cycle)
				}
			} else {
				if p.primary != nil && o == p.primary.reserve {
					o.requeueWalletIntents(cycle)
				}
				o.recoverBatch(cycle, repo, cache, auth)
			}
			// Reconcile local counters after a handover between processes.
			cycles++
			if cycles%60 == 0 && cycle.Err() == nil {
				if err := o.refresh(cycle); err != nil && cycle.Err() == nil {
					o.storageError(err)
				}
			}
			stop()
			select {
			case <-ctx.Done():
				return
			case <-tick.C:
			}
		}
	}()
}

// Keep the repository constructor usable by tools without a data directory.
// In production, a configured journal must open before serving traffic.
func ProvideConfiguredUsageBillingRepository(lanes *UsageBillingLaneCombiner, cfg *config.Config) (UsageBillingRepository, error) {
	repo := ProvideUsageBillingRepository(lanes)
	r, ok := repo.(*upstreamUsageBillingLanes)
	if !ok || cfg == nil {
		return repo, nil
	}
	provider, ok := lanes.repo.(WalletJournalProvider)
	if !ok {
		return nil, errors.New("PostgreSQL wallet journal unavailable")
	}
	store, err := provider.OpenWalletJournal(cfg)
	if err != nil {
		return nil, err
	}
	primary, err := openWalletJournal(store)
	if err != nil {
		return nil, err
	}
	r.primary = primary
	if cfg.Billing.UsageOutboxEnabled {
		local, err := openUsageOutbox(cfg.Billing.UsageOutboxDirectory, cfg.Database)
		if err != nil {
			_ = primary.close()
			return nil, fmt.Errorf("open billing fallback outbox: %w", err)
		}
		r.outbox = local
		reserve, err := openWalletReserve(cfg.Billing.UsageOutboxDirectory, cfg.Database)
		if err != nil {
			_ = local.close()
			_ = primary.close()
			return nil, fmt.Errorf("open wallet intake reserve: %w", err)
		}
		primary.reserve = reserve
		currentUsageOutbox.Store(local)
	}
	currentWalletJournal.Store(primary)
	return repo, nil
}
