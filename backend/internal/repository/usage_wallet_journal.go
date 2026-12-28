package repository

import (
	"context"
	"database/sql"
	"errors"
	"log/slog"
	"sync/atomic"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/config"
	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/lib/pq"
)

var _ service.WalletJournalProvider = (*usageBillingRepository)(nil)

type postgresWalletJournal struct {
	db                               *sql.DB
	settlement                       *usageBillingRepository
	ownsPool                         bool
	batches                          walletSettlementBatches
	beginNS, executeNS, commitNS     atomic.Int64
	attempts, writeGroups, compacted atomic.Uint64
}

// A separate, bounded pool keeps intake and direct wallet settlement from
// queuing behind unrelated route lookups. Zero opts into the existing pool.
// Always take the merge policy from the main settlement consumer.
func (r *usageBillingRepository) OpenWalletJournal(cfg *config.Config) (service.WalletJournal, error) {
	if r == nil || r.db == nil || cfg == nil {
		return nil, errors.New("wallet journal database is unavailable")
	}
	j := &postgresWalletJournal{db: r.db, settlement: r}
	if n := cfg.Billing.UsageJournalConnections; n > 0 {
		connector, err := pq.NewConnector(cfg.Database.DSNWithTimezone(cfg.Timezone))
		if err != nil {
			return nil, errors.New("invalid wallet journal database configuration")
		}
		db := sql.OpenDB(connector)
		life := clampDBPoolSettings(cfg)
		db.SetMaxOpenConns(n)
		db.SetMaxIdleConns(min(n, 8))
		db.SetConnMaxLifetime(life.ConnMaxLifetime)
		db.SetConnMaxIdleTime(life.ConnMaxIdleTime)
		j.db, j.ownsPool = db, true
		j.settlement = &usageBillingRepository{db: db, mergeOwner: r, seedRollupBuckets: true}
	}
	maxOpen := j.db.Stats().MaxOpenConnections
	slog.Info("wallet settlement limits", "pool", maxOpen, "sql_parallelism", billingSQLLimit(maxOpen),
		"receipt_batch", walletReceiptBatchLimit, "balance_batch", service.BalanceSettlementBatchSize)
	return j, nil
}

func (j *postgresWalletJournal) Close() error {
	if j.ownsPool {
		return j.db.Close()
	}
	return nil
}

// Replay shares SQL admission with foreground wallet charges. Leave room for
// new receipts during a backlog, including on a small dedicated journal pool.
func (j *postgresWalletJournal) RecoveryParallelism() int {
	return max(1, billingSQLLimit(j.db.Stats().MaxOpenConnections)/2)
}

func (j *postgresWalletJournal) ApplyUsage(ctx context.Context, c *service.UsageBillingCommand, u *service.UsageLog) (*service.UsageBillingRecovery, error) {
	if c == nil || !canQueueBalance(c, u) || !j.settlement.balanceMergeEnabled(c.UserID) {
		return j.settlement.ApplyUsage(ctx, c, u)
	}
	c.Normalize()
	if !validUsageBillingPair(c, u) {
		return nil, service.ErrUsageBillingRequestConflict
	}
	call := &walletSettlementCall{ctx: ctx, cmd: c, usage: u}
	j.batches.submit(j.settlement, call)
	return call.receipt, call.err
}

func (j *postgresWalletJournal) HasPlatformQuotaHistory(ctx context.Context, user int64, platform string) (bool, error) {
	return j.settlement.HasPlatformQuotaHistory(ctx, user, platform)
}

// ApplyWalletReplays runs already journaled commands, never the intake path.
// Validate again at the repository boundary. Non-mergeable commands keep
// the individual settlement semantics used by the live path.
func (j *postgresWalletJournal) ApplyWalletReplays(ctx context.Context, group []*service.WalletReplay) {
	if len(group) == 0 {
		return
	}
	calls := make([]*walletSettlementCall, 0, len(group))
	for _, c := range group {
		e := c.Event
		if e == nil || !validUsageBillingPair(&e.Command, &e.Usage) || !canQueueBalance(&e.Command, &e.Usage) ||
			!j.settlement.balanceMergeEnabled(e.Command.UserID) || e.Command.UserID != group[0].Event.Command.UserID || len(group) > walletReceiptBatchLimit/2 {
			for _, x := range group {
				if x.Event == nil {
					x.Err = service.ErrUsageBillingRequestConflict
					continue
				}
				x.Receipt, x.Err = j.ApplyUsage(ctx, &x.Event.Command, &x.Event.Usage)
			}
			return
		}
		e.Command.Normalize()
		calls = append(calls, &walletSettlementCall{ctx: ctx, cmd: &e.Command, usage: &e.Usage})
	}
	j.batches.submitGroup(j.settlement, calls, 0)
	for i, c := range group {
		c.Receipt, c.Err = calls[i].receipt, calls[i].err
	}
}

func (j *postgresWalletJournal) WalletBacklog(ctx context.Context) (pending, blocked int64, err error) {
	err = j.db.QueryRowContext(ctx, `SELECT count(*) FILTER (WHERE state IN (0,1)),count(*) FILTER (WHERE state=2)
        FROM billing_wallet_journal`).Scan(&pending, &blocked)
	return
}

func (j *postgresWalletJournal) WalletSQLStats() service.WalletSQLStats {
	p := j.db.Stats()
	return service.WalletSQLStats{
		BeginNS: j.beginNS.Load(), ExecuteNS: j.executeNS.Load(), CommitNS: j.commitNS.Load(),
		Attempts: j.attempts.Load(), WriteGroups: j.writeGroups.Load(), CompactedBatches: j.compacted.Load(),
		PoolMax: p.MaxOpenConnections, PoolInUse: p.InUse, PoolWaits: p.WaitCount, PoolWaitNS: p.WaitDuration.Nanoseconds(),
		ReceiptBatches: j.batches.groups.Load(), ReceiptCalls: j.batches.calls.Load(),
		ReceiptWaitNS: j.batches.waitNS.Load(), ReceiptFallbacks: j.batches.fallbacks.Load(),
	}
}

func (j *postgresWalletJournal) WalletQueueSnapshot(ctx context.Context) (s service.WalletQueueSnapshot, err error) {
	err = j.db.QueryRowContext(ctx, `WITH t AS (SELECT floor(extract(epoch FROM statement_timestamp())*1000)::bigint AS ms)
        SELECT t.ms, count(*) FILTER (WHERE state=0), count(*) FILTER (WHERE state=1),
               count(*) FILTER (WHERE state=2),count(*) FILTER (WHERE state IN (0,1) AND due_ms<=t.ms),
               COALESCE(max(t.ms-created_ms) FILTER (WHERE state IN (0,1)),0)
        FROM t LEFT JOIN billing_wallet_journal ON true GROUP BY t.ms`).Scan(
		&s.SampledMS, &s.Pending, &s.CacheOnly, &s.Blocked, &s.Due, &s.OldestMS)
	return s, err
}

// Only publish IDs after synchronous commit. Results always follow the original
// caller order, even when disjoint inserts and acknowledgements were compacted.
func (j *postgresWalletJournal) PersistWalletBatch(ctx context.Context, ops []service.WalletMutation) ([]service.WalletMutationResult, error) {
	if len(ops) == 0 || len(ops) > 128 {
		return nil, errors.New("invalid wallet journal batch")
	}
	j.attempts.Add(1)
	started := time.Now()
	tx, err := j.db.BeginTx(ctx, nil)
	j.beginNS.Add(time.Since(started).Nanoseconds())
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	started = time.Now()
	results, err := j.writeWalletGroups(ctx, tx, ops)
	j.executeNS.Add(time.Since(started).Nanoseconds())
	if err != nil {
		return nil, err
	}
	started = time.Now()
	err = tx.Commit()
	j.commitNS.Add(time.Since(started).Nanoseconds())
	if err != nil {
		return nil, err
	}
	return results, nil
}

func (j *postgresWalletJournal) writeWalletGroups(ctx context.Context, tx *sql.Tx, ops []service.WalletMutation) ([]service.WalletMutationResult, error) {
	var err error
	if _, err = tx.ExecContext(ctx, "SET LOCAL synchronous_commit = on"); err != nil {
		return nil, err
	}
	ops, positions, err := compactWalletWrites(ctx, tx, ops)
	if err != nil {
		return nil, err
	}
	results := make([]service.WalletMutationResult, len(ops))
	for start := 0; start < len(ops); {
		j.writeGroups.Add(1)
		insert := ops[start].Insert != nil
		end := start + 1
		for end < len(ops) && (ops[end].Insert != nil) == insert {
			end++
		}
		if insert {
			err = insertWalletTickets(ctx, tx, ops[start:end], results[start:end])
		} else {
			err = finishWalletTickets(ctx, tx, ops[start:end], results[start:end])
		}
		if err != nil {
			return nil, err
		}
		start = end
	}
	if positions != nil {
		j.compacted.Add(1)
		restored := make([]service.WalletMutationResult, len(results))
		for i, pos := range positions {
			restored[pos] = results[i]
		}
		return restored, nil
	}
	return results, nil
}

type walletKey = service.UsageBillingEventKey

func insertWalletTickets(ctx context.Context, tx *sql.Tx, ops []service.WalletMutation, out []service.WalletMutationResult) error {
	requests, prints := make([]string, 0, len(ops)), make([]string, 0, len(ops))
	keys, created, due := make([]int64, 0, len(ops)), make([]int64, 0, len(ops)), make([]int64, 0, len(ops))
	data := make(pq.ByteaArray, 0, len(ops))
	byKey := make(map[walletKey]int, len(ops))
	for i, op := range ops {
		t := op.Insert
		key := walletKey{RequestID: t.RequestID, APIKeyID: t.APIKeyID}
		if n, exists := byKey[key]; exists {
			out[i].Err = service.ErrUsageBillingOutcomeUnknown
			if ops[n].Insert.Fingerprint != t.Fingerprint {
				out[i].Err = service.ErrUsageBillingRequestConflict
			}
			continue
		}
		byKey[key] = i
		requests = append(requests, t.RequestID)
		keys = append(keys, t.APIKeyID)
		prints = append(prints, t.Fingerprint)
		data = append(data, t.Payload)
		created = append(created, t.CreatedMS)
		due = append(due, op.DueMS)
	}
	rows, err := tx.QueryContext(ctx, `INSERT INTO billing_wallet_journal
        (request_id,api_key_id,fingerprint,payload,created_ms,due_ms)
        SELECT * FROM unnest($1::text[],$2::bigint[],$3::text[],$4::bytea[],$5::bigint[],$6::bigint[])
          AS v(request_id,api_key_id,fingerprint,payload,created_ms,due_ms)
        ORDER BY request_id,api_key_id
        ON CONFLICT(request_id,api_key_id) DO NOTHING
        RETURNING id,request_id,api_key_id`, pq.Array(requests), pq.Array(keys), pq.Array(prints), data, pq.Array(created), pq.Array(due))
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var id int64
		var key walletKey
		if err = rows.Scan(&id, &key.RequestID, &key.APIKeyID); err != nil {
			return err
		}
		i, ok := byKey[key]
		if !ok || id <= 0 {
			return errors.New("unexpected wallet journal insert result")
		}
		out[i] = service.WalletMutationResult{ID: id, Changed: true}
		delete(byKey, key)
	}
	if err = rows.Err(); err != nil {
		return err
	}
	if len(byKey) == 0 {
		return nil
	}

	// Re-read conflicts in a fresh READ COMMITTED snapshot. A concurrent
	// owner might already have settled and removed its row. Never overwrite
	// that owner's payload or redirect a logical duplicate to the fallback.
	requests, keys = requests[:0], keys[:0]
	for k, i := range byKey {
		requests = append(requests, k.RequestID)
		keys = append(keys, k.APIKeyID)
		out[i].Err = service.ErrUsageBillingOutcomeUnknown
	}
	existing, err := tx.QueryContext(ctx, `SELECT j.request_id,j.api_key_id,j.fingerprint FROM billing_wallet_journal j
        JOIN unnest($1::text[],$2::bigint[]) k(request_id,api_key_id) USING(request_id,api_key_id)`, pq.Array(requests), pq.Array(keys))
	if err != nil {
		return err
	}
	defer existing.Close()
	for existing.Next() {
		var key walletKey
		var fp string
		if err = existing.Scan(&key.RequestID, &key.APIKeyID, &fp); err != nil {
			return err
		}
		if i, ok := byKey[key]; ok && ops[i].Insert.Fingerprint != fp {
			out[i].Err = service.ErrUsageBillingRequestConflict
		}
	}
	return existing.Err()
}

// Recovery and normal ACKs use immutable insertion IDs. Only pending rows
// may advance, and a cache-only retry can never become a debit retry.
func finishWalletTickets(ctx context.Context, tx *sql.Tx, ops []service.WalletMutation, out []service.WalletMutationResult) error {
	ids := make([]int64, 0, len(ops))
	states := make([]int64, 0, len(ops))
	times := make([]int64, 0, len(ops))
	byID := make(map[int64]int, len(ops))
	for i, op := range ops {
		if op.ID <= 0 || op.State < -1 || op.State > 2 {
			return errors.New("invalid wallet journal transition")
		}
		if _, ok := byID[op.ID]; ok {
			// Preserve order if overlapping handover workers completed one ID.
			if err := finishWalletTickets(ctx, tx, ops[:i], out[:i]); err != nil {
				return err
			}
			return finishWalletTickets(ctx, tx, ops[i:], out[i:])
		}
		byID[op.ID] = i
		ids = append(ids, op.ID)
		states = append(states, int64(op.State))
		times = append(times, op.DueMS)
	}
	rows, err := tx.QueryContext(ctx, `WITH v AS (
        SELECT * FROM unnest($1::bigint[],$2::smallint[],$3::bigint[]) a(id,state,due_ms)
    ), done AS (
        DELETE FROM billing_wallet_journal j USING v
         WHERE j.id=v.id AND j.state IN (0,1) AND v.state=-1 RETURNING j.id
    ), retry AS (
        UPDATE billing_wallet_journal j SET state=greatest(j.state,v.state),attempts=j.attempts+1,due_ms=v.due_ms
          FROM v WHERE j.id=v.id AND j.state IN (0,1) AND v.state>=0 RETURNING j.id
    ) SELECT id FROM done UNION ALL SELECT id FROM retry`, pq.Array(ids), pq.Array(states), pq.Array(times))
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var id int64
		if err = rows.Scan(&id); err != nil {
			return err
		}
		i, ok := byID[id]
		if !ok {
			return errors.New("unexpected wallet journal transition result")
		}
		out[i] = service.WalletMutationResult{ID: id, Changed: true}
	}
	return rows.Err()
}

func (j *postgresWalletJournal) ClaimWalletBatch(ctx context.Context, limit int) ([]service.WalletTicket, error) {
	if limit < 1 || limit > 128 {
		return nil, errors.New("invalid wallet recovery limit")
	}
	now := time.Now()
	rows, err := j.db.QueryContext(ctx, `WITH due AS (
        SELECT id FROM billing_wallet_journal WHERE state IN (0,1) AND due_ms<=$1
        ORDER BY due_ms,id LIMIT $2 FOR UPDATE SKIP LOCKED
    ) UPDATE billing_wallet_journal j SET due_ms=$3 FROM due WHERE j.id=due.id
    RETURNING j.id,j.request_id,j.api_key_id,j.fingerprint,j.payload,j.created_ms,j.state,j.attempts`,
		now.UnixMilli(), limit, now.Add(30*time.Second).UnixMilli())
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var tickets []service.WalletTicket
	for rows.Next() {
		var t service.WalletTicket
		if err = rows.Scan(&t.ID, &t.RequestID, &t.APIKeyID, &t.Fingerprint, &t.Payload, &t.CreatedMS, &t.State, &t.Attempts); err != nil {
			return nil, err
		}
		tickets = append(tickets, t)
	}
	return tickets, rows.Err()
}
