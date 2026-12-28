package repository

import (
	"context"
	"database/sql"
	"errors"
	"sync"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/lib/pq"
)

type usageBillingRecoveryPosition struct {
	priority    int
	nextAttempt time.Time
	stagedAt    time.Time
	sweepAt     time.Time
	key         service.UsageBillingEventKey
}

type usageBillingRecoveryScan struct {
	sync.Mutex
	after          *usageBillingRecoveryPosition
	exhaustedAfter *usageBillingRecoveryPosition
	retryAt        time.Time
	delay          time.Duration
}

func (r *usageBillingRepository) PendingUsageBilling(ctx context.Context, limit int) ([]service.UsageBillingEventKey, error) {
	if limit < 1 || limit > 256 {
		return nil, errors.New("invalid usage recovery batch size")
	}
	// Selection is only a scan position, never a claim or lease. Advance even
	// when a selected owner is busy and its locked rows cannot be backed off.
	// Pin a database-time cutoff for the sweep: new arrivals and retry updates
	// cannot keep extending its suffix. At the end, wrap so cancellation and
	// retry-time/state changes cannot lose an event behind the cursor. A restart
	// simply begins another sweep.
	r.recoveryScan.Lock()
	defer r.recoveryScan.Unlock()
	release, err := r.admission.acquireSQL(ctx, r.db.Stats().MaxOpenConnections)
	if err != nil {
		return nil, err
	}
	defer release()
	scan := &r.recoveryScan
	keys, err := r.billingRecoveryPage(ctx, limit, &scan.after, nil)
	if err != nil || time.Now().Before(scan.retryAt) {
		return keys, err
	}

	// Exhausted events cannot consume slots or hold the executable cursor
	// hostage. Advance their own finite sweep even when an UPDATE is rejected.
	// Keep most of the five-second worker cycle available for healthy receipts.
	repair, cancel := context.WithTimeout(ctx, 500*time.Millisecond)
	defer cancel()
	var positions []usageBillingRecoveryPosition
	exhausted, err := r.billingRecoveryPage(repair, limit, &scan.exhaustedAfter, &positions)
	if err == nil {
		done, writeErr := r.quarantinePage(repair, exhausted)
		if done > 0 && done < len(positions) {
			// Resume at the unvisited suffix even if the same prefix always fails.
			last := positions[done-1]
			scan.exhaustedAfter = &last
		}
		err = writeErr
	}
	if err == nil {
		scan.delay = 0
		scan.retryAt = time.Time{}
		return keys, nil
	}
	if ctx.Err() != nil {
		return nil, errors.Join(err, ctx.Err())
	}
	// Only the independent maintenance deadline or a classified UPDATE
	// rejection can accompany executable keys. Failed reads, connection
	// loss and database-wide errors must not fan out into settlement.
	if !errors.Is(err, service.ErrUsageBillingQuarantine) {
		if repair.Err() != context.DeadlineExceeded || !errors.Is(err, context.DeadlineExceeded) {
			return nil, err
		}
		err = errors.Join(service.ErrUsageBillingQuarantine, err)
	}
	scan.delay = min(30*time.Second, max(time.Second, scan.delay*2))
	scan.retryAt = time.Now().Add(scan.delay)
	return keys, err
}

// One rejected row among up to 256 takes at most 1+2*log2(256) writes.
// The same cap applies to an all-bad page. Only the scanner uses independent
// autocommit statements; never split a claimant's monetary transaction.
const quarantineWriteBudget = 17

func (r *usageBillingRepository) quarantinePage(ctx context.Context, keys []service.UsageBillingEventKey) (int, error) {
	remaining := quarantineWriteBudget
	done := 0
	var rejected error
	var visit func([]service.UsageBillingEventKey) error
	visit = func(batch []service.UsageBillingEventKey) error {
		if len(batch) == 0 || remaining == 0 {
			return nil
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		remaining--
		err := quarantineExhaustedEvents(ctx, r.db, batch)
		if err == nil {
			done += len(batch)
			return nil
		}
		var pg *pq.Error
		if !errors.As(err, &pg) {
			return err
		}
		switch pg.Code.Class() {
		case "22", "23", "P0": // data, constraint or trigger exception
			if rejected == nil {
				rejected = err
			}
			if len(batch) == 1 {
				done++
				return nil
			}
			mid := len(batch) / 2
			if e := visit(batch[:mid]); e != nil {
				return e
			}
			return visit(batch[mid:])
		case "40", "55": // transaction rollback or unavailable object
		default:
			if pg.Code != "42501" && pg.Code != "57014" {
				return err
			}
		}
		// A permission error or cancellation is not evidence about a specific
		// row. Stop splitting and let the maintenance backoff expire.
		return errors.Join(service.ErrUsageBillingQuarantine, err)
	}
	if err := visit(keys); err != nil {
		return done, err
	}
	if rejected != nil {
		return done, errors.Join(service.ErrUsageBillingQuarantine, rejected)
	}
	return done, nil
}

func (r *usageBillingRepository) billingRecoveryPage(ctx context.Context, limit int, cursor **usageBillingRecoveryPosition, exhaustedPositions *[]usageBillingRecoveryPosition) ([]service.UsageBillingEventKey, error) {
	after := *cursor
	// At most one bounded page and, only for an empty suffix, one wrap query.
	// Do not refill indefinitely while live deliveries keep rows locked.
	for range 2 {
		query := `SELECT request_id,api_key_id,CASE WHEN state='pending' THEN 0 ELSE 1 END,next_attempt_at,staged_at,COALESCE($2::timestamptz,NOW())
			FROM usage_billing_events WHERE state IN ('pending','applied')
			AND next_attempt_at<=COALESCE($2::timestamptz,NOW()) AND staged_at<=COALESCE($2::timestamptz,NOW())`
		args := []any{limit, nil, stagedBillingMaxAttempts}
		if exhaustedPositions != nil {
			query += " AND state='pending' AND attempts >= $3"
		} else {
			query += " AND (state='applied' OR attempts < $3)"
		}
		if after != nil {
			args[1] = after.sweepAt
			query += ` AND (CASE WHEN state='pending' THEN 0 ELSE 1 END,next_attempt_at,staged_at,request_id,api_key_id)>($4,$5,$6,$7,$8)`
			args = append(args, after.priority, after.nextAttempt, after.stagedAt, after.key.RequestID, after.key.APIKeyID)
		}
		query += ` ORDER BY CASE WHEN state='pending' THEN 0 ELSE 1 END,next_attempt_at,staged_at,request_id,api_key_id LIMIT $1`
		rows, err := r.db.QueryContext(ctx, query, args...)
		if err != nil {
			var pgErr interface{ SQLState() string }
			if errors.As(err, &pgErr) && pgErr.SQLState() == "42P01" {
				return nil, service.ErrUsageBillingJournalRetired
			}
			return nil, err
		}
		var keys []service.UsageBillingEventKey
		var last usageBillingRecoveryPosition
		for rows.Next() {
			if err = rows.Scan(&last.key.RequestID, &last.key.APIKeyID, &last.priority, &last.nextAttempt, &last.stagedAt, &last.sweepAt); err != nil {
				break
			}
			if exhaustedPositions != nil {
				*exhaustedPositions = append(*exhaustedPositions, last)
			}
			keys = append(keys, last.key)
		}
		err = errors.Join(err, rows.Err(), rows.Close())
		if err != nil {
			return nil, err
		}
		if len(keys) > 0 {
			*cursor = &last
			return keys, nil
		}
		if after == nil {
			*cursor = nil
			return nil, nil
		}
		after = nil
	}
	return nil, nil
}

// Scans must not wait behind a busy wallet. Claimants already hold the same
// rows and can lock them again. Recheck state so cache retries stay eligible.
func quarantineExhaustedEvents(ctx context.Context, db interface {
	ExecContext(context.Context, string, ...any) (sql.Result, error)
}, keys []service.UsageBillingEventKey) error {
	if len(keys) == 0 {
		return nil
	}
	ids, apiKeys := stagedKeyArrays(keys)
	_, err := db.ExecContext(ctx, `WITH exhausted AS (
		SELECT e.request_id,e.api_key_id FROM usage_billing_events e
		JOIN unnest($1::text[],$2::bigint[]) k(request_id,api_key_id) USING(request_id,api_key_id)
		WHERE e.state='pending' AND e.attempts >= $3 AND (e.failure_code IS DISTINCT FROM 'attempt_reserved' OR e.next_attempt_at<=clock_timestamp())
		ORDER BY e.request_id,e.api_key_id FOR UPDATE OF e SKIP LOCKED
		) UPDATE usage_billing_events e SET state='blocked',failure_code='retry_exhausted'
		FROM exhausted x WHERE e.request_id=x.request_id AND e.api_key_id=x.api_key_id`, pq.Array(ids), pq.Array(apiKeys), stagedBillingMaxAttempts)
	return err
}
