package repository

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/lib/pq"
)

// Attempts increase monotonically while pending. A reservation consumes a
// slot even when its owner dies before starting the monetary transaction.
// Only a terminal receipt (applied or legacy) releases its own slot so
// attempts continues to count failures for cache and historical readers.
// All writers must use this protocol. Older binaries ignore pending leases.
// The statement runs in autocommit; consume and close RETURNING before use.
// A missing or ambiguous response never authorizes monetary work.
type stagedAttempts map[service.UsageBillingEventKey]int

func (r *usageBillingRepository) reserveStagedAttempts(ctx context.Context, keys []service.UsageBillingEventKey) (stagedAttempts, error) {
	ids, apiKeys := stagedKeyArrays(keys)
	rows, err := r.db.QueryContext(ctx, `WITH due AS MATERIALIZED (
 SELECT e.request_id,e.api_key_id FROM usage_billing_events e
 WHERE (e.request_id,e.api_key_id) IN (SELECT * FROM unnest($1::text[],$2::bigint[]))
 AND e.state='pending' AND e.attempts < $3 AND e.next_attempt_at<=clock_timestamp()
 ORDER BY e.request_id,e.api_key_id FOR UPDATE OF e
 ) UPDATE usage_billing_events e SET attempts=greatest(e.attempts,0)+1,
 failure_code='attempt_reserved',next_attempt_at=clock_timestamp()+interval '30 seconds'
 FROM due d WHERE e.request_id=d.request_id AND e.api_key_id=d.api_key_id
 RETURNING e.request_id,e.api_key_id,e.attempts`, pq.Array(ids), pq.Array(apiKeys), stagedBillingMaxAttempts)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	attempts := make(stagedAttempts, len(keys))
	for rows.Next() {
		var k service.UsageBillingEventKey
		var n int
		if err := rows.Scan(&k.RequestID, &k.APIKeyID, &n); err != nil {
			return nil, err
		}
		attempts[k] = n
	}
	if err := errors.Join(rows.Err(), rows.Close()); err != nil {
		return nil, err
	}
	return attempts, nil
}

var errStagedDeferred = errors.New("staged billing attempt not due or superseded")

// Internal batch slot only. The lane translates it into a recoverable error;
// nil is already reserved for permanent conflict.
var deferredStagedResult = &service.UsageBillingRecovery{}

// The transaction locks the event before evaluating this expression. Once
// granted, that lock fences other claimants through COMMIT even past expiry.
const stagedClaimStateSQL = `CASE
 WHEN state<>'pending' THEN state
 WHEN token>0 AND attempts=token AND failure_code='attempt_reserved' AND next_attempt_at>clock_timestamp() THEN 'pending'
 WHEN attempts >= $3 AND (failure_code IS DISTINCT FROM 'attempt_reserved' OR next_attempt_at<=clock_timestamp()) THEN 'exhausted'
 ELSE 'deferred' END`

// Finalization is descriptive only. A lost write cannot undo the reservation.
// Reject late failures from an expired owner after a newer reservation.
func (r *usageBillingRepository) finishStagedFailure(ctx context.Context, attempts stagedAttempts, cause error, batch bool) error {
	if cause == nil || len(attempts) == 0 {
		return cause
	}
	var ids []string
	var apiKeys []int64
	var tokens []int64
	for k, n := range attempts {
		ids = append(ids, k.RequestID)
		apiKeys = append(apiKeys, k.APIKeyID)
		tokens = append(tokens, int64(n))
	}
	timeout, label := time.Second, "record staged failure"
	if batch {
		timeout, label = 2*time.Second, "record staged batch failure"
	}
	conflict := !batch && (errors.Is(cause, service.ErrUsageBillingRequestConflict) || errors.Is(cause, service.ErrUsageBillingEventVersion))
	retry, cancel := context.WithTimeout(context.WithoutCancel(ctx), timeout)
	defer cancel()
	const query = `WITH owned AS MATERIALIZED (
 SELECT e.request_id,e.api_key_id FROM usage_billing_events e
 JOIN unnest($1::text[],$2::bigint[],$3::bigint[]) k(request_id,api_key_id,token) USING(request_id,api_key_id)
 WHERE e.state='pending' AND e.failure_code='attempt_reserved' AND e.attempts=k.token AND e.next_attempt_at>clock_timestamp()
 ORDER BY e.request_id,e.api_key_id FOR UPDATE OF e
 ) UPDATE usage_billing_events e SET
 state=CASE WHEN e.attempts >= $4 OR $5 THEN 'blocked' ELSE 'pending' END,
 failure_code=CASE WHEN e.attempts >= $4 THEN 'retry_exhausted' WHEN $5 THEN 'identity_or_version_conflict' ELSE 'apply_failed' END,
 next_attempt_at=clock_timestamp()+interval '30 seconds'
 FROM owned o WHERE e.request_id=o.request_id AND e.api_key_id=o.api_key_id`
	args := []any{pq.Array(ids), pq.Array(apiKeys), pq.Array(tokens), stagedBillingMaxAttempts, conflict}
	_, err := r.db.ExecContext(retry, query, args...)
	var pg interface{ SQLState() string }
	if errors.As(err, &pg) && pg.SQLState() == "40P01" && retry.Err() == nil {
		_, err = r.db.ExecContext(retry, query, args...)
	}
	if err != nil {
		return errors.Join(cause, fmt.Errorf("%s: %w", label, err))
	}
	return cause
}
