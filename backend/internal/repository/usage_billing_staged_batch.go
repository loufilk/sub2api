package repository

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"strconv"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/lib/pq"
)

// Never wait for a second pool connection while holding a transaction.
// Seed in autocommit, take the refresh barrier, then use a fresh READ
// COMMITTED snapshot to detect a refresh that consumed our seed in the gap.
// Restart before any monetary work if that happened.
const rollupTimesSQL = `SELECT unnest($1::timestamptz[])`
const lockRollupBucketsSQL = `SELECT bucket,pg_advisory_xact_lock_shared(825393,(extract(epoch FROM bucket)/300)::integer)
    FROM buckets ORDER BY bucket`
const seedBillingBucketsSQL = `, locked AS MATERIALIZED (` + lockRollupBucketsSQL + `)
    INSERT INTO account_usage_financial_pending(bucket)
    SELECT bucket FROM locked ORDER BY bucket ON CONFLICT DO NOTHING`

func beginRollupTx(ctx context.Context, db *sql.DB, source string, args ...any) (*sql.Tx, error) {
	buckets := `WITH times(observed_at) AS (` + source + `), buckets AS (
        SELECT DISTINCT account_usage_bucket(observed_at) AS bucket FROM times ORDER BY 1
    ) `
	for {
		if _, err := db.ExecContext(ctx, buckets+seedBillingBucketsSQL, args...); err != nil {
			return nil, err
		}
		tx, err := db.BeginTx(ctx, nil)
		if err != nil {
			return nil, err
		}
		var ready bool
		if _, err = tx.ExecContext(ctx, buckets+lockRollupBucketsSQL, args...); err == nil {
			err = tx.QueryRowContext(ctx, buckets+`SELECT NOT EXISTS(
                SELECT bucket FROM buckets EXCEPT SELECT p.bucket FROM account_usage_financial_pending p JOIN buckets USING(bucket))`, args...).Scan(&ready)
		}
		if err == nil && ready {
			return tx, nil
		}
		_ = tx.Rollback()
		if err != nil {
			return nil, err
		}
	}
}

func (r *usageBillingRepository) beginUsageTx(ctx context.Context, times []time.Time) (*sql.Tx, error) {
	if !r.seedRollupBuckets || len(times) == 0 {
		return r.db.BeginTx(ctx, nil)
	}
	return beginRollupTx(ctx, r.db, rollupTimesSQL, pq.Array(times))
}

func (r *usageBillingRepository) beginStagedTx(ctx context.Context, keys []service.UsageBillingEventKey) (*sql.Tx, error) {
	if !r.seedRollupBuckets {
		return r.db.BeginTx(ctx, nil)
	}
	ids, apiKeys := stagedKeyArrays(keys)
	return beginRollupTx(ctx, r.db, `SELECT e.observed_at FROM usage_billing_events e
        JOIN unnest($1::text[],$2::bigint[]) k(request_id,api_key_id)
        USING(request_id,api_key_id) WHERE e.state='pending'`, pq.Array(ids), pq.Array(apiKeys))
}

type stagedBillingRow struct {
	key       service.UsageBillingEventKey
	recovered *service.UsageBillingRecovery
	state     string
}

// All durable state transitions and the aggregated monetary effects commit in
// one transaction. Existing upstream batch helpers retain decimal arithmetic,
// sorted row locks, and each request's post-charge balance/quota result.
func (r *usageBillingRepository) applyStagedUsageBillingBatch(ctx context.Context, owner string, keys []service.UsageBillingEventKey) (_ []*service.UsageBillingRecovery, err error) {
	if len(keys) == 0 || len(keys) > stagedBillingBatchSize {
		return nil, errors.New("invalid staged billing batch size")
	}
	release, err := r.admission.acquire(ctx, owner, r.db.Stats().MaxOpenConnections)
	if err != nil {
		return nil, err
	}
	defer release()
	attempts, err := r.reserveStagedAttempts(ctx, keys)
	if err != nil {
		return nil, err
	}
	defer func() { err = r.finishStagedFailure(ctx, attempts, err, true) }()
	tx, err := r.beginStagedTx(ctx, keys)
	if err != nil {
		return nil, err
	}
	defer func() { _ = tx.Rollback() }()
	rows, err := readStagedBillingRows(ctx, tx, owner, keys, attempts)
	if err != nil {
		return nil, err
	}
	var pending []*stagedBillingRow
	var cmds []*service.UsageBillingCommand
	seen := make(map[service.UsageBillingEventKey]bool)
	for _, key := range keys {
		row := rows[key]
		if row.state == "pending" && !seen[key] {
			pending = append(pending, row)
			cmds = append(cmds, &row.recovered.Event.Command)
		}
		seen[key] = true
	}
	if len(cmds) > 0 {
		user, err := validateUsageBillingBatch(cmds)
		if err != nil {
			return nil, err
		}
		outcomes := make([]service.UsageBillingBatchOutcome, len(cmds))
		applied, err := claimUsageBillingBatch(ctx, tx, cmds, outcomes)
		if err != nil {
			return nil, err
		}
		var fresh []service.UsageBillingEventKey
		for i, row := range pending {
			if outcomes[i].Err != nil {
				return nil, outcomes[i].Err
			}
			if applied[i] {
				outcomes[i].Result = &service.UsageBillingApplyResult{Applied: true}
				fresh = append(fresh, row.key)
			}
		}
		if len(fresh) > 0 {
			ids, apiKeys := stagedKeyArrays(fresh)
			var exists bool
			if err := tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM usage_logs u
				JOIN unnest($1::text[],$2::bigint[]) k(request_id,api_key_id)
				ON u.request_id=k.request_id AND u.api_key_id=k.api_key_id)`, pq.Array(ids), pq.Array(apiKeys)).Scan(&exists); err != nil {
				return nil, err
			}
			if exists {
				return nil, service.ErrUsageBillingRequestConflict
			}
			var refs usageForeignKeys
			batchPrepared := make([]usageLogInsertPrepared, 0, len(fresh))
			for i, row := range pending {
				if !applied[i] {
					continue
				}
				if err := insertUsageBillingQuote(ctx, tx, cmds[i]); err != nil {
					return nil, err
				}
				if r.seedRollupBuckets && len(fresh) > 1 {
					refs.add(&row.recovered.Event.Usage)
				}
				batchPrepared = append(batchPrepared, prepareUsageLogInsert(&row.recovered.Event.Usage))
			}
			if err := r.prepareBatchWallet(ctx, tx, user, cmds, applied, len(refs.keys) > 1); err != nil {
				return nil, err
			}
			if err := lockBatchGrants(ctx, tx, cmds, applied); err != nil {
				return nil, err
			}
			if err := refs.lock(ctx, tx); err != nil {
				return nil, err
			}
			// One statement lets the rollup triggers order all buckets before
			// touching group state, including across five-minute boundaries.
			if len(batchPrepared) == 1 {
				if err := execUsageLogInsertNoResult(ctx, tx, batchPrepared[0], true); err != nil {
					return nil, err
				}
			} else if err := execUsageLogBatchStrict(ctx, tx, batchPrepared); err != nil {
				return nil, err
			}
			if err := r.applyStagedBatchEffects(ctx, tx, user, cmds, applied, outcomes); err != nil {
				return nil, err
			}
		}
		updates := make([]stagedBillingUpdate, 0, len(pending))
		for i, row := range pending {
			if !applied[i] {
				row.state = "legacy"
				updates = append(updates, stagedBillingUpdate{RequestID: row.key.RequestID, APIKeyID: row.key.APIKeyID, State: "legacy", Result: json.RawMessage(`{}`)})
				continue
			}
			row.recovered.Result = *outcomes[i].Result
			row.recovered.Settled, row.recovered.NeedsCache = true, true
			row.state = "applied"
			result, err := json.Marshal(row.recovered.Result)
			if err != nil {
				return nil, err
			}
			updates = append(updates, stagedBillingUpdate{RequestID: row.key.RequestID, APIKeyID: row.key.APIKeyID, State: "applied", Result: result})
		}
		raw, err := json.Marshal(updates)
		if err != nil {
			return nil, err
		}
		_, err = tx.ExecContext(ctx, `UPDATE usage_billing_events e SET state=v.state,result=v.result,attempts=e.attempts-1,
			applied_at=CASE WHEN v.state='applied' THEN NOW() ELSE e.applied_at END,
			completed_at=CASE WHEN v.state='legacy' THEN NOW() ELSE e.completed_at END,
			failure_code=NULL,next_attempt_at=NOW()
			FROM jsonb_to_recordset($1::jsonb) v(request_id text,api_key_id bigint,state text,result jsonb)
			WHERE e.request_id=v.request_id AND e.api_key_id=v.api_key_id AND e.state='pending'`, string(raw))
		if err != nil {
			return nil, err
		}
	}
	if err := tx.Commit(); err != nil {
		// No per-request replay after an ambiguous COMMIT. A fresh read must
		// prove every receipt settled; otherwise leave recovery to the journal.
		check, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer cancel()
		ids, apiKeys := stagedKeyArrays(keys)
		stored, checkErr := r.db.QueryContext(check, `SELECT e.request_id,e.api_key_id,e.state,e.result
            FROM usage_billing_events e WHERE (e.request_id,e.api_key_id) IN
            (SELECT * FROM unnest($1::text[],$2::bigint[]))`, pq.Array(ids), pq.Array(apiKeys))
		if checkErr != nil {
			return nil, service.BillingCommitFailure(errors.Join(err, checkErr), false)
		}
		confirmed := make(map[service.UsageBillingEventKey]bool)
		for stored.Next() {
			var key service.UsageBillingEventKey
			var state string
			var result []byte
			if checkErr = stored.Scan(&key.RequestID, &key.APIKeyID, &state, &result); checkErr != nil {
				break
			}
			if state == "blocked" && rows[key].state == "blocked" {
				confirmed[key] = true
				continue
			}
			if state != "applied" && state != "complete" && state != "legacy" {
				checkErr = service.ErrUsageBillingOutcomeUnknown
				break
			}
			recovery := rows[key].recovered
			if checkErr = json.Unmarshal(result, &recovery.Result); checkErr != nil {
				break
			}
			recovery.Settled = state != "legacy" && recovery.Result.Applied
			recovery.NeedsCache = state == "applied"
			// A concurrent settler may own this receipt. Only a confirmed
			// local commit can emit first-application notifications.
			recovery.Result.Applied = false
			confirmed[key] = true
		}
		checkErr = errors.Join(checkErr, stored.Err(), stored.Close())
		if checkErr != nil || len(confirmed) != len(rows) {
			return nil, service.BillingCommitFailure(errors.Join(err, checkErr), false)
		}
	}
	out := make([]*service.UsageBillingRecovery, len(keys))
	clear(seen)
	for i, key := range keys {
		if rows[key].state == "deferred" {
			out[i] = deferredStagedResult
			continue
		}
		if rows[key].state == "blocked" {
			if len(keys) == 1 {
				return nil, service.ErrUsageBillingRequestConflict
			}
			// A nil slot denotes only this blocked event; siblings committed.
			continue
		}
		copy := *rows[key].recovered
		if seen[key] {
			copy.Result.Applied = false
		}
		seen[key] = true
		out[i] = &copy
	}
	return out, nil
}

type stagedBillingUpdate struct {
	RequestID string          `json:"request_id"`
	APIKeyID  int64           `json:"api_key_id"`
	State     string          `json:"state"`
	Result    json.RawMessage `json:"result"`
}

func stagedKeyArrays(keys []service.UsageBillingEventKey) ([]string, []int64) {
	ids, apiKeys := make([]string, len(keys)), make([]int64, len(keys))
	for i, key := range keys {
		ids[i], apiKeys[i] = key.RequestID, key.APIKeyID
	}
	return ids, apiKeys
}

func readStagedBillingRows(ctx context.Context, tx *sql.Tx, owner string, keys []service.UsageBillingEventKey, attempts stagedAttempts) (map[service.UsageBillingEventKey]*stagedBillingRow, error) {
	ids, apiKeys := stagedKeyArrays(keys)
	tokens := make([]int64, len(keys))
	for i, key := range keys {
		tokens[i] = int64(attempts[key])
	}
	result, err := tx.QueryContext(ctx, `WITH locked AS MATERIALIZED (
 SELECT e.request_id,e.api_key_id,e.schema_version,e.payload,e.state,e.attempts,e.next_attempt_at,e.failure_code,e.result,e.request_fingerprint,k.token FROM usage_billing_events e
 JOIN (SELECT DISTINCT * FROM unnest($1::text[],$2::bigint[],$4::bigint[]) AS input(request_id,api_key_id,token)) k USING(request_id,api_key_id)
 ORDER BY e.request_id,e.api_key_id FOR UPDATE OF e)
 SELECT e.request_id,e.api_key_id,e.schema_version,e.payload,`+stagedClaimStateSQL+`,e.result,e.request_fingerprint FROM locked e`, pq.Array(ids), pq.Array(apiKeys), stagedBillingMaxAttempts, pq.Array(tokens))
	if err != nil {
		return nil, err
	}
	defer func() { _ = result.Close() }()
	rows := make(map[service.UsageBillingEventKey]*stagedBillingRow, len(keys))
	var quarantine []*stagedBillingRow
	var exhausted []service.UsageBillingEventKey
	for result.Next() {
		row := &stagedBillingRow{recovered: &service.UsageBillingRecovery{}}
		var version int
		var raw, stored []byte
		var fingerprint string
		if err := result.Scan(&row.key.RequestID, &row.key.APIKeyID, &version, &raw, &row.state, &stored, &fingerprint); err != nil {
			return nil, err
		}
		rows[row.key] = row
		if row.state == "exhausted" {
			exhausted = append(exhausted, row.key)
			row.state = "blocked"
		}
		if row.state == "blocked" || row.state == "deferred" {
			continue
		}
		event := &row.recovered.Event
		decodeErr := json.Unmarshal(raw, event)
		if decodeErr == nil && version != event.Version {
			decodeErr = service.ErrUsageBillingEventVersion
		}
		if decodeErr == nil {
			decodeErr = validateUsageBillingEvent(event, row.key, fingerprint)
		}
		if decodeErr == nil && (!boundedStagedBillingEvent(event) || invalidBillingPlatformCharge(&event.Command)) {
			decodeErr = service.ErrUsageBillingRequestConflict
		}
		if decodeErr != nil {
			if row.state != "pending" {
				return nil, decodeErr
			}
			// Finish reading the cursor before issuing updates on this tx.
			quarantine = append(quarantine, row)
			continue
		}
		if strconv.FormatInt(event.Command.UserID, 10) != owner {
			return nil, service.ErrUsageBillingRequestConflict
		}
		switch row.state {
		case "pending":
		case "applied", "complete", "legacy":
			if len(stored) > 0 {
				if err := json.Unmarshal(stored, &row.recovered.Result); err != nil {
					return nil, err
				}
			}
			row.recovered.Settled = row.state != "legacy" && row.recovered.Result.Applied
			row.recovered.Result.Applied = false
			row.recovered.NeedsCache = row.state == "applied"
		default:
			return nil, service.ErrUsageBillingRequestConflict
		}
	}
	if err := result.Err(); err != nil {
		return nil, err
	}
	if err := quarantineExhaustedEvents(ctx, tx, exhausted); err != nil {
		return nil, err
	}
	for _, row := range quarantine {
		if _, err := tx.ExecContext(ctx, `UPDATE usage_billing_events SET state='blocked',
            failure_code='request_conflict'
            WHERE request_id=$1 AND api_key_id=$2 AND state='pending'`, row.key.RequestID, row.key.APIKeyID); err != nil {
			return nil, err
		}
		row.state = "blocked"
	}
	for _, key := range keys {
		if rows[key] == nil {
			return nil, sql.ErrNoRows
		}
	}
	return rows, nil
}

func (r *usageBillingRepository) applyStagedBatchEffects(ctx context.Context, tx *sql.Tx, user int64, cmds []*service.UsageBillingCommand, applied []bool, outcomes []service.UsageBillingBatchOutcome) error {
	return applyUsageBillingBatchEffects(ctx, tx, user, cmds, applied, outcomes, true)
}

func applyBillingBatchQuotas(ctx context.Context, tx *sql.Tx, user int64, cmds []*service.UsageBillingCommand, applied []bool, outcomes []service.UsageBillingBatchOutcome) error {
	if err := applyUsageBillingBatchAPIKeys(ctx, tx, cmds, applied, outcomes); err != nil {
		return err
	}
	if err := applyUsageBillingBatchAccountQuotas(ctx, tx, cmds, applied, outcomes); err != nil {
		return err
	}
	hasPlatformUsage := false
	for i, c := range cmds {
		if !applied[i] {
			continue
		}
		if invalidBillingPlatformCharge(c) {
			return service.ErrUsageBillingRequestConflict
		}
		hasPlatformUsage = hasPlatformUsage || c.PlatformQuotaCost > 0
	}
	if !hasPlatformUsage {
		return nil
	}
	quotaIDs, err := lockBillingPlatformQuotas(ctx, tx, user)
	if err != nil {
		return err
	}
	for i, c := range cmds {
		if applied[i] && c.PlatformQuotaCost > 0 {
			matched, err := applyBillingPlatformQuota(ctx, tx, c, quotaIDs)
			if err != nil {
				return err
			}
			outcomes[i].Result.PlatformQuotaEvaluated = true
			outcomes[i].Result.PlatformQuotaApplied = matched
		}
	}
	return nil
}
