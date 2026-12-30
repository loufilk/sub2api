package repository

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/service"
)

var _ service.DurableUsageBillingRepository = (*usageBillingRepository)(nil)

func (r *usageBillingRepository) StageUsageBilling(ctx context.Context, cmd *service.UsageBillingCommand, usage *service.UsageLog) error {
	_, err := r.StageUsageBillingForReceipt(ctx, cmd, usage)
	return err
}

func (r *usageBillingRepository) StageUsageBillingForReceipt(ctx context.Context, cmd *service.UsageBillingCommand, usage *service.UsageLog) (bool, error) {
	return r.stageUsageBilling(ctx, cmd, usage, false)
}

func (r *usageBillingRepository) stageUsageBilling(ctx context.Context, cmd *service.UsageBillingCommand, usage *service.UsageLog, requirePersonalLease bool) (bool, error) {
	if !validUsageBillingPair(cmd, usage) || cmd.APIKeyID <= 0 || cmd.UserID <= 0 {
		return false, service.ErrUsageBillingRequestConflict
	}
	releaseSQL, err := r.admission.acquireSQL(ctx, r.db.Stats().MaxOpenConnections)
	if err != nil {
		return false, err
	}
	defer releaseSQL()
	cmd.Normalize()
	e := service.UsageBillingEvent{Version: 1, Command: *cmd, Usage: *usage}
	e.Usage.User, e.Usage.APIKey, e.Usage.Account, e.Usage.Group, e.Usage.Subscription = nil, nil, nil, nil, nil
	if e.Usage.CreatedAt.IsZero() {
		e.Usage.CreatedAt = time.Now().UTC()
	}
	raw, err := json.Marshal(e)
	if err != nil {
		return false, err
	}
	command, err := json.Marshal(e.Command)
	if err != nil {
		return false, err
	}
	tx, err := r.db.BeginTx(ctx, nil)
	if err != nil {
		return false, err
	}
	defer func() { _ = tx.Rollback() }()
	inserted, err := tx.ExecContext(ctx, `INSERT INTO usage_billing_events
		(request_id,api_key_id,request_fingerprint,schema_version,payload,observed_at)
		VALUES($1,$2,$3,1,$4::jsonb,$5) ON CONFLICT(request_id,api_key_id) DO NOTHING`,
		cmd.RequestID, cmd.APIKeyID, cmd.RequestFingerprint, string(raw), e.Usage.CreatedAt)
	if err != nil {
		return false, err
	}
	n, err := inserted.RowsAffected()
	if err != nil {
		return false, err
	}
	// Keep the first immutable usage snapshot. Repeated delivery may observe a
	// later wall clock, but must never change the command, owner or monetary basis.
	var same bool
	err = tx.QueryRowContext(ctx, `SELECT schema_version=1 AND request_fingerprint=$3 AND ((payload->'command')-'PlatformUsageAt')=($4::jsonb-'PlatformUsageAt')
		FROM usage_billing_events WHERE request_id=$1 AND api_key_id=$2`, cmd.RequestID, cmd.APIKeyID, cmd.RequestFingerprint, string(command)).Scan(&same)
	if err != nil {
		return false, err
	}
	if !same {
		return false, service.ErrUsageBillingRequestConflict
	}
	if requirePersonalLease && n == 1 {
		// The direct debit consumes this exact lease in its own transaction.
		// If its COMMIT response was lost, the missing row rolls back the event
		// as well. Never infer a new charge from time or a request ID alone.
		result, err := tx.ExecContext(ctx, `UPDATE personal_transfer_leases
			SET funding_state=CASE WHEN funding_state='legacy' THEN 'legacy' ELSE 'bounded' END,
			    reserved_amount=CASE WHEN funding_state<>'legacy' THEN greatest(reserved_amount,$4::numeric) END
			WHERE id=$1 AND user_id=$2
			  AND EXISTS (SELECT 1 FROM api_keys WHERE id=$3 AND user_id=$2 AND team_id IS NULL)`,
			cmd.FundingLeaseID, cmd.UserID, cmd.APIKeyID, cmd.BalanceCost)
		if err != nil {
			return false, err
		}
		if count, err := result.RowsAffected(); err != nil || count == 0 {
			return false, err
		}
	}
	if err = tx.Commit(); err == nil {
		return n == 1, nil
	}
	// A lost COMMIT response is not proof of rollback. Check a fresh connection
	// before returning; do not re-run either the model or a monetary operation.
	check, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()
	var stored bool
	checkErr := r.db.QueryRowContext(check, `SELECT schema_version=1 AND request_fingerprint=$3 AND ((payload->'command')-'PlatformUsageAt')=($4::jsonb-'PlatformUsageAt')
		FROM usage_billing_events WHERE request_id=$1 AND api_key_id=$2`, cmd.RequestID, cmd.APIKeyID, cmd.RequestFingerprint, string(command)).Scan(&stored)
	if checkErr == nil && stored {
		// Another transaction could have inserted the same command after a
		// rollback. The read proves the command exists, not who created it.
		return false, nil
	}
	return false, service.BillingCommitFailure(errors.Join(err, checkErr), false)
}

func validateUsageBillingEvent(e *service.UsageBillingEvent, key service.UsageBillingEventKey, fingerprint string) error {
	if e.Version != 1 {
		return service.ErrUsageBillingEventVersion
	}
	c, u := &e.Command, &e.Usage
	if c.RequestID != key.RequestID || c.APIKeyID != key.APIKeyID || c.RequestFingerprint != fingerprint ||
		u.RequestID != c.RequestID || u.APIKeyID != c.APIKeyID || u.UserID != c.UserID || u.AccountID != c.AccountID ||
		u.CreatedAt.IsZero() || u.User != nil || u.APIKey != nil || u.Account != nil || u.Group != nil || u.Subscription != nil {
		return service.ErrUsageBillingRequestConflict
	}
	return nil
}

func (r *usageBillingRepository) ApplyStagedUsageBilling(ctx context.Context, key service.UsageBillingEventKey) (_ *service.UsageBillingRecovery, err error) {
	return r.settleStagedUsageBilling(ctx, key, false)
}

// RecoverStagedUsageBilling lets the serial recovery worker move past a wallet
// with in-flight work. The durable event stays available for a later cycle.
func (r *usageBillingRepository) RecoverStagedUsageBilling(ctx context.Context, key service.UsageBillingEventKey) (*service.UsageBillingRecovery, error) {
	return r.settleStagedUsageBilling(ctx, key, true)
}

func (r *usageBillingRepository) settleStagedUsageBilling(ctx context.Context, key service.UsageBillingEventKey, recovery bool) (*service.UsageBillingRecovery, error) {
	// Use the immutable staged owner for both live delivery and recovery. This
	// indexed lookup releases its connection before a hot wallet starts waiting.
	var owner string
	releaseSQL, err := r.admission.acquireSQL(ctx, r.db.Stats().MaxOpenConnections)
	if err != nil {
		return nil, err
	}
	err = r.db.QueryRowContext(ctx, `SELECT COALESCE(payload #>> '{command,UserID}', '')
		FROM usage_billing_events WHERE request_id=$1 AND api_key_id=$2`, key.RequestID, key.APIKeyID).Scan(&owner)
	releaseSQL()
	if err != nil {
		return nil, err
	}
	out, err := r.stagedLanes.apply(ctx, owner, key, r, recovery)
	if errors.Is(err, errStagedBillingOwnerBusy) {
		if release, ok := r.admission.trySQL(r.db.Stats().MaxOpenConnections); ok {
			defer release()
			_, err = r.db.ExecContext(ctx, `WITH due AS (
				SELECT request_id,api_key_id FROM usage_billing_events
				WHERE request_id=$1 AND api_key_id=$2 AND state IN ('pending','applied') AND next_attempt_at<=NOW()
                AND failure_code IS DISTINCT FROM 'attempt_reserved'
				FOR UPDATE SKIP LOCKED
			) UPDATE usage_billing_events e SET next_attempt_at=NOW()+INTERVAL '1 second'
			FROM due WHERE e.request_id=due.request_id AND e.api_key_id=due.api_key_id`, key.RequestID, key.APIKeyID)
			return nil, err
		}
		return nil, nil
	}
	return out, err
}

// Exhausted pending events retain their immutable payload for reconciliation.
// Applied events only need cache work and never re-enter monetary settlement.
const stagedBillingMaxAttempts = 60

func (r *usageBillingRepository) applyStagedUsageBillingOne(ctx context.Context, key service.UsageBillingEventKey, owner string) (_ *service.UsageBillingRecovery, err error) {
	release, err := r.admission.acquire(ctx, owner, r.db.Stats().MaxOpenConnections)
	if err != nil {
		// A canceled owner waiter has no claim. Rotate only a due, unreserved
		// event, without waiting for a SQL permit or touching a concurrent owner.
		retryRelease, ok := r.admission.trySQL(r.db.Stats().MaxOpenConnections)
		if !ok {
			return nil, errors.Join(err, errors.New("record staged failure: no SQL permit"))
		}
		defer retryRelease()
		retry, cancel := context.WithTimeout(context.WithoutCancel(ctx), time.Second)
		defer cancel()
		_, backoffErr := r.db.ExecContext(retry, `UPDATE usage_billing_events SET
 state=CASE WHEN attempts >= $3-1 THEN 'blocked' ELSE 'pending' END,
 failure_code=CASE WHEN attempts >= $3-1 THEN 'retry_exhausted' ELSE 'apply_failed' END,
 attempts=CASE WHEN attempts >= $3 THEN attempts ELSE attempts+1 END,next_attempt_at=clock_timestamp()+INTERVAL '30 seconds'
 WHERE request_id=$1 AND api_key_id=$2 AND state='pending' AND next_attempt_at<=clock_timestamp()
 AND failure_code IS DISTINCT FROM 'attempt_reserved'`, key.RequestID, key.APIKeyID, stagedBillingMaxAttempts)
		if backoffErr != nil {
			err = errors.Join(err, fmt.Errorf("record staged failure: %w", backoffErr))
		}
		return nil, err
	}
	defer release()
	attempts, err := r.reserveStagedAttempts(ctx, []service.UsageBillingEventKey{key})
	if err != nil {
		return nil, err
	}
	defer func() { err = r.finishStagedFailure(ctx, attempts, err, false) }()
	tx, err := r.beginStagedTx(ctx, []service.UsageBillingEventKey{key})
	if err != nil {
		return nil, err
	}
	defer func() { _ = tx.Rollback() }()
	var raw, resultRaw []byte
	var state, fingerprint string
	var version int
	if err = tx.QueryRowContext(ctx, `WITH locked AS MATERIALIZED (
 SELECT schema_version,payload,state,result,request_fingerprint,attempts,failure_code,next_attempt_at,$4::integer AS token
		FROM usage_billing_events WHERE request_id=$1 AND api_key_id=$2 FOR UPDATE
	) SELECT schema_version,payload,`+stagedClaimStateSQL+`,result,request_fingerprint FROM locked`, key.RequestID, key.APIKeyID, stagedBillingMaxAttempts, attempts[key]).
		Scan(&version, &raw, &state, &resultRaw, &fingerprint); err != nil {
		return nil, err
	}
	if state == "deferred" {
		return nil, service.MarkRecoverableBatchFailure(errStagedDeferred)
	}
	if state == "exhausted" {
		if err = quarantineExhaustedEvents(ctx, tx, []service.UsageBillingEventKey{key}); err != nil {
			return nil, err
		}
		if err = tx.Commit(); err != nil {
			return nil, service.BillingCommitFailure(err, false)
		}
		return nil, service.ErrUsageBillingRequestConflict
	}
	recovered := &service.UsageBillingRecovery{}
	if err = json.Unmarshal(raw, &recovered.Event); err != nil {
		if state == "pending" {
			return nil, errors.Join(service.ErrUsageBillingRequestConflict, err)
		}
		return nil, err
	}
	if version != recovered.Event.Version {
		return nil, service.ErrUsageBillingEventVersion
	}
	if err = validateUsageBillingEvent(&recovered.Event, key, fingerprint); err != nil {
		return nil, err
	}
	if state == "applied" || state == "complete" || state == "legacy" {
		if len(resultRaw) > 0 {
			if err = json.Unmarshal(resultRaw, &recovered.Result); err != nil {
				return nil, err
			}
		}
		recovered.Settled = state != "legacy" && recovered.Result.Applied
		recovered.Result.Applied = false
		recovered.NeedsCache = state == "applied"
		return recovered, nil
	}
	if state != "pending" {
		return nil, service.ErrUsageBillingRequestConflict
	}
	cmd := &recovered.Event.Command
	if !boundedStagedBillingEvent(&recovered.Event) || invalidBillingPlatformCharge(cmd) {
		return nil, service.ErrUsageBillingRequestConflict
	}
	applied, err := r.claimUsageBillingKey(ctx, tx, cmd)
	if err != nil {
		return nil, err
	}
	if !applied {
		// An old hot/archive claim may predate this journal. Do not reconstruct
		// or alter historical usage or reapply its post-commit monetary effects.
		_, err = tx.ExecContext(ctx, `UPDATE usage_billing_events SET state='legacy',completed_at=NOW(),failure_code=NULL,result='{}',attempts=attempts-1
			WHERE request_id=$1 AND api_key_id=$2`, key.RequestID, key.APIKeyID)
		if err != nil {
			return nil, err
		}
		if commitErr := tx.Commit(); commitErr != nil {
			check, cancel := context.WithTimeout(context.WithoutCancel(ctx), 500*time.Millisecond)
			defer cancel()
			var stored string
			probeErr := r.db.QueryRowContext(check, "SELECT state FROM usage_billing_events WHERE request_id=$1 AND api_key_id=$2", key.RequestID, key.APIKeyID).Scan(&stored)
			if probeErr != nil || stored != "legacy" {
				return nil, service.BillingCommitFailure(errors.Join(commitErr, probeErr), false)
			}
		}
		return recovered, nil
	}
	var existing bool
	if err = tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM usage_logs WHERE request_id=$1 AND api_key_id=$2)`, key.RequestID, key.APIKeyID).Scan(&existing); err != nil {
		return nil, err
	}
	if existing {
		// A pre-existing usage row without our committed claim is not authority
		// to back-charge an old failed/zero-cost request automatically.
		return nil, service.ErrUsageBillingRequestConflict
	}
	recovered.Result.Applied = true
	if err = r.prepareUsageDebit(ctx, tx, cmd, false, true); err != nil {
		return nil, err
	}
	if err = insertUsageBillingQuote(ctx, tx, cmd); err != nil {
		return nil, err
	}
	if err = execUsageLogInsertNoResult(ctx, tx, prepareUsageLogInsert(&recovered.Event.Usage), true); err != nil {
		return nil, err
	}
	if err = r.applyUsageBillingEffects(ctx, tx, cmd, &recovered.Result); err != nil {
		return nil, err
	}
	encodedResult, err := json.Marshal(recovered.Result)
	if err != nil {
		return nil, err
	}
	_, err = tx.ExecContext(ctx, `UPDATE usage_billing_events SET state='applied',attempts=attempts-1,result=$3::jsonb,
		applied_at=NOW(),failure_code=NULL,next_attempt_at=NOW() WHERE request_id=$1 AND api_key_id=$2`,
		key.RequestID, key.APIKeyID, string(encodedResult))
	if err != nil {
		return nil, err
	}
	if err = tx.Commit(); err == nil {
		recovered.Settled = true
		recovered.NeedsCache = true
		return recovered, nil
	}
	// Inspect durable evidence before any replay. A later retry takes the row
	// lock again, so even a transaction still resolving here cannot double debit.
	check, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()
	var committedState string
	var committedResult []byte
	checkErr := r.db.QueryRowContext(check, `SELECT state,result FROM usage_billing_events
		WHERE request_id=$1 AND api_key_id=$2`, key.RequestID, key.APIKeyID).Scan(&committedState, &committedResult)
	if checkErr == nil && (committedState == "applied" || committedState == "complete") {
		if checkErr = json.Unmarshal(committedResult, &recovered.Result); checkErr == nil {
			recovered.Settled = recovered.Result.Applied
			recovered.Result.Applied = false
			recovered.NeedsCache = committedState == "applied"
			return recovered, nil
		}
	}
	return nil, service.BillingCommitFailure(errors.Join(err, checkErr), false)
}

func (r *usageBillingRepository) AcknowledgeUsageBillingCache(ctx context.Context, key service.UsageBillingEventKey) error {
	release, err := r.admission.acquireSQL(ctx, r.db.Stats().MaxOpenConnections)
	if err != nil {
		return err
	}
	defer release()
	_, err = r.db.ExecContext(ctx, `UPDATE usage_billing_events SET state='complete',completed_at=NOW(),failure_code=NULL
		WHERE request_id=$1 AND api_key_id=$2 AND state='applied'`, key.RequestID, key.APIKeyID)
	return err
}

func (r *usageBillingRepository) DeferUsageBillingCache(ctx context.Context, key service.UsageBillingEventKey) error {
	release, ok := r.admission.trySQL(r.db.Stats().MaxOpenConnections)
	if !ok {
		return nil
	}
	defer release()
	_, err := r.db.ExecContext(ctx, `UPDATE usage_billing_events SET next_attempt_at=NOW()+INTERVAL '30 seconds',
		attempts=attempts+1,failure_code='cache_invalidation_failed' WHERE request_id=$1 AND api_key_id=$2 AND state='applied'`, key.RequestID, key.APIKeyID)
	return err
}
