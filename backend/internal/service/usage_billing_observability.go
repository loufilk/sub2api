package service

import (
	"errors"
	"fmt"
	"sync"
)

type UsageBillingStage string

const (
	UsageBillingStageQueueSubmit   UsageBillingStage = "queue_submit"
	UsageBillingStageWaitSQLPermit UsageBillingStage = "wait_sql_permit"
	UsageBillingStageBeginTx       UsageBillingStage = "begin_tx"
	UsageBillingStageClaimDedup    UsageBillingStage = "claim_dedup"
	UsageBillingStageWriteEffects  UsageBillingStage = "write_effects"
	UsageBillingStageCommitTx      UsageBillingStage = "commit_tx"
	UsageBillingStageStageRecovery UsageBillingStage = "stage_recovery"
	UsageBillingStagePostCommitAck UsageBillingStage = "post_commit_ack"
)

type UsageBillingOutcomeCertainty string

const (
	UsageBillingCertaintyDefiniteFailure UsageBillingOutcomeCertainty = "definite_failure"
	UsageBillingCertaintyOutcomeUnknown  UsageBillingOutcomeCertainty = "outcome_unknown"
)

type UsageBillingStageError struct {
	Stage            UsageBillingStage
	Certainty        UsageBillingOutcomeCertainty
	BillingRequestID string
	Err              error
}

func (e *UsageBillingStageError) Error() string {
	if e == nil || e.Err == nil {
		return "usage billing failed"
	}
	return e.Err.Error()
}
func (e *UsageBillingStageError) Unwrap() error {
	if e == nil {
		return nil
	}
	return e.Err
}

func WrapUsageBillingStageError(stage UsageBillingStage, certainty UsageBillingOutcomeCertainty, billingRequestID string, err error) error {
	if err == nil {
		return nil
	}
	var inner *UsageBillingStageError
	if errors.As(err, &inner) {
		if billingRequestID == "" {
			billingRequestID = inner.BillingRequestID
		}
		if errors.Is(err, ErrUsageBillingOutcomeUnknown) {
			inner.Certainty = UsageBillingCertaintyOutcomeUnknown
		}
		if inner.BillingRequestID == "" {
			inner.BillingRequestID = billingRequestID
		}
		return err
	}
	if errors.Is(err, ErrUsageBillingOutcomeUnknown) {
		certainty = UsageBillingCertaintyOutcomeUnknown
	}
	return &UsageBillingStageError{Stage: stage, Certainty: certainty, BillingRequestID: billingRequestID, Err: err}
}

func ClassifyUsageBillingError(err error) (UsageBillingStage, UsageBillingOutcomeCertainty, string) {
	var stageErr *UsageBillingStageError
	if errors.As(err, &stageErr) {
		certainty := stageErr.Certainty
		if errors.Is(err, ErrUsageBillingOutcomeUnknown) {
			certainty = UsageBillingCertaintyOutcomeUnknown
		}
		return stageErr.Stage, certainty, stageErr.BillingRequestID
	}
	if errors.Is(err, ErrUsageBillingOutcomeUnknown) {
		return UsageBillingStageCommitTx, UsageBillingCertaintyOutcomeUnknown, ""
	}
	return UsageBillingStageWriteEffects, UsageBillingCertaintyDefiniteFailure, ""
}

var usageBillingFailureMetrics = struct {
	sync.Mutex
	counts map[string]uint64
}{counts: make(map[string]uint64)}

func RecordUsageBillingFailureMetric(stage UsageBillingStage, certainty UsageBillingOutcomeCertainty) {
	usageBillingFailureMetrics.Lock()
	defer usageBillingFailureMetrics.Unlock()
	usageBillingFailureMetrics.counts[fmt.Sprintf("%s:%s", stage, certainty)]++
}
func SnapshotUsageBillingFailureMetrics() map[string]uint64 {
	usageBillingFailureMetrics.Lock()
	defer usageBillingFailureMetrics.Unlock()
	out := make(map[string]uint64, len(usageBillingFailureMetrics.counts))
	for k, v := range usageBillingFailureMetrics.counts {
		out[k] = v
	}
	return out
}
func ResetUsageBillingFailureMetricsForTest() {
	usageBillingFailureMetrics.Lock()
	defer usageBillingFailureMetrics.Unlock()
	usageBillingFailureMetrics.counts = make(map[string]uint64)
}
