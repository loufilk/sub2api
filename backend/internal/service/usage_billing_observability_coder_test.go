package service

import (
	"errors"
	"testing"
)

func TestUsageBillingObservabilityCoder(t *testing.T) {
	ResetUsageBillingFailureMetricsForTest()
	base := errors.New("commit failed")
	wrapped := WrapUsageBillingStageError(UsageBillingStageCommitTx, UsageBillingCertaintyOutcomeUnknown, "req", errors.Join(ErrUsageBillingOutcomeUnknown, base))
	stage, certainty, id := ClassifyUsageBillingError(wrapped)
	if stage != UsageBillingStageCommitTx || certainty != UsageBillingCertaintyOutcomeUnknown || id != "req" {
		t.Fatalf("classification = %q %q %q", stage, certainty, id)
	}
	RecordUsageBillingFailureMetric(stage, certainty)
	if got := SnapshotUsageBillingFailureMetrics()["commit_tx:outcome_unknown"]; got != 1 {
		t.Fatalf("count = %d", got)
	}
}
