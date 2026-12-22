//go:build unit

package repository

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/stretchr/testify/require"
)

func TestUsageBillingStageClassification(t *testing.T) {
	err := service.WrapUsageBillingStageError(service.UsageBillingStageBeginTx, service.UsageBillingCertaintyDefiniteFailure, "r", errors.New("begin"))
	stage, certainty, id := service.ClassifyUsageBillingError(err)
	if stage != service.UsageBillingStageBeginTx || certainty != service.UsageBillingCertaintyDefiniteFailure || id != "r" {
		t.Fatalf("got %q %q %q", stage, certainty, id)
	}
}

func TestUsageBillingLegacyRecoveryCommitUnknownClassification(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	defer func() { _ = db.Close() }()

	key := service.UsageBillingEventKey{RequestID: "legacy-commit-unknown", APIKeyID: 2}
	cmd := service.UsageBillingCommand{RequestID: key.RequestID, APIKeyID: key.APIKeyID, UserID: 1, AccountID: 3}
	cmd.Normalize()
	payload, err := json.Marshal(service.UsageBillingEvent{
		Version: 1,
		Command: cmd,
		Usage: service.UsageLog{
			RequestID: key.RequestID, APIKeyID: key.APIKeyID, UserID: cmd.UserID, AccountID: cmd.AccountID,
			CreatedAt: time.Now(),
		},
	})
	require.NoError(t, err)

	mock.ExpectBegin()
	mock.ExpectQuery("SELECT schema_version,payload,state,result,request_fingerprint").
		WithArgs(key.RequestID, key.APIKeyID).
		WillReturnRows(sqlmock.NewRows([]string{"schema_version", "payload", "state", "result", "request_fingerprint"}).
			AddRow(1, payload, "pending", nil, cmd.RequestFingerprint))
	mock.ExpectQuery("INSERT INTO usage_billing_dedup").
		WithArgs(key.RequestID, key.APIKeyID, cmd.RequestFingerprint).
		WillReturnRows(sqlmock.NewRows([]string{"id"}))
	mock.ExpectQuery("SELECT request_fingerprint.*FROM usage_billing_dedup WHERE").
		WithArgs(key.RequestID, key.APIKeyID).
		WillReturnRows(sqlmock.NewRows([]string{"request_fingerprint"}).AddRow(cmd.RequestFingerprint))
	mock.ExpectExec("UPDATE usage_billing_events SET state='legacy'").
		WithArgs(key.RequestID, key.APIKeyID).
		WillReturnResult(sqlmock.NewResult(0, 1))
	commitErr := errors.New("legacy commit response lost")
	mock.ExpectCommit().WillReturnError(commitErr)
	mock.ExpectExec("UPDATE usage_billing_events SET state=\\$3,failure_code=\\$4").
		WithArgs(key.RequestID, key.APIKeyID, "pending", "apply_failed").
		WillReturnResult(sqlmock.NewResult(0, 1))

	_, err = (&usageBillingRepository{db: db}).applyStagedUsageBillingOne(context.Background(), key, "1")
	require.ErrorIs(t, err, service.ErrUsageBillingOutcomeUnknown)
	require.ErrorIs(t, err, commitErr)
	stage, certainty, id := service.ClassifyUsageBillingError(err)
	require.Equal(t, service.UsageBillingStageCommitTx, stage)
	require.Equal(t, service.UsageBillingCertaintyOutcomeUnknown, certainty)
	require.Equal(t, key.RequestID, id)
	require.NoError(t, mock.ExpectationsWereMet())
}
