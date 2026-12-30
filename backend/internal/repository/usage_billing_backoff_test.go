//go:build unit

package repository

import (
	"context"
	"errors"
	"testing"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/lib/pq"
	"github.com/stretchr/testify/require"
)

func TestStagedBatchBackoffLockOrder(t *testing.T) {
	for _, tc := range []struct {
		name  string
		first error
		retry bool
	}{
		{"unknown write outcome", errors.New("lost reply"), false},
		{"confirmed deadlock rollback", &pq.Error{Code: "40P01"}, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db, m, err := sqlmock.New()
			require.NoError(t, err)
			defer db.Close()
			cause := errors.New("failed before settlement")
			m.ExpectQuery("WITH due AS MATERIALIZED.*ORDER BY .*request_id,.*api_key_id FOR UPDATE").WillReturnRows(sqlmock.NewRows([]string{"id", "key", "attempt"}).AddRow("b", 7, 1).AddRow("a", 7, 1))
			m.ExpectBegin().WillReturnError(cause)
			const ordered = `WITH owned AS MATERIALIZED.*ORDER BY .*request_id,.*api_key_id FOR UPDATE.*UPDATE usage_billing_events`
			m.ExpectExec(ordered).WillReturnError(tc.first)
			if tc.retry {
				m.ExpectExec(ordered).WillReturnResult(sqlmock.NewResult(0, 2))
			}
			keys := []service.UsageBillingEventKey{{RequestID: "b", APIKeyID: 7}, {RequestID: "a", APIKeyID: 7}}
			_, err = (&usageBillingRepository{db: db}).applyStagedUsageBillingBatch(t.Context(), "1", keys)
			require.ErrorIs(t, err, cause)
			if !tc.retry && !errors.Is(err, tc.first) {
				t.Error("lost backoff failure")
			}
			if err := m.ExpectationsWereMet(); err != nil {
				t.Errorf("ordered backoff expectations: %v", err)
			}
		})
	}
}

func TestBillingRepairSingleBackoffUnknownOutcome(t *testing.T) {
	db, m, err := sqlmock.New()
	require.NoError(t, err)
	defer db.Close()
	cause := errors.New("failed before settlement")
	unknown := errors.New("lost failure update reply")
	m.ExpectQuery("WITH due AS MATERIALIZED").WillReturnRows(sqlmock.NewRows([]string{"id", "key", "attempt"}).AddRow("lost", 7, 1))
	m.ExpectBegin().WillReturnError(cause)
	m.ExpectExec("WITH owned AS MATERIALIZED.*attempts=k.token").WithArgs(sqlmock.AnyArg(), sqlmock.AnyArg(), "{1}", 60, false).WillReturnError(unknown)
	key := service.UsageBillingEventKey{RequestID: "lost", APIKeyID: 7}
	_, err = (&usageBillingRepository{db: db}).applyStagedUsageBillingOne(t.Context(), key, "1")
	require.ErrorIs(t, err, cause)
	require.ErrorIs(t, err, unknown)
	require.NoError(t, m.ExpectationsWereMet())
}

func TestBillingRepairSingleBackoffNoPermit(t *testing.T) {
	db, m, err := sqlmock.New()
	require.NoError(t, err)
	defer db.Close()
	db.SetMaxOpenConns(1)
	r := &usageBillingRepository{db: db}
	release, ok := r.admission.trySQL(1)
	require.True(t, ok)
	defer release()
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	_, err = r.applyStagedUsageBillingOne(ctx, service.UsageBillingEventKey{RequestID: "busy", APIKeyID: 7}, "1")
	require.ErrorIs(t, err, context.Canceled)
	require.ErrorContains(t, err, "record staged failure: no SQL permit")
	require.NoError(t, m.ExpectationsWereMet())
}

func TestBillingRepairReservationReplyLost(t *testing.T) {
	for _, batch := range []bool{false, true} {
		db, m, err := sqlmock.New()
		require.NoError(t, err)
		lost := errors.New("stream interrupted after partial RETURNING")
		m.ExpectQuery("WITH due AS MATERIALIZED").WillReturnRows(sqlmock.NewRows([]string{"id", "key", "attempt"}).AddRow("one", 7, 1).AddRow("two", 7, 1).RowError(1, lost))
		keys := []service.UsageBillingEventKey{{RequestID: "one", APIKeyID: 7}, {RequestID: "two", APIKeyID: 7}}
		r := &usageBillingRepository{db: db}
		if batch {
			_, err = r.applyStagedUsageBillingBatch(t.Context(), "1", keys)
		} else {
			_, err = r.applyStagedUsageBillingOne(t.Context(), keys[0], "1")
		}
		require.ErrorIs(t, err, lost)
		require.NoError(t, m.ExpectationsWereMet())
		db.Close()
	}
}

func expectAttemptReservation(m sqlmock.Sqlmock, keys ...service.UsageBillingEventKey) {
	rows := sqlmock.NewRows([]string{"request_id", "api_key_id", "attempts"})
	for _, k := range keys {
		rows.AddRow(k.RequestID, k.APIKeyID, 1)
	}
	m.ExpectQuery("WITH due AS MATERIALIZED.*FOR UPDATE.*RETURNING e.request_id,e.api_key_id,e.attempts").WillReturnRows(rows).RowsWillBeClosed()
}
