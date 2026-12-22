//go:build unit

package repository

import (
	"bytes"
	"compress/gzip"
	"context"
	"database/sql"
	"database/sql/driver"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/Wei-Shaw/sub2api/internal/config"
	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/klauspost/compress/zstd"
	"github.com/stretchr/testify/require"
)

func TestV2305OptRepo_UsageBillingDedupAndMergeSettlement(t *testing.T) {

	for _, mode := range []string{"immediate", "merged"} {
		t.Run(mode, func(t *testing.T) {
			ctx := context.Background()
			db, mock, err := sqlmock.New()
			require.NoError(t, err)
			defer db.Close()
			repo := &usageBillingRepository{db: db}
			cost := 1.25
			billingMode := string(service.BillingModeToken)
			cmd := service.UsageBillingCommand{
				RequestID: "synthetic-request", APIKeyID: 101, UserID: 42, AccountID: 3,
				BalanceCost: cost, QuotedActualCost: &cost, BillingType: service.BillingTypeBalance,
			}
			cmd.Normalize()
			usage := service.UsageLog{
				RequestID: cmd.RequestID, APIKeyID: cmd.APIKeyID, UserID: cmd.UserID, AccountID: cmd.AccountID,
				Model: "synthetic", ActualCost: cost, BillingMode: &billingMode, CreatedAt: time.Unix(1700000000, 0).UTC(),
			}
			merged := mode == "merged"
			if merged {
				repo.EnableBalanceMerge(service.BalanceMergeScope{Users: map[int64]bool{cmd.UserID: true}})
			}
			const claim = `INSERT INTO usage_billing_dedup .*ON CONFLICT \(request_id, api_key_id\) DO NOTHING RETURNING id`
			mock.ExpectBegin()
			mock.ExpectQuery(claim).WithArgs(cmd.RequestID, cmd.APIKeyID, cmd.RequestFingerprint).
				WillReturnRows(sqlmock.NewRows([]string{"id"}).AddRow(1))
			mock.ExpectQuery("SELECT request_fingerprint FROM usage_billing_dedup_archive").
				WithArgs(cmd.RequestID, cmd.APIKeyID).WillReturnError(sql.ErrNoRows)
			var payer, debit driver.Value
			if merged {
				mock.ExpectQuery("INSERT INTO billing_balance_settlements .*u.subsite_id IS NULL.*RETURNING id").
					WithArgs(cmd.RequestID, cmd.APIKeyID, cmd.RequestFingerprint, cmd.UserID, cost).
					WillReturnRows(sqlmock.NewRows([]string{"id"}).AddRow(17))
			} else {
				payer, debit = cmd.UserID, cost
				mock.ExpectQuery(conditionalBalanceDeductSQL).WithArgs(cost, cmd.UserID).
					WillReturnRows(sqlmock.NewRows([]string{"balance"}).AddRow(98.75))
				expectNoAutoCreditConfig(mock)
			}
			mock.ExpectExec("INSERT INTO usage_billing_quotes .*debited_user_id,wallet_debit").
				WithArgs(cmd.RequestID, cmd.APIKeyID, cmd.RequestFingerprint, "1.25", cost, payer, debit).
				WillReturnResult(sqlmock.NewResult(1, 1))
			mock.ExpectQuery("INSERT INTO usage_logs .*RETURNING id, created_at").
				WillReturnRows(sqlmock.NewRows([]string{"id", "created_at"}).AddRow(23, usage.CreatedAt))
			if merged {
				mock.ExpectExec(`INSERT INTO billing_balance_pending .*FROM billing_balance_settlements WHERE id=\$1 .*event_count=p.event_count\+1`).
					WithArgs(17).WillReturnResult(sqlmock.NewResult(1, 1))
			}
			mock.ExpectCommit()
			got, err := repo.ApplyUsage(ctx, &cmd, &usage)
			require.NoError(t, err)
			require.True(t, got.Result.Applied)
			require.True(t, got.Settled)
			require.Equal(t, merged, got.Result.BalanceQueued)
			require.Equal(t, int64(23), got.Event.Usage.ID)
			if merged {
				require.Nil(t, got.Result.NewBalance)
			} else {
				require.Equal(t, 98.75, *got.Result.NewBalance)
			}

			// Replay the committed row. SQLMock's ordered expectations forbid a second debit or enqueue.
			stored := got.Event.Usage
			row := []driver.Value{stored.ID}
			for _, v := range prepareUsageLogInsert(&stored).args {
				row = append(row, v)
			}
			mock.ExpectBegin()
			mock.ExpectQuery(claim).WithArgs(cmd.RequestID, cmd.APIKeyID, cmd.RequestFingerprint).WillReturnError(sql.ErrNoRows)
			mock.ExpectQuery("SELECT request_fingerprint FROM usage_billing_dedup WHERE").
				WithArgs(cmd.RequestID, cmd.APIKeyID).WillReturnRows(sqlmock.NewRows([]string{"request_fingerprint"}).AddRow(cmd.RequestFingerprint))
			mock.ExpectQuery(`SELECT .* FROM usage_logs WHERE request_id=\$1 AND api_key_id=\$2 AND user_id=\$3`).
				WithArgs(cmd.RequestID, cmd.APIKeyID, cmd.UserID).WillReturnRows(sqlmock.NewRows(strings.Split(usageLogSelectColumns, ", ")).AddRow(row...))
			mock.ExpectRollback()
			replay, err := repo.ApplyUsage(ctx, &cmd, &usage)
			require.NoError(t, err)
			require.False(t, replay.Result.Applied)
			require.False(t, replay.Result.BalanceQueued)
			require.Nil(t, replay.Result.NewBalance)
			require.True(t, replay.Settled)
			require.Equal(t, stored.ID, replay.Event.Usage.ID)
			require.Equal(t, cost, replay.Event.Usage.ActualCost)
			if merged {
				// The worker debits the wallet, publishes proof and releases exactly the queued event.
				mock.ExpectBegin()
				mock.ExpectQuery("SELECT pg_try_advisory_xact_lock").WillReturnRows(sqlmock.NewRows([]string{"leader"}).AddRow(true))
				mock.ExpectExec("SET LOCAL lock_timeout").WillReturnResult(sqlmock.NewResult(0, 0))
				mock.ExpectQuery("SELECT array_agg.*FROM billing_balance_settlements.*FOR UPDATE SKIP LOCKED").
					WithArgs(service.BalanceSettlementBatchSize, 0).WillReturnRows(sqlmock.NewRows([]string{"ids", "age"}).AddRow("{17}", 1))
				mock.ExpectExec("SAVEPOINT wallet_batch").WillReturnResult(sqlmock.NewResult(0, 0))
				mock.ExpectQuery(`WITH totals AS .*sum\(amount_usd\).*GROUP BY user_id.*UPDATE users u SET balance=u.balance-t.amount`).
					WithArgs("{17}").WillReturnRows(sqlmock.NewRows([]string{"id", "balance", "notify", "amount", "n", "api_key_id", "request_id"}).
					AddRow(cmd.UserID, 98.75, false, cost, 1, cmd.APIKeyID, cmd.RequestID))
				mock.ExpectQuery("WITH proven AS .*UPDATE usage_billing_quotes .*wallet_debit=s.amount_usd.*q.wallet_debit IS NULL").
					WithArgs("{17}").WillReturnRows(sqlmock.NewRows([]string{"n", "configured"}).AddRow(1, "{}"))
				mock.ExpectQuery("WITH removed AS .*DELETE FROM billing_balance_settlements .*UPDATE billing_balance_pending .*event_count=p.event_count-t.n").
					WithArgs("{17}").WillReturnRows(sqlmock.NewRows([]string{"removed"}).AddRow(1))
				mock.ExpectExec("RELEASE SAVEPOINT wallet_batch").WillReturnResult(sqlmock.NewResult(0, 0))
				mock.ExpectCommit()
				batch, err := repo.FlushBalanceSettlements(ctx)
				require.NoError(t, err)
				require.Equal(t, 1, batch.Selected)
				require.Zero(t, batch.Deferred)
				require.Len(t, batch.Results, 1)
				require.Equal(t, cmd.UserID, batch.Results[0].UserID)
				require.Equal(t, cost, batch.Results[0].Amount)
				require.Equal(t, 98.75, batch.Results[0].NewBalance)
			}
			require.NoError(t, mock.ExpectationsWereMet())
		})
	}
}

func TestV2305OptRepo_UpstreamCompressionBehavior(t *testing.T) {
	payload := []byte(`{"model":"synthetic","messages":[{"role":"user","content":"` + strings.Repeat("fixture-", 512) + `"}]}`)
	for _, coding := range []string{"gzip", "zstd"} {
		t.Run(coding, func(t *testing.T) {
			req, err := http.NewRequest(http.MethodPost, "https://synthetic.invalid/v1/chat/completions", bytes.NewReader(payload))
			require.NoError(t, err)
			req.Header.Set("Content-Type", "application/json")

			var encoded []byte
			transport := &upstreamRequestCompressionTransport{
				rules: []config.UpstreamRequestCompressionRule{{Origin: "https://synthetic.invalid", Encoding: coding}},
				base: roundTripFunc(func(wire *http.Request) (*http.Response, error) {
					defer wire.Body.Close()
					require.Equal(t, coding, wire.Header.Get("Content-Encoding"))
					data, err := io.ReadAll(wire.Body)
					require.NoError(t, err)
					encoded = data
					require.Equal(t, int64(len(encoded)), wire.ContentLength)
					require.Less(t, len(encoded), len(payload))
					return &http.Response{StatusCode: http.StatusOK, Body: http.NoBody}, nil
				}),
			}
			resp, err := transport.RoundTrip(req)
			require.NoError(t, err)
			require.NoError(t, resp.Body.Close())
			require.Empty(t, req.Header.Get("Content-Encoding"))
			replay, err := req.GetBody()
			require.NoError(t, err)
			plain, err := io.ReadAll(replay)
			require.NoError(t, err)
			require.NoError(t, replay.Close())
			require.Equal(t, payload, plain)
			var decoded []byte
			if coding == "gzip" {
				zr, e := gzip.NewReader(bytes.NewReader(encoded))
				require.NoError(t, e)
				decoded, e = io.ReadAll(zr)
				require.NoError(t, e)
				require.NoError(t, zr.Close())
			} else {
				zr, e := zstd.NewReader(bytes.NewReader(encoded))
				require.NoError(t, e)
				decoded, e = io.ReadAll(zr)
				require.NoError(t, e)
				zr.Close()
			}
			require.Equal(t, payload, decoded)
		})
	}

}
