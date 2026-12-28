//go:build unit

package repository

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"encoding/json"
	"errors"
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"io"
	"math"
	"reflect"
	"strings"
	"testing"
	"time"

	"entgo.io/ent/dialect"
	entsql "entgo.io/ent/dialect/sql"
	"github.com/DATA-DOG/go-sqlmock"
	dbent "github.com/Wei-Shaw/sub2api/ent"
	"github.com/Wei-Shaw/sub2api/internal/pkg/timezone"
	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/lib/pq"
	"github.com/stretchr/testify/require"
)

// Simulate READ COMMITTED statement visibility without sockets or real data.
// Another committed transaction creates OpenAI quota ID 8 after Anthropic ID 7 writes.
type billingRepairQuotaDB struct {
	writes  []int64
	reads   []int64
	replace bool
	probed  int
	fail    bool
}

type billingRepairQuotaRows struct {
	columns []string
	row     []driver.Value
}

func (r *billingRepairQuotaRows) Columns() []string { return r.columns }
func (r *billingRepairQuotaRows) Close() error      { return nil }
func (r *billingRepairQuotaRows) Next(v []driver.Value) error {
	if r.row == nil {
		return io.EOF
	}
	copy(v, r.row)
	r.row = nil
	return nil
}

func (q *billingRepairQuotaDB) Driver() driver.Driver                        { return q }
func (q *billingRepairQuotaDB) Open(string) (driver.Conn, error)             { return q, nil }
func (q *billingRepairQuotaDB) Connect(context.Context) (driver.Conn, error) { return q, nil }
func (q *billingRepairQuotaDB) Close() error                                 { return nil }
func (q *billingRepairQuotaDB) Prepare(string) (driver.Stmt, error) {
	return nil, errors.New("unexpected prepare")
}
func (q *billingRepairQuotaDB) Begin() (driver.Tx, error) { return q, nil }
func (q *billingRepairQuotaDB) Rollback() error           { return nil }
func (q *billingRepairQuotaDB) Commit() error             { return nil }

var errBillingRepairQuotaRead = errors.New("injected quota read failure")

func (q *billingRepairQuotaDB) QueryContext(_ context.Context, query string, args []driver.NamedValue) (driver.Rows, error) {
	switch {
	case strings.Contains(query, "usage_platform_quota_effective"):
		q.reads = append(q.reads, args[0].Value.(int64))
		return &billingRepairQuotaRows{[]string{"d", "w", "m"}, []driver.Value{nil, nil, nil}}, nil
	case strings.Contains(query, "user_platform_quotas") && len(args) == 1:
		return &billingRepairQuotaRows{[]string{"platform", "id"}, []driver.Value{"anthropic", int64(7)}}, nil
	case strings.Contains(query, "user_platform_quotas") && len(args) == 2:
		r := &billingRepairQuotaRows{columns: []string{"id"}}
		switch args[1].Value {
		case "anthropic":
			if q.replace {
				q.probed++
				if q.probed == 1 {
					// Simulate FOR UPDATE waiting on a concurrent soft-delete (recheck returns 0),
					// followed by a fresh READ COMMITTED statement seeing replacement ID 19.
					r.row = []driver.Value{int64(0)}
				} else {
					r.row = []driver.Value{int64(19)}
				}
			} else {
				r.row = []driver.Value{int64(7)}
			}
		case "openai":
			if len(q.writes) > 0 {
				if q.fail {
					return nil, errBillingRepairQuotaRead
				}
				r.row = []driver.Value{int64(8)}
			}
		default:
			return nil, errors.New("unexpected platform")
		}
		return r, nil
	}
	return nil, errors.New("unexpected read: " + query)
}

func (q *billingRepairQuotaDB) ExecContext(_ context.Context, query string, args []driver.NamedValue) (driver.Result, error) {
	if strings.Contains(query, "INSERT INTO usage_platform_quota_totals") {
		q.writes = append(q.writes, args[0].Value.(int64))
		return driver.RowsAffected(1), nil
	}
	if strings.Contains(query, "FROM user_platform_quotas") && strings.Contains(query, "FOR UPDATE") {
		return driver.RowsAffected(1), nil
	}
	return nil, errors.New("unexpected write: " + query)
}

func billingRepairPlatformQuotaEvaluated(res *service.UsageBillingApplyResult) bool {
	if res == nil {
		return false
	}
	v := reflect.ValueOf(res).Elem().FieldByName("PlatformQuotaEvaluated")
	return v.IsValid() && v.Kind() == reflect.Bool && v.Bool()
}

func TestBillingRepairLoopQuotaVisibility(t *testing.T) {
	for _, tc := range []struct {
		name        string
		fail        bool
		applied     []bool
		want        []int64
		wantApplied []bool
	}{
		{"created_mid_batch", false, []bool{true, true, true, true}, []int64{7, 8, 8}, []bool{false, true, true, true}},
		{"duplicate_suppressed", false, []bool{true, true, false, true}, []int64{7, 8}, []bool{false, true, false, true}},
		{"read_error_propagates", true, []bool{true, true, true, true}, []int64{7}, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fake := &billingRepairQuotaDB{fail: tc.fail}
			db := sql.OpenDB(fake)
			defer db.Close()
			tx, err := db.Begin()
			if err != nil {
				t.Fatalf("begin tx: %v", err)
			}
			defer tx.Rollback()
			var cmds []*service.UsageBillingCommand
			var outcomes []service.UsageBillingBatchOutcome
			for i, p := range []string{"openai", "anthropic", "openai", "openai"} {
				cmds = append(cmds, &service.UsageBillingCommand{
					UserID:                42,
					PlatformQuotaPlatform: p,
					PlatformQuotaCost:     0.25,
					PlatformUsageAt:       time.Unix(1768000000+int64(i), 0),
				})
				outcomes = append(outcomes, service.UsageBillingBatchOutcome{
					Result: &service.UsageBillingApplyResult{Applied: tc.applied[i]},
				})
			}
			err = applyBillingBatchQuotas(t.Context(), tx, 42, cmds, tc.applied, outcomes)
			if tc.fail {
				if !errors.Is(err, errBillingRepairQuotaRead) {
					t.Fatalf("want errBillingRepairQuotaRead, got %v", err)
				}
				if outcomes[0].Result.PlatformQuotaApplied {
					t.Fatalf("absent limit at index 0 reported PlatformQuotaApplied=true")
				}
			} else if err != nil {
				t.Fatalf("applyBillingBatchQuotas unexpected err: %v", err)
			}
			if !reflect.DeepEqual(fake.reads, tc.want) || !reflect.DeepEqual(fake.writes, tc.want) {
				t.Fatalf("want quota IDs %v, read %v, wrote %v", tc.want, fake.reads, fake.writes)
			}
			if tc.wantApplied != nil {
				gotApplied := make([]bool, len(outcomes))
				for i, o := range outcomes {
					gotApplied[i] = o.Result.PlatformQuotaApplied
					if tc.applied[i] && !billingRepairPlatformQuotaEvaluated(o.Result) {
						t.Fatalf("index %d did not mark PlatformQuotaEvaluated=true (applied=%v)", i, gotApplied[i])
					}
				}
				if !reflect.DeepEqual(gotApplied, tc.wantApplied) {
					t.Fatalf("PlatformQuotaApplied vector = %v, want %v", gotApplied, tc.wantApplied)
				}
			}
		})
	}
}

func TestBillingRepairLoopQuotaReceipt(t *testing.T) {
	for _, path := range []string{"single", "batch"} {
		for _, platform := range []string{"openai", "anthropic"} {
			t.Run(path+"_"+platform, func(t *testing.T) {
				fake := &billingRepairQuotaDB{}
				db := sql.OpenDB(fake)
				defer db.Close()
				tx, err := db.Begin()
				if err != nil {
					t.Fatalf("begin tx: %v", err)
				}
				defer tx.Rollback()
				cmd := &service.UsageBillingCommand{
					UserID:                42,
					PlatformQuotaPlatform: platform,
					PlatformQuotaCost:     0.25,
					PlatformUsageAt:       time.Unix(1768000000, 0),
				}
				result := &service.UsageBillingApplyResult{Applied: true}
				if path == "single" {
					err = (&usageBillingRepository{}).applyUsageBillingEffects(t.Context(), tx, cmd, result)
				} else {
					err = applyBillingBatchQuotas(t.Context(), tx, 42, []*service.UsageBillingCommand{cmd}, []bool{true}, []service.UsageBillingBatchOutcome{{Result: result}})
				}
				if err != nil {
					t.Fatalf("quota apply err: %v", err)
				}
				var want []int64
				if platform == "anthropic" {
					want = []int64{7}
				}
				if !reflect.DeepEqual(fake.writes, want) || result.PlatformQuotaApplied != (len(want) > 0) {
					t.Fatalf("%s %s: quota writes=%v applied=%v want writes=%v", path, platform, fake.writes, result.PlatformQuotaApplied, want)
				}
				if !billingRepairPlatformQuotaEvaluated(result) {
					t.Fatalf("%s %s: PlatformQuotaEvaluated=false after SQL quota check", path, platform)
				}
			})
		}
	}

	t.Run("soft_delete_replacement_after_lock_wait", func(t *testing.T) {
		fake := &billingRepairQuotaDB{replace: true}
		db := sql.OpenDB(fake)
		defer db.Close()
		tx, err := db.Begin()
		if err != nil {
			t.Fatalf("begin tx: %v", err)
		}
		defer tx.Rollback()
		cmd := &service.UsageBillingCommand{
			UserID:                42,
			PlatformQuotaPlatform: "anthropic",
			PlatformQuotaCost:     0.25,
			PlatformUsageAt:       time.Unix(1768000000, 0),
		}
		result := &service.UsageBillingApplyResult{Applied: true}
		if err := (&usageBillingRepository{}).applyUsageBillingEffects(t.Context(), tx, cmd, result); err != nil {
			t.Fatalf("applyUsageBillingEffects err: %v", err)
		}
		if !reflect.DeepEqual(fake.writes, []int64{19}) || !result.PlatformQuotaApplied || !billingRepairPlatformQuotaEvaluated(result) {
			t.Fatalf("replacement quota failed: writes=%v applied=%v evaluated=%v", fake.writes, result.PlatformQuotaApplied, billingRepairPlatformQuotaEvaluated(result))
		}
	})

	t.Run("invalid_or_empty_platform_rejected_even_when_unlimited", func(t *testing.T) {
		for _, bad := range []*service.UsageBillingCommand{
			{UserID: 42, PlatformQuotaPlatform: "", PlatformQuotaCost: 0.25, PlatformUsageAt: time.Unix(1768000000, 0)},
			{UserID: 42, PlatformQuotaPlatform: "composite", PlatformQuotaCost: 0.25, PlatformUsageAt: time.Unix(1768000000, 0)},
			{UserID: 42, PlatformQuotaPlatform: "openai", PlatformQuotaCost: 0.25},
		} {
			fake := &billingRepairQuotaDB{}
			db := sql.OpenDB(fake)
			tx, err := db.Begin()
			if err != nil {
				t.Fatalf("begin tx: %v", err)
			}
			res := &service.UsageBillingApplyResult{Applied: true}
			if err := (&usageBillingRepository{}).applyUsageBillingEffects(t.Context(), tx, bad, res); !errors.Is(err, service.ErrUsageBillingRequestConflict) {
				_ = tx.Rollback()
				_ = db.Close()
				t.Fatalf("single invalid platform=%q err=%v, want ErrUsageBillingRequestConflict", bad.PlatformQuotaPlatform, err)
			}
			if err := applyBillingBatchQuotas(t.Context(), tx, 42, []*service.UsageBillingCommand{bad}, []bool{true}, []service.UsageBillingBatchOutcome{{Result: res}}); !errors.Is(err, service.ErrUsageBillingRequestConflict) {
				_ = tx.Rollback()
				_ = db.Close()
				t.Fatalf("batch invalid platform=%q err=%v, want ErrUsageBillingRequestConflict", bad.PlatformQuotaPlatform, err)
			}
			_ = tx.Rollback()
			_ = db.Close()
		}
	})
}

func TestBillingRepairLockOrderAST(t *testing.T) {
	for _, tc := range []struct {
		file, fn, quote, usage, effects string
	}{
		{"usage_billing_repo.go", "applyWithUsage", "writeUsageBillingQuote", "createSingle", "applyUsageBillingEffects"},
		{"usage_wallet_settlement_batch.go", "commitWalletBatch", "insertQuotes", "insertUsage", "applyBillingBatchQuotas"},
		{"usage_billing_staged_batch.go", "applyStagedUsageBillingBatch", "insertUsageBillingQuote", "execUsageLogInsertNoResult", "applyStagedBatchEffects"},
		{"usage_billing_delivery.go", "applyStagedUsageBillingOne", "insertUsageBillingQuote", "execUsageLogInsertNoResult", "applyUsageBillingEffects"},
	} {
		t.Run(tc.fn, func(t *testing.T) {
			file, err := parser.ParseFile(token.NewFileSet(), tc.file, nil, parser.SkipObjectResolution)
			if err != nil {
				t.Fatalf("parse %s: %v", tc.file, err)
			}
			var calls []string
			for _, d := range file.Decls {
				fn, ok := d.(*ast.FuncDecl)
				if !ok || fn.Name.Name != tc.fn {
					continue
				}
				ast.Inspect(fn.Body, func(n ast.Node) bool {
					if _, nested := n.(*ast.FuncLit); nested {
						return false
					}
					call, ok := n.(*ast.CallExpr)
					if !ok {
						return true
					}
					var name string
					switch f := call.Fun.(type) {
					case *ast.Ident:
						name = f.Name
					case *ast.SelectorExpr:
						name = f.Sel.Name
					}
					if name == "execUsageLogInsertStrict" {
						name = "execUsageLogInsertNoResult"
					}
					if name == tc.quote || name == tc.usage || name == tc.effects {
						calls = append(calls, name)
					}
					return true
				})
			}
			want := []string{tc.quote, tc.usage, tc.effects}
			if !reflect.DeepEqual(calls, want) {
				t.Fatalf("check ordering of quote, usage and mutable effects in %s: got %v want %v", tc.fn, calls, want)
			}
		})
	}
}

func billingRepairSampleCall(ctx context.Context, seq int) *walletSettlementCall {
	price := 0.25
	at := time.Date(2026, 1, 8, 12, 0, 0, 0, time.UTC)
	cmd := &service.UsageBillingCommand{
		RequestID:             fmt.Sprintf("repair-req-%02d", seq),
		UserID:                42,
		APIKeyID:              2,
		AccountID:             int64(4 - seq%2),
		AccountType:           service.AccountTypeServiceAccount,
		BalanceCost:           price,
		QuotedActualCost:      &price,
		AccountQuotaCost:      price,
		APIKeyQuotaCost:       price,
		APIKeyRateLimitCost:   price,
		PlatformQuotaPlatform: "openai",
		PlatformQuotaCost:     price,
		PlatformUsageAt:       at,
	}
	cmd.Normalize()
	usage := &service.UsageLog{
		RequestID:  cmd.RequestID,
		UserID:     cmd.UserID,
		APIKeyID:   cmd.APIKeyID,
		AccountID:  cmd.AccountID,
		ActualCost: price,
		CreatedAt:  at,
	}
	return &walletSettlementCall{ctx: ctx, cmd: cmd, usage: usage}
}

func expectUsageGrantLock(mock sqlmock.Sqlmock) {
	mock.ExpectExec("FROM oauth_app_grants g .*old.key LIKE 'app:%'.*ORDER BY g.id FOR UPDATE").WillReturnResult(sqlmock.NewResult(0, 0))
}

func expectBatchWalletLock(mock sqlmock.Sqlmock) {
	mock.ExpectExec("SELECT id FROM users.*FOR NO KEY UPDATE").WithArgs(int64(42)).WillReturnResult(sqlmock.NewResult(0, 1))
}

func expectBatchCreditConfig(mock sqlmock.Sqlmock) {
	mock.ExpectQuery("SELECT EXISTS.*auto_credit_config.*EXISTS.*enabled").WithArgs(int64(42)).WillReturnRows(sqlmock.NewRows([]string{"configured", "enabled"}).AddRow(true, true))
}

func expectRepairSingle(mock sqlmock.Sqlmock, call *walletSettlementCall, queued bool) {
	mock.ExpectBegin()
	mock.ExpectQuery("INSERT INTO usage_billing_dedup").WillReturnRows(sqlmock.NewRows([]string{"id"}).AddRow(1))
	mock.ExpectQuery("FROM usage_billing_dedup_archive").WillReturnRows(sqlmock.NewRows([]string{"request_fingerprint"}))
	var payer, debit any = int64(42), 0.25
	if queued {
		mock.ExpectQuery("WITH locked_user AS MATERIALIZED .*FOR KEY SHARE OF u.*pg_advisory_xact_lock_shared.*autocredit:.*u.id::text.*INSERT INTO billing_balance_settlements").
			WillReturnRows(sqlmock.NewRows([]string{"id"}).AddRow(129))
		payer, debit = nil, nil
	} else {
		mock.ExpectExec("SELECT id FROM users WHERE id=\\$1 FOR KEY SHARE").WithArgs(int64(42)).WillReturnResult(sqlmock.NewResult(0, 1))
	}
	expectUsageGrantLock(mock)
	mock.ExpectExec("INSERT INTO usage_billing_quotes.*debited_user_id,wallet_debit").
		WithArgs(call.cmd.RequestID, int64(2), sqlmock.AnyArg(), "0.25", 0.25, payer, debit).
		WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectQuery("INSERT INTO usage_logs").
		WillReturnRows(sqlmock.NewRows([]string{"id", "created_at"}).AddRow(17, call.usage.CreatedAt))
	if !queued {
		mock.ExpectQuery(conditionalBalanceDeductSQL).WillReturnRows(sqlmock.NewRows([]string{"balance"}).AddRow(90))
		expectNoAutoCreditConfig(mock)
	}
	expectBillingKeyLocks(mock)
	mock.ExpectQuery(apiKeyQuotaIncrementSQL).WillReturnRows(sqlmock.NewRows([]string{"exhausted"}).AddRow(true))
	mock.ExpectExec(apiKeyRateLimitIncrementSQL).WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectQuery(accountQuotaIncrementSQL).
		WillReturnRows(sqlmock.NewRows(accountQuotaStateColumns).AddRow(2, 100, 0, 0, 0, 0))
	mock.ExpectQuery("pg_advisory_xact_lock.*user_platform_quotas.*FOR UPDATE").
		WithArgs(int64(42), "openai").
		WillReturnRows(sqlmock.NewRows([]string{"id"}))
	if queued {
		mock.ExpectExec("INSERT INTO billing_balance_pending").WithArgs(int64(129)).WillReturnResult(sqlmock.NewResult(0, 1))
	}
}

func TestBillingRepairWalletBatchMixedInvalidPlatformIsolatesPoison(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	defer db.Close()
	r := &usageBillingRepository{db: db}
	r.EnableBalanceMerge(service.BalanceMergeScope{All: true})
	j := &postgresWalletJournal{db: db, settlement: r}
	ctx := t.Context()
	first, bad, last := billingRepairSampleCall(ctx, 1), billingRepairSampleCall(ctx, 2), billingRepairSampleCall(ctx, 3)
	bad.cmd.PlatformQuotaPlatform = ""
	_, err = j.ApplyUsage(ctx, bad.cmd, bad.usage)
	require.ErrorIs(t, err, service.ErrUsageBillingRequestConflict)
	missingTime := billingRepairSampleCall(ctx, 6)
	missingTime.cmd.PlatformUsageAt = time.Time{}
	_, err = j.ApplyUsage(ctx, missingTime.cmd, missingTime.usage)
	require.ErrorIs(t, err, service.ErrUsageBillingRequestConflict)
	require.Nil(t, j.batches.open, "invalid command must not enter the collector")
	require.ErrorIs(t, r.StageUsageBilling(ctx, bad.cmd, bad.usage), service.ErrUsageBillingRequestConflict)
	require.ErrorIs(t, r.StageUsageBilling(ctx, first.cmd, nil), service.ErrUsageBillingRequestConflict)

	// A malformed recovery envelope already in the group must fail alone.
	for _, c := range []*walletSettlementCall{first, last} {
		expectRepairSingle(mock, c, true)
		mock.ExpectCommit()
	}
	r.settleWalletCalls([]*walletSettlementCall{first, bad, last})
	require.ErrorIs(t, bad.err, service.ErrUsageBillingRequestConflict)
	require.Nil(t, bad.receipt)
	for _, c := range []*walletSettlementCall{first, last} {
		require.NoError(t, c.err)
		require.True(t, c.receipt.Settled && c.receipt.Result.Applied && c.receipt.Result.BalanceQueued)
	}

	// Also exercise a wrapped conflict detected only after BEGIN.
	first, last = billingRepairSampleCall(ctx, 4), billingRepairSampleCall(ctx, 5)
	mock.ExpectBegin()
	mock.ExpectQuery("INSERT INTO usage_billing_dedup").WillReturnError(service.ErrUsageBillingRequestConflict)
	mock.ExpectRollback()
	for _, c := range []*walletSettlementCall{first, last} {
		expectRepairSingle(mock, c, true)
		mock.ExpectCommit()
	}
	r.settleWalletCalls([]*walletSettlementCall{first, last})
	require.NoError(t, first.err)
	require.NoError(t, last.err)
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestBillingRepairDirectApplyWithUsageAmbiguousCommitProbesReceipt(t *testing.T) {
	for _, confirmed := range []bool{true, false} {
		t.Run(fmt.Sprintf("confirmed=%t", confirmed), func(t *testing.T) {
			db, mock, err := sqlmock.New()
			require.NoError(t, err)
			defer db.Close()
			c := billingRepairSampleCall(t.Context(), 1)
			expectRepairSingle(mock, c, false)
			mock.ExpectCommit().WillReturnError(errors.New("lost commit response"))
			mock.ExpectQuery("SELECT EXISTS .*FROM usage_billing_dedup AS d JOIN usage_logs AS u .*LEFT JOIN usage_billing_quotes").
				WithArgs(c.cmd.RequestID, c.cmd.APIKeyID, c.cmd.RequestFingerprint, c.cmd.UserID, c.cmd.AccountID, true).
				WillReturnRows(sqlmock.NewRows([]string{"exists"}).AddRow(confirmed))
			got, err := (&usageBillingRepository{db: db}).ApplyUsage(c.ctx, c.cmd, c.usage)
			require.Nil(t, got)
			require.Error(t, err)
			require.Equal(t, confirmed, service.BillingReceiptConfirmed(err))
			require.Equal(t, !confirmed, errors.Is(err, service.ErrUsageBillingOutcomeUnknown))
			require.NoError(t, mock.ExpectationsWereMet())
		})
	}
}

func TestBillingRepairSingleLockOrderAndUsageConflictRollback(t *testing.T) {
	for _, mode := range []string{"queued", "direct"} {
		t.Run(mode, func(t *testing.T) {
			db, mock, err := sqlmock.New()
			if err != nil {
				t.Fatalf("sqlmock: %v", err)
			}
			defer db.Close()
			repo := &usageBillingRepository{db: db}
			call := billingRepairSampleCall(t.Context(), 0)
			queued := mode == "queued"

			if queued {
				repo.EnableBalanceMerge(service.BalanceMergeScope{All: true})
			}
			expectRepairSingle(mock, call, queued)
			mock.ExpectCommit()

			receipt, err := repo.ApplyUsage(t.Context(), call.cmd, call.usage)
			if err != nil {
				t.Fatalf("ApplyUsage(%s) err: %v", mode, err)
			}
			if err := mock.ExpectationsWereMet(); err != nil {
				t.Fatalf("sqlmock order mismatch (%s): %v", mode, err)
			}
			if receipt.Result.BalanceQueued != queued || receipt.Event.Usage.ID != 17 || !receipt.Result.APIKeyQuotaExhausted ||
				receipt.Result.PlatformQuotaApplied || !billingRepairPlatformQuotaEvaluated(&receipt.Result) {
				t.Fatalf("unexpected single receipt: %+v", receipt.Result)
			}
		})
	}

	t.Run("usage_conflict_rolls_back_before_mutable_effects", func(t *testing.T) {
		db, mock, err := sqlmock.New()
		if err != nil {
			t.Fatalf("sqlmock: %v", err)
		}
		defer db.Close()
		call := billingRepairSampleCall(t.Context(), 1)
		mock.ExpectBegin()
		mock.ExpectQuery("INSERT INTO usage_billing_dedup").WillReturnRows(sqlmock.NewRows([]string{"id"}).AddRow(1))
		mock.ExpectQuery("FROM usage_billing_dedup_archive").WillReturnRows(sqlmock.NewRows([]string{"request_fingerprint"}))
		mock.ExpectExec("SELECT id FROM users WHERE id=\\$1 FOR KEY SHARE").WithArgs(int64(42)).WillReturnResult(sqlmock.NewResult(0, 1))
		expectUsageGrantLock(mock)
		mock.ExpectExec("INSERT INTO usage_billing_quotes").WillReturnResult(sqlmock.NewResult(0, 1))
		mock.ExpectQuery("INSERT INTO usage_logs").WillReturnError(sql.ErrNoRows)
		mock.ExpectQuery("SELECT id, created_at FROM usage_logs").WillReturnRows(sqlmock.NewRows([]string{"id", "created_at"}).AddRow(1, time.Now()))
		mock.ExpectRollback()

		_, err = (&usageBillingRepository{db: db}).ApplyUsage(t.Context(), call.cmd, call.usage)
		if !errors.Is(err, service.ErrUsageBillingRequestConflict) {
			t.Fatalf("usage conflict err=%v, want ErrUsageBillingRequestConflict", err)
		}
		if err := mock.ExpectationsWereMet(); err != nil {
			t.Fatalf("sqlmock expectations failed: %v", err)
		}
	})
}

func TestBillingRepairWalletBatchLockOrderAndMidBatchQuota(t *testing.T) {
	db, mock, err := sqlmock.New()
	if err != nil {
		t.Fatalf("sqlmock: %v", err)
	}
	defer db.Close()

	calls := []*walletSettlementCall{
		billingRepairSampleCall(t.Context(), 0),
		billingRepairSampleCall(t.Context(), 1),
		billingRepairSampleCall(t.Context(), 2),
	}
	cutoff := calls[0].cmd.PlatformUsageAt.Add(time.Minute)
	calls[2].cmd.PlatformUsageAt = cutoff.Add(30 * 24 * time.Hour)
	calls[2].cmd.Normalize()

	claims := sqlmock.NewRows([]string{"id", "request_id", "api_key_id"})
	logs := sqlmock.NewRows([]string{"request_id", "api_key_id", "id", "created_at"})
	ids := pq.Int64Array{127, 128, 255}
	for i, c := range calls {
		claims.AddRow(i+1, c.cmd.RequestID, c.cmd.APIKeyID)
		logs.AddRow(c.cmd.RequestID, c.cmd.APIKeyID, i+1, c.usage.CreatedAt)
	}

	mock.ExpectBegin()
	mock.ExpectQuery("INSERT INTO usage_billing_dedup").WillReturnRows(claims)
	mock.ExpectQuery("FROM usage_billing_dedup_archive").WillReturnRows(sqlmock.NewRows([]string{"request_id", "api_key_id", "request_fingerprint"}))
	mock.ExpectQuery("WITH locked_user AS MATERIALIZED .*FOR KEY SHARE OF u.*pg_advisory_xact_lock_shared.*autocredit:.*u.id::text.*INSERT INTO billing_balance_settlements").
		WillReturnRows(sqlmock.NewRows([]string{"ids"}).AddRow(ids))
	mock.ExpectExec("INSERT INTO usage_billing_quotes").WillReturnResult(sqlmock.NewResult(0, int64(len(calls))))
	expectUsageGrantLock(mock)
	mock.ExpectQuery("INSERT INTO usage_logs").WillReturnRows(logs)
	expectBillingKeyLocks(mock)
	mock.ExpectQuery(apiKeyQuotaIncrementSQL).WillReturnRows(sqlmock.NewRows([]string{"quota", "quota_used"}).AddRow(0.5, 0.75))
	mock.ExpectExec(apiKeyRateLimitIncrementSQL).WithArgs(0.75, int64(2)).WillReturnResult(sqlmock.NewResult(0, 1))
	for _, accID := range []int64{3, 4} {
		expectedCost := "0.25"
		if accID == 4 {
			expectedCost = "0.5"
		}
		mock.ExpectQuery(accountQuotaIncrementSQL).WithArgs(expectedCost, accID).
			WillReturnRows(sqlmock.NewRows(accountQuotaStateColumns).AddRow(1, 100, 0, 0, 0, 0))
	}
	mock.ExpectQuery("FROM .*user_platform_quotas.*ORDER BY id FOR UPDATE").WithArgs(int64(42)).
		WillReturnRows(sqlmock.NewRows([]string{"platform", "id"}))
	mock.ExpectQuery("FROM .*user_platform_quotas.*FOR UPDATE").WithArgs(int64(42), "openai").
		WillReturnRows(sqlmock.NewRows([]string{"id"}))
	mock.ExpectQuery("FROM .*user_platform_quotas.*FOR UPDATE").WithArgs(int64(42), "openai").
		WillReturnRows(sqlmock.NewRows([]string{"id"}).AddRow(7))
	for _, idx := range []int{1, 2} {
		mock.ExpectQuery("FROM usage_platform_quota_effective").WithArgs(int64(7)).
			WillReturnRows(sqlmock.NewRows([]string{"d", "w", "m"}).AddRow(cutoff, cutoff, cutoff))
		at := calls[idx].cmd.PlatformUsageAt
		day, week, month := cutoff, cutoff, cutoff
		if idx == 2 {
			day, week, month = timezone.StartOfDay(at), timezone.StartOfWeek(at), at
		}
		mock.ExpectExec("INSERT INTO usage_platform_quota_totals").
			WithArgs(int64(7), 0.25, day, week, month, at).
			WillReturnResult(sqlmock.NewResult(0, 1))
	}
	mock.ExpectExec("INSERT INTO billing_balance_pending.*ORDER BY user_id,id%128").
		WithArgs(ids).
		WillReturnResult(sqlmock.NewResult(0, 2))
	mock.ExpectCommit()

	if err := (&usageBillingRepository{db: db}).commitWalletBatch(calls); err != nil {
		t.Fatalf("commitWalletBatch err: %v", err)
	}
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Fatalf("wallet batch lock order expectations failed: %v", err)
	}
	for i, c := range calls {
		if c.receipt == nil || !c.receipt.Settled || !c.receipt.Result.Applied || !c.receipt.Result.BalanceQueued ||
			!billingRepairPlatformQuotaEvaluated(&c.receipt.Result) || c.receipt.Result.PlatformQuotaApplied != (i > 0) {
			t.Fatalf("call %d unexpected receipt: %+v", i, c.receipt)
		}
	}
}

func TestBillingRepairStagedBatchLockOrderAndStrictUsageInsert(t *testing.T) {
	t.Run("quotes_and_usage_before_effects_and_accurate_quota_receipt", func(t *testing.T) {
		db, mock, err := sqlmock.New()
		if err != nil {
			t.Fatalf("sqlmock: %v", err)
		}
		defer db.Close()

		call := billingRepairSampleCall(t.Context(), 0)
		key := service.UsageBillingEventKey{RequestID: call.cmd.RequestID, APIKeyID: call.cmd.APIKeyID}
		raw, err := json.Marshal(service.UsageBillingEvent{Version: 1, Command: *call.cmd, Usage: *call.usage})
		if err != nil {
			t.Fatalf("marshal: %v", err)
		}

		expectAttemptReservation(mock, key)
		mock.ExpectBegin()
		mock.ExpectQuery("SELECT e.request_id,e.api_key_id.*FROM usage_billing_events.*FOR UPDATE").
			WillReturnRows(sqlmock.NewRows([]string{"req", "key", "ver", "payload", "state", "res", "fp"}).
				AddRow(key.RequestID, key.APIKeyID, 1, raw, "pending", nil, call.cmd.RequestFingerprint))
		mock.ExpectQuery("INSERT INTO usage_billing_dedup").
			WillReturnRows(sqlmock.NewRows([]string{"id", "request_id", "api_key_id"}).AddRow(1, key.RequestID, key.APIKeyID))
		mock.ExpectQuery("FROM usage_billing_dedup_archive").
			WillReturnRows(sqlmock.NewRows([]string{"request_id", "api_key_id", "request_fingerprint"}))
		mock.ExpectQuery("SELECT EXISTS\\(SELECT 1 FROM usage_logs").
			WillReturnRows(sqlmock.NewRows([]string{"exists"}).AddRow(false))
		mock.ExpectExec("INSERT INTO usage_billing_quotes").WillReturnResult(sqlmock.NewResult(0, 1))
		expectBatchWalletLock(mock)
		expectUsageGrantLock(mock)
		mock.ExpectExec("INSERT INTO usage_logs").WillReturnResult(sqlmock.NewResult(1, 1))
		expectBatchCreditConfig(mock)
		mock.ExpectQuery(`UPDATE users\s+SET balance = balance - \$1,.*WHERE id = \$2 AND deleted_at IS NULL RETURNING balance`).
			WillReturnRows(sqlmock.NewRows([]string{"balance"}).AddRow("99.75000000"))
		mock.ExpectQuery("SELECT balance::text,status FROM users").WithArgs(int64(42)).
			WillReturnRows(sqlmock.NewRows([]string{"balance", "status"}).AddRow("99.75000000", "active"))
		mock.ExpectQuery("UPDATE auto_credit_config SET debit_epoch").WillReturnRows(sqlmock.NewRows([]string{"debit_epoch"}))
		expectBillingKeyLocks(mock)
		mock.ExpectQuery(apiKeyQuotaIncrementSQL).WillReturnRows(sqlmock.NewRows([]string{"quota", "quota_used"}).AddRow(10, 0.25))
		mock.ExpectExec(apiKeyRateLimitIncrementSQL).WillReturnResult(sqlmock.NewResult(0, 1))
		mock.ExpectQuery(accountQuotaIncrementSQL).
			WillReturnRows(sqlmock.NewRows(accountQuotaStateColumns).AddRow(0.25, 100, 0, 0, 0, 0))
		mock.ExpectQuery("FROM .*user_platform_quotas.*ORDER BY id FOR UPDATE").WithArgs(int64(42)).
			WillReturnRows(sqlmock.NewRows([]string{"platform", "id"}))
		mock.ExpectQuery("FROM .*user_platform_quotas.*FOR UPDATE").WithArgs(int64(42), "openai").
			WillReturnRows(sqlmock.NewRows([]string{"id"}))
		mock.ExpectExec("UPDATE usage_billing_events e SET state=v.state").WillReturnResult(sqlmock.NewResult(0, 1))
		mock.ExpectCommit()

		out, err := (&usageBillingRepository{db: db}).applyStagedUsageBillingBatch(t.Context(), "42", []service.UsageBillingEventKey{key})
		if err != nil {
			t.Fatalf("applyStagedUsageBillingBatch err: %v", err)
		}
		if len(out) != 1 || !out[0].Settled || !out[0].Result.Applied || out[0].Result.PlatformQuotaApplied || !billingRepairPlatformQuotaEvaluated(&out[0].Result) {
			t.Fatalf("unexpected staged batch output: %+v", out)
		}
		require.NotNil(t, out[0].Result.NewBalance)
		require.Equal(t, 99.75, *out[0].Result.NewBalance)
		require.False(t, out[0].Result.BalanceOverdrafted)
		if err := mock.ExpectationsWereMet(); err != nil {
			t.Fatalf("staged batch expectations failed: %v", err)
		}
	})

	t.Run("zero_row_usage_insert_conflict_rolls_back_before_effects", func(t *testing.T) {
		db, mock, err := sqlmock.New()
		if err != nil {
			t.Fatalf("sqlmock: %v", err)
		}
		defer db.Close()

		call := billingRepairSampleCall(t.Context(), 3)
		key := service.UsageBillingEventKey{RequestID: call.cmd.RequestID, APIKeyID: call.cmd.APIKeyID}
		raw, err := json.Marshal(service.UsageBillingEvent{Version: 1, Command: *call.cmd, Usage: *call.usage})
		if err != nil {
			t.Fatalf("marshal: %v", err)
		}

		expectAttemptReservation(mock, key)
		mock.ExpectBegin()
		mock.ExpectQuery("SELECT e.request_id,e.api_key_id.*FROM usage_billing_events.*FOR UPDATE").
			WillReturnRows(sqlmock.NewRows([]string{"req", "key", "ver", "payload", "state", "res", "fp"}).
				AddRow(key.RequestID, key.APIKeyID, 1, raw, "pending", nil, call.cmd.RequestFingerprint))
		mock.ExpectQuery("INSERT INTO usage_billing_dedup").
			WillReturnRows(sqlmock.NewRows([]string{"id", "request_id", "api_key_id"}).AddRow(1, key.RequestID, key.APIKeyID))
		mock.ExpectQuery("FROM usage_billing_dedup_archive").
			WillReturnRows(sqlmock.NewRows([]string{"request_id", "api_key_id", "request_fingerprint"}))
		mock.ExpectQuery("SELECT EXISTS\\(SELECT 1 FROM usage_logs").
			WillReturnRows(sqlmock.NewRows([]string{"exists"}).AddRow(false))
		mock.ExpectExec("INSERT INTO usage_billing_quotes").WillReturnResult(sqlmock.NewResult(0, 1))
		expectBatchWalletLock(mock)
		expectUsageGrantLock(mock)
		mock.ExpectExec("INSERT INTO usage_logs").WillReturnResult(sqlmock.NewResult(0, 0))
		mock.ExpectRollback()
		mock.ExpectExec("WITH owned AS MATERIALIZED.*UPDATE usage_billing_events e SET").WillReturnResult(sqlmock.NewResult(0, 1))

		_, err = (&usageBillingRepository{db: db}).applyStagedUsageBillingBatch(t.Context(), "42", []service.UsageBillingEventKey{key})
		if !errors.Is(err, service.ErrUsageBillingRequestConflict) {
			t.Fatalf("zero-row usage insert err=%v, want ErrUsageBillingRequestConflict", err)
		}
		if err := mock.ExpectationsWereMet(); err != nil {
			t.Fatalf("zero-row usage insert expectations failed: %v", err)
		}
	})
}

func TestBillingRepairBalanceSettlementStripeLockOrder(t *testing.T) {
	db, mock, err := sqlmock.New()
	if err != nil {
		t.Fatalf("sqlmock: %v", err)
	}
	defer db.Close()
	mock.ExpectBegin()
	mock.ExpectQuery("SELECT pg_try_advisory_xact_lock").WillReturnRows(sqlmock.NewRows([]string{"leader"}).AddRow(true))
	mock.ExpectExec("SET LOCAL lock_timeout").WillReturnResult(sqlmock.NewResult(0, 0))
	mock.ExpectQuery(`array_agg\(id ORDER BY user_id,id\),array_agg\(user_id ORDER BY user_id,id\).*FOR UPDATE SKIP LOCKED`).WillReturnRows(sqlmock.NewRows([]string{"ids", "owners", "age"}).AddRow("{127,128,255}", "{42,42,42}", 1))
	mock.ExpectQuery("UPDATE billing_balance_drain_receipts").WillReturnRows(sqlmock.NewRows([]string{"settlement_id"}))
	mock.ExpectExec("SAVEPOINT wallet_batch").WillReturnResult(sqlmock.NewResult(0, 0))
	mock.ExpectExec("SELECT u.id FROM users u .*ORDER BY u.id FOR NO KEY UPDATE").WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectQuery("UPDATE users u SET balance").WillReturnRows(
		sqlmock.NewRows([]string{"id", "balance", "notify", "amount", "n", "api_key_id", "request_id", "sequential"}).AddRow(42, 90, false, 10, 3, 2, "last", false))
	mock.ExpectQuery("UPDATE usage_billing_quotes").WillReturnRows(sqlmock.NewRows([]string{"n", "configured"}).AddRow(3, "{}"))
	mock.ExpectQuery("DELETE FROM billing_balance_settlements.*id%128 AS stripe.*GROUP BY user_id,stripe.*locked AS .*" +
		"FROM billing_balance_pending p JOIN totals t ON p.user_id=t.user_id AND p.stripe=t.stripe " +
		"ORDER BY p.user_id,p.stripe FOR NO KEY UPDATE OF p.*UPDATE billing_balance_pending p .*" +
		"FROM locked t WHERE p.user_id=t.user_id AND p.stripe=t.stripe").
		WithArgs("{127,128,255}").WillReturnRows(sqlmock.NewRows([]string{"n"}).AddRow(3))
	mock.ExpectExec("RELEASE SAVEPOINT wallet_batch").WillReturnResult(sqlmock.NewResult(0, 0))
	mock.ExpectCommit()
	batch, err := (&usageBillingRepository{db: db}).FlushBalanceSettlements(t.Context())
	if err != nil {
		t.Fatalf("FlushBalanceSettlements err: %v", err)
	}
	if batch.Selected != 3 || len(batch.Results) != 1 {
		t.Fatalf("unexpected flush batch: %+v", batch)
	}
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Fatalf("flush stripe lock order expectations failed: %v", err)
	}
}

func TestBillingRepairPersonalHoldLockModes(t *testing.T) {
	for _, tc := range []struct {
		op     string
		amount float64
		lock   string
	}{
		{"hold", 1, "FOR UPDATE"},
		{"hold", 0, "FOR NO KEY UPDATE"},
		{"capture", 1, "FOR NO KEY UPDATE"},
		{"release", 1, "FOR NO KEY UPDATE"},
	} {
		t.Run(fmt.Sprintf("%s_%g", tc.op, tc.amount), func(t *testing.T) {
			db, mock, err := sqlmock.New()
			require.NoError(t, err)
			defer db.Close()
			mock.ExpectBegin()
			mock.ExpectQuery(`SELECT id FROM users WHERE id=\$1 AND deleted_at IS NULL ` + tc.lock).WithArgs(int64(42)).
				WillReturnRows(sqlmock.NewRows([]string{"id"}).AddRow(42))
			if tc.op == "hold" && tc.amount > 0 {
				mock.ExpectQuery("SELECT EXISTS.*auto_credit_config").WithArgs(int64(42)).WillReturnRows(sqlmock.NewRows([]string{"enabled"}).AddRow(false))
			}
			mock.ExpectRollback()
			tx, err := db.BeginTx(t.Context(), nil)
			require.NoError(t, err)
			cmd := &service.BatchImageBalanceHoldCommand{UserID: 42, HoldAmount: tc.amount}
			require.NoError(t, lockBatchImageUser(t.Context(), tx, cmd, tc.op))
			require.NoError(t, tx.Rollback())
			require.NoError(t, mock.ExpectationsWereMet())
		})
	}
}

func TestBillingRepairSingletonFallbackUsesClosingBalance(t *testing.T) {
	for _, balance := range []string{"0.75000000", "0.00000000", "-0.00000001"} {
		t.Run(balance, func(t *testing.T) {
			db, mock, err := sqlmock.New()
			require.NoError(t, err)
			defer db.Close()
			mock.ExpectBegin()
			mock.ExpectQuery(conditionalBalanceDeductSQL).WillReturnError(sql.ErrNoRows)
			mock.ExpectQuery(overdraftBalanceDeductSQL).WillReturnRows(sqlmock.NewRows([]string{"balance"}).AddRow(balance))
			mock.ExpectRollback()
			tx, err := db.Begin()
			require.NoError(t, err)
			result := &service.UsageBillingApplyResult{}
			require.NoError(t, applyUsageBillingBalance(t.Context(), tx, &service.UsageBillingCommand{UserID: 42, BalanceCost: .25}, result))
			require.Equal(t, balance[0] == '-', result.BalanceOverdrafted)
			require.Equal(t, balance, fmt.Sprintf("%.8f", *result.NewBalance))
			require.NoError(t, tx.Rollback())
			require.NoError(t, mock.ExpectationsWereMet())
		})
	}
}

func TestBillingRepairMixedTeamBatchOrder(t *testing.T) {
	for _, staged := range []bool{false, true} {
		t.Run(fmt.Sprintf("staged=%t", staged), func(t *testing.T) {
			db, mock, err := sqlmock.New()
			require.NoError(t, err)
			defer db.Close()
			r := &usageBillingRepository{db: db}
			low, high := int64(10), int64(20)
			teams := []*int64{&high, nil, &low, &high}
			// Multiple buckets must share one statement, in request order.
			minutes := []int{12, 4, 1, 6}
			keys := make([]service.UsageBillingEventKey, len(teams))
			cmds := make([]*service.UsageBillingCommand, len(teams))
			events := sqlmock.NewRows([]string{"req", "key", "ver", "payload", "state", "res", "fp"})
			claims := sqlmock.NewRows([]string{"id", "request_id", "api_key_id"})
			for i, team := range teams {
				c := billingRepairSampleCall(t.Context(), i)
				c.cmd.TeamID = team
				c.cmd.APIKeyID = []int64{30, 10, 20, 30}[i]
				c.cmd.APIKeyRateLimitCost = 0
				c.cmd.PlatformQuotaCost = 0
				if i == 1 {
					c.cmd.PlatformQuotaCost = .25
				}
				c.cmd.FundingLeaseID = fmt.Sprintf("lease-%d", i)
				c.cmd.RequestFingerprint = ""
				c.cmd.Normalize()
				c.usage.APIKeyID = c.cmd.APIKeyID
				c.usage.CreatedAt = c.usage.CreatedAt.Add(time.Duration(minutes[i]) * time.Minute)
				raw, err := json.Marshal(service.UsageBillingEvent{Version: 1, Command: *c.cmd, Usage: *c.usage})
				require.NoError(t, err)
				cmds[i] = c.cmd
				keys[i] = service.UsageBillingEventKey{RequestID: c.cmd.RequestID, APIKeyID: c.cmd.APIKeyID}
				claims.AddRow(i+1, c.cmd.RequestID, c.cmd.APIKeyID)
				events.AddRow(c.cmd.RequestID, c.cmd.APIKeyID, 1, raw, "pending", nil, c.cmd.RequestFingerprint)
			}
			if staged {
				expectAttemptReservation(mock, keys[:]...)
			}
			mock.ExpectBegin()
			if staged {
				mock.ExpectQuery("FROM usage_billing_events.*FOR UPDATE").WillReturnRows(events)
			}
			mock.ExpectQuery("INSERT INTO usage_billing_dedup").WillReturnRows(claims)
			mock.ExpectQuery("FROM usage_billing_dedup_archive").WillReturnRows(sqlmock.NewRows([]string{"request_id", "api_key_id", "request_fingerprint"}))
			if staged {
				mock.ExpectQuery("SELECT EXISTS.*FROM usage_logs").WillReturnRows(sqlmock.NewRows([]string{"exists"}).AddRow(false))
			}
			for range teams {
				mock.ExpectExec("INSERT INTO usage_billing_quotes").WillReturnResult(sqlmock.NewResult(0, 1))
			}
			mock.ExpectExec("SELECT id FROM teams WHERE id=ANY\\(\\$1::bigint\\[\\]\\) ORDER BY id FOR NO KEY UPDATE").WillReturnResult(sqlmock.NewResult(0, 2))
			expectBatchWalletLock(mock)
			if staged {
				expectUsageGrantLock(mock)
				args := make([]driver.Value, len(prepareUsageLogInsert(&service.UsageLog{}).args))
				for i := range args {
					args[i] = sqlmock.AnyArg()
				}
				var expected []driver.Value
				for _, cmd := range cmds {
					args[3] = cmd.RequestID
					expected = append(expected, args...)
				}
				mock.ExpectExec("WITH input .*INSERT INTO usage_logs").WithArgs(expected...).WillReturnResult(sqlmock.NewResult(0, 4))
			}
			balances := []float64{0, 99.75, 5, -.25}
			for _, i := range []int{2, 0, 3} {
				c := cmds[i]
				mock.ExpectQuery("SELECT team_id FROM api_keys").WithArgs(c.APIKeyID, c.UserID).WillReturnRows(sqlmock.NewRows([]string{"team_id"}).AddRow(*c.TeamID))
				mock.ExpectQuery("UPDATE teams SET balance").WithArgs(*c.TeamID, c.BalanceCost).WillReturnRows(sqlmock.NewRows([]string{"balance"}).AddRow(balances[i]))
				mock.ExpectExec("UPDATE team_members").WillReturnResult(sqlmock.NewResult(0, 1))
				mock.ExpectExec("INSERT INTO team_usage_daily").WillReturnResult(sqlmock.NewResult(0, 1))
			}
			expectCredit := func() {
				mock.ExpectQuery("SELECT balance::text,status FROM users").WillReturnRows(sqlmock.NewRows([]string{"balance", "status"}).AddRow("99.75", "active"))
				mock.ExpectQuery("UPDATE auto_credit_config SET debit_epoch").WithArgs(int64(42), "usage:10:"+cmds[1].RequestID).WillReturnRows(sqlmock.NewRows([]string{"debit_epoch"}))
			}
			expectBatchCreditConfig(mock)
			if staged {
				mock.ExpectQuery(overdraftBalanceDeductSQL).WithArgs("0.25", int64(42)).WillReturnRows(sqlmock.NewRows([]string{"balance"}).AddRow("99.75"))
			} else {
				mock.ExpectQuery(conditionalBalanceDeductSQL).WithArgs(.25, int64(42)).WillReturnRows(sqlmock.NewRows([]string{"balance"}).AddRow("99.75"))
			}
			expectCredit()
			expectBillingKeyLocks(mock)
			for _, id := range []int64{10, 20, 30} {
				cost := "0.25"
				if id == 30 {
					cost = "0.5"
				}
				mock.ExpectQuery(apiKeyQuotaIncrementSQL).WithArgs(cost, id, sqlmock.AnyArg(), sqlmock.AnyArg()).WillReturnRows(sqlmock.NewRows([]string{"quota", "quota_used"}).AddRow(100, 1))
			}
			for _, id := range []int64{3, 4} {
				mock.ExpectQuery(accountQuotaIncrementSQL).WithArgs("0.5", id).WillReturnRows(sqlmock.NewRows(accountQuotaStateColumns).AddRow(1, 100, 0, 0, 0, 0))
			}
			mock.ExpectQuery("pg_advisory_xact_lock.*user_platform_quotas.*ORDER BY id FOR UPDATE").WillReturnRows(sqlmock.NewRows([]string{"platform", "id"}))
			mock.ExpectQuery("pg_advisory_xact_lock.*user_platform_quotas.*FOR UPDATE").WithArgs(int64(42), "openai").WillReturnRows(sqlmock.NewRows([]string{"id"}))
			for _, i := range []int{2, 0, 3} {
				c := cmds[i]
				mock.ExpectExec("DELETE FROM team_request_leases").WithArgs(c.FundingLeaseID, *c.TeamID, c.UserID, c.APIKeyID).WillReturnResult(sqlmock.NewResult(0, 1))
			}
			mock.ExpectExec("DELETE FROM personal_transfer_leases").WithArgs(int64(42), pq.StringArray{"lease-1"}).WillReturnResult(sqlmock.NewResult(0, 1))
			if staged {
				mock.ExpectExec("UPDATE usage_billing_events e SET state").WillReturnResult(sqlmock.NewResult(0, 4))
			}
			mock.ExpectCommit()
			var results []*service.UsageBillingApplyResult
			if staged {
				out, err := r.applyStagedUsageBillingBatch(t.Context(), "42", keys)
				require.NoError(t, err)
				for _, o := range out {
					results = append(results, &o.Result)
				}
			} else {
				out, err := r.ApplyBatch(t.Context(), cmds)
				require.NoError(t, err)
				for _, o := range out {
					results = append(results, o.Result)
				}
			}
			require.NoError(t, mock.ExpectationsWereMet())
			require.Len(t, results, len(cmds))
			for i, res := range results {
				require.Equal(t, balances[i], *res.NewBalance)
				require.Equal(t, balances[i] < 0, res.BalanceOverdrafted)
				require.Equal(t, i == 1, res.PlatformQuotaEvaluated)
			}
		})
	}
}

func TestBillingRepairStagedConflictRetainsPendingSiblings(t *testing.T) {
	probe := &stagedLaneProbe{batchErr: service.ErrUsageBillingRequestConflict}
	batch := make([]*stagedBillingRequest, 2)
	for i := range batch {
		batch[i] = &stagedBillingRequest{ctx: t.Context(), key: service.UsageBillingEventKey{RequestID: fmt.Sprint(i)}, done: make(chan stagedBillingOutcome, 1)}
	}
	new(stagedBillingLanes).execute("42", probe, batch)
	for _, req := range batch {
		out := <-req.done
		require.ErrorIs(t, out.err, service.ErrUsageBillingRequestConflict)
		require.True(t, service.BillingRemainsRecoverable(out.err))
	}
}

func TestBillingRepairStrictBulkUsageShortWrite(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	defer db.Close()
	mock.ExpectBegin()
	tx, err := db.Begin()
	require.NoError(t, err)
	mock.ExpectExec("WITH input .*INSERT INTO usage_logs.*ON CONFLICT").WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectRollback()
	batch := []usageLogInsertPrepared{prepareUsageLogInsert(&service.UsageLog{RequestID: "one"}), prepareUsageLogInsert(&service.UsageLog{RequestID: "two"})}
	require.ErrorIs(t, execUsageLogBatchStrict(t.Context(), tx, batch), service.ErrUsageBillingRequestConflict)
	require.NoError(t, tx.Rollback())
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestBillingRepairBatchCommitProbeAndMalformedIsolation(t *testing.T) {
	db, mock := newSQLMock(t)
	cmds := []*service.UsageBillingCommand{
		{RequestID: "a", UserID: 42, APIKeyID: 2, BalanceCost: 1},
		{RequestID: "bad", UserID: 42, APIKeyID: 2, BalanceCost: 2, PlatformQuotaCost: 2},
		{RequestID: "z", UserID: 42, APIKeyID: 2, BalanceCost: 3},
		{RequestID: "overflow", UserID: 42, APIKeyID: 2, PlatformQuotaPlatform: "openai", PlatformUsageAt: time.Now(), PlatformQuotaCost: 1e12},
		{RequestID: "nan", UserID: 42, APIKeyID: 2, PlatformQuotaPlatform: "openai", PlatformUsageAt: time.Now(), PlatformQuotaCost: math.NaN()},
	}
	for _, cmd := range cmds {
		cmd.Normalize()
	}
	mock.ExpectBegin()
	mock.ExpectQuery("INSERT INTO usage_billing_dedup").WithArgs(pq.StringArray{"a", "z"}, pq.Int64Array{2, 2}, pq.StringArray{cmds[0].RequestFingerprint, cmds[2].RequestFingerprint}).
		WillReturnRows(sqlmock.NewRows([]string{"id", "request_id", "api_key_id"}).AddRow(1, "a", 2).AddRow(2, "z", 2))
	mock.ExpectQuery("FROM usage_billing_dedup_archive").WillReturnRows(sqlmock.NewRows([]string{"request_id", "api_key_id", "request_fingerprint"}))
	mock.ExpectExec("SELECT id FROM users.*FOR NO KEY UPDATE").WithArgs(int64(42)).WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectQuery("SELECT EXISTS.*auto_credit_config").WithArgs(int64(42)).WillReturnRows(sqlmock.NewRows([]string{"configured", "enabled"}).AddRow(false, false))
	mock.ExpectQuery(overdraftBalanceDeductSQL).WithArgs("4", int64(42)).WillReturnRows(sqlmock.NewRows([]string{"balance"}).AddRow("96"))
	mock.ExpectCommit().WillReturnError(errors.New("lost response"))
	for _, i := range []int{0, 2} {
		mock.ExpectQuery("SELECT EXISTS.*usage_billing_dedup.*request_fingerprint").WithArgs(cmds[i].RequestID, int64(2), cmds[i].RequestFingerprint).
			WillReturnRows(sqlmock.NewRows([]string{"confirmed"}).AddRow(i == 0))
	}
	out, err := (&usageBillingRepository{db: db}).ApplyBatch(t.Context(), cmds)
	require.NoError(t, err)
	require.Len(t, out, 5)
	for _, i := range []int{3, 4} {
		require.ErrorIs(t, out[i].Err, service.ErrUsageBillingRequestConflict)
	}
	require.True(t, service.BillingReceiptConfirmed(out[0].Err))
	require.ErrorIs(t, out[1].Err, service.ErrUsageBillingRequestConflict)
	require.ErrorIs(t, out[2].Err, service.ErrUsageBillingOutcomeUnknown)
	for _, o := range out {
		require.Nil(t, o.Result)
	}
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestBillingRepairLegacyStagedCommitProbe(t *testing.T) {
	for _, state := range []string{"legacy", "pending"} {
		t.Run(state, func(t *testing.T) {
			db, mock := newSQLMock(t)
			c := billingRepairSampleCall(t.Context(), 1)
			k := service.UsageBillingEventKey{RequestID: c.cmd.RequestID, APIKeyID: c.cmd.APIKeyID}
			raw, err := json.Marshal(service.UsageBillingEvent{Version: 1, Command: *c.cmd, Usage: *c.usage})
			require.NoError(t, err)
			expectAttemptReservation(mock, k)
			mock.ExpectBegin()
			mock.ExpectQuery("SELECT schema_version,payload,CASE.*result,request_fingerprint").WillReturnRows(sqlmock.NewRows([]string{"v", "payload", "state", "result", "fp"}).AddRow(1, raw, "pending", nil, c.cmd.RequestFingerprint))
			mock.ExpectQuery("INSERT INTO usage_billing_dedup").WillReturnError(sql.ErrNoRows)
			mock.ExpectQuery("SELECT request_fingerprint FROM usage_billing_dedup").WillReturnRows(sqlmock.NewRows([]string{"fp"}).AddRow(c.cmd.RequestFingerprint))
			mock.ExpectExec("UPDATE usage_billing_events SET state='legacy'").WillReturnResult(sqlmock.NewResult(0, 1))
			mock.ExpectCommit().WillReturnError(errors.New("lost reply"))
			mock.ExpectQuery("SELECT state FROM usage_billing_events").WithArgs(k.RequestID, k.APIKeyID).WillReturnRows(sqlmock.NewRows([]string{"state"}).AddRow(state))
			if state != "legacy" {
				mock.ExpectExec("WITH owned AS MATERIALIZED.*UPDATE usage_billing_events e SET").WillReturnResult(sqlmock.NewResult(0, 1))
			}
			out, err := (&usageBillingRepository{db: db}).applyStagedUsageBillingOne(t.Context(), k, "42")
			if state == "legacy" {
				require.NoError(t, err)
				require.False(t, out.Settled)
			} else {
				require.ErrorIs(t, err, service.ErrUsageBillingOutcomeUnknown)
				require.Nil(t, out)
			}
			require.NoError(t, mock.ExpectationsWereMet())
		})
	}
}

func TestBillingRepairQuoteUniquenessConflict(t *testing.T) {
	for _, path := range []string{"direct", "team", "wallet", "agent"} {
		t.Run(path, func(t *testing.T) {
			db, mock := newSQLMock(t)
			mock.ExpectBegin()
			tx, err := db.Begin()
			require.NoError(t, err)
			c := billingRepairSampleCall(t.Context(), 0)
			violation := &pq.Error{Code: "23505"}
			table := "usage_billing_quotes"
			if path == "agent" {
				table = "agent_usage_settlements"
				c.cmd.AgentPricing = &service.AgentBillingSnapshot{AgentUserID: 3, GroupID: 4, CustomerCost: .25, PurchaseAmount: .2, CommissionAmount: .05}
			}
			if path == "team" {
				team := int64(1)
				c.cmd.TeamID = &team
			}
			mock.ExpectExec("INSERT INTO " + table).WillReturnError(violation)
			mock.ExpectRollback()
			if path == "wallet" {
				err = (&walletRows{}).insertQuotes(t.Context(), tx)
			} else {
				err = insertUsageBillingQuote(t.Context(), tx, c.cmd)
			}
			require.ErrorIs(t, err, service.ErrUsageBillingRequestConflict)
			require.ErrorIs(t, err, violation)
			require.NoError(t, tx.Rollback())
			require.NoError(t, mock.ExpectationsWereMet())
		})
	}
}

func TestBillingRepairRollupSeedRefreshRetry(t *testing.T) {
	db, mock := newSQLMock(t)
	db.SetMaxOpenConns(1)
	for _, present := range []bool{false, true} {
		mock.ExpectExec("pg_advisory_xact_lock_shared.*INSERT INTO account_usage_financial_pending").WillReturnResult(sqlmock.NewResult(0, 1))
		mock.ExpectBegin()
		mock.ExpectExec("pg_advisory_xact_lock_shared.*ORDER BY bucket").WillReturnResult(sqlmock.NewResult(0, 1))
		mock.ExpectQuery("SELECT NOT EXISTS.*account_usage_financial_pending").WillReturnRows(sqlmock.NewRows([]string{"ready"}).AddRow(present))
		mock.ExpectRollback()
	}
	tx, err := beginRollupTx(t.Context(), db, rollupTimesSQL, pq.Array([]time.Time{time.Now()}))
	require.NoError(t, err)
	require.NoError(t, tx.Rollback())
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestBillingRepairQuotaWriterOrder(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	defer db.Close()
	repo := NewUserPlatformQuotaRepository(dbent.NewClient(dbent.Driver(entsql.OpenDB(dialect.Postgres, db))))
	limit := 5.
	records := []UserPlatformQuotaRecord{
		{UserID: 2, Platform: "openai", DailyLimitUSD: &limit},
		{UserID: 1, Platform: "openai", DailyLimitUSD: &limit},
		{UserID: 1, Platform: "anthropic", DailyLimitUSD: &limit},
	}
	var snapshots []UserPlatformQuotaSnapshot
	for _, r := range records {
		snapshots = append(snapshots, UserPlatformQuotaSnapshot{UserID: r.UserID, Platform: r.Platform})
	}
	now := time.Now()
	writes := []driver.Value{}
	flush := []driver.Value{now}
	for _, i := range []int{2, 1, 0} {
		r := records[i]
		writes = append(writes, r.UserID, r.Platform, limit, nil, nil, sqlmock.AnyArg())
		flush = append(flush, r.UserID, r.Platform, 0., 0., 0., sqlmock.AnyArg(), sqlmock.AnyArg(), sqlmock.AnyArg())
	}
	const ordered = "pg_advisory_xact_lock.*FROM quota_users ORDER BY user_id.*ORDER BY o.user_id,q.id FOR NO KEY UPDATE OF q.*"
	mock.ExpectExec("FROM users.*ORDER BY id FOR KEY SHARE.*" + ordered + "INSERT INTO user_platform_quotas").WithArgs(writes...).WillReturnResult(sqlmock.NewResult(0, 3))
	mock.ExpectExec(ordered + "UPDATE user_platform_quotas AS q").WithArgs(flush...).WillReturnResult(sqlmock.NewResult(0, 3))
	require.NoError(t, repo.BulkInsertInitial(t.Context(), records))
	require.NoError(t, repo.BatchSnapshotUsage(t.Context(), snapshots, now))
	require.Equal(t, int64(2), records[0].UserID)
	require.Equal(t, int64(2), snapshots[0].UserID)
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestBillingRepairBusyStripeDefersOnlyItsWallet(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	defer db.Close()
	mock.ExpectBegin()
	ok := sqlmock.NewResult(0, 0)
	busy := &pq.Error{Code: "55P03"}
	mock.ExpectExec("SAVEPOINT wallet_batch").WillReturnResult(ok)
	mock.ExpectExec("SELECT u.id FROM users u .*ORDER BY u.id FOR NO KEY UPDATE").WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectQuery("UPDATE users u SET balance").WithArgs("{127,128,129}").WillReturnError(busy)
	mock.ExpectExec("ROLLBACK TO SAVEPOINT wallet_batch").WillReturnResult(ok)
	mock.ExpectExec("RELEASE SAVEPOINT wallet_batch").WillReturnResult(ok)

	mock.ExpectExec("SAVEPOINT wallet_batch").WillReturnResult(ok)
	mock.ExpectExec("SELECT u.id FROM users u .*ORDER BY u.id FOR NO KEY UPDATE").WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectQuery("UPDATE users u SET balance").WithArgs("{127,128}").WillReturnError(busy)
	mock.ExpectExec("ROLLBACK TO SAVEPOINT wallet_batch").WillReturnResult(ok)
	mock.ExpectExec("RELEASE SAVEPOINT wallet_batch").WillReturnResult(ok)

	mock.ExpectExec("SAVEPOINT wallet_stripes").WillReturnResult(ok)
	mock.ExpectExec("SELECT 1 FROM users").WithArgs(int64(42)).WillReturnResult(ok)
	mock.ExpectQuery("SELECT EXISTS.*auto_credit_config").WithArgs(int64(42)).WillReturnRows(sqlmock.NewRows([]string{"enabled"}).AddRow(true))
	mock.ExpectExec("SELECT pg_advisory_xact_lock.*autocredit:").WithArgs(int64(42)).WillReturnResult(ok)
	mock.ExpectExec("SELECT 1 FROM billing_balance_pending").WithArgs("{127,128}").WillReturnError(busy)
	mock.ExpectExec("ROLLBACK TO SAVEPOINT wallet_stripes").WillReturnResult(ok)
	mock.ExpectExec("RELEASE SAVEPOINT wallet_stripes").WillReturnResult(ok)
	mock.ExpectExec("UPDATE billing_balance_settlements SET attempts").WithArgs("{127,128}").WillReturnResult(sqlmock.NewResult(0, 2))

	mock.ExpectExec("SAVEPOINT wallet_batch").WillReturnResult(ok)
	mock.ExpectExec("SELECT u.id FROM users u .*ORDER BY u.id FOR NO KEY UPDATE").WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectQuery("UPDATE users u SET balance").WithArgs("{129}").WillReturnRows(sqlmock.NewRows([]string{"id", "balance", "notify", "amount", "n", "key", "request", "sequential"}).AddRow(43, 99, false, 1, 1, 7, "free", false))
	mock.ExpectQuery("UPDATE usage_billing_quotes").WithArgs("{129}").WillReturnRows(sqlmock.NewRows([]string{"n", "configured"}).AddRow(1, "{}"))
	mock.ExpectQuery("DELETE FROM billing_balance_settlements").WithArgs("{129}").WillReturnRows(sqlmock.NewRows([]string{"n"}).AddRow(1))
	mock.ExpectExec("RELEASE SAVEPOINT wallet_batch").WillReturnResult(ok)
	mock.ExpectCommit()
	tx, err := db.Begin()
	require.NoError(t, err)
	batch := service.BalanceSettlementBatch{}
	budget := 24
	require.NoError(t, settleBalanceGroup(t.Context(), tx, []int64{127, 128, 129}, []int64{42, 42, 43}, &batch, &budget, false))
	require.NoError(t, tx.Commit())
	require.Equal(t, 2, batch.Deferred)
	require.Len(t, batch.Results, 1)
	require.Equal(t, int64(43), batch.Results[0].UserID)
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestBillingRepairLegacyApplyCommitProbe(t *testing.T) {
	for _, confirmed := range []bool{false, true} {
		t.Run(fmt.Sprint(confirmed), func(t *testing.T) {
			db, mock := newSQLMock(t)
			cmd := &service.UsageBillingCommand{RequestID: "legacy-probe", UserID: 42, APIKeyID: 7, BalanceCost: 1.25}
			cmd.Normalize()
			expectDeletedKeySettlementPrefix(mock)
			expectNoAutoCreditConfig(mock)
			mock.ExpectCommit().WillReturnError(errors.New("lost response"))
			mock.ExpectQuery("SELECT EXISTS.*usage_billing_dedup.*request_fingerprint").WithArgs(cmd.RequestID, cmd.APIKeyID, cmd.RequestFingerprint).WillReturnRows(sqlmock.NewRows([]string{"confirmed"}).AddRow(confirmed))
			result, err := NewUsageBillingRepository(nil, db).Apply(t.Context(), cmd)
			require.Nil(t, result)
			require.Error(t, err)
			require.Equal(t, confirmed, service.BillingReceiptConfirmed(err))
			require.Equal(t, !confirmed, errors.Is(err, service.ErrUsageBillingOutcomeUnknown))
			require.NoError(t, mock.ExpectationsWereMet())
		})
	}
}

func TestBillingRepairNonFinitePlatformIsolation(t *testing.T) {
	for _, cost := range []float64{1e11, 1e12, math.NaN(), math.Inf(1), math.Inf(-1)} {
		bad := billingRepairSampleCall(t.Context(), 2)
		bad.cmd.PlatformQuotaCost = cost
		require.False(t, validUsageBillingPair(bad.cmd, bad.usage))
		_, err := prepareWalletRows([]*walletSettlementCall{billingRepairSampleCall(t.Context(), 1), bad, billingRepairSampleCall(t.Context(), 3)})
		require.Error(t, err)
		db, mock := newSQLMock(t)
		_, err = (&usageBillingRepository{db: db}).ApplyUsage(t.Context(), bad.cmd, bad.usage)
		require.NoError(t, mock.ExpectationsWereMet())
		require.ErrorIs(t, err, service.ErrUsageBillingRequestConflict)
	}
}

func TestBillingRepairUsageForeignKeyOrder(t *testing.T) {
	db, mock := newSQLMock(t)
	mock.ExpectBegin()
	tx, err := db.Begin()
	require.NoError(t, err)
	var refs usageForeignKeys
	refs.add(&service.UsageLog{APIKeyID: 20, AccountID: 40})
	refs.add(&service.UsageLog{APIKeyID: 20, AccountID: 40})
	require.NoError(t, refs.lock(t.Context(), tx))
	refs.add(&service.UsageLog{APIKeyID: 10, AccountID: 30})
	mock.ExpectExec("SELECT id FROM api_keys .*ORDER BY id FOR KEY SHARE").WithArgs("{20,20,10}").WillReturnResult(sqlmock.NewResult(0, 2))
	mock.ExpectExec("SELECT id FROM accounts .*ORDER BY id FOR KEY SHARE").WithArgs("{40,40,30}").WillReturnResult(sqlmock.NewResult(0, 2))
	require.NoError(t, refs.lock(t.Context(), tx))
	mock.ExpectRollback()
	require.NoError(t, tx.Rollback())
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestBillingRepairDirectDebitDoesNotPassDeferredCredit(t *testing.T) {
	db, mock := newSQLMock(t)
	mock.ExpectBegin()
	tx, err := db.Begin()
	require.NoError(t, err)
	mock.ExpectExec("SELECT id FROM users.*FOR NO KEY UPDATE").WithArgs(int64(42)).WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectQuery("SELECT EXISTS.*auto_credit_config").WithArgs(int64(42)).WillReturnRows(sqlmock.NewRows([]string{"enabled"}).AddRow(true))
	mock.ExpectExec("SELECT pg_advisory_xact_lock.*autocredit:").WithArgs(int64(42)).WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectQuery("SELECT array_agg.*billing_balance_pending.*ORDER BY id FOR UPDATE NOWAIT").WithArgs(int64(42)).WillReturnRows(sqlmock.NewRows([]string{"ids", "ready"}).AddRow("{1,2}", false))
	require.ErrorContains(t, drainCreditWallet(t.Context(), tx, 42), "earlier auto-credit debit")
	mock.ExpectRollback()
	require.NoError(t, tx.Rollback())
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestBillingRepairUnappliedTeamDoesNotChangeCreditMode(t *testing.T) {
	for _, staged := range []bool{true, false} {
		t.Run(fmt.Sprintf("staged=%t", staged), func(t *testing.T) {
			db, mock := newSQLMock(t)
			mock.ExpectBegin()
			tx, err := db.Begin()
			require.NoError(t, err)
			team := int64(7)
			cmds := []*service.UsageBillingCommand{{UserID: 42, BalanceCost: 5}, {UserID: 42, TeamID: &team}, {UserID: 42, BalanceCost: 1}}
			applied := []bool{true, false, true}
			out := []service.UsageBillingBatchOutcome{{Result: &service.UsageBillingApplyResult{}}, {Err: service.ErrUsageBillingRequestConflict}, {Result: &service.UsageBillingApplyResult{}}}
			mock.ExpectQuery("SELECT EXISTS.*auto_credit_config").WithArgs(int64(42)).WillReturnRows(sqlmock.NewRows([]string{"configured", "enabled"}).AddRow(true, true))
			if staged {
				mock.ExpectQuery(overdraftBalanceDeductSQL).WithArgs("6", int64(42)).WillReturnRows(sqlmock.NewRows([]string{"balance"}).AddRow("90"))
				expectNoAutoCreditConfig(mock)
			} else {
				for _, i := range []int{0, 2} {
					mock.ExpectQuery(conditionalBalanceDeductSQL).WithArgs(cmds[i].BalanceCost, int64(42)).WillReturnRows(sqlmock.NewRows([]string{"balance"}).AddRow(map[int]float64{0: 91, 2: 90}[i]))
					expectNoAutoCreditConfig(mock)
				}
			}
			require.NoError(t, applyUsageBillingBatchEffects(t.Context(), tx, 42, cmds, applied, out, staged))
			require.Equal(t, 91., *out[0].Result.NewBalance)
			require.Equal(t, 90., *out[2].Result.NewBalance)
			require.ErrorIs(t, out[1].Err, service.ErrUsageBillingRequestConflict)
			mock.ExpectCommit()
			require.NoError(t, tx.Commit())
			require.NoError(t, mock.ExpectationsWereMet())
		})
	}
}

func TestBillingRepairGrantLockBeforeAPIKeyWrite(t *testing.T) {
	for _, op := range []string{"status", "delete", "audit"} {
		t.Run(op, func(t *testing.T) {
			db, mock := newSQLMock(t)
			client := dbent.NewClient(dbent.Driver(entsql.OpenDB(dialect.Postgres, db)))
			r := &apiKeyRepository{client: client, sql: db}
			mock.ExpectBegin()
			mock.ExpectExec("SELECT g.id FROM oauth_app_grants g .*oauth_app_bindings.*k.key LIKE 'app:%'.*ORDER BY g.id FOR UPDATE").WithArgs(int64(7)).WillReturnResult(sqlmock.NewResult(0, 1))
			mock.ExpectExec(`UPDATE "?api_keys"? SET`).WillReturnResult(sqlmock.NewResult(0, 1))
			mock.ExpectCommit()
			var err error
			switch op {
			case "status":
				err = r.Update(t.Context(), &service.APIKey{ID: 7, Status: "inactive"}, service.APIKeyUpdateFields{Status: true})
			case "delete":
				err = r.Delete(t.Context(), 7)
			case "audit":
				err = r.DeleteWithAudit(t.Context(), 7)
			}
			require.NoError(t, err)
			require.NoError(t, mock.ExpectationsWereMet())
		})
	}
}

func TestBillingRepairDisabledCreditBatchAdvancesOnce(t *testing.T) {
	db, mock := newSQLMock(t)
	cmds := []*service.UsageBillingCommand{
		{RequestID: "first", UserID: 42, APIKeyID: 2, BalanceCost: 1},
		{RequestID: "last", UserID: 42, APIKeyID: 2, BalanceCost: 3},
	}
	mock.ExpectBegin()
	mock.ExpectQuery("INSERT INTO usage_billing_dedup").WillReturnRows(sqlmock.NewRows([]string{"id", "request_id", "api_key_id"}).AddRow(1, "first", 2).AddRow(2, "last", 2))
	mock.ExpectQuery("FROM usage_billing_dedup_archive").WillReturnRows(sqlmock.NewRows([]string{"request_id", "api_key_id", "request_fingerprint"}))
	expectBatchWalletLock(mock)
	mock.ExpectQuery("SELECT EXISTS.*auto_credit_config").WithArgs(int64(42)).WillReturnRows(sqlmock.NewRows([]string{"enabled"}).AddRow(false))
	mock.ExpectQuery("SELECT EXISTS.*auto_credit_config.*EXISTS.*enabled").WithArgs(int64(42)).WillReturnRows(sqlmock.NewRows([]string{"configured", "enabled"}).AddRow(true, false))
	mock.ExpectQuery(overdraftBalanceDeductSQL).WithArgs("4", int64(42)).WillReturnRows(sqlmock.NewRows([]string{"balance"}).AddRow("96"))
	mock.ExpectQuery("SELECT balance::text,status FROM users").WillReturnRows(sqlmock.NewRows([]string{"balance", "status"}).AddRow("96", "active"))
	mock.ExpectQuery("UPDATE auto_credit_config SET debit_epoch").WithArgs(int64(42), "usage:2:last").WillReturnRows(sqlmock.NewRows([]string{"debit_epoch"}))
	mock.ExpectCommit()
	out, err := (&usageBillingRepository{db: db, seedRollupBuckets: true}).ApplyBatch(t.Context(), cmds)
	require.NoError(t, err)
	require.Equal(t, 99., *out[0].Result.NewBalance)
	require.Equal(t, 96., *out[1].Result.NewBalance)
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestBillingRepairStagedMalformedPayloadQuarantinedAfterRead(t *testing.T) {
	db, mock := newSQLMock(t)
	mock.ExpectBegin()
	tx, err := db.Begin()
	require.NoError(t, err)
	defer tx.Rollback()
	c := billingRepairSampleCall(t.Context(), 0)
	raw, err := json.Marshal(service.UsageBillingEvent{Version: 1, Command: *c.cmd, Usage: *c.usage})
	require.NoError(t, err)
	keys := []service.UsageBillingEventKey{{RequestID: "overflow", APIKeyID: 2}, {RequestID: c.cmd.RequestID, APIKeyID: 2}, {RequestID: "invalid", APIKeyID: 2}}
	mock.ExpectQuery("FROM usage_billing_events.*FOR UPDATE").WillReturnRows(sqlmock.NewRows([]string{"req", "key", "ver", "payload", "state", "res", "fp"}).
		AddRow("overflow", 2, 1, `{"command":{"QuotedActualCost":1e400}}`, "pending", nil, "bad").
		AddRow(c.cmd.RequestID, 2, 1, raw, "pending", nil, c.cmd.RequestFingerprint).
		AddRow("invalid", 2, 1, raw, "pending", nil, "wrong")).RowsWillBeClosed()
	for _, key := range []string{"overflow", "invalid"} {
		mock.ExpectExec("UPDATE usage_billing_events SET state='blocked'.*request_conflict.*state='pending'").WithArgs(key, int64(2)).WillReturnResult(sqlmock.NewResult(0, 1))
	}
	rows, err := readStagedBillingRows(t.Context(), tx, "42", keys, nil)
	require.NoError(t, err)
	require.Equal(t, "blocked", rows[keys[0]].state)
	require.Equal(t, "pending", rows[keys[1]].state)
	require.Equal(t, "blocked", rows[keys[2]].state)
	require.NoError(t, mock.ExpectationsWereMet())
}
