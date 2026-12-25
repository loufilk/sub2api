//go:build unit

package service

import (
	"context"
	"database/sql"
	"errors"
	"testing"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/config"
	"github.com/Wei-Shaw/sub2api/internal/pkg/ctxkey"
	"github.com/stretchr/testify/require"
)

func TestWalletIntakeSurvivesBothStoresAndDirectFailure(t *testing.T) {
	dir := t.TempDir()
	target := config.DatabaseConfig{DBName: "test", Host: "local", Port: 5432}
	backup, err := openUsageOutbox(dir, target)
	require.NoError(t, err)
	require.NoError(t, backup.close())
	reserve, err := openWalletReserve(dir, target)
	require.NoError(t, err)
	stub := &walletJournalStub{persist: func([]WalletMutation) ([]WalletMutationResult, error) { return nil, context.DeadlineExceeded }}
	pg, err := openWalletJournal(stub)
	require.NoError(t, err)
	pg.reserve = reserve
	r := &upstreamUsageBillingLanes{primary: pg, outbox: backup, UsageSettlementRepository: outboxApply(func(context.Context, *UsageBillingCommand, *UsageLog) (*UsageBillingRecovery, error) {
		return nil, BillingCommitFailure(context.DeadlineExceeded, false)
	})}
	svc := &OpenAIGatewayService{usageBillingRepo: r}
	ctx := context.WithValue(t.Context(), ctxkey.ClientRequestID, "retry")
	cmd, u := outboxInput()
	cmd.RequestID = "client:retry"
	u.RequestID = cmd.RequestID
	userKey := &APIKey{ID: cmd.APIKeyID, UserID: cmd.UserID, Key: "do-not-store"}
	a := &Account{ID: cmd.AccountID}
	result, err := svc.ForwardWithWalletIntent(ctx, userKey, nil, a, cmd.Model, time.Now(), func() (*OpenAIForwardResult, error) {
		require.EqualValues(t, 1, walletIntakeStats(pg).Open)
		return &OpenAIForwardResult{Usage: OpenAIUsage{OutputTokens: cmd.OutputTokens}}, nil
	})
	require.NoError(t, err)
	require.NotNil(t, result.walletIntent)
	var measured []byte
	require.NoError(t, reserve.db.QueryRow("select usage from wallet_intents").Scan(&measured))
	require.Contains(t, string(measured), "output_tokens")
	require.NotContains(t, string(measured), userKey.Key)
	ctx = context.WithValue(ctx, walletIntentKey{}, result.walletIntent)
	_, err = r.ApplyUsage(ctx, &cmd, &u)
	require.ErrorIs(t, err, ErrUsageBillingOutcomeUnknown)
	stats := walletIntakeStats(pg)
	require.True(t, stats.Paused)
	require.Zero(t, stats.Open)
	require.EqualValues(t, 1, stats.Reserve.Pending)
	_, err = svc.ForwardWithWalletIntent(ctx, userKey, nil, a, cmd.Model, time.Now(), func() (*OpenAIForwardResult, error) {
		t.Fatal("new upstream request admitted during intake outage")
		return nil, nil
	})
	require.ErrorIs(t, err, ErrWalletIntakeUnavailable)
	require.NoError(t, pg.close())

	reopened, err := openWalletReserve(dir, target)
	require.NoError(t, err)
	defer reopened.close()
	require.Len(t, dueNow(t, reopened), 1)
	count := 0
	settle := outboxApply(func(_ context.Context, c *UsageBillingCommand, log *UsageLog) (*UsageBillingRecovery, error) {
		count++
		require.Equal(t, cmd.RequestID, c.RequestID)
		require.Equal(t, cmd.RequestFingerprint, c.RequestFingerprint)
		require.Equal(t, cmd.BalanceCost, c.BalanceCost)
		require.Equal(t, u.ActualCost, log.ActualCost)
		return &UsageBillingRecovery{Settled: true}, nil
	})
	reopened.recoverBatch(t.Context(), settle, nil, nil)
	reopened.recoverBatch(t.Context(), settle, nil, nil)
	require.Equal(t, 1, count)
	require.Empty(t, dueNow(t, reopened))
}

func TestWalletIntakeChecksStorageAndPreservesUnpricedAttempt(t *testing.T) {
	dir := t.TempDir()
	target := config.DatabaseConfig{DBName: "wallet"}
	reserve, err := openWalletReserve(dir, target)
	require.NoError(t, err)
	primary := &usageOutbox{reserve: reserve}
	svc := &OpenAIGatewayService{usageBillingRepo: &upstreamUsageBillingLanes{primary: primary}}
	key := &APIKey{ID: 7, UserID: 8}
	a := &Account{ID: 9}
	ctx := context.WithValue(t.Context(), ctxkey.ClientRequestID, "orphan")
	require.Panics(t, func() {
		_, _ = svc.ForwardWithWalletIntent(ctx, key, nil, a, "test", time.Now(), func() (*OpenAIForwardResult, error) { panic("crash after dispatch") })
	})
	require.NoError(t, reserve.close())
	recovered, err := openWalletReserve(dir, target)
	require.NoError(t, err)
	defer recovered.close()
	primary.reserve = recovered
	require.EqualValues(t, 1, walletIntakeStats(primary).Open)
	require.Empty(t, dueNow(t, recovered))
	_, err = svc.ForwardWithWalletIntent(ctx, key, nil, a, "test", time.Now(), func() (*OpenAIForwardResult, error) { return nil, errors.New("denied") })
	require.ErrorContains(t, err, "denied")
	require.EqualValues(t, 1, walletIntakeStats(primary).Open)
	require.NoError(t, recovered.db.Close())
	_, err = svc.ForwardWithWalletIntent(ctx, key, nil, a, "test", time.Now(), func() (*OpenAIForwardResult, error) {
		t.Fatal("sent after intent storage failed")
		return nil, sql.ErrConnDone
	})
	require.ErrorIs(t, err, ErrWalletIntakeUnavailable)
}

func TestWalletIntakeRequeuesPricedIntentOnly(t *testing.T) {
	dir := t.TempDir()
	target := config.DatabaseConfig{DBName: "test"}
	reserve, err := openWalletReserve(dir, target)
	require.NoError(t, err)
	primary := &usageOutbox{reserve: reserve}
	svc := &OpenAIGatewayService{usageBillingRepo: &upstreamUsageBillingLanes{primary: primary}}
	c, u := outboxInput()
	c.RequestID = "client:receipt"
	u.RequestID = c.RequestID
	c.Normalize()
	key := &APIKey{ID: c.APIKeyID, UserID: c.UserID}
	a := &Account{ID: c.AccountID}
	ctx := context.WithValue(t.Context(), ctxkey.ClientRequestID, "receipt")
	intent, err := svc.beginWalletIntent(ctx, key, nil, a, c.Model, time.Now())
	require.NoError(t, err)
	other, err := svc.beginWalletIntent(context.WithValue(ctx, ctxkey.ClientRequestID, "unpriced"), key, nil, a, c.Model, time.Now())
	require.NoError(t, err)
	require.NotEqual(t, intent.id, other.id)
	recordUnownedBill(context.WithValue(ctx, walletIntentKey{}, intent), &c, &u)
	require.EqualValues(t, 1, walletIntakeStats(primary).Unowned)
	require.NoError(t, reserve.close())
	reopened, err := openWalletReserve(dir, target)
	require.NoError(t, err)
	defer reopened.close()
	primary.reserve = reopened
	reopened.requeueWalletIntents(ctx)
	reopened.requeueWalletIntents(ctx)
	stats := walletIntakeStats(primary)
	require.EqualValues(t, 1, stats.Open)
	require.Zero(t, stats.Unowned)
	tickets := dueNow(t, reopened)
	require.Len(t, tickets, 1)
	require.Equal(t, c.RequestFingerprint, tickets[0].fingerprint)
	require.Equal(t, c.RequestID, tickets[0].request)
}
