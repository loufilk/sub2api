//go:build integration

package repository

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// Temporary tables shadow both production tables for the full transaction.
func TestOutputQualityPeerWeighting(t *testing.T) {
	ctx := context.Background()
	tx, err := integrationDB.BeginTx(ctx, nil)
	require.NoError(t, err)
	defer func() { _ = tx.Rollback() }()
	_, err = tx.ExecContext(ctx, `
 CREATE TEMP TABLE accounts (id bigint, type text, platform text, status text, deleted_at timestamptz) ON COMMIT DROP;
 CREATE TEMP TABLE usage_logs (account_id bigint, api_key_id bigint, model text, requested_reasoning_effort text,
 reasoning_effort text, output_tokens int, duration_ms int, created_at timestamptz,
 upstream_model_mismatch boolean, upstream_model text, upstream_response_model text) ON COMMIT DROP;
 INSERT INTO accounts SELECT id, 'oauth','openai','active',NULL FROM generate_series(1,4) AS t(id);
 INSERT INTO accounts VALUES (5,'oauth','openai','disabled',NULL);
 INSERT INTO usage_logs
 SELECT id, k, 'alias', effort, 'low', tokens, tokens * 10, '2026-01-01 01:59:00+00',false,'sent','sent'
 FROM (VALUES
 (1,1,'high',100,50),(2,1,'high',200,50),(3,1,'high',300,50),(4,1,'high',80,25),
 (1,2,'high',400,50),(2,2,'high',400,50),(3,2,'high',600,50),(4,2,'high',200,75),
 (1,3,'high',900,50),(2,3,'high',900,50),(3,3,'high',900,49),(5,3,'high',900,50),
 (4,3,'high',900,49),(4,1,'medium',900,40)
 ) AS fixture(id,k,effort,tokens,n) CROSS JOIN LATERAL generate_series(1,n);
 INSERT INTO usage_logs VALUES (4,1,'other',NULL,NULL,0,0,'2026-01-01 00:00:00+00',true,'sent','other'),
 (4,1,'other',NULL,NULL,0,0,'2026-01-01 02:00:00+00',true,'sent','other');`)
	require.NoError(t, err)
	repo := usageLogRepository{sql: tx}
	rows, err := repo.OutputQualityWindows(ctx, time.Date(2026, 1, 1, 2, 0, 0, 0, time.UTC), 0)
	require.NoError(t, err)
	require.Len(t, rows, 5)
	var checked int
	for _, r := range rows {
		if r.AccountID != 4 {
			continue
		}
		checked++
		if r.Model == "other" {
			require.EqualValues(t, 1, r.Mismatches)
			continue
		}
		require.Zero(t, r.Mismatches)
		require.EqualValues(t, 100, r.Samples)
		require.Equal(t, 170.0, r.P50)
		require.Equal(t, 350.0, r.Baseline)
		require.InDelta(t, 100.0*(350-170)/350, r.Drop, 1e-10)
		require.Equal(t, 1700.0, r.Duration)
		require.Equal(t, 3500.0, r.BaseDuration)
	}
	require.Equal(t, 2, checked)
}

// Cold replay must classify using the actual ratio, not the displayed percent.
func TestOutputQualityExactDrop(t *testing.T) {
	ctx := context.Background()
	tx, err := integrationDB.BeginTx(ctx, nil)
	require.NoError(t, err)
	defer func() { _ = tx.Rollback() }()
	_, err = tx.ExecContext(ctx, `
 CREATE TEMP TABLE accounts (id bigint, type text, platform text, status text, deleted_at timestamptz) ON COMMIT DROP;
 CREATE TEMP TABLE usage_logs (account_id bigint, api_key_id bigint, model text, requested_reasoning_effort text,
 reasoning_effort text, output_tokens int, duration_ms int, created_at timestamptz,
 upstream_model_mismatch boolean, upstream_model text, upstream_response_model text) ON COMMIT DROP;
 INSERT INTO accounts SELECT id,'oauth','openai','active',NULL FROM generate_series(1,9) AS t(id);
 INSERT INTO usage_logs
 SELECT id, 1, 'a', NULL, 'low', tokens, 100, '2026-01-01 01:00:00+00',NULL,NULL,NULL
 FROM (VALUES (1,10000),(2,10000),(3,10000),(4,6504),(5,5004),(6,8004),(7,6500),(8,5000),(9,8000)) AS f(id,tokens)
 CROSS JOIN generate_series(1,100);`)
	require.NoError(t, err)
	repo := usageLogRepository{sql: tx}
	end := time.Date(2026, 1, 1, 2, 0, 0, 0, time.UTC)
	// Restrict the peer pool to the first three accounts, but keep the others as targets.
	_, err = tx.ExecContext(ctx, "UPDATE accounts SET type='apikey' WHERE id>3")
	require.NoError(t, err)
	for _, history := range []int{0, 2} {
		rows, err := repo.OutputQualityWindows(ctx, end, history)
		require.NoError(t, err)
		require.Len(t, rows, 9*(history+1))
		want := []float64{0, 0, 0, 0, 34.96, 49.96, 19.96, 35, 50, 20}
		for _, r := range rows {
			require.Equal(t, want[r.AccountID], r.Drop)
		}
	}
}
