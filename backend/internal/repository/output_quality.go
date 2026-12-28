package repository

import (
	"context"
	"errors"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/service"
)

// The peer median includes qualifying OAuth targets. All eligible accounts
// can be compared, including those below 50 requests in an individual bucket.
// Reuse the audit verdict after model mapping and provider alias handling.
// Never project key IDs or upstream declarations outside the query.
const outputQualitySQL = `
WITH recent AS (
 SELECT w.ago, u.account_id, u.api_key_id, u.model,
        coalesce(nullif(u.requested_reasoning_effort, ''), u.reasoning_effort, '') AS effort,
        u.output_tokens, u.duration_ms, a.type, a.platform, a.status, a.deleted_at,
        u.upstream_model_mismatch IS TRUE
          AND nullif(btrim(u.upstream_response_model), '') IS NOT NULL
          AND coalesce(nullif(btrim(u.upstream_model), ''), nullif(btrim(u.model), '')) IS NOT NULL AS mismatch
 FROM usage_logs u JOIN accounts a ON a.id = u.account_id
 CROSS JOIN generate_series(0, $2::integer) AS w(ago)
 WHERE u.created_at >= $1::timestamptz - interval '120 minutes' - $2::integer * interval '15 minutes'
   AND u.created_at < $1::timestamptz
   AND u.created_at >= $1::timestamptz - interval '120 minutes' - w.ago * interval '15 minutes'
   AND u.created_at < $1::timestamptz - w.ago * interval '15 minutes'
), samples AS (
 SELECT ago, api_key_id, model, effort, account_id, type, count(*) AS reqs,
        percentile_cont(0.5) WITHIN GROUP (ORDER BY output_tokens) AS p50,
        avg(duration_ms)::double precision AS dur
 FROM recent
 WHERE output_tokens > 0 AND duration_ms > 0 AND deleted_at IS NULL
   AND (type <> 'oauth' OR (platform = 'openai' AND status = 'active'))
 GROUP BY ago, api_key_id, model, effort, account_id, type
), pools AS (
 SELECT ago, api_key_id, model, effort,
        percentile_cont(0.5) WITHIN GROUP (ORDER BY p50) AS base,
        percentile_cont(0.5) WITHIN GROUP (ORDER BY dur) AS base_dur
 FROM samples WHERE type = 'oauth' AND reqs >= 50
 GROUP BY ago, api_key_id, model, effort HAVING count(*) >= 3
), compared AS (
 SELECT ago, account_id, model, sum(reqs) AS n,
        sum(reqs * p50) / sum(reqs) AS p50_out, sum(reqs * base) / sum(reqs) AS baseline,
        100 * (sum(reqs * base) - sum(reqs * p50)) / sum(reqs * base) AS drop_pct,
        sum(reqs * dur) / sum(reqs) AS avg_ms, sum(reqs * base_dur) / sum(reqs) AS base_ms
 FROM samples JOIN pools USING (ago, api_key_id, model, effort)
 GROUP BY ago, account_id, model
), observed AS (
 SELECT ago, account_id, model, count(*) FILTER (WHERE mismatch) AS mismatches
 FROM recent
 WHERE mismatch OR (deleted_at IS NULL AND (type <> 'oauth' OR (platform = 'openai' AND status = 'active')))
 GROUP BY ago, account_id, model
)
SELECT ago, account_id, model, mismatches, coalesce(n,0), coalesce(p50_out,0),
       coalesce(baseline,0), coalesce(drop_pct,0), coalesce(avg_ms,0), coalesce(base_ms,0)
FROM observed LEFT JOIN compared USING (ago, account_id, model)
LIMIT 30001`

func (r *usageLogRepository) OutputQualityWindows(ctx context.Context, end time.Time, history int) ([]service.OutputQualityRow, error) {
	if history < 0 || history > 2 {
		return nil, errors.New("invalid output quality history")
	}
	rows, err := r.sql.QueryContext(ctx, outputQualitySQL, end, history)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var result []service.OutputQualityRow
	for rows.Next() {
		if len(result) >= 30000 {
			return nil, errors.New("output quality result too large")
		}
		var row service.OutputQualityRow
		if err := rows.Scan(&row.Ago, &row.AccountID, &row.Model, &row.Mismatches, &row.Samples, &row.P50, &row.Baseline, &row.Drop, &row.Duration, &row.BaseDuration); err != nil {
			return nil, err
		}
		result = append(result, row)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return result, nil
}
