package repository

import (
	"context"
	"database/sql"
	"errors"
	"math"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/domain"
	"github.com/Wei-Shaw/sub2api/internal/pkg/timezone"
	"github.com/Wei-Shaw/sub2api/internal/service"
)

func (r *usageBillingRepository) HasPlatformQuotaHistory(ctx context.Context, user int64, platform string) (bool, error) {
	var found bool
	err := r.db.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM user_platform_quotas WHERE user_id=$1 AND platform=$2)`, user, platform).Scan(&found)
	return found, err
}

const activeBillingPlatformQuota = `deleted_at IS NULL
	AND (daily_limit_usd IS NOT NULL OR weekly_limit_usd IS NOT NULL OR monthly_limit_usd IS NOT NULL)`

func validBillingPlatformUsage(cmd *service.UsageBillingCommand) bool {
	return cmd != nil && !math.IsNaN(cmd.PlatformQuotaCost) && !math.IsInf(cmd.PlatformQuotaCost, 0) &&
		cmd.PlatformQuotaCost < 1e11 && domain.IsConcretePlatform(cmd.PlatformQuotaPlatform) && !cmd.PlatformUsageAt.IsZero()
}

func invalidBillingPlatformCharge(c *service.UsageBillingCommand) bool {
	// Finite non-positive amounts carry no charge. NaN also fails the comparison.
	if c.PlatformQuotaCost <= 0 {
		return math.IsInf(c.PlatformQuotaCost, -1)
	}
	return !validBillingPlatformUsage(c)
}

const billingQuotaLock = `pg_advisory_xact_lock(hashtextextended('upq:' || $1::bigint::text, 0))`

// A batch without limits need not serialize on the user. Evaluate the
// volatile lock only if this snapshot can return rows. An empty result
// requires the same guard on later probes until the first row is locked.
const billingQuotaOwner = `(SELECT $1::bigint AS user_id, ` + billingQuotaLock + `
    WHERE EXISTS (SELECT 1 FROM user_platform_quotas WHERE user_id=$1 AND ` + activeBillingPlatformQuota + `))`

// Match the id order used by quota configuration writers. A missing row
// has no lock and must be looked up again in a fresh statement snapshot.
func lockBillingPlatformQuotas(ctx context.Context, tx *sql.Tx, user int64) (map[string]int64, error) {
	rows, err := tx.QueryContext(ctx, `SELECT COALESCE(q.platform,''),COALESCE(q.id,0)
		FROM `+billingQuotaOwner+` AS owner
		LEFT JOIN LATERAL (SELECT platform,id FROM user_platform_quotas
			WHERE user_id=owner.user_id AND `+activeBillingPlatformQuota+`
			ORDER BY id FOR UPDATE) q ON true`, user)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	ids := make(map[string]int64)
	for rows.Next() {
		var platform string
		var id int64
		if err := rows.Scan(&platform, &id); err != nil {
			return nil, err
		}
		if id > 0 {
			ids[platform] = id
		}
	}
	return ids, rows.Err()
}

// The outer scan sees the statement snapshot. If FOR UPDATE waited for
// a soft-delete, its recheck can skip that candidate without seeing the
// replacement. Only that case needs a fresh READ COMMITTED snapshot. An
// ordinary miss performs one index probe and returns no rows.
func lockBillingPlatformQuota(ctx context.Context, tx *sql.Tx, cmd *service.UsageBillingCommand, skipOwnerLock bool) (int64, error) {
	owner := "$1"
	if !skipOwnerLock {
		owner = "(SELECT user_id FROM " + billingQuotaOwner + " AS owner)"
	}
	query := `SELECT COALESCE(locked.id,0)
		FROM (SELECT id FROM user_platform_quotas
			WHERE user_id=` + owner + ` AND platform=$2 AND ` + activeBillingPlatformQuota + `) candidate
		LEFT JOIN LATERAL (SELECT id FROM user_platform_quotas
			WHERE id=candidate.id AND user_id=$1 AND platform=$2 AND ` + activeBillingPlatformQuota + `
			FOR UPDATE) locked ON true`
	for range 2 {
		var id int64
		err := tx.QueryRowContext(ctx, query, cmd.UserID, cmd.PlatformQuotaPlatform).Scan(&id)
		if errors.Is(err, sql.ErrNoRows) {
			return 0, nil
		}
		if err != nil || id > 0 {
			return id, err
		}
	}
	return 0, errors.New("platform quota replaced repeatedly during settlement")
}

func applyBillingPlatformQuota(ctx context.Context, tx *sql.Tx, cmd *service.UsageBillingCommand, locked map[string]int64) (bool, error) {
	if !validBillingPlatformUsage(cmd) {
		return false, service.ErrUsageBillingRequestConflict
	}
	id := locked[cmd.PlatformQuotaPlatform]
	if id <= 0 {
		var err error
		// A nonempty map proves this transaction already owns the advisory lock.
		skipOwnerLock := len(locked) > 0
		id, err = lockBillingPlatformQuota(ctx, tx, cmd, skipOwnerLock)
		if err != nil || id <= 0 {
			return false, err
		}
		// Cache only locked rows. Later commands may see newly created limits.
		if locked != nil {
			locked[cmd.PlatformQuotaPlatform] = id
		}
	}
	at := cmd.PlatformUsageAt
	starts, err := effectivePlatformQuotaWindows(ctx, tx, id, at)
	if err != nil {
		return false, err
	}
	_, err = tx.ExecContext(ctx, `INSERT INTO usage_platform_quota_totals
		(quota_id,daily_usage_usd,weekly_usage_usd,monthly_usage_usd,daily_window_start,weekly_window_start,monthly_window_start,legacy_daily_anchor,legacy_weekly_anchor,legacy_monthly_anchor)
		VALUES($1,CASE WHEN $3::timestamptz>$6::timestamptz THEN 0 ELSE $2::numeric END,CASE WHEN $4::timestamptz>$6::timestamptz THEN 0 ELSE $2::numeric END,
		 CASE WHEN $5::timestamptz>$6::timestamptz THEN 0 ELSE $2::numeric END,$3,$4,$5,$3,$4,$5)
		ON CONFLICT(quota_id) DO UPDATE SET
		daily_usage_usd=CASE WHEN usage_platform_quota_totals.daily_window_start>EXCLUDED.daily_window_start THEN usage_platform_quota_totals.daily_usage_usd
		 WHEN usage_platform_quota_totals.daily_window_start<EXCLUDED.daily_window_start THEN EXCLUDED.daily_usage_usd
		 ELSE usage_platform_quota_totals.daily_usage_usd+EXCLUDED.daily_usage_usd END,
		weekly_usage_usd=CASE WHEN usage_platform_quota_totals.weekly_window_start>EXCLUDED.weekly_window_start THEN usage_platform_quota_totals.weekly_usage_usd
		 WHEN usage_platform_quota_totals.weekly_window_start<EXCLUDED.weekly_window_start THEN EXCLUDED.weekly_usage_usd
		 ELSE usage_platform_quota_totals.weekly_usage_usd+EXCLUDED.weekly_usage_usd END,
		monthly_usage_usd=CASE WHEN usage_platform_quota_totals.monthly_window_start>EXCLUDED.monthly_window_start THEN usage_platform_quota_totals.monthly_usage_usd
		 WHEN usage_platform_quota_totals.monthly_window_start<EXCLUDED.monthly_window_start THEN EXCLUDED.monthly_usage_usd
		 ELSE usage_platform_quota_totals.monthly_usage_usd+EXCLUDED.monthly_usage_usd END,
		daily_window_start=GREATEST(usage_platform_quota_totals.daily_window_start,EXCLUDED.daily_window_start),
		weekly_window_start=GREATEST(usage_platform_quota_totals.weekly_window_start,EXCLUDED.weekly_window_start),
		monthly_window_start=GREATEST(usage_platform_quota_totals.monthly_window_start,EXCLUDED.monthly_window_start)`,
		id, cmd.PlatformQuotaCost, starts[0], starts[1], starts[2], at)
	return err == nil, err
}

// Caller holds the baseline quota row lock, which also fences projection and
// explicit reset writers. A window_start can be a natural boundary OR an exact
// administrative reset cutoff. Never truncate that cutoff: doing so would count
// late pre-reset events again. New events in that day/week share the cutoff;
// the next natural boundary advances it. Monthly writers share the effective
// rolling anchor instead of independently inventing a newer one.
func effectivePlatformQuotaWindows(ctx context.Context, tx *sql.Tx, id int64, at time.Time) ([3]time.Time, error) {
	var current [3]sql.NullTime
	err := tx.QueryRowContext(ctx, `SELECT daily_window_start,weekly_window_start,monthly_window_start
		FROM usage_platform_quota_effective WHERE id=$1`, id).Scan(&current[0], &current[1], &current[2])
	desired := [3]time.Time{timezone.StartOfDay(at), timezone.StartOfWeek(at), at}
	if err != nil {
		return desired, err
	}
	for i := 0; i < 2; i++ {
		if current[i].Valid && current[i].Time.After(desired[i]) {
			desired[i] = current[i].Time
		}
	}
	if current[2].Valid && at.Before(current[2].Time.Add(30*24*time.Hour)) {
		desired[2] = current[2].Time
	}
	return desired, nil
}
