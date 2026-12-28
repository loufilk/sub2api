package repository

import (
	"context"
	"database/sql"
	"errors"
	"math"
	"sort"
	"strings"
	"time"

	"github.com/lib/pq"
	"github.com/shopspring/decimal"

	"github.com/Wei-Shaw/sub2api/internal/pkg/logger"
	"github.com/Wei-Shaw/sub2api/internal/service"
)

var (
	errUsageBillingBatchMixedUsers       = errors.New("usage billing batch contains commands of different users")
	errUsageBillingBatchDuplicateRequest = errors.New("usage billing batch contains duplicate request keys")
	errUsageBillingBatchNilCommand       = errors.New("usage billing batch contains nil command")
	errUsageBillingBatchDedupRowMissing  = errors.New("usage billing dedup row missing after claim conflict")
	errUsageBillingBatchNonFiniteAmount  = errors.New("usage billing batch contains non-finite amount")
)

type usageBillingRequestKey struct {
	requestID string
	apiKeyID  int64
}

// ApplyBatch 在一个事务内结算同一用户的多条计费命令。
//
// 每条命令的去重认领、各项累加与返回结果都与按 cmds 顺序逐条调用 Apply 一致：
//   - 认领用一条多行 INSERT，未认领的命令按已有指纹判定为重复（Applied=false）或指纹冲突；
//     认领后在归档表命中的命令同样判定，并删除本事务插入的认领行。
//   - 同一行的多次累加合并为一条语句，累加值取各命令金额之和。同一事务内 NOW() 不变，
//     窗口重置类表达式的合并结果与逐条执行相同。
//   - 逐条命令的扣费后余额、是否透支、Key 额度是否在该条耗尽、账号额度状态，
//     由合并语句返回的累加后值按命令顺序推算。
//
// 个人扣款先锁定钱包并排空可能触发自动授信的待扣款，再按主键顺序更新各类额度。
//
// 命令校验失败（混合用户、重复请求键、缺 request_id、非有限金额）时直接返回 error。
// 返回 error 时没有任何命令生效；提交请求发出后连接中断时提交结果未知，与 Apply 相同。
func (r *usageBillingRepository) ApplyBatch(ctx context.Context, cmds []*service.UsageBillingCommand) (_ []service.UsageBillingBatchOutcome, err error) {
	if len(cmds) == 0 {
		return nil, nil
	}
	if r == nil || r.db == nil {
		return nil, errors.New("usage billing repository db is nil")
	}

	userID, err := validateUsageBillingBatch(cmds)
	if err != nil {
		return nil, err
	}

	tx, err := r.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	defer func() {
		if tx != nil {
			_ = tx.Rollback()
		}
	}()

	outcomes := make([]service.UsageBillingBatchOutcome, len(cmds))
	for i, c := range cmds {
		if invalidBillingPlatformCharge(c) {
			outcomes[i].Err = service.ErrUsageBillingRequestConflict
		}
	}
	applied, err := claimUsageBillingBatch(ctx, tx, cmds, outcomes)
	if err != nil {
		return nil, err
	}
	for i := range cmds {
		if applied[i] {
			outcomes[i].Result = &service.UsageBillingApplyResult{Applied: true}
		}
	}

	for i, cmd := range cmds {
		if applied[i] {
			if err := insertUsageBillingQuote(ctx, tx, cmd); err != nil {
				return nil, err
			}
		}
	}
	if err := r.prepareBatchWallet(ctx, tx, userID, cmds, applied, false); err != nil {
		return nil, err
	}
	if err := applyUsageBillingBatchEffects(ctx, tx, userID, cmds, applied, outcomes, false); err != nil {
		return nil, err
	}
	if commitErr := tx.Commit(); commitErr != nil {
		// No usage row on this legacy path. Probe only freshly claimed
		// fingerprints, sharing a bounded deadline across the batch.
		check, cancel := context.WithTimeout(context.WithoutCancel(ctx), 500*time.Millisecond)
		defer cancel()
		for i, c := range cmds {
			if !applied[i] {
				continue
			}
			outcomes[i] = service.UsageBillingBatchOutcome{Err: service.BillingCommitFailure(commitErr, r.lookupBillingClaim(check, c))}
		}
	}
	tx = nil
	return outcomes, nil
}

// Take the wallet and producer fence before usage triggers can lock rollup
// state. Lock groups, subscriptions, and teams first to preserve G -> S -> T -> U -> grants -> K.
func (r *usageBillingRepository) prepareBatchWallet(ctx context.Context, tx *sql.Tx, user int64, cmds []*service.UsageBillingCommand, applied []bool, hasMultiKeyFK bool) error {
	hasPersonalDebit, hasKeyQuota := false, false
	var subIDs, teamIDs []int64
	for i, c := range cmds {
		if !applied[i] {
			continue
		}
		if c.TeamID == nil && c.SubscriptionID != nil && c.SubscriptionCost > 0 {
			subIDs = append(subIDs, *c.SubscriptionID)
		}
		if c.TeamID != nil {
			teamIDs = append(teamIDs, *c.TeamID)
		} else if c.BalanceCost > 0 {
			hasPersonalDebit = true
		}
		if c.APIKeyQuotaCost > 0 {
			hasKeyQuota = true
		}
	}
	if len(subIDs) > 0 {
		if _, err := tx.ExecContext(ctx, "SELECT id FROM groups WHERE id IN (SELECT group_id FROM user_subscriptions WHERE id=ANY($1::bigint[])) ORDER BY id FOR KEY SHARE", pq.Array(subIDs)); err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, "SELECT id FROM user_subscriptions WHERE id=ANY($1::bigint[]) ORDER BY id FOR NO KEY UPDATE", pq.Array(subIDs)); err != nil {
			return err
		}
	}
	if len(teamIDs) > 0 {
		if _, err := tx.ExecContext(ctx, "SELECT id FROM teams WHERE id=ANY($1::bigint[]) ORDER BY id FOR NO KEY UPDATE", pq.Array(teamIDs)); err != nil {
			return err
		}
	}
	if hasPersonalDebit {
		if r.seedRollupBuckets {
			return drainCreditWallet(ctx, tx, user)
		}
		_, err := tx.ExecContext(ctx, lockDebitUserSQL, user)
		return err
	}
	if hasKeyQuota || hasMultiKeyFK {
		_, err := tx.ExecContext(ctx, "SELECT id FROM users WHERE id=$1 FOR KEY SHARE", user)
		return err
	}
	return nil
}

func applyUsageBillingBatchEffects(ctx context.Context, tx *sql.Tx, user int64, cmds []*service.UsageBillingCommand, applied []bool, outcomes []service.UsageBillingBatchOutcome, staged bool) error {
	if err := applyUsageBillingBatchSubscriptions(ctx, tx, cmds, applied); err != nil {
		return err
	}
	// Zero-cost team requests also update counters. Preserve command order
	// within each team so each receipt sees its own closing balance.
	var teams []int
	for i, cmd := range cmds {
		if applied[i] && cmd.TeamID != nil {
			teams = append(teams, i)
		}
	}
	sort.SliceStable(teams, func(i, j int) bool {
		return *cmds[teams[i]].TeamID < *cmds[teams[j]].TeamID
	})
	for _, i := range teams {
		if err := applyTeamBilling(ctx, tx, cmds[i], outcomes[i].Result); err != nil {
			return err
		}
	}
	last := -1
	for i, c := range cmds {
		if applied[i] && c.TeamID == nil && c.BalanceCost > 0 {
			last = i
		}
	}
	if last >= 0 {
		// Fresh READ COMMITTED snapshot after prepareBatchWallet's user lock.
		var configured, enabled bool
		if err := tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM auto_credit_config WHERE user_id=$1),
          EXISTS(SELECT 1 FROM auto_credit_config WHERE user_id=$1 AND enabled)`, user).Scan(&configured, &enabled); err != nil {
			return err
		}
		if enabled && !staged {
			for i, c := range cmds {
				if !applied[i] || c.TeamID != nil || c.BalanceCost <= 0 {
					continue
				}
				if err := applyUsageBillingBalance(ctx, tx, c, outcomes[i].Result); err != nil {
					return err
				}
				if err := advanceAutoCreditAfterDebit(ctx, tx, c, outcomes[i].Result); err != nil {
					return err
				}
			}
		} else {
			if err := applyUsageBillingBatchBalance(ctx, tx, user, cmds, applied, outcomes); err != nil {
				return err
			}
			// Staged batches evaluate once at closing balance. Disabled
			// configurations also advance their debit epoch once.
			if staged || configured {
				if err := advanceAutoCreditAfterDebit(ctx, tx, cmds[last], outcomes[last].Result); err != nil {
					return err
				}
			}
		}
	}
	if err := applyBillingBatchQuotas(ctx, tx, user, cmds, applied, outcomes); err != nil {
		return err
	}
	for _, i := range teams {
		cmd := cmds[i]
		if cmd.FundingLeaseID != "" {
			if _, err := tx.ExecContext(ctx, "DELETE FROM team_request_leases WHERE id=$1 AND team_id=$2 AND user_id=$3 AND api_key_id=$4", cmd.FundingLeaseID, *cmd.TeamID, cmd.UserID, cmd.APIKeyID); err != nil {
				return err
			}
		}
	}
	return releaseAppliedPersonalLeases(ctx, tx, user, cmds, applied)
}

// A replay or conflict must never release a different admission.
func releaseAppliedPersonalLeases(ctx context.Context, tx *sql.Tx, userID int64, cmds []*service.UsageBillingCommand, applied []bool) error {
	var ids []string
	for i, cmd := range cmds {
		if applied[i] && cmd.TeamID == nil && cmd.UserID == userID && cmd.FundingLeaseID != "" {
			ids = append(ids, cmd.FundingLeaseID)
		}
	}
	if len(ids) == 0 {
		return nil
	}
	_, err := tx.ExecContext(ctx, "DELETE FROM personal_transfer_leases WHERE user_id=$1 AND id=ANY($2::text[])", userID, pq.Array(ids))
	return err
}

func finiteBillingAmounts(cmd *service.UsageBillingCommand) bool {
	for _, amount := range []float64{cmd.BalanceCost, cmd.SubscriptionCost, cmd.APIKeyQuotaCost, cmd.APIKeyRateLimitCost, cmd.AccountQuotaCost} {
		if math.IsNaN(amount) || math.IsInf(amount, 0) {
			return false
		}
	}
	return cmd.QuotedActualCost == nil || (!math.IsNaN(*cmd.QuotedActualCost) && !math.IsInf(*cmd.QuotedActualCost, 0))
}

func boundedStagedBillingEvent(event *service.UsageBillingEvent) bool {
	if event == nil || !boundedStagedBillingAmounts(&event.Command) {
		return false
	}
	u := &event.Usage
	// Match usage_logs DECIMAL(20,10) cost columns (< 1e10).
	for _, amount := range []float64{u.InputCost, u.OutputCost, u.CacheCreationCost, u.CacheReadCost, u.TotalCost, u.ActualCost} {
		if math.IsNaN(amount) || math.IsInf(amount, 0) || math.Abs(amount) >= 1e10 {
			return false
		}
	}
	return true
}

func boundedStagedBillingAmounts(cmd *service.UsageBillingCommand) bool {
	if !finiteBillingAmounts(cmd) {
		return false
	}
	// Match NUMERIC(20,8) upper bound (< 1e12) so a poisoned staged event
	// cannot abort valid siblings with SQLSTATE 22003.
	for _, amount := range []float64{cmd.BalanceCost, cmd.SubscriptionCost, cmd.APIKeyQuotaCost, cmd.APIKeyRateLimitCost, cmd.AccountQuotaCost} {
		if math.Abs(amount) >= 1e12 {
			return false
		}
	}
	if cmd.QuotedActualCost != nil && math.Abs(*cmd.QuotedActualCost) >= 1e12 {
		return false
	}
	if ap := cmd.AgentPricing; ap != nil {
		for _, amount := range []float64{ap.BaseCost, ap.CustomerCost, ap.PurchaseAmount, ap.CommissionAmount} {
			if math.IsNaN(amount) || math.IsInf(amount, 0) || math.Abs(amount) >= 1e12 {
				return false
			}
		}
		// Match DECIMAL(12,6) multiplier columns (< 1e6).
		for _, mult := range []float64{ap.PurchaseMultiplier, ap.SellMultiplier, ap.CustomerRateMultiplier} {
			if math.IsNaN(mult) || math.IsInf(mult, 0) || math.Abs(mult) >= 1e6 {
				return false
			}
		}
	}
	return true
}

// validateUsageBillingBatch 规范化命令并校验：非空、request_id 非空、同一用户、(request_id, api_key_id) 互不相同。
func validateUsageBillingBatch(cmds []*service.UsageBillingCommand) (int64, error) {
	var userID int64
	seen := make(map[usageBillingRequestKey]struct{}, len(cmds))
	for i, cmd := range cmds {
		if cmd == nil {
			return 0, errUsageBillingBatchNilCommand
		}
		cmd.Normalize()
		if cmd.RequestID == "" {
			return 0, service.ErrUsageBillingRequestIDRequired
		}
		if !finiteBillingAmounts(cmd) {
			return 0, errUsageBillingBatchNonFiniteAmount
		}
		if i == 0 {
			userID = cmd.UserID
		} else if cmd.UserID != userID {
			return 0, errUsageBillingBatchMixedUsers
		}
		key := usageBillingRequestKey{requestID: cmd.RequestID, apiKeyID: cmd.APIKeyID}
		if _, dup := seen[key]; dup {
			return 0, errUsageBillingBatchDuplicateRequest
		}
		seen[key] = struct{}{}
	}
	return userID, nil
}

// claimUsageBillingBatch 认领整批命令，返回每条命令是否需要结算；不需要结算的命令在 outcomes 中写入结果。
func claimUsageBillingBatch(ctx context.Context, tx *sql.Tx, cmds []*service.UsageBillingCommand, outcomes []service.UsageBillingBatchOutcome) ([]bool, error) {
	// 插入顺序按 (api_key_id, request_id) 排序，并发事务在唯一索引上的等待顺序一致。
	order := make([]int, 0, len(cmds))
	for i := range cmds {
		if outcomes[i].Err == nil {
			order = append(order, i)
		}
	}
	if len(order) == 0 {
		return make([]bool, len(cmds)), nil
	}
	sort.Slice(order, func(a, b int) bool {
		ca, cb := cmds[order[a]], cmds[order[b]]
		if ca.APIKeyID != cb.APIKeyID {
			return ca.APIKeyID < cb.APIKeyID
		}
		return ca.RequestID < cb.RequestID
	})
	requestIDs := make([]string, len(order))
	apiKeyIDs := make([]int64, len(order))
	fingerprints := make([]string, len(order))
	for pos, i := range order {
		requestIDs[pos] = cmds[i].RequestID
		apiKeyIDs[pos] = cmds[i].APIKeyID
		fingerprints[pos] = cmds[i].RequestFingerprint
	}

	rows, err := tx.QueryContext(ctx, `
		INSERT INTO usage_billing_dedup (request_id, api_key_id, request_fingerprint)
		SELECT t.request_id, t.api_key_id, t.request_fingerprint
		FROM unnest($1::text[], $2::bigint[], $3::text[]) WITH ORDINALITY AS t(request_id, api_key_id, request_fingerprint, ord)
		ORDER BY t.ord
		ON CONFLICT (request_id, api_key_id) DO NOTHING
		RETURNING id, request_id, api_key_id
	`, pq.Array(requestIDs), pq.Array(apiKeyIDs), pq.Array(fingerprints))
	if err != nil {
		return nil, err
	}
	claimedIDs := make(map[usageBillingRequestKey]int64, len(cmds))
	for rows.Next() {
		var id int64
		var key usageBillingRequestKey
		if err := rows.Scan(&id, &key.requestID, &key.apiKeyID); err != nil {
			_ = rows.Close()
			return nil, err
		}
		claimedIDs[key] = id
	}
	if err := rows.Err(); err != nil {
		_ = rows.Close()
		return nil, err
	}
	if err := rows.Close(); err != nil {
		return nil, err
	}

	applied := make([]bool, len(cmds))
	var conflicted, claimed []usageBillingRequestKey
	for _, i := range order {
		cmd := cmds[i]
		key := usageBillingRequestKey{requestID: cmd.RequestID, apiKeyID: cmd.APIKeyID}
		if _, ok := claimedIDs[key]; ok {
			claimed = append(claimed, key)
		} else {
			conflicted = append(conflicted, key)
		}
	}

	if len(conflicted) > 0 {
		existing, err := queryUsageBillingFingerprints(ctx, tx, `
			SELECT d.request_id, d.api_key_id, d.request_fingerprint
			FROM usage_billing_dedup d
			JOIN unnest($1::text[], $2::bigint[]) AS t(request_id, api_key_id)
				ON d.request_id = t.request_id AND d.api_key_id = t.api_key_id
		`, conflicted)
		if err != nil {
			return nil, err
		}
		for _, i := range order {
			cmd := cmds[i]
			key := usageBillingRequestKey{requestID: cmd.RequestID, apiKeyID: cmd.APIKeyID}
			if _, ok := claimedIDs[key]; ok {
				continue
			}
			fingerprint, ok := existing[key]
			if !ok {
				return nil, errUsageBillingBatchDedupRowMissing
			}
			outcomes[i] = usageBillingDuplicateOutcome(fingerprint, cmd.RequestFingerprint)
		}
	}

	var archived map[usageBillingRequestKey]string
	if len(claimed) > 0 {
		archived, err = queryUsageBillingFingerprints(ctx, tx, `
			SELECT a.request_id, a.api_key_id, a.request_fingerprint
			FROM usage_billing_dedup_archive a
			JOIN unnest($1::text[], $2::bigint[]) AS t(request_id, api_key_id)
				ON a.request_id = t.request_id AND a.api_key_id = t.api_key_id
		`, claimed)
		if err != nil {
			return nil, err
		}
	}
	var releaseIDs []int64
	for i, cmd := range cmds {
		key := usageBillingRequestKey{requestID: cmd.RequestID, apiKeyID: cmd.APIKeyID}
		id, ok := claimedIDs[key]
		if !ok {
			continue
		}
		if fingerprint, hit := archived[key]; hit {
			outcomes[i] = usageBillingDuplicateOutcome(fingerprint, cmd.RequestFingerprint)
			releaseIDs = append(releaseIDs, id)
			continue
		}
		applied[i] = true
	}
	if len(releaseIDs) > 0 {
		if _, err := tx.ExecContext(ctx, `DELETE FROM usage_billing_dedup WHERE id = ANY($1::bigint[])`, pq.Array(releaseIDs)); err != nil {
			return nil, err
		}
	}
	return applied, nil
}

// usageBillingDuplicateOutcome 按已登记的指纹判定重复命令：指纹相同为已结算（Applied=false），不同为指纹冲突。
func usageBillingDuplicateOutcome(existingFingerprint, fingerprint string) service.UsageBillingBatchOutcome {
	if strings.TrimSpace(existingFingerprint) != strings.TrimSpace(fingerprint) {
		return service.UsageBillingBatchOutcome{Err: service.ErrUsageBillingRequestConflict}
	}
	return service.UsageBillingBatchOutcome{Result: &service.UsageBillingApplyResult{Applied: false}}
}

func queryUsageBillingFingerprints(ctx context.Context, tx *sql.Tx, query string, keys []usageBillingRequestKey) (map[usageBillingRequestKey]string, error) {
	requestIDs := make([]string, len(keys))
	apiKeyIDs := make([]int64, len(keys))
	for i, key := range keys {
		requestIDs[i] = key.requestID
		apiKeyIDs[i] = key.apiKeyID
	}
	rows, err := tx.QueryContext(ctx, query, pq.Array(requestIDs), pq.Array(apiKeyIDs))
	if err != nil {
		return nil, err
	}
	found := make(map[usageBillingRequestKey]string, len(keys))
	for rows.Next() {
		var key usageBillingRequestKey
		var fingerprint string
		if err := rows.Scan(&key.requestID, &key.apiKeyID, &fingerprint); err != nil {
			_ = rows.Close()
			return nil, err
		}
		found[key] = fingerprint
	}
	if err := rows.Err(); err != nil {
		_ = rows.Close()
		return nil, err
	}
	if err := rows.Close(); err != nil {
		return nil, err
	}
	return found, nil
}

// usageBillingAmount 把已量化到 8 位小数的金额转为精确十进制。
func usageBillingAmount(v float64) decimal.Decimal {
	return decimal.NewFromFloat(v)
}

// usageBillingAmountGroup 汇总同一行上的多条命令：indexes 按命令顺序排列。
type usageBillingAmountGroup struct {
	sum     decimal.Decimal
	indexes []int
}

func groupUsageBillingAmounts(cmds []*service.UsageBillingCommand, applied []bool, pick func(*service.UsageBillingCommand) (int64, float64, bool)) (map[int64]*usageBillingAmountGroup, []int64) {
	groups := make(map[int64]*usageBillingAmountGroup)
	for i, cmd := range cmds {
		if !applied[i] {
			continue
		}
		id, amount, ok := pick(cmd)
		if !ok || !(amount > 0) {
			continue
		}
		g := groups[id]
		if g == nil {
			g = &usageBillingAmountGroup{}
			groups[id] = g
		}
		g.sum = g.sum.Add(usageBillingAmount(amount))
		g.indexes = append(g.indexes, i)
	}
	ids := make([]int64, 0, len(groups))
	for id := range groups {
		ids = append(ids, id)
	}
	sort.Slice(ids, func(a, b int) bool { return ids[a] < ids[b] })
	return groups, ids
}

func applyUsageBillingBatchSubscriptions(ctx context.Context, tx *sql.Tx, cmds []*service.UsageBillingCommand, applied []bool) error {
	groups, ids := groupUsageBillingAmounts(cmds, applied, func(cmd *service.UsageBillingCommand) (int64, float64, bool) {
		if cmd.TeamID != nil || cmd.SubscriptionID == nil {
			return 0, 0, false
		}
		return *cmd.SubscriptionID, cmd.SubscriptionCost, true
	})
	for _, id := range ids {
		if err := incrementUsageBillingSubscription(ctx, tx, id, groups[id].sum.InexactFloat64()); err != nil {
			return err
		}
	}
	return nil
}

func applyUsageBillingBatchBalance(ctx context.Context, tx *sql.Tx, userID int64, cmds []*service.UsageBillingCommand, applied []bool, outcomes []service.UsageBillingBatchOutcome) error {
	groups, _ := groupUsageBillingAmounts(cmds, applied, func(cmd *service.UsageBillingCommand) (int64, float64, bool) {
		return userID, cmd.BalanceCost, cmd.TeamID == nil
	})
	group := groups[userID]
	if group == nil {
		return nil
	}

	var newBalance decimal.Decimal
	err := tx.QueryRowContext(ctx, `
		UPDATE users
		SET balance = balance - $1,
			updated_at = NOW()
		WHERE id = $2 AND deleted_at IS NULL
		RETURNING balance
	`, group.sum, userID).Scan(&newBalance)
	if errors.Is(err, sql.ErrNoRows) {
		return service.ErrUserNotFound
	}
	if err != nil {
		return err
	}

	running := newBalance.Add(group.sum)
	for _, i := range group.indexes {
		cost := usageBillingAmount(cmds[i].BalanceCost)
		sufficient := running.GreaterThanOrEqual(cost)
		running = running.Sub(cost)
		balance := running.InexactFloat64()
		outcomes[i].Result.NewBalance = &balance
		outcomes[i].Result.BalanceOverdrafted = !sufficient
	}
	return nil
}

const managedGrants = `SELECT b.grant_id FROM oauth_app_bindings b
            JOIN api_keys old ON old.id=b.api_key_id
            WHERE old.id=ANY($1::bigint[]) AND old.key LIKE 'app:%'`

// usage_logs takes KEY SHARE on api_keys. Lock grants first to match
// retirement, even when the actual quota write comes after usage.
func lockBillingGrants(ctx context.Context, tx *sql.Tx, quotaIDs []int64) error {
	if len(quotaIDs) == 0 {
		return nil
	}
	_, err := tx.ExecContext(ctx, `SELECT g.id FROM oauth_app_grants g
            WHERE g.id IN (`+managedGrants+`) ORDER BY g.id FOR UPDATE`, pq.Array(quotaIDs))
	return err
}

func lockBatchGrants(ctx context.Context, tx *sql.Tx, cmds []*service.UsageBillingCommand, applied []bool) error {
	var ids []int64
	for i, c := range cmds {
		if applied[i] && c.APIKeyQuotaCost > 0 {
			ids = append(ids, c.APIKeyID)
		}
	}
	return lockBillingGrants(ctx, tx, ids)
}

func lockBillingAPIKeys(ctx context.Context, tx *sql.Tx, quotaIDs, ids []int64) error {
	// oauth_late_quota can update a replacement outside this batch.
	// Include active keys so retirement cannot race the grant lock.
	// Lock grants first, then resolve latest bindings in a fresh snapshot.
	if err := lockBillingGrants(ctx, tx, quotaIDs); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, `SELECT k.id FROM api_keys k WHERE k.id IN (
            SELECT unnest($2::bigint[]) UNION
            (SELECT DISTINCT ON (b.grant_id) b.api_key_id FROM oauth_app_bindings b
            WHERE b.grant_id IN (`+managedGrants+`) ORDER BY b.grant_id, b.id DESC)
        ) ORDER BY k.id FOR NO KEY UPDATE OF k`, pq.Array(quotaIDs), pq.Array(ids)); err != nil {
		return err
	}
	return nil
}

func applyUsageBillingBatchAPIKeys(ctx context.Context, tx *sql.Tx, cmds []*service.UsageBillingCommand, applied []bool, outcomes []service.UsageBillingBatchOutcome) error {
	quotaGroups, quotaIDs := groupUsageBillingAmounts(cmds, applied, func(cmd *service.UsageBillingCommand) (int64, float64, bool) {
		return cmd.APIKeyID, cmd.APIKeyQuotaCost, true
	})
	rateGroups, rateIDs := groupUsageBillingAmounts(cmds, applied, func(cmd *service.UsageBillingCommand) (int64, float64, bool) {
		return cmd.APIKeyID, cmd.APIKeyRateLimitCost, true
	})

	ids := mergeSortedIDs(quotaIDs, rateIDs)
	if len(quotaIDs) > 0 {
		if err := lockBillingAPIKeys(ctx, tx, quotaIDs, ids); err != nil {
			return err
		}
	}
	for _, id := range ids {
		if group := quotaGroups[id]; group != nil {
			if err := applyUsageBillingBatchAPIKeyQuota(ctx, tx, id, group, cmds, outcomes); err != nil {
				return err
			}
		}
		if group := rateGroups[id]; group != nil {
			err := incrementUsageBillingAPIKeyRateLimit(ctx, tx, id, group.sum.InexactFloat64())
			if err != nil && !errors.Is(err, service.ErrAPIKeyNotFound) {
				return err
			}
		}
	}
	return nil
}

func applyUsageBillingBatchAPIKeyQuota(ctx context.Context, tx *sql.Tx, apiKeyID int64, group *usageBillingAmountGroup, cmds []*service.UsageBillingCommand, outcomes []service.UsageBillingBatchOutcome) error {
	var quota, used decimal.Decimal
	err := tx.QueryRowContext(ctx, usageBillingAPIKeyQuotaUpdate+`
		RETURNING quota, quota_used
	`, group.sum, apiKeyID, service.StatusAPIKeyActive, service.StatusAPIKeyQuotaExhausted).Scan(&quota, &used)
	if errors.Is(err, sql.ErrNoRows) {
		return nil
	}
	if err != nil {
		return err
	}
	if !quota.IsPositive() {
		return nil
	}
	running := used.Sub(group.sum)
	for _, i := range group.indexes {
		before := running
		running = running.Add(usageBillingAmount(cmds[i].APIKeyQuotaCost))
		if running.GreaterThanOrEqual(quota) && before.LessThan(quota) {
			outcomes[i].Result.APIKeyQuotaExhausted = true
		}
	}
	return nil
}

func applyUsageBillingBatchAccountQuotas(ctx context.Context, tx *sql.Tx, cmds []*service.UsageBillingCommand, applied []bool, outcomes []service.UsageBillingBatchOutcome) error {
	groups, ids := groupUsageBillingAmounts(cmds, applied, func(cmd *service.UsageBillingCommand) (int64, float64, bool) {
		return cmd.AccountID, cmd.AccountQuotaCost, service.AccountTypeSupportsQuota(cmd.AccountType)
	})
	query := accountQuotaIncrementSQLs[accountQuotaIncrementSQLIndex(true, true)]
	for _, id := range ids {
		group := groups[id]
		state, err := queryAccountQuotaIncrementDecimal(ctx, tx, query, id, group.sum)
		if err != nil {
			return err
		}
		if state == nil {
			continue
		}
		if state.crossed(group.sum) {
			accountID := id
			if err := enqueueSchedulerOutbox(ctx, tx, service.SchedulerOutboxEventAccountChanged, &accountID, nil, nil); err != nil {
				logger.LegacyPrintf("repository.usage_billing", "[SchedulerOutbox] enqueue quota exceeded failed: account=%d err=%v", accountID, err)
				return err
			}
		}

		// 日/周维度只在库中设置了对应上限时累加，未累加的维度各条命令看到的都是语句返回值。
		total := state.totalUsed.Sub(group.sum)
		daily := state.dailyUsed
		if state.dailyLimit.IsPositive() {
			daily = daily.Sub(group.sum)
		}
		weekly := state.weeklyUsed
		if state.weeklyLimit.IsPositive() {
			weekly = weekly.Sub(group.sum)
		}
		for _, i := range group.indexes {
			cost := usageBillingAmount(cmds[i].AccountQuotaCost)
			total = total.Add(cost)
			if state.dailyLimit.IsPositive() {
				daily = daily.Add(cost)
			}
			if state.weeklyLimit.IsPositive() {
				weekly = weekly.Add(cost)
			}
			outcomes[i].Result.QuotaState = &service.AccountQuotaState{
				TotalUsed:   total.InexactFloat64(),
				TotalLimit:  state.totalLimit.InexactFloat64(),
				DailyUsed:   daily.InexactFloat64(),
				DailyLimit:  state.dailyLimit.InexactFloat64(),
				WeeklyUsed:  weekly.InexactFloat64(),
				WeeklyLimit: state.weeklyLimit.InexactFloat64(),
			}
		}
	}
	return nil
}

// accountQuotaDecimalState 是账号配额累加语句返回的累加后状态（精确十进制）。
type accountQuotaDecimalState struct {
	totalUsed, totalLimit   decimal.Decimal
	dailyUsed, dailyLimit   decimal.Decimal
	weeklyUsed, weeklyLimit decimal.Decimal
}

// crossed 判断本次累加 amount 是否让任一设置了上限的维度从未超跨到已超。
func (s *accountQuotaDecimalState) crossed(amount decimal.Decimal) bool {
	cross := func(used, limit decimal.Decimal) bool {
		return limit.IsPositive() && used.GreaterThanOrEqual(limit) && used.Sub(amount).LessThan(limit)
	}
	return cross(s.totalUsed, s.totalLimit) || cross(s.dailyUsed, s.dailyLimit) || cross(s.weeklyUsed, s.weeklyLimit)
}

// queryAccountQuotaIncrementDecimal 执行一条账号配额累加语句，未命中任何行时返回 nil 状态。
func queryAccountQuotaIncrementDecimal(ctx context.Context, tx *sql.Tx, query string, accountID int64, amount decimal.Decimal) (*accountQuotaDecimalState, error) {
	rows, err := tx.QueryContext(ctx, query, amount, accountID)
	if err != nil {
		return nil, err
	}
	var state *accountQuotaDecimalState
	if rows.Next() {
		state = &accountQuotaDecimalState{}
		if err := rows.Scan(
			&state.totalUsed, &state.totalLimit,
			&state.dailyUsed, &state.dailyLimit,
			&state.weeklyUsed, &state.weeklyLimit,
		); err != nil {
			_ = rows.Close()
			return nil, err
		}
	}
	if err := rows.Err(); err != nil {
		_ = rows.Close()
		return nil, err
	}
	if err := rows.Close(); err != nil {
		return nil, err
	}
	return state, nil
}

// mergeSortedIDs 合并两个升序 id 列表并去重。
func mergeSortedIDs(a, b []int64) []int64 {
	out := make([]int64, 0, len(a)+len(b))
	i, j := 0, 0
	for i < len(a) || j < len(b) {
		switch {
		case j >= len(b) || (i < len(a) && a[i] < b[j]):
			out = append(out, a[i])
			i++
		case i >= len(a) || b[j] < a[i]:
			out = append(out, b[j])
			j++
		default:
			out = append(out, a[i])
			i++
			j++
		}
	}
	return out
}
