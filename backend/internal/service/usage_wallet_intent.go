package service

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/config"
	"github.com/Wei-Shaw/sub2api/internal/pkg/ctxkey"
)

// An intent documents an attempt, not a charge. Only a validated and priced
// outboxEnvelope may be automatically replayed. A crash before pricing leaves
// the attempt available for reconciliation, never a guessed debit.
type walletIntent struct {
	store *usageOutbox
	id    int64
	key   UsageBillingEventKey
	done  sync.Once
}

type walletIntentKey struct{}

// Intent operations share one fsync per batch on the independent intake DB.
// Only the open operation needs an ID returned by the committing writer.
type intentWrite struct {
	query string
	args  []any
	open  bool
}

var ErrWalletIntakeUnavailable = errors.New("wallet intake unavailable")

func openWalletReserve(dir string, target config.DatabaseConfig) (*usageOutbox, error) {
	o, err := openUsageOutbox(filepath.Join(usageOutboxDir(dir), "intake"), target)
	if err != nil {
		return nil, err
	}
	_, err = o.db.Exec(`CREATE TABLE IF NOT EXISTS wallet_intents (
		id INTEGER PRIMARY KEY AUTOINCREMENT, request_id TEXT NOT NULL,
		api_key_id INTEGER NOT NULL, user_id INTEGER NOT NULL, account_id INTEGER NOT NULL,
		model TEXT NOT NULL, pricing_ms INTEGER NOT NULL, opened_ms INTEGER NOT NULL,
		usage BLOB, unowned_bill BLOB, fingerprint TEXT
	);
	CREATE INDEX IF NOT EXISTS wallet_intents_unowned ON wallet_intents(id) WHERE unowned_bill IS NOT NULL`)
	if err != nil {
		_ = o.close()
		return nil, err
	}
	return o, nil
}

func (o *usageOutbox) pauseIntake() {
	o.intakePausedUntil.Store(time.Now().Add(3 * time.Second).UnixMilli())
}

func (o *usageOutbox) intentError(op string, err error) {
	o.pauseIntake()
	if count := o.intentFailures.Add(1); count == 1 || count%100 == 0 {
		slog.Error("wallet intake unavailable", "operation", op, "count", count, "error", err)
	}
}

func (s *OpenAIGatewayService) beginWalletIntent(ctx context.Context, key *APIKey, subscription *UserSubscription, account *Account, model string, pricingAt time.Time) (*walletIntent, error) {
	r, ok := s.usageBillingRepo.(*upstreamUsageBillingLanes)
	if !ok || r.primary == nil || r.primary.reserve == nil || s.regionalMetering != nil ||
		(s.cfg != nil && s.cfg.RunMode == config.RunModeSimple) || subscription != nil ||
		key == nil || key.TeamID != nil || key.FundingLeaseID != "" || key.AgentPricing != nil || TeamRequestFromContext(ctx).LeaseID() != "" {
		return nil, nil
	}
	store := r.primary.reserve
	now := time.Now()
	if store.intakePausedUntil.Load() > now.UnixMilli() {
		return nil, ErrWalletIntakeUnavailable
	}
	rid, _ := ctx.Value(ctxkey.ClientRequestID).(string)
	if strings.TrimSpace(rid) == "" || key.ID <= 0 || key.UserID <= 0 || account == nil || account.ID <= 0 {
		return nil, ErrWalletIntakeUnavailable
	}
	if pricingAt.IsZero() {
		pricingAt = now
	}
	requestID := ClientUsageRequestID(rid)
	op := &outboxWrite{intent: &intentWrite{
		query: `INSERT INTO wallet_intents
		(request_id,api_key_id,user_id,account_id,model,pricing_ms,opened_ms) VALUES (?,?,?,?,?,?,?)`,
		args: []any{requestID, key.ID, key.UserID, account.ID, model, pricingAt.UnixMilli(), now.UnixMilli()},
		open: true,
	}}
	if err := store.writeContext(ctx, op); err != nil {
		if ctx.Err() == nil {
			store.intentError("open", err)
		}
		return nil, ErrWalletIntakeUnavailable
	}
	return &walletIntent{store: store, id: op.id, key: UsageBillingEventKey{APIKeyID: key.ID, RequestID: requestID}}, nil
}

// ForwardWithWalletIntent runs inside the acquired slot, before the upstream
// call. Each attempt has its own ID so a late acknowledgement cannot remove
// a replacement attempt. The client request ID remains the monetary key.
func (s *OpenAIGatewayService) ForwardWithWalletIntent(ctx context.Context, key *APIKey, subscription *UserSubscription, account *Account, model string, pricingAt time.Time, forward func() (*OpenAIForwardResult, error)) (*OpenAIForwardResult, error) {
	intent, err := s.beginWalletIntent(ctx, key, subscription, account, model, pricingAt)
	if err != nil {
		return nil, err
	}
	if intent != nil && ctx.Err() != nil {
		intent.close()
		return nil, ctx.Err()
	}
	result, err := s.forwardRelayAttempt(ctx, account, model, forward)
	if intent != nil {
		if result == nil {
			// A rejected attempt has no metered result. A panic before returning
			// deliberately leaves the intent for review.
			intent.close()
		} else {
			result.walletIntent = intent
			data, marshalErr := json.Marshal(struct {
				Usage         OpenAIUsage
				UpstreamModel string
				Unavailable   bool
			}{result.Usage, result.UpstreamModel, result.UsageUnavailable})
			if marshalErr == nil {
				intent.exec("measured", "UPDATE wallet_intents SET usage=? WHERE id=?", data, intent.id)
			} else {
				intent.store.intentError("measured", marshalErr)
			}
		}
	}
	return result, err
}

func (i *walletIntent) exec(op, query string, args ...any) {
	if err := i.store.write(&outboxWrite{intent: &intentWrite{query: query, args: args}}); err != nil {
		i.store.intentError(op, err)
	}
}

func (i *walletIntent) close() {
	i.done.Do(func() { i.exec("ack", "DELETE FROM wallet_intents WHERE id=?", i.id) })
}

func ackWalletIntent(ctx context.Context, cmd *UsageBillingCommand) {
	if i, _ := ctx.Value(walletIntentKey{}).(*walletIntent); i != nil && i.key.APIKeyID == cmd.APIKeyID && i.key.RequestID == cmd.RequestID {
		i.close()
	}
}

func recordUnownedBill(ctx context.Context, cmd *UsageBillingCommand, u *UsageLog) {
	slog.Error("wallet charge requires reconciliation", "billing_ref", hashSensitiveValueForLog(cmd.RequestID),
		"api_key_id", cmd.APIKeyID, "user_id", cmd.UserID, "account_id", cmd.AccountID, "wallet_debit", cmd.BalanceCost,
		"input_tokens", cmd.InputTokens, "output_tokens", cmd.OutputTokens, "cache_read_tokens", cmd.CacheReadTokens)
	if i, _ := ctx.Value(walletIntentKey{}).(*walletIntent); i != nil && i.key.APIKeyID == cmd.APIKeyID && i.key.RequestID == cmd.RequestID {
		data, err := json.Marshal(newWalletEnvelope(cmd, u))
		if err != nil {
			i.store.intentError("review", err)
			return
		}
		i.exec("review", "UPDATE wallet_intents SET unowned_bill=?, fingerprint=? WHERE id=?", data, cmd.RequestFingerprint, i.id)
	}
}

// A failure of the ticket table can leave the full priced command on its
// original intent. Move it atomically when storage recovers. Never infer an
// amount from a token snapshot or replace a ticket with a different quote.
func (o *usageOutbox) requeueWalletIntents(ctx context.Context) {
	var pending bool
	err := o.db.QueryRowContext(ctx, "SELECT EXISTS(SELECT 1 FROM wallet_intents WHERE unowned_bill IS NOT NULL)").Scan(&pending)
	if err == nil && pending {
		err = o.transferWalletIntents(ctx)
	}
	if err != nil && ctx.Err() == nil {
		o.storageError(err)
	}
}

func (o *usageOutbox) transferWalletIntents(ctx context.Context) error {
	tx, err := o.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	// The normal replay validator checks the envelope identity, fingerprint,
	// amount and age. Conflicting keys stay visible for manual review.
	res, err := tx.ExecContext(ctx, `INSERT INTO usage_outbox
		(request_id,api_key_id,fingerprint,payload,created_ms,due_ms)
		SELECT i.request_id,i.api_key_id,i.fingerprint,i.unowned_bill,i.opened_ms,?
		FROM wallet_intents i WHERE i.unowned_bill IS NOT NULL
		AND NOT EXISTS(SELECT 1 FROM usage_outbox o WHERE o.api_key_id=i.api_key_id AND o.request_id=i.request_id)
		ORDER BY i.id LIMIT ?
		ON CONFLICT(request_id,api_key_id) DO NOTHING`, time.Now().UnixMilli(), localRecoveryPageSize)
	if err != nil {
		return err
	}
	n, err := res.RowsAffected()
	if err != nil {
		return err
	}
	_, err = tx.ExecContext(ctx, `DELETE FROM wallet_intents WHERE unowned_bill IS NOT NULL
		AND EXISTS (SELECT 1 FROM usage_outbox o WHERE o.api_key_id=wallet_intents.api_key_id
		AND o.request_id=wallet_intents.request_id AND o.fingerprint=wallet_intents.fingerprint
		AND o.payload=wallet_intents.unowned_bill)`)
	if err != nil {
		return err
	}
	if err = tx.Commit(); err != nil {
		return err
	}
	o.staged.Add(uint64(n))
	o.pending.Add(n)
	return nil
}

type WalletIntakeStats struct {
	Reserve  UsageOutboxStats `json:"reserve"`
	Paused   bool             `json:"paused"`
	Errors   uint64           `json:"errors"`
	Open     int64            `json:"open"`
	Unowned  int64            `json:"unowned"`
	OldestMS int64            `json:"oldest_ms"`
	ReadOK   bool             `json:"read_ok"`
}

func walletIntakeStats(primary *usageOutbox) WalletIntakeStats {
	if primary == nil || primary.reserve == nil {
		return WalletIntakeStats{}
	}
	store := primary.reserve
	stats := WalletIntakeStats{Reserve: store.stats(), Paused: time.Now().UnixMilli() < store.intakePausedUntil.Load(), Errors: store.intentFailures.Load()}
	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()
	stats.ReadOK = store.db.QueryRowContext(ctx, "SELECT count(*), count(unowned_bill), coalesce(min(opened_ms),0) FROM wallet_intents").Scan(&stats.Open, &stats.Unowned, &stats.OldestMS) == nil
	return stats
}
