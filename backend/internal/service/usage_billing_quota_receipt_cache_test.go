//go:build unit

package service

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"math"
	"reflect"
	"slices"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/config"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Keep the behavioral regression runnable on the parent of the receipt change.
func setPlatformQuotaEvaluated(res *UsageBillingApplyResult, v bool) {
	f := reflect.ValueOf(res).Elem().FieldByName("PlatformQuotaEvaluated")
	if f.IsValid() && f.CanSet() {
		f.SetBool(v)
	}
}

type receiptQuotaTarget struct {
	user     int64
	platform string
}
type receiptQuotaProbe struct {
	*memInflightCache
	UserPlatformQuotaRepository
	active                             *UserPlatformQuotaRecord
	cold, failGET                      bool
	redis, db                          []incrCall
	deletes                            []receiptQuotaTarget
	balanceInvalidations               []int64
	balanceErr, platformErr, deductErr error
	invalidationContextErr             error
}

func (s *receiptQuotaProbe) GetByUserPlatform(context.Context, int64, string) (*UserPlatformQuotaRecord, error) {
	return s.active, nil
}
func (s *receiptQuotaProbe) GetDurablePlatformQuotaCache(context.Context, int64, string) (*UserPlatformQuotaCacheEntry, bool, error) {
	if s.failGET {
		return nil, false, errors.New("synthetic GET failure")
	}
	if s.cold {
		return nil, false, nil
	}
	entry := &UserPlatformQuotaCacheEntry{}
	if s.active != nil {
		entry.DailyLimitUSD = s.active.DailyLimitUSD
	}
	return entry, true, nil
}
func (s *receiptQuotaProbe) SetDurablePlatformQuotaCache(context.Context, int64, string, *UserPlatformQuotaCacheEntry, time.Duration) error {
	return errors.New("unexpected quota cache fill")
}
func (s *receiptQuotaProbe) DeleteDurablePlatformQuotaCache(ctx context.Context, user int64, platform string) error {
	s.invalidationContextErr = errors.Join(s.invalidationContextErr, ctx.Err())
	s.deletes = append(s.deletes, receiptQuotaTarget{user, platform})
	return s.platformErr
}
func (s *receiptQuotaProbe) DeductUserBalance(ctx context.Context, user int64, amount float64) error {
	// Simulate a lost Redis reply after applying the debit.
	return errors.Join(s.memInflightCache.DeductUserBalance(ctx, user, amount), s.deductErr)
}
func (s *receiptQuotaProbe) InvalidateUserBalance(ctx context.Context, user int64) error {
	s.invalidationContextErr = errors.Join(s.invalidationContextErr, ctx.Err())
	s.balanceInvalidations = append(s.balanceInvalidations, user)
	return errors.Join(ctx.Err(), s.balanceErr)
}
func (s *receiptQuotaProbe) IncrUserPlatformQuotaUsageCache(_ context.Context, user int64, platform string, cost float64, ttl time.Duration, dirty bool) error {
	s.redis = append(s.redis, incrCall{user, platform, cost, ttl, dirty})
	return nil
}
func (s *receiptQuotaProbe) IncrementUsageWithReset(_ context.Context, user int64, platform string, cost float64, _ time.Time) error {
	s.db = append(s.db, incrCall{userID: user, platform: platform, cost: cost})
	return nil
}

func receiptDeps(probe *receiptQuotaProbe, flusher bool) *billingDeps {
	cfg := &config.Config{}
	cfg.Database.UserPlatformQuotaFlusherEnabled = flusher
	cfg.Billing.UserPlatformQuotaCacheTTLSeconds = 120
	cfg.Billing.InflightReservation = config.InflightReservationConfig{Enabled: true, TTLSeconds: 60}
	cache := &BillingCacheService{cfg: cfg, cache: probe, userPlatformQuotaRepo: probe}
	return &billingDeps{cfg: cfg, billingCacheService: cache, userPlatformQuotaRepo: probe, deferredService: &DeferredService{}}
}

type receiptApplyStub struct {
	UsageBillingRepository
	result UsageBillingApplyResult
}

func (s receiptApplyStub) Apply(context.Context, *UsageBillingCommand) (*UsageBillingApplyResult, error) {
	return &s.result, nil
}

type receiptDirectStub struct {
	UsageBillingRepository
	DurableUsageBillingRepository
	outboxApply
}

type receiptStagedStub struct {
	UsageBillingRepository
	DurableUsageBillingRepository
	recovery UsageBillingRecovery
	acked    []UsageBillingEventKey
}

func (s *receiptStagedStub) StageUsageBilling(_ context.Context, c *UsageBillingCommand, u *UsageLog) error {
	s.recovery.Event = UsageBillingEvent{Command: *c, Usage: *u}
	return nil
}
func (s *receiptStagedStub) ApplyStagedUsageBilling(context.Context, UsageBillingEventKey) (*UsageBillingRecovery, error) {
	return &s.recovery, nil
}
func (s *receiptStagedStub) AcknowledgeUsageBillingCache(_ context.Context, k UsageBillingEventKey) error {
	s.acked = append(s.acked, k)
	return nil
}

func TestFinalizePostUsageBilling_AuthoritativeMissSkipsLegacyIncrement(t *testing.T) {
	for _, state := range []string{"admin_created", "get_error", "cold", "sentinel"} {
		testReceiptQuota(t, state, true, false)
	}
}
func TestFinalizePostUsageBilling_AuthoritativeHitInvalidatesOnce(t *testing.T) {
	testReceiptQuota(t, "admin_created", true, true)
}
func TestFinalizePostUsageBilling_LegacyFallback(t *testing.T) {
	testReceiptQuota(t, "admin_created", false, false)
	testReceiptQuota(t, "sentinel", false, false)
}

func testReceiptQuota(t *testing.T, state string, evaluated, hit bool) {
	paths := []string{"finalize", "apply", "direct"}
	if evaluated {
		paths = append(paths, "staged")
	}
	for _, path := range paths {
		for _, flush := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/%s/flusher=%t", state, path, flush), func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					ctx := t.Context()
					p := &postUsageBillingParams{User: &User{ID: 42}, APIKey: &APIKey{ID: 7, UserID: 42}, Account: &Account{ID: 9}, Cost: &CostBreakdown{ActualCost: .25}, Platform: "openai"}
					res := UsageBillingApplyResult{Applied: true, PlatformQuotaApplied: hit}
					setPlatformQuotaEvaluated(&res, evaluated)
					probe := &receiptQuotaProbe{memInflightCache: newMemInflightCache(100), cold: state == "cold", failGET: state == "get_error"}
					if state == "admin_created" {
						limit := 10.0
						probe.active = &UserPlatformQuotaRecord{UserID: 42, Platform: "openai", DailyLimitUSD: &limit}
					}
					deps := receiptDeps(probe, flush)
					require.Equal(t, state != "sentinel", deps.billingCacheService.HasUserPlatformQuotaLimit(ctx, 42, "openai"))
					if path == "finalize" {
						finalizePostUsageBilling(ctx, p, deps, &res)
					} else {
						var repo UsageBillingRepository = receiptApplyStub{result: res}
						stage := &receiptStagedStub{recovery: UsageBillingRecovery{Settled: true, NeedsCache: true, Result: res}}
						switch path {
						case "direct":
							repo = receiptDirectStub{outboxApply: func(_ context.Context, c *UsageBillingCommand, _ *UsageLog) (*UsageBillingRecovery, error) {
								require.Equal(t, "openai", c.PlatformQuotaPlatform)
								require.Equal(t, .25, c.PlatformQuotaCost)
								return &UsageBillingRecovery{Result: res, Settled: true}, nil
							}}
						case "staged":
							repo = stage
						}
						applied, err := applyUsageBilling(ctx, "receipt", &UsageLog{RequestID: "receipt", UserID: 42, APIKeyID: 7, AccountID: 9}, p, deps, repo)
						require.NoError(t, err)
						require.True(t, applied)
						if path == "staged" {
							require.Equal(t, []UsageBillingEventKey{{RequestID: "receipt", APIKeyID: 7}}, stage.acked)
						}
					}
					// The legacy database write is detached. Join it even when expecting zero.
					synctest.Wait()
					var redis, db []incrCall
					var deletes []receiptQuotaTarget
					if hit {
						deletes = []receiptQuotaTarget{{42, "openai"}}
					}
					if !evaluated && state != "sentinel" {
						redis = []incrCall{{42, "openai", .25, 120 * time.Second, flush}}
						if !flush {
							db = []incrCall{{userID: 42, platform: "openai", cost: .25}}
						}
					}
					assert.Equal(t, redis, probe.redis, "Redis increments")
					assert.Equal(t, db, probe.db, "legacy DB increments")
					assert.Equal(t, deletes, probe.deletes, "durable quota invalidations")
				})
			})
		}
	}
}

// All amounts below use 10^-8 wallet units. The expected balances and prices
// are fixed independently of command construction and the synthetic store.
type repairLedgerRow struct {
	Request         string `json:"request"`
	Tenant          string `json:"tenant"`
	Key             string `json:"key"`
	Protocol        string `json:"protocol"`
	Status          string `json:"status"`
	Sends           int    `json:"sends"`
	Debits          int    `json:"debits"`
	Amount          int    `json:"amount"`
	Input           int    `json:"input"`
	Output          int    `json:"output"`
	Cached          int    `json:"cached"`
	Write           int    `json:"write"`
	Held            int    `json:"held"`
	PlatformApplied bool   `json:"platform_applied"`
	PlatformWrites  int    `json:"platform_writes"`
	PlatformAmount  int    `json:"platform_amount"`
	WalletBefore    int    `json:"wallet_before"`
	WalletAfter     int    `json:"wallet_after"`
}

func TestBillingRepairPerRequestLedgerAndReservationRelease(t *testing.T) {
	expected := []repairLedgerRow{
		{"normal", "t0", "k0", "http", "settled", 1, 1, 116, 100, 10, 8, 2, 0, true, 1, 116, 10000, 9884},
		{"unlimited", "t1", "k2", "ws", "settled", 1, 1, 55, 35, 12, 6, 1, 0, false, 0, 0, 10000, 9945},
		{"duplicate", "t0", "k1", "sse", "settled", 1, 1, 85, 64, 9, 3, 3, 0, true, 1, 85, 9884, 9799},
		{"confirmed", "t1", "k3", "cc", "settled", 1, 1, 160, 120, 20, 4, 2, 0, true, 1, 160, 9945, 9785},
		{"unknown", "t0", "k0", "http", "rolled_back", 1, 0, 0, 25, 3, 5, 1, 0, false, 0, 0, 9799, 9799},
		{"cancelled", "t1", "k2", "ws", "rejected", 0, 0, 0, 0, 0, 0, 0, 0, false, 0, 0, 9785, 9785},
		{"denied", "t0", "k1", "http", "rejected", 0, 0, 0, 0, 0, 0, 0, 0, false, 0, 0, 9799, 9799},
		{"after", "t1", "k3", "passthrough", "settled", 1, 1, 41, 30, 6, 5, 2, 0, false, 0, 0, 9785, 9744},
	}
	synctest.Test(t, func(t *testing.T) {
		wallets := [2]int{10000, 10000}
		claims := map[UsageBillingEventKey]string{}
		const scale = 1e8
		units := func(cost float64) int { return int(math.Round(cost * scale)) }
		for _, want := range expected {
			key := int(want.Key[1] - '0')
			tenant := key / 2
			wallet := &wallets[tenant]
			got := repairLedgerRow{Request: want.Request, Key: fmt.Sprintf("k%d", key), Tenant: fmt.Sprintf("t%d", tenant), Protocol: want.Protocol, WalletBefore: *wallet}
			probe := &receiptQuotaProbe{memInflightCache: newMemInflightCache(float64(*wallet) / scale)}
			deps := receiptDeps(probe, false)
			user := &User{ID: int64(tenant + 1)}
			api := &APIKey{ID: int64(key + 1), UserID: user.ID}
			cache := deps.billingCacheService
			ctx, cancel := context.WithCancel(t.Context())
			// Saturate admission with an independent, already-reserved request.
			var other *InflightReservation
			if want.Request == "denied" {
				var err error
				other, err = cache.ReserveInflight(ctx, user, nil, nil, float64(*wallet)/scale)
				require.NoError(t, err)
				require.NotNil(t, other)
			}
			res, err := cache.ReserveInflight(ctx, user, nil, nil, 200/scale)
			other.HandlerDone()
			if want.Request == "cancelled" {
				cancel()
			}
			if err != nil || ctx.Err() != nil {
				if want.Request == "denied" {
					require.ErrorIs(t, err, ErrInsufficientBalance)
					require.Nil(t, res)
				} else {
					require.NoError(t, err)
					require.NotNil(t, res)
					require.ErrorIs(t, ctx.Err(), context.Canceled)
				}
				res.HandlerDone()
				got.Status = "rejected"
			} else {
				require.NotNil(t, res)
				ctx = WithInflightReservation(ctx, res)
				done := InflightReservationFromContext(ctx).Acquire()
				res.HandlerDone()
				require.Equal(t, 1, probe.count())
				got.Sends++
				log := &UsageLog{RequestID: want.Request, UserID: user.ID, APIKeyID: api.ID, AccountID: 9, InputTokens: want.Input, OutputTokens: want.Output, CacheReadTokens: want.Cached, CacheCreationTokens: want.Write}
				cost := float64(log.InputTokens-log.CacheReadTokens+2*log.OutputTokens+2*log.CacheCreationTokens) / scale
				platform := "openai"
				if want.Request == "unlimited" || want.Request == "after" {
					platform = "anthropic"
				}
				p := postUsageBillingParams{User: user, APIKey: api, Account: &Account{ID: 9}, Cost: &CostBreakdown{ActualCost: cost, TotalCost: cost}, Platform: platform}
				repo := receiptDirectStub{outboxApply: func(_ context.Context, c *UsageBillingCommand, _ *UsageLog) (*UsageBillingRecovery, error) {
					require.Equal(t, user.ID, c.UserID)
					require.Equal(t, api.ID, c.APIKeyID)
					require.Equal(t, got.Request, c.RequestID)
					require.NotEmpty(t, c.RequestFingerprint)
					got.Input, got.Output, got.Cached, got.Write = c.InputTokens, c.OutputTokens, c.CacheReadTokens, c.CacheCreationTokens
					id := UsageBillingEventKey{RequestID: c.RequestID, APIKeyID: c.APIKeyID}
					if fp, exists := claims[id]; exists {
						require.Equal(t, fp, c.RequestFingerprint)
						return &UsageBillingRecovery{Settled: true}, nil
					}
					if c.RequestID == "unknown" {
						return nil, BillingCommitFailure(errors.New("lost response"), false)
					}
					claims[id] = c.RequestFingerprint
					got.Debits++
					got.Amount += units(c.BalanceCost)
					*wallet -= units(c.BalanceCost)
					receipt := UsageBillingApplyResult{Applied: true}
					setPlatformQuotaEvaluated(&receipt, true)
					if c.PlatformQuotaPlatform == "openai" {
						got.PlatformWrites++
						got.PlatformAmount += units(c.PlatformQuotaCost)
						receipt.PlatformQuotaApplied = true
					}
					got.PlatformApplied = receipt.PlatformQuotaApplied
					if c.RequestID == "confirmed" {
						return nil, BillingCommitFailure(errors.New("lost response"), true)
					}
					return &UsageBillingRecovery{Settled: true, Result: receipt}, nil
				}}
				apply := func() (bool, error) {
					params := p
					return applyUsageBilling(ctx, log.RequestID, log, &params, deps, repo)
				}
				applied, billErr := apply()
				switch {
				case BillingReceiptConfirmed(billErr):
					require.False(t, applied)
					require.Equal(t, "confirmed", got.Request)
					require.NotErrorIs(t, billErr, ErrUsageBillingOutcomeUnknown)
					require.Equal(t, []int64{user.ID}, probe.balanceInvalidations)
					require.Equal(t, []receiptQuotaTarget{{user.ID, platform}}, probe.deletes)
					got.Status = "settled"
				case errors.Is(billErr, ErrUsageBillingOutcomeUnknown):
					require.False(t, applied)
					require.Equal(t, "unknown", got.Request)
					done()
					require.Equal(t, 1, probe.count())
					require.Zero(t, probe.releaseCt.Load())
					_, found := claims[UsageBillingEventKey{RequestID: log.RequestID, APIKeyID: api.ID}]
					require.False(t, found, "synthetic rollback probe found a debit")
					time.Sleep(res.ttl - time.Nanosecond)
					require.Equal(t, 1, probe.count())
					time.Sleep(time.Nanosecond)
					require.Zero(t, probe.count())
					got.Status = "rolled_back"
				default:
					require.NoError(t, billErr)
					require.True(t, applied)
					got.Status = "settled"
					if got.Request == "duplicate" {
						again, err := apply()
						require.NoError(t, err)
						require.False(t, again)
					}
				}
				done()
				synctest.Wait()
				if got.Status == "settled" {
					require.EqualValues(t, 1, probe.releaseCt.Load())
				}
				if applied {
					require.EqualValues(t, 1, probe.deducts.Load())
					require.Equal(t, *wallet, units(probe.balance))
				} else {
					require.Zero(t, probe.deducts.Load())
				}
				require.Empty(t, probe.redis)
				require.Empty(t, probe.db)
			}
			cancel()
			got.Held = probe.count()
			got.WalletAfter = *wallet
			require.Equal(t, got.Amount, got.WalletBefore-got.WalletAfter)
			require.Equal(t, want, got, got.Request)
			// Verbose test output exposes two separate JSONL streams for audit.py.
			for _, line := range []struct {
				name string
				row  repairLedgerRow
			}{{"expected", want}, {"observed", got}} {
				raw, err := json.Marshal(line.row)
				require.NoError(t, err)
				var fields map[string]any
				require.NoError(t, json.Unmarshal(raw, &fields))
				require.ElementsMatch(t, strings.Fields("request tenant key protocol status sends debits amount input output cached write held platform_applied platform_writes platform_amount wallet_before wallet_after"), slices.Collect(maps.Keys(fields)))
				t.Logf("billing-%s %s", line.name, raw)
			}
		}
		require.Len(t, claims, 5)
	})
}

func TestBillingRepairReservationOnBillingFailure(t *testing.T) {
	for _, tc := range []struct {
		name          string
		err, cacheErr error
		hold          bool
	}{
		{"retryable", context.DeadlineExceeded, nil, true},
		{"pending_sibling", MarkRecoverableBatchFailure(ErrUsageBillingRequestConflict), nil, true},
		{"conflict", ErrUsageBillingRequestConflict, nil, false},
		{"joined_unknown_and_conflict", errors.Join(ErrUsageBillingOutcomeUnknown, ErrUsageBillingRequestConflict), nil, true},
		{"confirmed_cache_failure", BillingCommitFailure(errors.New("lost response"), true), errors.New("cache unavailable"), true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				probe := &receiptQuotaProbe{memInflightCache: newMemInflightCache(1), balanceErr: tc.cacheErr}
				deps := receiptDeps(probe, false)
				user := &User{ID: 42}
				res, err := deps.billingCacheService.ReserveInflight(t.Context(), user, nil, nil, .5)
				require.NoError(t, err)
				require.NotNil(t, res)
				ctx := WithInflightReservation(t.Context(), res)
				p := &postUsageBillingParams{User: user, APIKey: &APIKey{ID: 7, UserID: user.ID}, Account: &Account{ID: 9}, Cost: &CostBreakdown{ActualCost: .25}}
				auth := &outboxAuth{}
				if tc.cacheErr != nil {
					p.APIKey.Quota = 10
					p.APIKeyService = struct {
						APIKeyQuotaUpdater
						*outboxAuth
					}{outboxAuth: auth}
				}
				repo := receiptDirectStub{outboxApply: func(context.Context, *UsageBillingCommand, *UsageLog) (*UsageBillingRecovery, error) {
					return nil, tc.err
				}}
				_, err = applyUsageBilling(ctx, "failure", &UsageLog{RequestID: "failure", UserID: user.ID, APIKeyID: 7, AccountID: 9}, p, deps, repo)
				require.ErrorIs(t, err, tc.err)
				res.HandlerDone()
				require.Equal(t, tc.hold, probe.count() == 1)
				if tc.cacheErr != nil {
					require.True(t, BillingReceiptConfirmed(err))
					require.Equal(t, 1, auth.calls)
					require.Equal(t, []int64{user.ID}, probe.balanceInvalidations)
					require.Zero(t, probe.deducts.Load())
				}
				time.Sleep(res.ttl)
				require.Zero(t, probe.count())
			})
		})
	}

	zero := 0.0
	cacheErr := errors.New("cache unavailable")
	for _, tc := range []struct {
		name                               string
		result                             UsageBillingApplyResult
		balanceErr, platformErr, deductErr error
	}{
		{"applied_exhausted_cache_invalidation_failure", UsageBillingApplyResult{NewBalance: &zero}, cacheErr, nil, nil},
		{"applied_queued_cache_invalidation_failure", UsageBillingApplyResult{BalanceQueued: true}, cacheErr, nil, nil},
		{"applied_auto_credit_invalidation_failure", UsageBillingApplyResult{AutoCreditIssued: true}, cacheErr, nil, nil},
		{"applied_platform_invalidation_failure", UsageBillingApplyResult{PlatformQuotaApplied: true}, nil, cacheErr, nil},
		{"applied_deduction_failure", UsageBillingApplyResult{}, nil, nil, cacheErr},
	} {
		t.Run(tc.name, func(t *testing.T) {
			for _, path := range []string{"direct", "legacy"} {
				t.Run(path, func(t *testing.T) {
					synctest.Test(t, func(t *testing.T) {
						probe := &receiptQuotaProbe{memInflightCache: newMemInflightCache(1), balanceErr: tc.balanceErr, platformErr: tc.platformErr, deductErr: tc.deductErr}
						deps := receiptDeps(probe, false)
						deps.billingCacheService.cacheWriteChan = make(chan cacheWriteTask, 1)
						user := &User{ID: 42}
						res, err := deps.billingCacheService.ReserveInflight(t.Context(), user, nil, nil, .5)
						require.NoError(t, err)
						require.NotNil(t, res)
						ctx := WithInflightReservation(t.Context(), res)
						p := &postUsageBillingParams{User: user, APIKey: &APIKey{ID: 7, UserID: user.ID}, Account: &Account{ID: 9}, Cost: &CostBreakdown{ActualCost: .25}, Platform: "openai"}
						result := tc.result
						result.Applied, result.PlatformQuotaEvaluated = true, true
						var repo UsageBillingRepository = receiptApplyStub{result: result}
						if path == "direct" {
							repo = receiptDirectStub{outboxApply: func(context.Context, *UsageBillingCommand, *UsageLog) (*UsageBillingRecovery, error) {
								return &UsageBillingRecovery{Settled: true, Result: result}, nil
							}}
						}
						applied, err := applyUsageBilling(ctx, "applied", &UsageLog{RequestID: "applied", UserID: user.ID, APIKeyID: 7, AccountID: 9}, p, deps, repo)
						require.NoError(t, err)
						require.True(t, applied)
						res.HandlerDone()
						require.Equal(t, 1, probe.count())
						require.Zero(t, probe.releaseCt.Load())
						switch {
						case tc.balanceErr != nil:
							require.Equal(t, []int64{user.ID}, probe.balanceInvalidations)
						case tc.platformErr != nil:
							require.Equal(t, []receiptQuotaTarget{{user.ID, "openai"}}, probe.deletes)
						case tc.deductErr != nil:
							require.Empty(t, deps.billingCacheService.cacheWriteChan)
							require.Equal(t, int32(1), probe.deducts.Load())
							require.Equal(t, []int64{user.ID}, probe.balanceInvalidations)
							balance, err := probe.GetUserBalance(ctx, user.ID)
							require.NoError(t, err)
							require.Equal(t, .75, balance)
						}
						time.Sleep(res.ttl - time.Nanosecond)
						require.Equal(t, 1, probe.count())
						time.Sleep(time.Nanosecond)
						require.Zero(t, probe.count())
					})
				})
			}
		})
	}
}

func TestBillingRepairFreshOutboxMiss(t *testing.T) {
	cmd, usage := outboxInput()
	cmd.PlatformQuotaPlatform, cmd.PlatformQuotaCost, cmd.PlatformUsageAt = "openai", cmd.BalanceCost, usage.CreatedAt
	cmd.Normalize()
	raw, err := json.Marshal(outboxEnvelope{UsageBillingEvent: UsageBillingEvent{Version: 1, Command: cmd, Usage: usage}})
	require.NoError(t, err)
	ticket := outboxTicket{request: cmd.RequestID, apiKey: cmd.APIKeyID, fingerprint: cmd.RequestFingerprint, payload: raw, created: time.Now().UnixMilli()}
	for _, tc := range []struct {
		fresh, hit bool
		deletes    int
	}{{true, false, 0}, {true, true, 1}, {false, false, 1}} {
		probe := &receiptQuotaProbe{memInflightCache: newMemInflightCache(1)}
		apply := outboxApply(func(context.Context, *UsageBillingCommand, *UsageLog) (*UsageBillingRecovery, error) {
			return &UsageBillingRecovery{Settled: true, Result: UsageBillingApplyResult{Applied: tc.fresh, PlatformQuotaEvaluated: tc.fresh, PlatformQuotaApplied: tc.hit}}, nil
		})
		change := new(usageOutbox).replay(t.Context(), ticket, apply, receiptDeps(probe, false).billingCacheService, nil)
		require.Equal(t, outboxDone, change.state)
		require.Len(t, probe.deletes, tc.deletes)
		require.Equal(t, []int64{cmd.UserID}, probe.balanceInvalidations)
	}
}

func TestBillingRepairExhaustedKeyAndConfirmedLegacy(t *testing.T) {
	for _, tc := range []string{"direct", "legacy", "confirmed"} {
		t.Run(tc, func(t *testing.T) {
			probe := &receiptQuotaProbe{memInflightCache: newMemInflightCache(1)}
			deps := receiptDeps(probe, false)
			user := &User{ID: 42}
			res, err := deps.billingCacheService.ReserveInflight(t.Context(), user, nil, nil, .5)
			require.NoError(t, err)
			require.NotNil(t, res)
			ctx := WithInflightReservation(t.Context(), res)
			auth := &outboxAuth{fail: true}
			p := &postUsageBillingParams{User: user, APIKey: &APIKey{ID: 7, UserID: 42, Quota: 1}, Account: &Account{ID: 9}, Cost: &CostBreakdown{ActualCost: .25}, APIKeyService: struct {
				APIKeyQuotaUpdater
				*outboxAuth
			}{outboxAuth: auth}}
			result := UsageBillingApplyResult{Applied: true, APIKeyQuotaExhausted: true}
			var repo UsageBillingRepository = receiptApplyStub{result: result}
			if tc == "direct" {
				repo = receiptDirectStub{outboxApply: func(context.Context, *UsageBillingCommand, *UsageLog) (*UsageBillingRecovery, error) {
					return &UsageBillingRecovery{Settled: true, Result: result}, nil
				}}
			}
			if tc == "confirmed" {
				repo = repairCommitFailure{}
			}
			applied, err := applyUsageBilling(ctx, "quota", &UsageLog{RequestID: "quota", UserID: 42, APIKeyID: 7, AccountID: 9}, p, deps, repo)
			if tc == "confirmed" {
				require.True(t, BillingReceiptConfirmed(err))
				require.Equal(t, []int64{user.ID}, probe.balanceInvalidations)
			} else {
				require.NoError(t, err)
				require.True(t, applied)
			}
			res.HandlerDone()
			require.Equal(t, 1, auth.calls)
			require.Equal(t, 1, probe.count())
		})
	}
}

type repairCommitFailure struct{ UsageBillingRepository }

func (repairCommitFailure) Apply(context.Context, *UsageBillingCommand) (*UsageBillingApplyResult, error) {
	return nil, BillingCommitFailure(errors.New("lost reply"), true)
}

func TestBillingRepairExpiredDeductionCompensation(t *testing.T) {
	probe := &receiptQuotaProbe{memInflightCache: newMemInflightCache(1), deductErr: context.DeadlineExceeded}
	deps := receiptDeps(probe, false)
	p := &postUsageBillingParams{User: &User{ID: 42}, APIKey: &APIKey{ID: 7}, Account: &Account{ID: 9}, Platform: "openai", Cost: &CostBreakdown{ActualCost: .25}}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	finalizePostUsageBilling(ctx, p, deps, &UsageBillingApplyResult{Applied: true, PlatformQuotaApplied: true})
	require.Equal(t, []int64{42}, probe.balanceInvalidations)
	require.Equal(t, []receiptQuotaTarget{{42, "openai"}}, probe.deletes)
	require.NoError(t, probe.invalidationContextErr)
}

type repairRecoveryCycle struct {
	DurableUsageBillingRepository
	cancel context.CancelFunc
	result UsageBillingApplyResult
	acked  bool
}

func (r *repairRecoveryCycle) PendingUsageBilling(context.Context, int) ([]UsageBillingEventKey, error) {
	return []UsageBillingEventKey{{RequestID: "recover", APIKeyID: 7}}, nil
}
func (r *repairRecoveryCycle) ApplyStagedUsageBilling(context.Context, UsageBillingEventKey) (*UsageBillingRecovery, error) {
	r.cancel()
	return &UsageBillingRecovery{Settled: true, NeedsCache: true, Result: r.result, Event: UsageBillingEvent{Command: UsageBillingCommand{UserID: 42, PlatformQuotaPlatform: "openai", PlatformQuotaCost: 1, BalanceCost: 1}}}, nil
}
func (r *repairRecoveryCycle) AcknowledgeUsageBillingCache(ctx context.Context, _ UsageBillingEventKey) error {
	r.acked = ctx.Err() == nil
	return ctx.Err()
}
func TestBillingRepairExpiredRecoveryReceipt(t *testing.T) {
	for _, tc := range []struct {
		name           string
		evaluated, hit bool
		deletes        int
	}{
		{"miss", true, false, 0}, {"hit", true, true, 1}, {"unknown", false, false, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			probe := &receiptQuotaProbe{memInflightCache: newMemInflightCache(1)}
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			repo := &repairRecoveryCycle{cancel: cancel, result: UsageBillingApplyResult{PlatformQuotaEvaluated: tc.evaluated, PlatformQuotaApplied: tc.hit}}
			require.NoError(t, recoverUsageBillingBatch(ctx, repo, receiptDeps(probe, false).billingCacheService, nil))
			require.True(t, repo.acked)
			require.Equal(t, []int64{42}, probe.balanceInvalidations)
			require.NoError(t, probe.invalidationContextErr)
			require.Len(t, probe.deletes, tc.deletes)
		})
	}
}

func TestBillingRepairOutboxCacheOnlyRetry(t *testing.T) {
	cmd, usage := outboxInput()
	cmd.PlatformQuotaPlatform, cmd.PlatformQuotaCost, cmd.PlatformUsageAt = "openai", cmd.BalanceCost, usage.CreatedAt
	cmd.Normalize()
	raw, err := json.Marshal(outboxEnvelope{UsageBillingEvent: UsageBillingEvent{Version: 1, Command: cmd, Usage: usage}})
	require.NoError(t, err)
	ticket := outboxTicket{id: 8, request: cmd.RequestID, apiKey: cmd.APIKeyID, fingerprint: cmd.RequestFingerprint, payload: raw, created: time.Now().UnixMilli()}
	probe := &receiptQuotaProbe{memInflightCache: newMemInflightCache(1), balanceErr: errors.New("retry balance")}
	cache := receiptDeps(probe, false).billingCacheService
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	apply := outboxApply(func(context.Context, *UsageBillingCommand, *UsageLog) (*UsageBillingRecovery, error) {
		cancel()
		return &UsageBillingRecovery{Settled: true, Result: UsageBillingApplyResult{Applied: true, PlatformQuotaEvaluated: true}}, nil
	})
	box := new(usageOutbox)
	change := box.replay(ctx, ticket, apply, cache, nil)
	require.Equal(t, outboxCacheOnly, change.state)
	ticket.state = change.state
	probe.balanceErr = nil
	require.Equal(t, outboxDone, box.replay(ctx, ticket, nil, cache, nil).state)
	require.NoError(t, probe.invalidationContextErr)
	require.Len(t, probe.balanceInvalidations, 2)
	require.Empty(t, probe.deletes)
	_, ok := box.settledReceipts.Load(ticket.id)
	require.False(t, ok)
}

type repairColdCache struct {
	*memInflightCache
	stored *float64
}

func (c *repairColdCache) GetUserBalance(context.Context, int64) (float64, error) {
	if c.stored == nil {
		return 0, errors.New("cold")
	}
	return *c.stored, nil
}
func (c *repairColdCache) SetUserBalance(_ context.Context, _ int64, b float64) error {
	c.stored = &b
	return nil
}
func (c *repairColdCache) InvalidateUserBalance(context.Context, int64) error {
	c.stored = nil
	return nil
}
func TestBillingRepairDelayedBalanceFill(t *testing.T) {
	for _, method := range []string{"deduct", "queued", "invalidate"} {
		t.Run(method, func(t *testing.T) {
			ctx := t.Context()
			store := &repairColdCache{memInflightCache: newMemInflightCache(100)}
			repo := &balanceLoadUserRepoStub{balance: 100}
			cfg := &config.Config{}
			cfg.Billing.InflightReservation = config.InflightReservationConfig{Enabled: true, TTLSeconds: 60}
			cache := &BillingCacheService{cfg: cfg, cache: store, userRepo: repo, cacheWriteChan: make(chan cacheWriteTask, 8)}
			res, err := cache.ReserveInflight(ctx, &User{ID: 42}, nil, nil, 10)
			require.NoError(t, err)
			require.NotNil(t, res)
			before, err := cache.GetUserBalance(ctx, 42)
			require.NoError(t, err)
			require.Equal(t, 100., before)
			require.NotEmpty(t, cache.cacheWriteChan)
			repo.balance = 90
			switch method {
			case "deduct":
				require.NoError(t, cache.DeductBalanceCache(ctx, 42, 10))
			case "queued":
				cache.QueueDeductBalance(42, 10)
			case "invalidate":
				require.NoError(t, cache.InvalidateUserBalance(ctx, 42))
			}
			res.HandlerDone()
			require.Zero(t, store.count())
			old := cache.cacheWriteChan
			cache.cacheWriteChan = make(chan cacheWriteTask, 1)
			close(old)
			cache.cacheWriteWg.Add(1)
			cache.cacheWriteWorker(old)
			require.Nil(t, store.stored)
			after, err := cache.GetUserBalance(ctx, 42)
			require.NoError(t, err)
			require.Equal(t, 90., after)
			close(cache.cacheWriteChan)
			cache.cacheWriteWg.Add(1)
			cache.cacheWriteWorker(cache.cacheWriteChan)
			require.Equal(t, 90., *store.stored)
		})
	}
}

type repairLegacyUser struct{ UserRepository }

func (repairLegacyUser) DeductBalance(context.Context, int64, float64) error { return nil }

type repairLegacyAuth struct{ quotaStateCacheStub }

func (*repairLegacyAuth) PublishAuthCacheInvalidation(context.Context, string) error {
	return errors.New("publish failed")
}
func TestBillingRepairPostUsageCacheFailure(t *testing.T) {
	for _, authFail := range []bool{false, true} {
		t.Run(fmt.Sprint(authFail), func(t *testing.T) {
			probe := &receiptQuotaProbe{memInflightCache: newMemInflightCache(1)}
			deps := receiptDeps(probe, false)
			deps.userRepo = repairLegacyUser{}
			user := &User{ID: 42}
			res, err := deps.billingCacheService.ReserveInflight(t.Context(), user, nil, nil, .5)
			require.NoError(t, err)
			require.NotNil(t, res)
			p := &postUsageBillingParams{User: user, APIKey: &APIKey{ID: 7, UserID: user.ID}, Account: &Account{ID: 9}, Cost: &CostBreakdown{ActualCost: .25}}
			auth := &repairLegacyAuth{}
			if authFail {
				p.APIKey.Quota = 1
				p.APIKeyService = &APIKeyService{apiKeyRepo: &quotaStateRepoStub{state: &APIKeyQuotaUsageState{Status: StatusAPIKeyQuotaExhausted, Key: "fixture"}}, cache: auth}
			} else {
				probe.balanceErr = context.DeadlineExceeded
			}
			postUsageBilling(WithInflightReservation(t.Context(), res), p, deps)
			res.HandlerDone()
			require.Len(t, probe.balanceInvalidations, 1)
			if authFail {
				require.Len(t, auth.deleteAuthKeys, 1)
			}
			require.Equal(t, 1, probe.count())
		})
	}
}

type repairFencedCache struct {
	*receiptQuotaProbe
	fills, replays              int
	version, observed, deducted int64
}

func (c *repairFencedCache) PopulateDurablePlatformQuotaCache(context.Context, int64, string, *UserPlatformQuotaCacheEntry, time.Duration) error {
	c.fills++
	return nil
}
func (c *repairFencedCache) DeleteConfiguredDurablePlatformQuotaCache(context.Context, int64, string) error {
	c.replays++
	return nil
}
func (c *repairFencedCache) ObserveBalanceCacheVersion(context.Context, int64) int64 {
	c.observed = c.version
	return c.version
}
func (c *repairFencedCache) DeductUserBalanceWithVersion(_ context.Context, _ int64, _ float64, version int64) error {
	c.deducted = version
	return c.deductErr
}

func TestBillingRepairQuotaEpochAndReplay(t *testing.T) {
	probe := &repairFencedCache{receiptQuotaProbe: &receiptQuotaProbe{memInflightCache: newMemInflightCache(1)}}
	cache := receiptDeps(probe.receiptQuotaProbe, false).billingCacheService
	cache.cache = probe
	rec := &UsageBillingRecovery{Settled: true, NeedsCache: true, Event: UsageBillingEvent{Command: UsageBillingCommand{UserID: 42, PlatformQuotaCost: 1, PlatformQuotaPlatform: "openai"}}}
	for _, hit := range []bool{false, true} {
		epoch := cache.quotaEpoch(42).Load()
		rec.Result = UsageBillingApplyResult{PlatformQuotaEvaluated: hit, PlatformQuotaApplied: hit}
		require.NoError(t, invalidateDurableUsageBilling(t.Context(), rec, cache, nil))
		require.NoError(t, cache.checkLoadedPlatformQuota(42, "openai", nil, true, epoch))
		require.NoError(t, cache.checkLoadedPlatformQuota(42, "openai", &UserPlatformQuotaRecord{}, true, epoch))
	}
	require.Zero(t, probe.fills)
	require.Equal(t, 1, probe.replays)
	require.Equal(t, []receiptQuotaTarget{{42, "openai"}}, probe.deletes)
	require.NoError(t, cache.checkLoadedPlatformQuota(42, "openai", nil, true, cache.quotaEpoch(42).Load()))
	require.Equal(t, 1, probe.fills)
}

func TestBillingRepairPreSettlementVersion(t *testing.T) {
	for _, version := range []int64{0, 8} {
		probe := &repairFencedCache{receiptQuotaProbe: &receiptQuotaProbe{memInflightCache: newMemInflightCache(1)}, version: version, observed: -1, deducted: -1}
		deps := receiptDeps(probe.receiptQuotaProbe, false)
		deps.billingCacheService.cache = probe
		p := &postUsageBillingParams{User: &User{ID: 42}, APIKey: &APIKey{ID: 7, UserID: 42}, Account: &Account{ID: 9}, Cost: &CostBreakdown{ActualCost: .25}}
		repo := receiptDirectStub{outboxApply: func(context.Context, *UsageBillingCommand, *UsageLog) (*UsageBillingRecovery, error) {
			require.Equal(t, version, probe.observed)
			probe.version++
			return &UsageBillingRecovery{Settled: true, Result: UsageBillingApplyResult{Applied: true}}, nil
		}}
		applied, err := applyUsageBilling(t.Context(), "version", &UsageLog{RequestID: "version", UserID: 42, APIKeyID: 7, AccountID: 9}, p, deps, repo)
		require.NoError(t, err)
		require.True(t, applied)
		require.Equal(t, version, probe.deducted)
		require.Zero(t, probe.deducts.Load())
	}
}

func TestBillingRepairSweepReceipts(t *testing.T) {
	box := new(usageOutbox)
	now := time.Now()
	box.settledReceipts.Store(1, &outboxReceipt{at: now.Add(-16 * time.Minute)})
	box.settledReceipts.Store(2, &outboxReceipt{at: now.Add(-14 * time.Minute)})
	box.sweepReceipts(now)
	_, old := box.settledReceipts.Load(1)
	_, fresh := box.settledReceipts.Load(2)
	require.False(t, old)
	require.True(t, fresh)
}

type repairFailedDebit struct{ UserRepository }

func (repairFailedDebit) DeductBalance(context.Context, int64, float64) error {
	return context.DeadlineExceeded
}

func TestBillingRepairFailedLegacyDebit(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		probe := &receiptQuotaProbe{memInflightCache: newMemInflightCache(1)}
		deps := receiptDeps(probe, false)
		deps.userRepo = repairFailedDebit{}
		user := &User{ID: 42}
		res, err := deps.billingCacheService.ReserveInflight(t.Context(), user, nil, nil, .5)
		require.NoError(t, err)
		require.NotNil(t, res)
		ctx, cancel := context.WithCancel(WithInflightReservation(t.Context(), res))
		cancel()
		p := &postUsageBillingParams{User: user, APIKey: &APIKey{ID: 7, UserID: 42}, Account: &Account{ID: 9}, Cost: &CostBreakdown{ActualCost: .25}}
		postUsageBilling(ctx, p, deps)
		res.HandlerDone()
		require.Equal(t, []int64{42}, probe.balanceInvalidations)
		require.NoError(t, probe.invalidationContextErr)
		require.Equal(t, 1, probe.count())
		time.Sleep(res.ttl)
		require.Zero(t, probe.count())
	})
}

func TestBillingRepairQueuedPreSettlementVersion(t *testing.T) {
	for _, fail := range []bool{false, true} {
		probe := &repairFencedCache{receiptQuotaProbe: &receiptQuotaProbe{memInflightCache: newMemInflightCache(1)}, version: 8}
		if fail {
			probe.deductErr = errors.New("lost reply")
		}
		deps := receiptDeps(probe.receiptQuotaProbe, false)
		cache := deps.billingCacheService
		cache.cfg.Billing.InflightReservation.Enabled = false
		cache.cache = probe
		cache.cacheWriteChan = make(chan cacheWriteTask, 1)
		p := &postUsageBillingParams{User: &User{ID: 42}, APIKey: &APIKey{ID: 7, UserID: 42}, Account: &Account{ID: 9}, Cost: &CostBreakdown{ActualCost: .25}}
		repo := receiptDirectStub{outboxApply: func(context.Context, *UsageBillingCommand, *UsageLog) (*UsageBillingRecovery, error) {
			require.EqualValues(t, 8, probe.observed)
			probe.version++
			return &UsageBillingRecovery{Settled: true, Result: UsageBillingApplyResult{Applied: true}}, nil
		}}
		applied, err := applyUsageBilling(t.Context(), "queued-version", &UsageLog{RequestID: "queued-version", UserID: 42, APIKeyID: 7, AccountID: 9}, p, deps, repo)
		require.NoError(t, err)
		require.True(t, applied)
		require.Len(t, cache.cacheWriteChan, 1)
		close(cache.cacheWriteChan)
		cache.cacheWriteWg.Add(1)
		cache.cacheWriteWorker(cache.cacheWriteChan)
		require.EqualValues(t, 8, probe.deducted)
		require.Equal(t, fail, len(probe.balanceInvalidations) == 1)
		require.Zero(t, probe.deducts.Load())
	}
}

type repairRefreshCache struct {
	*receiptQuotaProbe
	hook       func(int64, string)
	invalidate bool
	refreshed  *UserPlatformQuotaCacheEntry
}

func (c *repairRefreshCache) RegisterQuotaInvalidationHook(hook func(int64, string)) { c.hook = hook }
func (c *repairRefreshCache) GetDurablePlatformQuotaCache(_ context.Context, user int64, platform string) (*UserPlatformQuotaCacheEntry, bool, error) {
	limit := 2.
	yesterday := time.Now().Add(-48 * time.Hour)
	if c.invalidate {
		c.hook(user, platform)
	}
	return &UserPlatformQuotaCacheEntry{SchemaVersion: UserPlatformQuotaCacheSchemaV1, DailyWindowStart: &yesterday, DailyLimitUSD: &limit, DailyUsageUSD: 3}, true, nil
}
func (c *repairRefreshCache) RefreshDurablePlatformQuotaCache(_ context.Context, _ int64, _ string, entry *UserPlatformQuotaCacheEntry, _ time.Duration) error {
	c.refreshed = entry
	return nil
}

func TestBillingRepairAdminInvalidationDuringExpiredRead(t *testing.T) {
	probe := &repairRefreshCache{receiptQuotaProbe: &receiptQuotaProbe{memInflightCache: newMemInflightCache(1)}}
	cache := NewBillingCacheService(probe, nil, nil, nil, nil, nil, &config.Config{}, probe)
	defer cache.Stop()
	require.NotNil(t, probe.hook)
	probe.invalidate = true
	require.NoError(t, cache.checkUserPlatformQuotaEligibility(t.Context(), 42, "openai"))
	require.Nil(t, probe.refreshed)
	require.EqualValues(t, 1, cache.quotaEpoch(42).Load())
	probe.invalidate = false
	require.NoError(t, cache.checkUserPlatformQuotaEligibility(t.Context(), 42, "openai"))
	require.NotNil(t, probe.refreshed)
	require.Zero(t, probe.refreshed.DailyUsageUSD)
}

type repairQuotaHistory struct {
	outboxApply
	found bool
	err   error
}

func (r repairQuotaHistory) HasPlatformQuotaHistory(context.Context, int64, string) (bool, error) {
	return r.found, r.err
}

func TestBillingRepairForegroundCacheAckAndLostReceipt(t *testing.T) {
	for _, path := range []string{"ok", "duplicate", "quota_error", "balance_error", "restart", "no_history"} {
		t.Run(path, func(t *testing.T) {
			dir := t.TempDir()
			box := testUsageOutbox(t, dir)
			cmd, u := outboxInput()
			cmd.PlatformQuotaPlatform, cmd.PlatformQuotaCost, cmd.PlatformUsageAt = "openai", cmd.BalanceCost, u.CreatedAt
			probe := &repairFencedCache{receiptQuotaProbe: &receiptQuotaProbe{memInflightCache: newMemInflightCache(5)}, version: 1}
			deps := receiptDeps(probe.receiptQuotaProbe, false)
			deps.cfg.Billing.InflightReservation.Enabled = false
			deps.billingCacheService.cache = probe
			if path == "balance_error" || path == "no_history" {
				probe.deductErr = errors.New("lost reply")
			}
			if path == "quota_error" || path == "restart" {
				probe.platformErr = errors.New("redis unavailable")
			}
			fresh := path != "duplicate"
			lanes := &upstreamUsageBillingLanes{outbox: box, UsageSettlementRepository: outboxApply(func(context.Context, *UsageBillingCommand, *UsageLog) (*UsageBillingRecovery, error) {
				return &UsageBillingRecovery{Settled: true, Result: UsageBillingApplyResult{Applied: fresh, PlatformQuotaEvaluated: fresh, PlatformQuotaApplied: fresh && path != "no_history"}}, nil
			})}
			p := &postUsageBillingParams{User: &User{ID: cmd.UserID}, APIKey: &APIKey{ID: cmd.APIKeyID, UserID: cmd.UserID}, Account: &Account{ID: cmd.AccountID}, Cost: &CostBreakdown{ActualCost: u.ActualCost}, Platform: "openai", balanceVersion: 1}
			applied, err := applyDurableUsageBilling(t.Context(), lanes, &cmd, &u, p, deps)
			require.NoError(t, err)
			require.Equal(t, fresh, applied)
			if !fresh {
				require.EqualValues(t, 1, probe.replays)
				require.Len(t, probe.balanceInvalidations, 1)
				require.Zero(t, probe.deducted)
			}
			if path == "ok" || !fresh {
				require.Zero(t, box.stats().Pending)
				return
			}
			require.EqualValues(t, 1, probe.deducted)
			require.EqualValues(t, 1, box.stats().Pending)
			if path == "restart" {
				require.NoError(t, box.close())
				box = testUsageOutbox(t, dir)
			} else if path == "no_history" {
				box.sweepReceipts(time.Now().Add(16 * time.Minute))
			}
			rows := dueNow(t, box)
			require.Len(t, rows, 1)
			require.Equal(t, outboxCacheOnly, rows[0].state)
			probe.platformErr = nil
			probe.deletes = nil
			checker := repairQuotaHistory{found: path != "no_history"}
			if path == "restart" {
				checker.err = errors.New("probe failed")
				require.Equal(t, outboxCacheOnly, box.replay(t.Context(), rows[0], checker, deps.billingCacheService, nil).state)
				// Independent cache invalidations (balance/quota replay) still run on history probe failure.
				probe.deletes = nil
				checker.err = nil
			}
			box.recoverBatch(t.Context(), checker, deps.billingCacheService, nil)
			require.Zero(t, box.stats().Pending)
			if path == "no_history" {
				require.Empty(t, probe.deletes)
				require.Equal(t, 1, probe.replays)
			} else {
				require.Equal(t, []receiptQuotaTarget{{cmd.UserID, "openai"}}, probe.deletes)
			}
		})
	}
}

func TestBillingRepairGroupedQuotaCacheRetry(t *testing.T) {
	o, j := recoveryFixture(t, 2)
	for i := range j.due {
		c, u := outboxInput()
		c.RequestID, u.RequestID = j.due[i].RequestID, j.due[i].RequestID
		c.PlatformQuotaPlatform, c.PlatformQuotaCost, c.PlatformUsageAt = "openai", c.BalanceCost, u.CreatedAt
		c.Normalize()
		raw, err := json.Marshal(newWalletEnvelope(&c, &u))
		require.NoError(t, err)
		j.due[i].Fingerprint, j.due[i].Payload = c.RequestFingerprint, raw
	}
	j.onBatch = func(calls []*WalletReplay) {
		for i, c := range calls {
			c.Receipt = &UsageBillingRecovery{Settled: true, Result: UsageBillingApplyResult{Applied: true, PlatformQuotaApplied: i == 1}}
			setPlatformQuotaEvaluated(&c.Receipt.Result, true)
		}
	}
	probe := &receiptQuotaProbe{memInflightCache: newMemInflightCache(1), balanceErr: errors.New("retry")}
	cache := receiptDeps(probe, false).billingCacheService
	require.True(t, o.recoverWalletPage(t.Context(), j.due, 1, cache, nil))
	require.Len(t, j.batches, 1)
	require.Len(t, j.batches[0], 2)
	require.Len(t, j.writes[0], 2)
	for i, m := range j.writes[0] {
		require.Equal(t, outboxCacheOnly, m.State)
		j.due[i].State = m.State
	}
	require.Len(t, probe.deletes, 1)
	probe.balanceErr = nil
	require.True(t, o.recoverWalletPage(t.Context(), j.due, 1, cache, nil))
	require.Len(t, j.batches, 1)
	require.Len(t, probe.deletes, 2)
	require.Len(t, j.writes[1], 2)
	for _, m := range j.writes[1] {
		require.Equal(t, outboxDone, m.State)
	}
}
