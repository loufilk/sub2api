//go:build integration && distill

package repository

import (
	"database/sql"
	"fmt"
	"os"
	"testing"

	"github.com/Wei-Shaw/sub2api/internal/config"
	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
)

// DistillHTTPFixture uses a private migrated database and a namespaced Redis.
// Only the model network is replaced, by the caller's loopback peer.
type DistillHTTPFixture struct {
	DB       *sql.DB
	Cfg      *config.Config
	Key      *service.APIKeyService
	Slots    *service.ConcurrencyService
	Cache    *service.BillingCacheService
	Gateway  *service.OpenAIGatewayService
	Writer   *service.UsageRecordWorkerPool
	Secrets  [2]string
	User     int64
	Settings *service.SettingService
}

func NewDistillHTTPFixture(t *testing.T, upstream service.HTTPUpstream) *DistillHTTPFixture {
	t.Helper()
	ctx := t.Context()
	raw, cmd, _, client := durableBillingFixture(t)
	cfg := walletFixtureConfig(t, raw)
	cfg.Default.RateMultiplier = 1
	cfg.Database.MaxOpenConns = 64
	cfg.APIKeyAuth.L1Size = 65535
	cfg.APIKeyAuth.L1TTLSeconds = 15
	cfg.APIKeyAuth.L2TTLSeconds = 300
	cfg.APIKeyAuth.Singleflight = true
	legacy := os.Getenv("DISTILL_DB_LEGACY") != "off"
	cfg.Gateway.OpenAIWS.SessionHashReadOldFallback = legacy
	cfg.Gateway.OpenAIWS.SessionHashDualWriteOld = legacy
	cfg.Gateway.MaxBodySize = 8 << 20
	cfg.Gateway.TextMaxBodySize = 8 << 20
	cfg.Gateway.Scheduling.SkipStartupSlotCleanup = true
	cfg.Gateway.Scheduling.LoadBatchEnabled = true
	cfg.Gateway.Scheduling.LoadBatchCacheTTLMS = 100
	cfg.Gateway.Scheduling.DbFallbackEnabled = true
	cfg.Gateway.UsageRecord.WorkerCount = 96
	cfg.Gateway.UsageRecord.QueueSize = 32768
	cfg.Gateway.UsageRecord.TaskTimeoutSeconds = 20
	raw.db.SetMaxOpenConns(58)
	raw.db.SetMaxIdleConns(32)
	_, err := client.User.UpdateOneID(cmd.UserID).SetConcurrency(1000).SetBalance(10000).Save(ctx)
	require.NoError(t, err)
	// Route two keys belonging to the same wallet through disjoint account
	// pools so both versions see the exact same protocol mix.
	var secrets [2]string
	for lane, count := range []int{94, 9} {
		group, err := client.Group.Create().SetName(fmt.Sprintf("loopback-%d", lane)).SetRateMultiplier(1).SetStatus(service.StatusActive).SetPlatform(service.PlatformOpenAI).Save(ctx)
		require.NoError(t, err)
		keyID := cmd.APIKeyID
		if lane != 0 {
			keyID = mustCreateApiKey(t, client, &service.APIKey{UserID: cmd.UserID, Key: "sk-mock-" + uuid.NewString(), Name: "loopback", Quota: 10000}).ID
		}
		key, err := client.APIKey.UpdateOneID(keyID).SetAllowLongContext(true).SetGroupID(group.ID).SetQuota(10000).Save(ctx)
		require.NoError(t, err)
		secrets[lane] = key.Key
		for i := range count {
			create := client.Account.Create().SetName(fmt.Sprintf("synthetic-%d-%d", lane, i)).SetStatus(service.StatusActive).SetConcurrency(1000).SetSchedulable(true)
			if lane == 0 {
				create.SetPlatform(service.PlatformOpenAI).SetType(service.AccountTypeOAuth).SetCredentials(map[string]any{"access_token": "synthetic-only", "chatgpt_account_id": fmt.Sprint(i + 1)}).SetExtra(map[string]any{"codex_request_compression": true})
			} else {
				create.SetPlatform(service.PlatformGateway).SetType(service.AccountTypeGateway).SetCredentials(map[string]any{"upstream_kind": "sub2api", "base_url": "https://gateway.invalid", "api_key": "synthetic-only"})
			}
			a, err := create.Save(ctx)
			require.NoError(t, err)
			_, err = client.AccountGroup.Create().SetAccountID(a.ID).SetGroupID(group.ID).Save(ctx)
			require.NoError(t, err)
		}
	}
	redis := testRedis(t)
	users := NewUserRepository(client, raw.db)
	keys := NewAPIKeyRepository(client, raw.db)
	rates := NewUserGroupRateRepository(raw.db)
	groups := NewGroupRepository(client, raw.db)
	accounts := newAccountRepositoryWithSQL(client, raw.db, nil)
	slots := service.ProvideConcurrencyService(NewConcurrencyCache(redis, 90, 60), accounts, nil, nil)
	balance := service.NewBillingCacheService(NewBillingCache(redis), users, nil, keys, NewUserRPMCache(redis), rates, cfg, nil)
	t.Cleanup(balance.Stop)
	settings := NewSettingRepository(client)
	protection := service.NewGroupAntiDistillationService(settings, groups, NewGroupAntiDistillationCache(redis), users, nil)
	api, err := service.ProvideAPIKeyServiceWithGroupProtection(keys, users, groups, nil, rates, NewAPIKeyCache(redis), cfg, balance, slots, nil, nil, protection, settings, nil, nil, raw.db)
	require.NoError(t, err)
	t.Cleanup(api.StopAuthCacheInvalidationSubscriber)
	lanes := service.NewUsageBillingLaneCombiner(raw)
	t.Cleanup(lanes.Stop)
	ledger, err := service.ProvideConfiguredUsageBillingRepository(lanes, cfg)
	require.NoError(t, err)
	writer := service.ProvideUsageRecordWorkerPool(cfg, ledger, balance, api, nil)
	t.Cleanup(writer.Stop)
	auth := service.NewOpenAIOAuthReauthService(NewOpenAIOAuthReauthRepository(raw.db), nil, nil, nil, nil, false, nil, nil)
	scheduler := service.NewSchedulerSnapshotService(NewSchedulerCache(redis), nil, accounts, groups, cfg)
	t.Cleanup(scheduler.Stop)
	gateway := service.NewOpenAIGatewayService(accounts, nil, NewUsageLogRepository(client, raw.db), ledger, users, nil, rates, NewGatewayCache(redis), cfg, scheduler, slots, service.NewBillingService(cfg, nil), nil, balance, upstream, &service.DeferredService{}, nil, nil, nil, nil, nil, service.NewSettingService(settings, cfg), nil, service.WithOpenAIAuthConnections(auth))
	gateway.SetGroupAntiDistillationService(protection)
	t.Cleanup(gateway.StopOpenAICodexTicketHarvester)
	t.Cleanup(gateway.CloseOpenAIWSPool)
	return &DistillHTTPFixture{raw.db, cfg, api, slots, balance, gateway, writer, secrets, cmd.UserID, service.NewSettingService(settings, cfg)}
}
