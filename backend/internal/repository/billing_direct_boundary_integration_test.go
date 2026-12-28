//go:build integration

package repository

import (
	"testing"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/require"
)

func TestBillingRepairDirectDisconnectedCache(t *testing.T) {
	for _, path := range []string{"team", "subscription"} {
		t.Run(path, func(t *testing.T) {
			ctx := t.Context()
			r, c, _, _ := durableBillingFixture(t)
			cfg := walletFixtureConfig(t, r)
			cfg.Default.RateMultiplier = 1
			repo, stop := startWalletFixture(t, r, cfg)
			defer stop()
			reader := &billingCache{rdb: integrationRedis}
			keys := &apiKeyRepository{sql: r.db}
			preflight := service.NewBillingCacheService(reader, nil, nil, keys, nil, nil, cfg, nil)
			defer preflight.Stop()
			user := &service.User{ID: c.UserID, Balance: 100}
			key := &service.APIKey{ID: c.APIKeyID, UserID: c.UserID, RateLimit5h: 8.03}
			var sub *service.UserSubscription
			var group *service.Group
			if path == "team" {
				id := enableDepositTeam(t, r.db, c.UserID)
				_, err := r.db.ExecContext(ctx, "UPDATE teams SET balance=100 WHERE id=$1", id)
				require.NoError(t, err)
				require.NoError(t, r.db.QueryRowContext(ctx, "INSERT INTO api_keys(user_id,team_id,name,key) VALUES($1,$2,'probe',$3) RETURNING id", c.UserID, id, uuid.NewString()).Scan(&key.ID))
				key.TeamID = &id
				user.Team = &service.Team{ID: id}
				(&service.APIKeyService{}).SetCollaboration(service.NewTeamService(&teamRepository{db: r.db}, preflight, nil, nil), nil)
			} else {
				var gid, sid int64
				require.NoError(t, r.db.QueryRowContext(ctx, "INSERT INTO groups(name) VALUES('fixture') RETURNING id").Scan(&gid))
				require.NoError(t, r.db.QueryRowContext(ctx, "INSERT INTO user_subscriptions(user_id,group_id,starts_at,expires_at,status) VALUES($1,$2,now()-interval '1 hour',now()+interval '1 day','active') RETURNING id", user.ID, gid).Scan(&sid))
				group = &service.Group{ID: gid, SubscriptionType: service.SubscriptionTypeSubscription, RateMultiplier: 1}
				key.GroupID = &gid
				key.Group = group
				sub = &service.UserSubscription{ID: sid, UserID: user.ID, GroupID: gid, Status: "active", ExpiresAt: time.Now().Add(time.Hour)}
				defer func() { require.NoError(t, reader.InvalidateSubscriptionCache(ctx, user.ID, gid)) }()
				require.NoError(t, reader.SetSubscriptionCache(ctx, user.ID, gid, &service.SubscriptionCacheData{Status: "active", ExpiresAt: sub.ExpiresAt}))
			}
			_, err := r.db.ExecContext(ctx, "UPDATE api_keys SET usage_5h=8,usage_1d=8,usage_7d=8,window_5h_start=now(),window_1d_start=now(),window_7d_start=now(),rate_limit_5h=8.03 WHERE id=$1", key.ID)
			require.NoError(t, err)
			require.NoError(t, reader.InvalidateAPIKeyRateLimit(ctx, key.ID))
			defer func() { require.NoError(t, reader.InvalidateAPIKeyRateLimit(ctx, key.ID)) }()
			admit := func() error { return preflight.CheckBillingEligibility(ctx, user, key, group, sub, "") }
			require.NoError(t, admit())
			data, err := reader.GetAPIKeyRateLimit(ctx, key.ID)
			require.NoError(t, err)
			require.Equal(t, 8., data.Usage5h)
			opts := *integrationRedis.Options()
			offline := redis.NewClient(&opts)
			require.NoError(t, offline.Ping(ctx).Err())
			billing := service.NewBillingCacheService(&billingCache{rdb: offline}, nil, nil, keys, nil, nil, cfg, nil)
			defer billing.Stop()
			gateway := service.NewGatewayService(nil, nil, nil, repo.(service.UsageBillingRepository), nil, nil, nil, nil, cfg, nil, nil, service.NewBillingService(cfg, nil), nil, billing, nil, nil, &service.DeferredService{}, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil)
			require.NoError(t, offline.Close())
			result := &service.ForwardResult{RequestID: "disconnect-" + path, Model: "claude-sonnet-4"}
			result.Usage.InputTokens = 10000
			err = gateway.RecordUsage(ctx, &service.RecordUsageInput{Result: result, User: user, APIKey: key, Subscription: sub, APIKeyService: &service.APIKeyService{}, Account: &service.Account{ID: c.AccountID, Type: service.AccountTypeAPIKey, Platform: "anthropic"}})
			require.NoError(t, err)
			var usage float64
			var logs, events, journal int
			require.NoError(t, r.db.QueryRowContext(ctx, `SELECT usage_5h,(SELECT count(*) FROM usage_logs),(SELECT count(*) FROM usage_billing_events),(SELECT count(*) FROM billing_wallet_journal) FROM api_keys WHERE id=$1`, key.ID).Scan(&usage, &logs, &events, &journal))
			data, err = reader.GetAPIKeyRateLimit(ctx, key.ID)
			require.NoError(t, err)
			ttl := integrationRedis.TTL(ctx, billingRateLimitKey(key.ID)).Val()
			err = admit()
			t.Logf("record=ok db=%g cache=%g ttl=%s logs=%d staged=%d journal=%d admitted=%t", usage, data.Usage5h, ttl, logs, events, journal, err == nil)
			require.Equal(t, 8.03, usage)
			require.Equal(t, 1, logs)
			require.Zero(t, events)
			require.Zero(t, journal)
			require.Positive(t, ttl)
			require.Equal(t, 8., data.Usage5h)
			require.ErrorIs(t, err, service.ErrAPIKeyRateLimit5hExceeded)
			require.NoError(t, reader.InvalidateAPIKeyRateLimit(ctx, key.ID))
			require.ErrorIs(t, admit(), service.ErrAPIKeyRateLimit5hExceeded)
		})
	}
}
