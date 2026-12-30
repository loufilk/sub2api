package repository

import (
	"context"
	"fmt"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/Wei-Shaw/sub2api/internal/service"
)

func durablePlatformQuotaCacheKey(user int64, platform string) string {
	return fmt.Sprintf("billing:durable_platform_quota:%d:%s", user, platform)
}

func (c *billingCache) GetDurablePlatformQuotaCache(ctx context.Context, user int64, platform string) (*service.UserPlatformQuotaCacheEntry, bool, error) {
	return c.getPlatformQuotaCache(ctx, durablePlatformQuotaCacheKey(user, platform))
}

func (c *billingCache) SetDurablePlatformQuotaCache(ctx context.Context, user int64, platform string, entry *service.UserPlatformQuotaCacheEntry, ttl time.Duration) error {
	return c.setPlatformQuotaCache(ctx, durablePlatformQuotaCacheKey(user, platform), entry, ttl)
}

func quotaFenceKey(user int64, platform string) string {
	return fmt.Sprintf("billing:durable_platform_quota:fence:%d:%s", user, platform)
}

var populateQuota = redis.NewScript(`
if redis.call('EXISTS', KEYS[1], KEYS[2]) ~= 0 then return 0 end
redis.call('HSET', KEYS[1], unpack(ARGV,2))
return redis.call('EXPIRE', KEYS[1], ARGV[1])
`)

func (c *billingCache) PopulateDurablePlatformQuotaCache(ctx context.Context, user int64, platform string, entry *service.UserPlatformQuotaCacheEntry, ttl time.Duration) error {
	if entry == nil {
		return nil
	}
	args := append([]any{int64(ttl / time.Second)}, platformQuotaFields(entry)...)
	return populateQuota.Run(ctx, c.rdb, []string{durablePlatformQuotaCacheKey(user, platform), quotaFenceKey(user, platform)}, args...).Err()
}

var refreshQuota = redis.NewScript(`
if redis.call('EXISTS', KEYS[2]) ~= 0 then return 0 end
if redis.call('EXISTS', KEYS[1]) == 0 then return 0 end
redis.call('HSET', KEYS[1], unpack(ARGV,2))
return redis.call('EXPIRE', KEYS[1], ARGV[1])
`)

func (c *billingCache) RefreshDurablePlatformQuotaCache(ctx context.Context, user int64, platform string, entry *service.UserPlatformQuotaCacheEntry, ttl time.Duration) error {
	if entry == nil {
		return nil
	}
	args := append([]any{int64(ttl / time.Second)}, platformQuotaFields(entry)...)
	return refreshQuota.Run(ctx, c.rdb, []string{durablePlatformQuotaCacheKey(user, platform), quotaFenceKey(user, platform)}, args...).Err()
}

var invalidateQuota = redis.NewScript(`
redis.call('SET', KEYS[2], 1, 'EX', 10)
if KEYS[3] then redis.call('DEL', KEYS[3]) end
return redis.call('DEL', KEYS[1])
`)

func (c *billingCache) DeleteDurablePlatformQuotaCache(ctx context.Context, user int64, platform string) error {
	return invalidateQuota.Run(ctx, c.rdb, []string{durablePlatformQuotaCacheKey(user, platform), quotaFenceKey(user, platform)}).Err()
}

// Only an uncertain replay may retain an unlimited sentinel.
var invalidateQuotaUsage = redis.NewScript(`
redis.call('SET', KEYS[2], 1, 'EX', 10)
local v = redis.call('HMGET', KEYS[1], 'schema_version', 'daily_limit', 'weekly_limit', 'monthly_limit', 'daily_usage', 'weekly_usage', 'monthly_usage')
if v[1] == ARGV[1] and v[2] == '' and v[3] == '' and v[4] == ''
   and tonumber(v[5]) == 0 and tonumber(v[6]) == 0 and tonumber(v[7]) == 0 then return 0 end
return redis.call('DEL', KEYS[1])
`)

func (c *billingCache) DeleteConfiguredDurablePlatformQuotaCache(ctx context.Context, user int64, platform string) error {
	return invalidateQuotaUsage.Run(ctx, c.rdb, []string{durablePlatformQuotaCacheKey(user, platform), quotaFenceKey(user, platform)}, service.UserPlatformQuotaCacheSchemaV1).Err()
}
