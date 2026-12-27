package service

import (
	"context"
	"sync/atomic"
	"time"
)

// Process totals, measured without user IDs or request labels. Pool fields
// describe the journal's own connection pool, not necessarily the main pool.
type WalletSQLStats struct {
	BeginNS          int64  `json:"begin_ns"`
	ExecuteNS        int64  `json:"execute_ns"`
	CommitNS         int64  `json:"commit_ns"`
	Attempts         uint64 `json:"attempts"`
	WriteGroups      uint64 `json:"write_groups"`
	CompactedBatches uint64 `json:"compacted_batches"`
	PoolMax          int    `json:"pool_max"`
	PoolInUse        int    `json:"pool_in_use"`
	PoolWaits        int64  `json:"pool_waits"`
	PoolWaitNS       int64  `json:"pool_wait_ns"`
	ReceiptBatches   uint64 `json:"receipt_batches"`
	ReceiptCalls     uint64 `json:"receipt_calls"`
	ReceiptWaitNS    int64  `json:"receipt_wait_ns"`
	ReceiptFallbacks uint64 `json:"receipt_fallbacks"`
}

type WalletQueueSnapshot struct {
	SampledMS int64 `json:"sampled_ms"`
	Pending   int64 `json:"pending"`
	CacheOnly int64 `json:"cache_only"`
	Blocked   int64 `json:"blocked"`
	Due       int64 `json:"due"`
	OldestMS  int64 `json:"oldest_ms"`
}

type walletRecoveryMetrics struct {
	last           atomic.Pointer[WalletQueueSnapshot]
	claimed, pages atomic.Uint64
	failures       atomic.Uint64
}

func (o *usageOutbox) observeBacklog(ctx context.Context) {
	monitor, ok := o.pg.(interface {
		WalletQueueSnapshot(context.Context) (WalletQueueSnapshot, error)
	})
	if !ok {
		return
	}
	if prev := o.recovery.last.Load(); prev != nil && time.Since(time.UnixMilli(prev.SampledMS)) < 10*time.Second {
		return
	}
	sample, cancel := context.WithTimeout(ctx, 250*time.Millisecond)
	defer cancel()
	if s, err := monitor.WalletQueueSnapshot(sample); err == nil {
		o.recovery.last.Store(&s)
	}
}
