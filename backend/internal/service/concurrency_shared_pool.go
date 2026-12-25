package service

import (
	"context"
	"fmt"
	"sync"
	"time"
)

type UpstreamPoolAccountReader interface {
	GetUpstreamPoolAccount(context.Context, int64) (*Account, error)
	WithUpstreamPoolAdmission(context.Context, int64, func(*Account) error) error
}
type upstreamPoolCache interface {
	AcquireSharedPoolSlot(context.Context, int64, int64, int, int, string) (bool, error)
	RefreshSharedPoolSlot(context.Context, int64, int64, string) (bool, error)
	ReleaseSharedPoolSlot(context.Context, int64, int64, string) error
	GetSharedPoolLoad(context.Context, int64, int64) (int, int, error)
}

// AccountSlotPolicy is the complete SQL input to a tentative Redis grant.
// Scheduling and authorization are still rechecked before a physical send.
type AccountSlotPolicy struct {
	Concurrency int
	PoolID      int64
	PoolLimit   int
	Paused      bool
}

type accountSlotPolicyReader interface {
	ReadAccountSlotPolicy(ctx context.Context, id int64, confirm bool) (AccountSlotPolicy, error)
}

func (s *ConcurrencyService) acquireCheckedAccountSlot(ctx context.Context, id int64, limit int) (*AcquireResult, error) {
	policy, err := s.slotPolicies.ReadAccountSlotPolicy(ctx, id, false)
	if err != nil {
		return nil, err
	}
	if policy.Paused {
		return &AcquireResult{}, nil
	}
	result, err := s.acquireWithSlotPolicy(ctx, policy, id, limit)
	if err != nil || !result.Acquired {
		return result, err
	}
	// Pool edits lock FOR UPDATE before checking live Redis leases. By the
	// time we confirm, an editor either sees our grant or has already committed.
	// Never hold an accounts transaction across Redis I/O.
	current, err := s.slotPolicies.ReadAccountSlotPolicy(ctx, id, true)
	if err == nil && current == policy && ctx.Err() == nil {
		return result, nil
	}
	result.ReleaseFunc()
	if err != nil {
		return nil, err
	}
	if err = ctx.Err(); err != nil {
		return nil, err
	}
	return &AcquireResult{}, nil
}

// SetUpstreamPoolAccountReader must be called during service construction.
func (s *ConcurrencyService) SetUpstreamPoolAccountReader(r UpstreamPoolAccountReader) {
	s.upstreamPoolAccounts = r
}

func (s *ConcurrencyService) acquireAfterRuntimeChecks(ctx context.Context, accountID int64, maxConcurrency int) (*AcquireResult, error) {
	if s.upstreamPoolAccounts == nil {
		return s.acquireIndependentAccountSlot(ctx, accountID, maxConcurrency)
	}
	var result *AcquireResult
	err := s.upstreamPoolAccounts.WithUpstreamPoolAdmission(ctx, accountID, func(a *Account) error {
		var acquireErr error
		result, acquireErr = s.acquireAccountWithPool(ctx, a, accountID, maxConcurrency)
		return acquireErr
	})
	if err != nil {
		if result != nil && result.Acquired && result.ReleaseFunc != nil {
			result.ReleaseFunc()
		}
		return nil, err
	}
	return result, err
}

func (s *ConcurrencyService) acquireAccountWithPool(ctx context.Context, a *Account, accountID int64, maxConcurrency int) (*AcquireResult, error) {
	if a == nil {
		return nil, fmt.Errorf("account %d not found", accountID)
	}
	return s.acquireWithSlotPolicy(ctx, AccountSlotPolicy{
		Concurrency: a.Concurrency,
		PoolID:      int64(a.getExtraInt("upstream_pool_id")),
		PoolLimit:   a.getExtraInt("upstream_pool_concurrency"),
	}, accountID, maxConcurrency)
}

func (s *ConcurrencyService) acquireWithSlotPolicy(ctx context.Context, policy AccountSlotPolicy, accountID int64, maxConcurrency int) (*AcquireResult, error) {
	if policy.Concurrency > 0 && (maxConcurrency <= 0 || maxConcurrency > policy.Concurrency) {
		maxConcurrency = policy.Concurrency
	}
	poolID, poolMax := policy.PoolID, policy.PoolLimit
	if poolID == 0 && poolMax == 0 {
		return s.acquireIndependentAccountSlot(ctx, accountID, maxConcurrency)
	}
	if poolID <= 0 || poolMax <= 0 {
		return nil, fmt.Errorf("invalid upstream pool configuration for account %d", accountID)
	}
	cache, ok := s.cache.(upstreamPoolCache)
	if !ok {
		return nil, fmt.Errorf("shared upstream pool cache unavailable")
	}
	requestID := generateRequestID()
	releasePool := func() {
		c, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = cache.ReleaseSharedPoolSlot(c, poolID, accountID, requestID)
	}
	acquired, err := cache.AcquireSharedPoolSlot(ctx, poolID, accountID, poolMax, maxConcurrency, requestID)
	if err != nil {
		// The server may have committed before the reply was lost.
		releasePool()
		return nil, err
	}
	if !acquired {
		return &AcquireResult{Acquired: false}, nil
	}
	child, err := s.acquireIndependentAccountSlot(ctx, accountID, maxConcurrency)
	if err != nil || !child.Acquired {
		releasePool()
		return child, err
	}
	stop := make(chan struct{})
	done := make(chan struct{})
	go func() {
		defer close(done)
		ticker := time.NewTicker(5 * time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-stop:
				return
			case <-ticker.C:
				c, cancel := context.WithTimeout(context.Background(), 3*time.Second)
				ok, err := cache.RefreshSharedPoolSlot(c, poolID, accountID, requestID)
				cancel()
				if err == nil && !ok {
					return
				}
			}
		}
	}()
	var once sync.Once
	original := child.ReleaseFunc
	child.ReleaseFunc = func() {
		once.Do(func() {
			close(stop)
			<-done
			if original != nil {
				original()
			}
			releasePool()
		})
	}
	return child, nil
}

func (s *ConcurrencyService) GetUpstreamPoolLoad(ctx context.Context, poolID, accountID int64) (int, int, error) {
	cache, ok := s.cache.(upstreamPoolCache)
	if !ok {
		return 0, 0, fmt.Errorf("shared upstream pool cache unavailable")
	}
	return cache.GetSharedPoolLoad(ctx, poolID, accountID)
}

// Regional nodes use only the signed local snapshot and cannot grant
// global leases for shared pools.
type localPoolReader struct{ reader LocalSchedulerSnapshotReader }

func (r localPoolReader) GetUpstreamPoolAccount(ctx context.Context, id int64) (*Account, error) {
	details, ok := r.reader.(LocalSchedulerDetailReader)
	if !ok {
		return nil, ErrLocalSchedulerSnapshotUnavailable
	}
	accounts, err := details.GetLocalAccounts(ctx, []int64{id})
	if err != nil {
		return nil, err
	}
	a := accounts[id]
	if a == nil {
		return nil, ErrLocalSchedulerSnapshotUnavailable
	}
	return a, nil
}
func (r localPoolReader) WithUpstreamPoolAdmission(ctx context.Context, id int64, fn func(*Account) error) error {
	a, err := r.GetUpstreamPoolAccount(ctx, id)
	if err != nil {
		return err
	}
	if a.getExtraInt("upstream_pool_id") != 0 {
		return fmt.Errorf("global shared pool leases unavailable on regional nodes")
	}
	return fn(a)
}
