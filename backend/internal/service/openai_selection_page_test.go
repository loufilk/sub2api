//go:build unit

package service

import (
	"context"
	"errors"
	"testing"

	"github.com/Wei-Shaw/sub2api/internal/config"
	"github.com/stretchr/testify/require"
)

type candidatePageRepo struct {
	AccountRepository
	pauses  [][]int64
	checked []int64
	stale   int64
	invalid int64
}

func (r *candidatePageRepo) PerformancePaused(_ context.Context, ids []int64) (map[int64]bool, error) {
	r.pauses = append(r.pauses, append([]int64(nil), ids...))
	paused := map[int64]bool{}
	// The first list contains only schedulable metadata. The later reads
	// deliberately see a newer, more restrictive state.
	if len(r.pauses) > 1 {
		for _, id := range ids {
			if id <= r.stale {
				paused[id] = true
			}
		}
	}
	return paused, nil
}
func (r *candidatePageRepo) SchedulingAccountWithParent(_ context.Context, id int64) (*Account, *Account, error) {
	r.checked = append(r.checked, id)
	a := pageOAuth(id)
	if id == r.invalid {
		a.Schedulable = false
	}
	return a, nil, nil
}
func pageOAuth(id int64) *Account {
	return &Account{ID: id, Platform: PlatformOpenAI, Type: AccountTypeOAuth, Status: StatusActive, Schedulable: true, Priority: int(id), Concurrency: 20}
}

type pageSnapshots struct {
	openAISnapshotCacheStub
	pages   [][]int64
	singles int
	err     error
}

func (c *pageSnapshots) GetAccounts(_ context.Context, ids []int64) (map[int64]*Account, error) {
	c.pages = append(c.pages, append([]int64(nil), ids...))
	m := make(map[int64]*Account)
	for _, id := range ids {
		m[id] = c.accountsByID[id]
	}
	return m, c.err
}
func (c *pageSnapshots) GetAccount(ctx context.Context, id int64) (*Account, error) {
	c.singles++
	return c.openAISnapshotCacheStub.GetAccount(ctx, id)
}
func candidatePageFixture(n int) (*OpenAIGatewayService, *pageSnapshots, *candidatePageRepo) {
	cfg := &config.Config{}
	cfg.Gateway.Scheduling.LoadBatchEnabled = true
	c := &pageSnapshots{}
	c.accountsByID = map[int64]*Account{}
	for i := 1; i <= n; i++ {
		a := pageOAuth(int64(i))
		c.snapshotAccounts = append(c.snapshotAccounts, a)
		c.accountsByID[a.ID] = a
	}
	r := &candidatePageRepo{}
	snapshot := &SchedulerSnapshotService{cache: c, accountRepo: r, cfg: cfg}
	return &OpenAIGatewayService{accountRepo: r, schedulerSnapshot: snapshot, concurrencyService: NewConcurrencyService(schedulerTestConcurrencyCache{}), cfg: cfg}, c, r
}
func TestSelectionPageRespectsLiveChecks(t *testing.T) {
	s, c, r := candidatePageFixture(20)
	r.stale, r.invalid = 15, 16
	result, err := s.SelectAccountWithLoadAwareness(t.Context(), nil, "", "gpt-6.3-astra", nil)
	require.NoError(t, err)
	require.NotNil(t, result)
	defer result.ReleaseFunc()
	require.EqualValues(t, 17, result.Account.ID)
	require.Equal(t, []int64{16, 17}, r.checked)
	require.Len(t, c.pages, 2)
	require.Equal(t, 2, c.singles, "initial probe and final hydration remain fresh")
	require.Len(t, r.pauses, 5, "list, probe, two batches and final hydration")
	for _, a := range c.accountsByID {
		require.False(t, a.PerformancePaused)
	}
}
func TestSelectionPageCommonAndFallback(t *testing.T) {
	for _, bad := range []bool{false, true} {
		s, c, r := candidatePageFixture(8)
		if bad {
			r.stale = 2
			c.err = errors.New("MGET failed")
		}
		result, err := s.SelectAccountWithLoadAwareness(t.Context(), nil, "", "gpt-6.3-astra", nil)
		require.NoError(t, err)
		require.NotNil(t, result)
		result.ReleaseFunc()
		if bad {
			require.EqualValues(t, 3, result.Account.ID)
			require.Len(t, c.pages, 1)
		} else {
			require.EqualValues(t, 1, result.Account.ID)
			require.Empty(t, c.pages)
		}
	}
}
func TestSelectionPageNoCrossAccountOrShadow(t *testing.T) {
	s, c, _ := candidatePageFixture(6)
	order := make([]accountWithLoad, 6)
	for i, a := range c.snapshotAccounts {
		order[i].account = a
	}
	c.accountsByID[2] = pageOAuth(99)
	parent := int64(4)
	order[2].account.ParentAccountID = &parent
	order[3].account.Type = AccountTypeGateway
	var p selectionDetailPage
	for _, i := range []int{0, 1, 2, 3} {
		require.Nil(t, p.lookup(t.Context(), s, PlatformOpenAI, order, i))
	}
	require.Equal(t, [][]int64{{2, 5, 6}}, c.pages)
	require.NotNil(t, p.lookup(t.Context(), s, PlatformOpenAI, order, 4))
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	require.Nil(t, p.lookup(ctx, s, PlatformOpenAI, order, 4))
}
