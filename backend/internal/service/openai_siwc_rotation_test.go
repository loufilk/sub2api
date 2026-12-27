package service

import (
	"context"
	"encoding/json"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/pkg/openai"
	"github.com/stretchr/testify/require"
)

// No live login, browser, worker, or external credentials are involved.
type rotationLeaseStub struct {
	OpenAITokenCache
	owner              bool
	err                error
	acquired, released atomic.Int32
}

func (l *rotationLeaseStub) AcquireRefreshLock(context.Context, string, time.Duration) (bool, error) {
	l.acquired.Add(1)
	return l.owner, l.err
}
func (l *rotationLeaseStub) ReleaseRefreshLock(context.Context, string) error {
	l.released.Add(1)
	return nil
}

type publishedGrantStub struct {
	*siwcTestRepo
	reads       atomic.Int32
	after       int32
	replacement string
	fail        error
}

func (s *publishedGrantStub) GetSIWCCredentials(ctx context.Context, id int64) (string, error) {
	if err := ctx.Err(); err != nil {
		return "", err
	}
	if s.reads.Add(1) > s.after {
		return s.replacement, s.fail
	}
	return s.siwcTestRepo.GetSIWCCredentials(ctx, id)
}

func storedRotation(t *testing.T, g siwcGrant) string {
	t.Helper()
	raw, err := json.Marshal(g)
	require.NoError(t, err)
	return "encrypted:" + string(raw)
}

func rotationFixture(t *testing.T) (*OpenAIOAuthReauthService, *Account, *publishedGrantStub, *siwcTestClient, siwcGrant) {
	t.Helper()
	s, reader, repo, _, old, _ := newReauthTestService("acct-1")
	t.Cleanup(s.oauth.Stop)
	grant := siwcGrant{AccessToken: "mock-expired", RefreshToken: "mock-current", ClientID: "test-registration", HostID: "test-host", Subject: "subscriber", Email: "user@example.com", Workspace: "acct-1", Scope: openai.SIWCDirectScope}
	store := &publishedGrantStub{siwcTestRepo: &siwcTestRepo{reauthTestRepo: repo, ciphertext: storedRotation(t, grant)}, after: 1}
	s.repo = store
	client := &siwcTestClient{reauthTestOAuthClient: old}
	s.oauth.oauthClient = client
	grant.AccessToken = "mock-renewed"
	grant.ExpiresAt = time.Now().Add(time.Hour).Unix()
	store.replacement = storedRotation(t, grant)
	return s, reader.account, store, client, grant
}

func TestSIWCRotationFollowsCommittedPeer(t *testing.T) {
	s, account, store, client, _ := rotationFixture(t)
	original := cloneReauthMap(account.Credentials)
	store.after = 2 // the first read under the lock still sees the old record
	lease := &rotationLeaseStub{}
	access, err := s.SIWCAccessToken(t.Context(), account, lease)
	require.NoError(t, err)
	require.Equal(t, "mock-renewed", access)
	require.EqualValues(t, 1, lease.acquired.Load())
	require.Zero(t, lease.released.Load())
	require.Zero(t, client.calls)
	require.Zero(t, store.writes)
	require.Equal(t, original, account.Credentials)
}

func TestSIWCRotationRejectsUnusableOrReboundGrant(t *testing.T) {
	for _, scenario := range []string{"removed", "unreadable", "changed_subject", "changed_client", "changed_host", "changed_email", "changed_workspace", "permission_removed", "expired", "no_refresh", "storage_error", "lease_error", "same_identity_owner_changed"} {
		t.Run(scenario, func(t *testing.T) {
			s, a, store, client, newGrant := rotationFixture(t)
			lease := &rotationLeaseStub{}
			switch scenario {
			case "changed_subject":
				newGrant.Subject = "different"
			case "changed_client":
				newGrant.ClientID = "different"
			case "changed_host":
				newGrant.HostID = "different"
			case "changed_email":
				newGrant.Email = "other@example.com"
			case "changed_workspace":
				newGrant.Workspace = "elsewhere"
			case "permission_removed":
				newGrant.Scope = "openid"
			case "expired":
				newGrant.ExpiresAt = 0
			case "no_refresh":
				newGrant.RefreshToken = ""
			case "lease_error":
				lease.err = errors.New("private store message")
			case "storage_error":
				store.fail = errors.New("private store message")
			case "same_identity_owner_changed":
				lease.owner = true
				newGrant.Subject = "different"
			}
			store.replacement = storedRotation(t, newGrant)
			if scenario == "removed" {
				store.replacement = ""
			}
			if scenario == "unreadable" {
				store.replacement = "invalid"
			}
			token, err := s.SIWCAccessToken(t.Context(), a, lease)
			require.Error(t, err)
			require.NotContains(t, err.Error(), "private store message")
			require.Empty(t, token)
			require.Zero(t, client.calls)
			require.Zero(t, store.writes)
			if lease.owner {
				require.EqualValues(t, 1, lease.released.Load())
			} else {
				require.Zero(t, lease.released.Load())
			}
		})
	}
}

func TestSIWCRotationStopsOnCancelAndNeverReleasesPeerLease(t *testing.T) {
	s, a, store, client, _ := rotationFixture(t)
	store.after = 100
	lease := &rotationLeaseStub{}
	ctx, cancel := context.WithTimeout(t.Context(), 40*time.Millisecond)
	defer cancel()
	token, err := s.SIWCAccessToken(ctx, a, lease)
	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.Empty(t, token)
	s.rejectSIWCAccessToken(t.Context(), a, "mock-expired", lease)
	require.Zero(t, lease.released.Load())
	require.Zero(t, store.writes)
	require.Zero(t, client.calls)
	// Neither the cancelled waiter nor the rejected attempt can leave the
	// process lock held. A new request can take its own lease normally.
	lease.owner = true
	retry, stop := context.WithTimeout(t.Context(), 2*time.Second)
	defer stop()
	_, err = s.SIWCAccessToken(retry, a, lease)
	require.NoError(t, err)
	require.EqualValues(t, 1, lease.released.Load())
	require.Equal(t, 1, client.calls)
	require.Equal(t, 1, store.writes)
}

func TestSIWCRotationManyWaitersReuseGrant(t *testing.T) {
	s, a, store, client, _ := rotationFixture(t)
	lease := &rotationLeaseStub{}
	store.after = 6
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	var wg sync.WaitGroup
	for range 16 {
		wg.Go(func() {
			access, err := s.SIWCAccessToken(ctx, a, lease)
			if err != nil || access != "mock-renewed" {
				t.Error("request did not observe peer renewal")
			}
		})
	}
	wg.Wait()
	require.Zero(t, lease.released.Load())
	require.Zero(t, client.calls)
	require.Zero(t, store.writes)
}
