package service

import (
	"context"
	"net/http/httptest"
	"testing"

	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/require"
)

type v2305AdmissionRepo struct {
	*turnAdmissionRepo
	paused bool
}

func (r *v2305AdmissionRepo) AIOpsRuntime(context.Context, []int64) (map[int64]AIOpsRuntime, error) {
	if r.account == nil {
		return map[int64]AIOpsRuntime{}, nil
	}
	return map[int64]AIOpsRuntime{r.account.ID: {Paused: r.paused}}, nil
}

func TestV2305OptAdmission_PreSendRevocationAndPause(t *testing.T) {
	group := int64(9)
	for _, tc := range []struct {
		name, reason string
		shadow       bool
		revoke       func(*v2305AdmissionRepo)
	}{
		{"disabled", "account_ineligible", false, func(r *v2305AdmissionRepo) { r.account.Status = "disabled" }},
		{"performance paused", "account_ineligible", false, func(r *v2305AdmissionRepo) { r.account.PerformancePaused = true }},
		{"AI ops paused", "account_ineligible", false, func(r *v2305AdmissionRepo) { r.paused = true }},
		{"group revoked", "group_membership_changed", false, func(r *v2305AdmissionRepo) { r.account.GroupIDs = nil; r.account.AccountGroups = nil }},
		{"parent disabled", "credential_parent_ineligible", true, func(r *v2305AdmissionRepo) { r.parent.Status = "disabled" }},
		{"parent missing", "credential_parent_ineligible", true, func(r *v2305AdmissionRepo) { r.parent = nil }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			selected := ticketTestAccount(2305)
			selected.GroupIDs = []int64{group}
			selected.AccountGroups = []AccountGroup{{AccountID: selected.ID, GroupID: group}}
			repo := &v2305AdmissionRepo{turnAdmissionRepo: &turnAdmissionRepo{}}
			if tc.shadow {
				parentID := int64(88)
				selected.ParentAccountID = &parentID
				repo.parent = ticketTestAccount(parentID)
			}
			latest := *selected
			repo.account = &latest
			svc := &OpenAIGatewayService{accountRepo: repo, requireLatestTurnAdmission: true}
			admit := func() (*Account, error) {
				c, _ := gin.CreateTestContext(httptest.NewRecorder())
				c.Set("api_key", &APIKey{ID: 101, GroupID: &group})
				return svc.admitOpenAITurn(context.Background(), c, selected, "gpt-5.4")
			}
			allowed, err := admit()
			require.NoError(t, err)
			require.Equal(t, selected.ID, allowed.ID)
			require.Equal(t, 1, repo.reads)

			// Replace snapshots so a cached pointer to the admitted account cannot observe the revocation.
			next := latest
			repo.account = &next
			if tc.shadow {
				repo.parent = ticketTestAccount(*selected.ParentAccountID)
			}
			tc.revoke(repo)
			got, err := admit()
			require.Nil(t, got)
			var denied *OpenAITurnAdmissionError
			require.ErrorAs(t, err, &denied)
			require.Equal(t, tc.reason, denied.Reason)
			require.Equal(t, 2, repo.reads)
			require.True(t, selected.IsSchedulable())
		})
	}
}
