//go:build unit

package service

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestOutputQualityRounds(t *testing.T) {
	row := OutputQualityRow{Samples: 100, Drop: 35, Duration: 81, BaseDuration: 100}
	first := classifyOutput(row, OutputQualityRow{})
	require.Equal(t, "observing", first.State)
	require.Equal(t, "yellow", first.Severity)
	row.Duration = 80
	confirmed := classifyOutput(row, first)
	require.Equal(t, "confirmed", confirmed.State)
	require.Equal(t, "red", confirmed.Severity)
	row.Drop = 20
	hold := classifyOutput(row, confirmed)
	require.Equal(t, "holding", hold.State)
	require.Equal(t, "red", hold.Severity)
	row.Drop = 19.9
	require.Equal(t, "normal", classifyOutput(row, hold).State)
	row.Drop = 34.9
	require.Equal(t, "normal", classifyOutput(row, first).State)
	row.Drop = 50
	row.Duration = 100
	require.Equal(t, "red", classifyOutput(row, OutputQualityRow{}).Severity)
	row.Samples = 99
	require.Equal(t, "insufficient", classifyOutput(row, first).State)
	row.Samples = 50
	require.Equal(t, "holding", classifyOutput(row, confirmed).State)
	row.Samples = 49
	require.Equal(t, "insufficient", classifyOutput(row, confirmed).State)
	row.Mismatches = 1
	alert := classifyOutput(row, OutputQualityRow{})
	require.Equal(t, "mismatch", alert.State)
	require.Equal(t, "red", alert.Severity)
}

type outputQualityStub struct {
	UsageLogRepository
	calls atomic.Int32
}

func (s *outputQualityStub) OutputQualityWindows(ctx context.Context, end time.Time, history int) ([]OutputQualityRow, error) {
	if _, ok := ctx.Deadline(); !ok {
		return nil, errors.New("missing deadline")
	}
	if s.calls.Add(1) > 1 {
		return nil, errors.New("query failure")
	}
	return []OutputQualityRow{
		{Ago: 2, AccountID: 1, Model: "a", Samples: 100, Drop: 40},
		{Ago: 1, AccountID: 1, Model: "a", Samples: 100, Drop: 40},
		{AccountID: 1, Model: "a", Samples: 100, Drop: 21},
		{AccountID: 2, Model: "a", Samples: 100, Drop: 40},
		{AccountID: 1, Model: "b", Samples: 100, Drop: 40},
	}, nil
}
func TestOutputQualitySnapshot(t *testing.T) {
	repo := &outputQualityStub{}
	s := NewUsageService(repo, nil, nil, nil)
	now := time.Unix(90000, 0).UTC()
	var wg sync.WaitGroup
	for range 5 {
		wg.Go(func() {
			report, err := s.OutputQuality(context.Background(), now)
			if err != nil || report == nil || len(report.Rows) != 3 {
				t.Errorf("snapshot unavailable: %v", err)
				return
			}
			for _, row := range report.Rows {
				want := "observing"
				if row.AccountID == 1 && row.Model == "a" {
					want = "holding"
				}
				if row.State != want {
					t.Errorf("unexpected state %+v", row)
				}
			}
		})
	}
	wg.Wait()
	require.EqualValues(t, 1, repo.calls.Load())
	report, err := s.OutputQuality(context.Background(), now.Add(15*time.Minute))
	require.Error(t, err)
	require.Nil(t, report)
}
func TestOutputQualityAudit(t *testing.T) {
	require.Nil(t, upstreamModelMismatch("sent", ""))
	require.Equal(t, false, *upstreamModelMismatch(upstreamSentModel("alias", "sent"), "SENT"))
	require.Equal(t, true, *upstreamModelMismatch(upstreamSentModel("alias", "sent"), "other"))
}
