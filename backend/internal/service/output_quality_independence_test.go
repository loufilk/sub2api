//go:build unit

package service

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

type qualityReplay struct {
	UsageLogRepository
	start   time.Time
	windows []OutputQualityRow
}

func (r qualityReplay) OutputQualityWindows(_ context.Context, end time.Time, history int) ([]OutputQualityRow, error) {
	var rows []OutputQualityRow
	for ago := history; ago >= 0; ago-- {
		i := int(end.Sub(r.start)/outputRound) - ago
		if i < 0 || r.windows[i].AccountID == 0 {
			continue
		}
		row := r.windows[i]
		row.Ago = ago
		rows = append(rows, row)
	}
	return rows, nil
}

func TestOutputQualityIndependentSignals(t *testing.T) {
	hard := OutputQualityRow{AccountID: 1, Mismatches: 1}
	suspect := OutputQualityRow{AccountID: 1, Samples: 100, Drop: 36}
	both := suspect
	both.Mismatches = 1
	band := OutputQualityRow{AccountID: 1, Samples: 50, Drop: 20}
	hardBand := band
	hardBand.Mismatches = 1
	for _, tc := range []struct {
		name            string
		rows            []OutputQualityRow
		state, severity string
	}{
		{"first after mismatch", []OutputQualityRow{hard, suspect}, "observing", "yellow"},
		{"small sample after mismatch", []OutputQualityRow{hard, band}, "insufficient", "none"},
		{"simultaneous signals", []OutputQualityRow{both, suspect}, "confirmed", "yellow"},
		{"hard at confirmation", []OutputQualityRow{suspect, both, band}, "holding", "yellow"},
		{"empty round resets", []OutputQualityRow{both, {}, suspect}, "observing", "yellow"},
		{"confirmed before mismatch", []OutputQualityRow{suspect, suspect, hardBand, band}, "holding", "yellow"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			repo := qualityReplay{start: time.Unix(90000, 0), windows: tc.rows}
			s := NewUsageService(repo, nil, nil, nil)
			for i, input := range tc.rows {
				end := repo.start.Add(time.Duration(i) * outputRound)
				report, err := s.OutputQuality(context.Background(), end)
				require.NoError(t, err)
				if input.Mismatches > 0 {
					require.Len(t, report.Rows, 1)
					require.Equal(t, "mismatch", report.Rows[0].State)
					require.Equal(t, "red", report.Rows[0].Severity)
				}
				if i != len(tc.rows)-1 {
					continue
				}
				check := func(report *OutputQualityReport) {
					require.Len(t, report.Rows, 1)
					got := report.Rows[0]
					if got.State != tc.state || got.Severity != tc.severity {
						t.Errorf("got %s/%s, want %s/%s", got.State, got.Severity, tc.state, tc.severity)
					}
				}
				check(report)
				if i <= 2 {
					cold, err := NewUsageService(repo, nil, nil, nil).OutputQuality(context.Background(), end)
					require.NoError(t, err)
					check(cold)
				}
			}
		})
	}
}
