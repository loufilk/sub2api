package service

import (
	"context"
	"errors"
	"sort"
	"sync"
	"time"
)

// OutputQualityRow contains aggregates only. Samples counts requests with a
// comparable pool, not every request for the account.
type OutputQualityRow struct {
	Ago          int     `json:"-"`
	AccountID    int64   `json:"account_id"`
	Model        string  `json:"model"`
	Samples      int64   `json:"samples"`
	P50          float64 `json:"p50"`
	Baseline     float64 `json:"baseline"`
	Drop         float64 `json:"drop"`
	Duration     float64 `json:"duration_ms"`
	BaseDuration float64 `json:"base_duration_ms"`
	Mismatches   int64   `json:"mismatches"`
	State        string  `json:"state"`
	Severity     string  `json:"severity"`
	// Only populated when a current audit mismatch overrides the display.
	StatisticalState    string `json:"statistical_state,omitempty"`
	StatisticalSeverity string `json:"statistical_severity,omitempty"`
}

type OutputQualityReport struct {
	Start time.Time          `json:"start"`
	End   time.Time          `json:"end"`
	Rows  []OutputQualityRow `json:"rows"`
}

type outputQualityReader interface {
	OutputQualityWindows(context.Context, time.Time, int) ([]OutputQualityRow, error)
}

type outputQualityCache struct {
	mu         sync.Mutex
	report     *OutputQualityReport
	retryAfter time.Time
}

func classifyOutput(row, prev OutputQualityRow) OutputQualityRow {
	// Replay the statistical result, never the audit verdict or its red level.
	if prev.State == "mismatch" {
		prev.State, prev.Severity = prev.StatisticalState, prev.StatisticalSeverity
	}
	active := prev.State == "confirmed" || prev.State == "holding"
	row.Severity = "none"
	switch {
	case row.Samples >= 100 && row.Drop >= 35:
		row.State, row.Severity = "observing", "yellow"
		if active || prev.State == "observing" {
			row.State = "confirmed"
		}
		if row.Drop >= 50 || (row.Duration > 0 && row.Duration*100 <= row.BaseDuration*80) || (active && prev.Severity == "red") {
			row.Severity = "red"
		}
	case active && row.Samples >= 50 && row.Drop >= 20:
		row.State, row.Severity = "holding", prev.Severity
	case row.Samples < 100:
		row.State = "insufficient"
	default:
		row.State = "normal"
	}
	if row.Mismatches > 0 {
		row.StatisticalState, row.StatisticalSeverity = row.State, row.Severity
		row.State, row.Severity = "mismatch", "red"
	}
	return row
}

const outputRound = 15 * time.Minute

// OutputQuality only runs on admin demand. Reuse consecutive snapshots and
// reconstruct at most two earlier rounds on cold start or after a gap. This
// local estimate never reads or writes the external notifier's alert state.
func (s *UsageService) OutputQuality(ctx context.Context, now time.Time) (*OutputQualityReport, error) {
	reader, ok := s.usageRepo.(outputQualityReader)
	if !ok {
		return nil, errors.New("output quality unavailable")
	}
	end := now.UTC().Truncate(outputRound)
	cache := &s.outputQuality
	cache.mu.Lock()
	defer cache.mu.Unlock()
	if cache.report != nil && !end.After(cache.report.End) {
		return cache.report, nil
	}
	if time.Now().Before(cache.retryAfter) {
		return nil, errors.New("output quality temporarily unavailable")
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	history := 2
	var previous []OutputQualityRow
	if cache.report != nil && end.Sub(cache.report.End) <= 3*outputRound {
		history = int(end.Sub(cache.report.End)/outputRound) - 1
		previous = cache.report.Rows
	}
	query, cancel := context.WithTimeout(ctx, 8*time.Second)
	defer cancel()
	rows, err := reader.OutputQualityWindows(query, end, history)
	if err != nil {
		cache.retryAfter = time.Now().Add(15 * time.Second)
		return nil, err
	}
	type key struct {
		id    int64
		model string
	}
	for ago := history; ago >= 0; ago-- {
		byKey := make(map[key]OutputQualityRow, len(previous))
		for _, r := range previous {
			byKey[key{r.AccountID, r.Model}] = r
		}
		current := make([]OutputQualityRow, 0)
		for _, r := range rows {
			if r.Ago == ago {
				current = append(current, classifyOutput(r, byKey[key{r.AccountID, r.Model}]))
			}
		}
		previous = current
	}
	rank := map[string]int{"mismatch": 0, "confirmed": 1, "holding": 2, "observing": 3, "normal": 4, "insufficient": 5}
	sort.Slice(previous, func(i, j int) bool {
		a, b := previous[i], previous[j]
		if a.State != b.State {
			return rank[a.State] < rank[b.State]
		}
		if a.Severity != b.Severity {
			return a.Severity == "red"
		}
		if a.Drop != b.Drop {
			return a.Drop > b.Drop
		}
		if a.AccountID != b.AccountID {
			return a.AccountID < b.AccountID
		}
		return a.Model < b.Model
	})
	cache.report = &OutputQualityReport{Start: end.Add(-2 * time.Hour), End: end, Rows: previous}
	return cache.report, nil
}
