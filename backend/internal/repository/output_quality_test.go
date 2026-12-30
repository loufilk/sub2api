//go:build unit

package repository

import (
	"context"
	"errors"
	"regexp"
	"testing"
	"time"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/stretchr/testify/require"
)

func TestOutputQualitySQL(t *testing.T) {
	db, m, err := sqlmock.New()
	require.NoError(t, err)
	defer db.Close()
	r := usageLogRepository{sql: db}
	for _, fragment := range []string{"upstream_model_mismatch IS TRUE", "upstream_response_model", "requested_reasoning_effort", "reqs >= 50", "HAVING count(*) >= 3", "USING (ago, api_key_id, model, effort)", "sum(reqs * p50)", "sum(reqs * base)", "platform = 'openai'", "status = 'active'", "output_tokens > 0", "duration_ms > 0"} {
		require.Contains(t, outputQualitySQL, fragment)
	}
	require.NotContains(t, outputQualitySQL, "credentials")
	m.ExpectQuery(regexp.QuoteMeta(outputQualitySQL)).WillReturnError(errors.New("unavailable"))
	rows, err := r.OutputQualityWindows(context.Background(), time.Now(), 2)
	require.Error(t, err)
	require.Nil(t, rows)
	require.NoError(t, m.ExpectationsWereMet())
}
