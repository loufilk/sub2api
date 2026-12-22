//go:build unit

package repository

import (
	"context"
	"database/sql"
	"testing"
	"time"

	"entgo.io/ent/dialect"
	entsql "entgo.io/ent/dialect/sql"
	"github.com/DATA-DOG/go-sqlmock"
	dbent "github.com/Wei-Shaw/sub2api/ent"
	"github.com/stretchr/testify/require"
)

func TestOpenAITurnAdmissionSnapshotReusesNestedTransaction(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	defer func() { _ = db.Close() }()
	db.SetMaxOpenConns(4)
	client := dbent.NewClient(dbent.Driver(entsql.OpenDB(dialect.Postgres, db)))
	defer func() { _ = client.Close() }()
	repo := newAccountRepositoryWithSQL(client, db, nil)
	require.Equal(t, 3, cap(repo.gatewayAdmission.permits), "maxOpen=4 must reserve one connection for non-billing work")

	mock.ExpectBegin()
	tx, err := client.BeginTx(context.Background(), &sql.TxOptions{Isolation: sql.LevelRepeatableRead, ReadOnly: true})
	require.NoError(t, err)

	// Saturating the guard makes any nested acquisition block until the deadline.
	for i := 0; i < cap(repo.gatewayAdmission.permits); i++ {
		repo.gatewayAdmission.permits <- struct{}{}
	}
	defer func() {
		for i := 0; i < cap(repo.gatewayAdmission.permits); i++ {
			<-repo.gatewayAdmission.permits
		}
	}()

	mock.ExpectQuery(`SELECT .* FROM "accounts"`).
		WillReturnRows(sqlmock.NewRows([]string{"id", "platform", "type", "status", "schedulable"}).
			AddRow(7, "openai", "oauth", "active", true))
	mock.ExpectQuery(`SELECT account_id FROM account_performance_monitors WHERE paused AND account_id=ANY\(\$1\) UNION SELECT account_id FROM ai_ops_controls WHERE ai_paused AND account_id=ANY\(\$1\)`).
		WithArgs("{7}").WillReturnRows(sqlmock.NewRows([]string{"account_id"}))
	mock.ExpectQuery(`SELECT .* FROM "account_groups"`).
		WillReturnRows(sqlmock.NewRows([]string{"account_id", "group_id", "priority", "allowed_models"}))
	mock.ExpectQuery(`SELECT a.id,a.concurrency,a.load_factor,a.ai_ops_revision,COALESCE\(c.ai_paused,false\) FROM accounts a`).
		WithArgs("{7}").WillReturnRows(sqlmock.NewRows([]string{"id", "concurrency", "load_factor", "ai_ops_revision", "ai_paused"}).
		AddRow(7, 2, nil, 3, false))
	mock.ExpectRollback()

	ctx, cancel := context.WithTimeout(dbent.NewTxContext(context.Background(), tx), time.Second)
	defer cancel()
	snapshot, err := repo.GetOpenAITurnAdmissionSnapshot(ctx, 7, 9, false)
	require.NoError(t, err)
	require.EqualValues(t, 7, snapshot.Account.ID)
	require.NoError(t, tx.Rollback())
	require.NoError(t, mock.ExpectationsWereMet())
}
