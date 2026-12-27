//go:build integration

package repository

import (
	"fmt"
	"testing"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/stretchr/testify/require"
)

func TestWalletJournalMixedWritesAndReplay(t *testing.T) {
	r, makeCall := walletBatchFixture(t)
	ctx := t.Context()
	store, err := r.OpenWalletJournal(walletFixtureConfig(t, r))
	require.NoError(t, err)
	defer store.Close()
	j := store.(*postgresWalletJournal)
	insert := func(key string) service.WalletMutation {
		return service.WalletMutation{Insert: &service.WalletTicket{RequestID: key, APIKeyID: 1, Fingerprint: "fp", Payload: []byte("test"), CreatedMS: time.Now().Add(-time.Second).UnixMilli()}}
	}
	ack := func(id int64) service.WalletMutation { return service.WalletMutation{ID: id, State: -1} }
	persist := func(ops ...service.WalletMutation) []service.WalletMutationResult {
		t.Helper()
		out, err := j.PersistWalletBatch(ctx, ops)
		require.NoError(t, err)
		require.Len(t, out, len(ops))
		return out
	}
	seed := make([]service.WalletMutation, 64)
	for i := range seed {
		seed[i] = insert(fmt.Sprintf("old-%03d", i))
	}
	old := persist(seed...)
	var ops []service.WalletMutation
	for i, item := range old {
		ops = append(ops, ack(item.ID), insert(fmt.Sprintf("new-%03d", i)))
	}
	before := j.WalletSQLStats()
	got := persist(ops...)
	after := j.WalletSQLStats()
	require.EqualValues(t, 1, after.CompactedBatches-before.CompactedBatches)
	require.EqualValues(t, 2, after.WriteGroups-before.WriteGroups)
	require.Equal(t, 32, after.PoolMax)
	for i, item := range got {
		require.True(t, item.Changed)
		require.NoError(t, item.Err)
		if i%2 == 0 {
			require.Equal(t, old[i/2].ID, item.ID)
			continue
		}
		var rid string
		require.NoError(t, r.db.QueryRowContext(ctx, "SELECT request_id FROM billing_wallet_journal WHERE id=$1", item.ID).Scan(&rid))
		require.Equal(t, ops[i].Insert.RequestID, rid)
	}
	t.Logf("128 alternating mutations: %d write groups, %d compacted transactions", after.WriteGroups-before.WriteGroups, after.CompactedBatches-before.CompactedBatches)
	// The old generation must be removed before the same key is resubmitted.
	id := got[1].ID
	crossed := persist(ack(id), insert("new-000"), ack(got[3].ID), insert("other"))
	require.True(t, crossed[0].Changed)
	require.Greater(t, crossed[1].ID, id)
	require.Equal(t, after.CompactedBatches, j.WalletSQLStats().CompactedBatches)
	require.False(t, persist(ack(id))[0].Changed)
	// A duplicate inside the batch must not replace the original fingerprint.
	bad := insert("shared")
	bad.Insert.Fingerprint = "conflict"
	conflict := persist(insert("shared"), ack(got[5].ID), bad, ack(got[7].ID))
	require.True(t, conflict[0].Changed)
	require.ErrorIs(t, conflict[2].Err, service.ErrUsageBillingRequestConflict)
	// A late ACK with no visible ID cannot be reordered across an insert.
	missing := persist(ack(id), insert("late"), ack(got[9].ID), insert("later"))
	require.False(t, missing[0].Changed)
	require.True(t, missing[1].Changed)
	// Repeated transitions may only advance to cache-only, never go backwards.
	persist(service.WalletMutation{ID: got[11].ID, State: 1}, insert("x"), service.WalletMutation{ID: got[11].ID, State: 0}, insert("y"))
	require.Equal(t, after.CompactedBatches, j.WalletSQLStats().CompactedBatches)
	s, err := j.WalletQueueSnapshot(ctx)
	require.NoError(t, err)
	require.EqualValues(t, 1, s.CacheOnly)
	require.Positive(t, s.Pending)
	require.Equal(t, s.Pending+s.CacheOnly, s.Due)
	require.Positive(t, s.OldestMS)
	require.Zero(t, s.Blocked)
	// Failed writes cannot expose the newly allocated IDs or remove old ones.
	rollback, err := j.PersistWalletBatch(ctx, []service.WalletMutation{ack(got[13].ID), insert("aborted"), {ID: got[15].ID, State: 99}, insert("aborted2")})
	require.Error(t, err)
	require.Nil(t, rollback)
	var count int
	require.NoError(t, r.db.QueryRowContext(ctx, "SELECT count(*) FROM billing_wallet_journal WHERE request_id IN ('aborted','aborted2')").Scan(&count))
	require.Zero(t, count)
	require.True(t, persist(ack(got[13].ID))[0].Changed)

	replays := make([]*service.WalletReplay, 32)
	for i := range replays {
		c := makeCall(fmt.Sprintf("replay-%d", i))
		replays[i] = &service.WalletReplay{Event: &service.UsageBillingEvent{Version: 1, Command: *c.cmd, Usage: *c.usage}}
	}
	j.ApplyWalletReplays(ctx, replays)
	require.EqualValues(t, 1, j.WalletSQLStats().ReceiptBatches)
	require.EqualValues(t, 32, j.WalletSQLStats().ReceiptCalls)
	for _, x := range replays {
		require.NoError(t, x.Err)
		require.NotNil(t, x.Receipt)
		require.True(t, x.Receipt.Settled && x.Receipt.Result.Applied)
	}
	// Lost ACK, then a new page containing both old and new receipts.
	_, err = r.db.ExecContext(ctx, `CREATE TABLE replay_writes(n int);
       CREATE FUNCTION note_replay_write() RETURNS trigger LANGUAGE plpgsql AS $$
       BEGIN INSERT INTO replay_writes VALUES(1); RETURN NULL; END $$;
       CREATE TRIGGER replay_statement AFTER INSERT ON usage_logs FOR EACH STATEMENT EXECUTE FUNCTION note_replay_write()`)
	require.NoError(t, err)
	for i := 1; i <= 2; i++ {
		c := makeCall(fmt.Sprintf("replay-new-%d", i))
		replays[i] = &service.WalletReplay{Event: &service.UsageBillingEvent{Version: 1, Command: *c.cmd, Usage: *c.usage}}
	}
	j.ApplyWalletReplays(ctx, replays[:4])
	for i, x := range replays[:4] {
		require.NoError(t, x.Err)
		require.NotNil(t, x.Receipt)
		require.Equal(t, i == 1 || i == 2, x.Receipt.Result.Applied)
	}
	require.NoError(t, r.db.QueryRowContext(ctx, "SELECT count(*) FROM replay_writes").Scan(&count))
	require.Equal(t, 1, count, "the fresh run must not fan out into one transaction per call")
	require.EqualValues(t, 1, j.WalletSQLStats().ReceiptFallbacks)
	batch, err := r.FlushBalanceSettlements(ctx)
	require.NoError(t, err)
	require.Equal(t, 34, batch.Selected)
	var ok bool
	require.NoError(t, r.db.QueryRowContext(ctx, `SELECT balance=100-34*0.00007813 AND
       (SELECT count(*)=34 AND bool_and(wallet_debit=0.00007813) FROM usage_billing_quotes) AND
       (SELECT count(*)=34 FROM usage_logs) AND (SELECT count(*)=34 FROM usage_billing_dedup)
       FROM users WHERE id=$1`, replays[0].Event.Command.UserID).Scan(&ok))
	require.True(t, ok)
}
