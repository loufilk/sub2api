package repository

import (
	"context"
	"database/sql"

	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/lib/pq"
)

// Coalesce only when the extra lookup saves at least one round trip. A mutation
// addresses a journal generation by ID, whereas an insert addresses a logical
// request. Compare the two namespaces inside the intake transaction before
// moving an operation. Ticket IDs and their request keys are immutable.
func compactWalletWrites(ctx context.Context, tx *sql.Tx, ops []service.WalletMutation) (ordered []service.WalletMutation, positions []int, err error) {
	runs := 1
	for i := 1; i < len(ops); i++ {
		if (ops[i-1].Insert == nil) != (ops[i].Insert == nil) {
			runs++
		}
	}
	if runs < 4 {
		return ops, nil, nil
	}
	keys := make(map[walletKey]struct{})
	var ids pq.Int64Array
	for _, op := range ops {
		if t := op.Insert; t != nil {
			key := walletKey{RequestID: t.RequestID, APIKeyID: t.APIKeyID}
			if _, exists := keys[key]; exists {
				return ops, nil, nil
			}
			keys[key] = struct{}{}
		} else {
			ids = append(ids, op.ID)
		}
	}

	// A missing ID might even name a future generation. A repeated ID can
	// encode multiple transitions. Both fall back to the original order.
	rows, err := tx.QueryContext(ctx, "SELECT request_id, api_key_id FROM billing_wallet_journal WHERE id=ANY($1::bigint[])", ids)
	if err != nil {
		return nil, nil, err
	}
	defer rows.Close()
	seen := 0
	overlap := false
	for rows.Next() {
		var k walletKey
		if err := rows.Scan(&k.RequestID, &k.APIKeyID); err != nil {
			return nil, nil, err
		}
		if _, ok := keys[k]; ok {
			overlap = true
		}
		seen++
	}
	if err := rows.Err(); err != nil {
		return nil, nil, err
	}
	if overlap || seen != len(ids) {
		return ops, nil, nil
	}
	ordered = make([]service.WalletMutation, len(ops))
	positions = make([]int, len(ops))
	insert, change := 0, len(keys)
	for i, op := range ops {
		if op.Insert != nil {
			ordered[insert], positions[insert] = op, i
			insert++
		} else {
			ordered[change], positions[change] = op, i
			change++
		}
	}
	return ordered, positions, nil
}
