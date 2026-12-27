package service

import "context"

// Only look ahead after the first candidate missed. This page belongs to
// exactly one ordered load-map pass, never to the request's later retry.
const selectionPageSize = 8

type selectionDetailPage struct {
	end  int
	rows map[int64]*Account
}

func (p *selectionDetailPage) lookup(ctx context.Context, s *OpenAIGatewayService, platform string, order []accountWithLoad, i int) *Account {
	if i == 0 || platform != PlatformOpenAI || s.schedulerSnapshot == nil || s.schedulerSnapshot.localSnapshotReader != nil || ctx.Err() != nil {
		return nil
	}
	if _, ok := s.accountRepo.(SchedulingAccountWithParentReader); !ok {
		return nil
	}
	a := order[i].account
	if !selectionPageEligible(a) {
		return nil
	}
	if i >= p.end {
		p.rows = nil
		p.end = min(i+selectionPageSize, len(order))
		reader, ok := s.schedulerSnapshot.cache.(schedulerAccountBatchReader)
		if !ok {
			return nil
		}
		ids := make([]int64, 0, p.end-i)
		for _, item := range order[i:p.end] {
			if selectionPageEligible(item.account) && accountAllowedByAPIKeyGroup(ctx, item.account) {
				ids = append(ids, item.account.ID)
			}
		}
		if len(ids) < 2 {
			return nil
		}
		// Never fetch speculative cache misses from SQL. Missing or invalid
		// entries use the ordinary single-account reader when reached.
		cached, err := reader.GetAccounts(ctx, ids)
		if err != nil || ctx.Err() != nil {
			return nil
		}
		valid := make(map[int64]*Account, len(ids))
		for _, id := range ids {
			if row := cached[id]; selectionPageEligible(row) && row.ID == id {
				valid[id] = row
			}
		}
		paused, err := s.schedulerSnapshot.markPerformanceAccounts(ctx, valid)
		if err != nil || ctx.Err() != nil {
			return nil
		}
		p.rows = paused
	}
	return p.rows[a.ID]
}

func selectionPageEligible(a *Account) bool {
	return a != nil && a.ID > 0 && a.gatewayProtocolSource == nil && a.IsOpenAIOAuth() && !a.IsShadow()
}
