package repository

import (
	"context"
	"database/sql"
	"sync/atomic"
	"time"

	dbent "github.com/Wei-Shaw/sub2api/ent"
)

type GatewaySQLAdmissionStats struct { Acquisitions, Timeouts, WaitNanos, HoldNanos uint64; MaxConcurrent, InFlight int64 }
var gatewayAdmissionStats struct { acquisitions, timeouts, wait, hold, inFlight, max atomic.Int64 }
type gatewaySQLAdmissionGuard struct { permits chan struct{} }
func gatewayAdmissionLimit(sqlq sqlExecutor) int {
	if db, ok := sqlq.(interface{ Stats() sql.DBStats }); ok { n:=db.Stats().MaxOpenConnections; if n<=0{return 64}; if n==1{return 1}; reserve:=n/4; if reserve<1{reserve=1}; if reserve>32{reserve=32}; if n-reserve<1{return 1}; return n-reserve }; return 64
}
func newGatewaySQLAdmissionGuard(sqlq sqlExecutor) *gatewaySQLAdmissionGuard { return &gatewaySQLAdmissionGuard{permits:make(chan struct{},gatewayAdmissionLimit(sqlq))} }
func (g *gatewaySQLAdmissionGuard) acquire(ctx context.Context) (func(),error) {
	if g==nil{return func(){},nil}; start:=time.Now(); select {case g.permits<-struct{}{}: case <-ctx.Done(): gatewayAdmissionStats.timeouts.Add(1); gatewayAdmissionStats.wait.Add(int64(time.Since(start))); return nil,ctx.Err()}
	w:=time.Since(start); gatewayAdmissionStats.acquisitions.Add(1); gatewayAdmissionStats.wait.Add(int64(w)); n:=gatewayAdmissionStats.inFlight.Add(1); for old:=gatewayAdmissionStats.max.Load(); n>old&&!gatewayAdmissionStats.max.CompareAndSwap(old,n);old=gatewayAdmissionStats.max.Load(){}
	hold:=time.Now(); return func(){gatewayAdmissionStats.hold.Add(int64(time.Since(hold)));gatewayAdmissionStats.inFlight.Add(-1);<-g.permits},nil
}
func SnapshotGatewaySQLAdmissionStats() GatewaySQLAdmissionStats { return GatewaySQLAdmissionStats{uint64(gatewayAdmissionStats.acquisitions.Load()),uint64(gatewayAdmissionStats.timeouts.Load()),uint64(gatewayAdmissionStats.wait.Load()),uint64(gatewayAdmissionStats.hold.Load()),gatewayAdmissionStats.max.Load(),gatewayAdmissionStats.inFlight.Load()} }
func ResetGatewaySQLAdmissionStatsForTest(){gatewayAdmissionStats.acquisitions.Store(0);gatewayAdmissionStats.timeouts.Store(0);gatewayAdmissionStats.wait.Store(0);gatewayAdmissionStats.hold.Store(0);gatewayAdmissionStats.max.Store(0);gatewayAdmissionStats.inFlight.Store(0)}
func admissionNested(ctx context.Context, r *accountRepository) bool { return dbent.TxFromContext(ctx)!=nil || isEntTx(r.sql) }
func isEntTx(q sqlExecutor) bool { _,ok:=q.(*dbent.Tx); return ok }
