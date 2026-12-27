package repository

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"

	dbent "github.com/Wei-Shaw/sub2api/ent"
	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/lib/pq"
)

// Mark only the individual parameterized read, never the request or the
// entire transaction. Plans do not store arguments, rows or policy decisions.
type routePlanKey struct{}

func routePlanContext(ctx context.Context, reader sqlQueryer) context.Context {
	if _, direct := reader.(*sql.DB); !direct || dbent.TxFromContext(ctx) != nil {
		return ctx
	}
	if _, scoped := service.ObserverGroupIDs(ctx); scoped {
		return ctx
	}
	return context.WithValue(ctx, routePlanKey{}, true)
}

type routePlanConnector struct{ driver.Connector }

// Preserve lib/pq's optional database/sql interfaces, including cancellation,
// session reset, transaction options and connection validation.
type routeBackend interface {
	driver.Conn
	driver.ConnBeginTx
	driver.ConnPrepareContext
	driver.QueryerContext
	driver.ExecerContext
	driver.SessionResetter
	driver.Validator
	driver.Pinger
}

func (c routePlanConnector) Connect(ctx context.Context) (driver.Conn, error) {
	conn, err := c.Connector.Connect(ctx)
	if err != nil {
		return nil, err
	}
	pg, ok := conn.(routeBackend)
	if !ok {
		return conn, nil
	}
	return &routePlanConn{routeBackend: pg}, nil
}

// database/sql serializes access to a physical driver.Conn. PostgreSQL releases
// all its named statements with that session, including on disconnect.
const maxRoutePlans = 12

type routePlanConn struct {
	routeBackend
	plans    map[string]driver.StmtQueryContext
	disabled bool
}

func (c *routePlanConn) QueryContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Rows, error) {
	if c.disabled || len(args) == 0 || len(query) > 8192 || ctx.Value(routePlanKey{}) != true {
		return c.routeBackend.QueryContext(ctx, query, args)
	}
	plan := c.plans[query]
	if plan == nil {
		if len(c.plans) >= maxRoutePlans {
			return c.routeBackend.QueryContext(ctx, query, args)
		}
		stmt, err := c.PrepareContext(ctx, query)
		if err != nil {
			return nil, err
		}
		var ok bool
		if plan, ok = stmt.(driver.StmtQueryContext); !ok {
			if err := stmt.Close(); err != nil {
				return nil, err
			}
			return c.routeBackend.QueryContext(ctx, query, args)
		}
		if c.plans == nil {
			c.plans = make(map[string]driver.StmtQueryContext)
		}
		c.plans[query] = plan
	}
	rows, err := plan.QueryContext(ctx, args)
	if err != nil {
		// Never replay a failed admission read. If a pooler lost session
		// state, subsequent requests on this connection use ordinary queries.
		var pgErr *pq.Error
		if errors.As(err, &pgErr) && (pgErr.Code == "26000" || pgErr.Code == "0A000") {
			c.disabled = true
		}
	}
	return rows, err
}
