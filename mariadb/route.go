package mariadb

import (
	"context"
	"errors"
	"fmt"
	"regexp"
	"slices"

	"github.com/lucasrochagit/changezilla/store"
)

// Handler receives an event. Returning an error stops the consumer without
// saving the position of the current transaction: on the next run it is read
// again.
//
// Handlers are called one at a time, in binlog order. The ctx is the one
// passed to Run or CatchUp, and is cancelled when the consumer stops.
type Handler func(ctx context.Context, e Event) error

// route binds a table and an operation to a handler.
type route struct {
	table   string         // as registered, e.g. "shop.*"
	re      *regexp.Regexp // the same table, already converted (compileTable)
	op      Op
	handler Handler
}

// wants reports whether the route wants the event: same operation (or
// AllOps) and a table that matches the pattern.
func (r route) wants(e Event) bool {
	return r.op.matches(e.Op) && r.re.MatchString(e.Schema+"."+e.Table)
}

// On registers a route: for this table and this operation, call this handler.
//
//	consumer.On("shop.customers", mariadb.Delete, onDeleteCustomer)
//	consumer.On("shop.orders", mariadb.AllOps, onOrder)
//
// table is "schema.table" and accepts the * wildcard ("shop.*",
// "shop.order*"). op is Insert, Update, Delete or AllOps.
//
// An event that matches several routes calls all of them, in registration
// order.
//
// On does not return an error: an invalid route is recorded, and Run or
// CatchUp return every problem together before connecting. Calling On while
// the consumer is running panics, because the route would never receive
// events.
func (c *Consumer) On(table string, op Op, h Handler) {
	if c.running.Load() {
		panic("changezilla: On called while the consumer is running; register routes before Run or CatchUp")
	}
	c.mu.Lock()
	defer c.mu.Unlock()

	re, err := compileTable(table)
	switch {
	case err != nil:
		c.routeErrs = append(c.routeErrs, err)
	case !op.validRoute():
		c.routeErrs = append(c.routeErrs, fmt.Errorf("route %q: invalid operation %v; use Insert, Update, Delete or AllOps", table, op))
	case h == nil:
		c.routeErrs = append(c.routeErrs, fmt.Errorf("route %q (%v): nil handler", table, op))
	default:
		c.routes = append(c.routes, route{table: table, re: re, op: op, handler: h})
	}
}

// checkedRoutes returns a copy of the routes, or every problem found in
// them. It runs at the start of Run and CatchUp, before connecting.
func (c *Consumer) checkedRoutes() ([]route, error) {
	c.mu.Lock()
	defer c.mu.Unlock()

	errs := slices.Clone(c.routeErrs)
	if len(c.routes) == 0 && len(errs) == 0 {
		errs = append(errs, errors.New(`no routes registered: use On, e.g. consumer.On("shop.customers", mariadb.AllOps, handler)`))
	}
	// Loop protection: a store that writes to a table cannot have that table
	// captured, or each Save produces an event that produces another Save.
	if ts, ok := c.cfg.PositionStore.(store.TableStore); ok {
		table := ts.PositionTable()
		for _, r := range c.routes {
			if r.re.MatchString(table) {
				errs = append(errs, fmt.Errorf("route %q captures %s, the table where the position is saved: that would create a cycle", r.table, table))
			}
		}
	}
	if len(errs) > 0 {
		return nil, fmt.Errorf("%w: %w", ErrInvalidConfig, errors.Join(errs...))
	}
	return slices.Clone(c.routes), nil
}

// tablePatterns returns the routes' expressions, without repeats, for
// go-mysql to know which tables to capture.
func tablePatterns(routes []route) []string {
	var patterns []string
	for _, r := range routes {
		if p := r.re.String(); !slices.Contains(patterns, p) {
			patterns = append(patterns, p)
		}
	}
	return patterns
}
