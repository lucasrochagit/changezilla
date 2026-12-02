package mariadb

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"regexp"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/go-mysql-org/go-mysql/canal"
	"github.com/go-mysql-org/go-mysql/mysql"

	"github.com/lucasrochagit/changezilla/store"
)

var (
	// ErrNoPosition: the PositionStore has no saved position and
	// StartFromCurrent is off. The error message says what to do.
	ErrNoPosition = errors.New("no saved position")

	// ErrAlreadyRunning: Run or CatchUp was called while the same consumer
	// was already running.
	ErrAlreadyRunning = errors.New("the consumer is already running")
)

// Consumer reads the binlog and delivers events to the routes registered
// with On.
type Consumer struct {
	cfg            Config
	defaultStore   bool // PositionStore was not set: the default file is used
	randomServerID bool // ServerID was not set: a random one was drawn

	mu        sync.Mutex // protects routes and routeErrs
	routes    []route
	routeErrs []error

	running atomic.Bool
}

// New checks the config and creates the consumer. It does not connect to
// the database yet. If Config.ServerID is zero, the random ServerID is drawn
// here and kept for the life of the consumer.
func New(cfg Config) (*Consumer, error) {
	if err := cfg.validate(); err != nil {
		return nil, err
	}
	return &Consumer{
		cfg:            cfg.withDefaults(),
		defaultStore:   cfg.PositionStore == nil,
		randomServerID: cfg.ServerID == 0,
	}, nil
}

// Run reads the binlog in real time, until ctx is cancelled or an error
// happens. Cancelling ctx is not an error: Run returns nil.
func (c *Consumer) Run(ctx context.Context) error {
	return c.run(ctx, false)
}

// CatchUp reads everything that happened since the last saved position up
// to the moment of the call, saving the position after each transaction, and
// returns. If there is nothing new, it returns right away. Transactions that
// arrive while it reads may also be delivered.
//
// If ctx is cancelled before the end, it returns the context's error: the
// round was incomplete, and the next call continues from the last saved
// position.
func (c *Consumer) CatchUp(ctx context.Context) error {
	return c.run(ctx, true)
}

func (c *Consumer) run(ctx context.Context, catchUp bool) error {
	if !c.running.CompareAndSwap(false, true) {
		return ErrAlreadyRunning
	}
	defer c.running.Store(false)

	routes, err := c.checkedRoutes()
	if err != nil {
		return err
	}
	log := c.cfg.Logger
	log.Info("starting", "addr", c.cfg.addr(), "server_id", c.cfg.ServerID, "server_id_random", c.randomServerID)
	if c.defaultStore {
		log.Warn("using local file for the position; in a container, mount a volume or set PositionStore",
			"file", defaultPositionFile(c.cfg.Name))
	}

	// Connect: go-mysql already checks that the binlog is in ROW format.
	cn, err := canal.NewCanal(c.canalConfig(routes))
	if err != nil {
		return fmt.Errorf("connect to %s: %w", c.cfg.addr(), err)
	}
	defer cn.Close()

	// go-mysql does not check binlog_row_image on MariaDB (see docs/design.md).
	rowImage, err := serverVariable(cn, "binlog_row_image")
	if err != nil {
		return err
	}
	if err := rowImageError(rowImage); err != nil {
		return err
	}

	tr := newTranslator(ctx, routes, c.cfg.PositionStore, log)
	tr.stop = cn.Close
	cn.SetEventHandler(tr)

	var target mysql.GTIDSet
	if catchUp {
		if target, err = cn.GetMasterGTIDSet(); err != nil {
			return fmt.Errorf("read the server's current GTID: %w", err)
		}
		tr.target = target
	}

	start, from, err := c.startPoint(ctx, cn)
	if err != nil {
		return err
	}
	if catchUp {
		if from == nil {
			return errors.New("CatchUp needs a position with a GTID; the saved position only has a file and offset")
		}
		if target == nil || target.String() == "" || from.Contain(target) {
			log.Info("catch up: nothing new since the last position", "gtid", from.String())
			return nil
		}
		log.Info("catch up: reading up to the stop point", "from", from.String(), "target", target.String())
	}

	// When ctx is cancelled, close the connection; reading ends on its own.
	stop := context.AfterFunc(ctx, cn.Close)
	defer stop()

	err = start()
	if failure := tr.failure(); failure != nil {
		return failure
	}
	if catchUp {
		switch {
		case tr.targetReached():
			log.Info("catch up: stop point reached", "target", target.String())
			return nil
		case ctx.Err() != nil:
			return ctx.Err()
		case err != nil:
			return err
		default:
			return errors.New("reading ended before the stop point")
		}
	}
	if ctx.Err() != nil {
		return nil // stop requested by the caller
	}
	return err
}

// serverVariable reads a global variable from the server. It returns "" if
// the server does not report it.
func serverVariable(cn *canal.Canal, name string) (string, error) {
	res, err := cn.Execute("SHOW GLOBAL VARIABLES LIKE '" + name + "'") // name is a constant of this package
	if err != nil {
		return "", fmt.Errorf("read %s: %w", name, err)
	}
	if res.RowNumber() == 0 {
		return "", nil
	}
	return res.GetString(0, 1)
}

// rowImageError returns nil when binlog_row_image is FULL and an explanatory
// error otherwise. With MINIMAL, NOBLOB or FULL_NODUP, rows arrive with
// columns missing, and a missing column cannot be told apart from a real
// NULL.
func rowImageError(value string) error {
	if strings.EqualFold(value, "FULL") {
		return nil
	}
	if value == "" {
		value = "not reported by the server"
	}
	return fmt.Errorf("binlog_row_image is %s; changezilla requires FULL: with any other value rows arrive with columns missing (set binlog_row_image=FULL on the server)", value)
}

// binlogSource is the piece of go-mysql that startPoint uses. Being an
// interface lets the choice of starting point be tested without a real
// database.
type binlogSource interface {
	StartFromGTID(mysql.GTIDSet) error
	RunFrom(mysql.Position) error
	GetMasterGTIDSet() (mysql.GTIDSet, error)
	GetMasterPos() (mysql.Position, error)
}

// startPoint decides where to read from, in this order:
//
//  1. saved GTID;
//  2. saved file and offset (fallback, when there is no GTID);
//  3. no position and StartFromCurrent: the current moment, saved right away;
//  4. no position and no StartFromCurrent: ErrNoPosition.
//
// It returns the function that starts reading (and only returns when reading
// ends) and the GTID set it starts from (nil when starting from a file and
// offset).
func (c *Consumer) startPoint(ctx context.Context, src binlogSource) (func() error, mysql.GTIDSet, error) {
	log := c.cfg.Logger
	saved, ok, err := c.cfg.PositionStore.Load(ctx)
	if err != nil {
		return nil, nil, fmt.Errorf("read the saved position: %w", err)
	}

	switch {
	case ok && saved.GTID != "":
		set, err := mysql.ParseMariadbGTIDSet(saved.GTID)
		if err != nil {
			return nil, nil, fmt.Errorf("saved GTID %q is invalid: %w", saved.GTID, err)
		}
		log.Info("resuming from the saved GTID", "gtid", saved.GTID)
		return func() error { return src.StartFromGTID(set) }, set, nil

	case ok:
		pos := mysql.Position{Name: saved.File, Pos: saved.Pos}
		log.Info("resuming from the saved position", "file", pos.Name, "pos", pos.Pos)
		return func() error { return src.RunFrom(pos) }, nil, nil

	case !c.cfg.StartFromCurrent:
		return nil, nil, fmt.Errorf("%w in %s: if this is the first run, turn on StartFromCurrent to start from the current moment; "+
			"if a position should exist, check the store first, because starting from the current moment skips everything that happened since the last read",
			ErrNoPosition, describeStore(c.cfg.PositionStore))
	}

	// StartFromCurrent: start from the server's current GTID and save that
	// point right away, so a crash before the first event does not lose the
	// beginning.
	set, err := src.GetMasterGTIDSet()
	if err != nil {
		return nil, nil, fmt.Errorf("read the server's current GTID: %w", err)
	}
	if set != nil && set.String() != "" {
		if err := c.cfg.PositionStore.Save(ctx, store.Position{GTID: set.String()}); err != nil {
			return nil, nil, fmt.Errorf("save the initial position: %w", err)
		}
		log.Warn("no saved position; StartFromCurrent is on: starting from the current moment", "gtid", set.String())
		return func() error { return src.StartFromGTID(set) }, set, nil
	}

	// Server with no transactions yet: there is no GTID, use file and offset.
	pos, err := src.GetMasterPos()
	if err != nil {
		return nil, nil, fmt.Errorf("read the server's current position: %w", err)
	}
	if err := c.cfg.PositionStore.Save(ctx, store.Position{File: pos.Name, Pos: pos.Pos}); err != nil {
		return nil, nil, fmt.Errorf("save the initial position: %w", err)
	}
	log.Warn("no saved position; StartFromCurrent is on: starting from the current moment", "file", pos.Name, "pos", pos.Pos)
	return func() error { return src.RunFrom(pos) }, nil, nil
}

// describeStore says, for error messages, where the position should be.
func describeStore(s store.PositionStore) string {
	if f, ok := s.(*store.File); ok {
		return f.Path()
	}
	if st, ok := s.(fmt.Stringer); ok {
		return st.String()
	}
	return fmt.Sprintf("%T", s)
}

// canalConfig translates the library's Config into go-mysql's config.
func (c *Consumer) canalConfig(routes []route) *canal.Config {
	cc := canal.NewDefaultConfig()
	cc.Addr = c.cfg.addr()
	cc.User = c.cfg.User
	cc.Password = c.cfg.Password
	cc.Flavor = mysql.MariaDBFlavor
	cc.ServerID = c.cfg.ServerID
	cc.IncludeTableRegex = tablePatterns(routes)

	// No initial load (mysqldump): only changes from the starting point on.
	cc.Dump.ExecutionPath = ""
	// DATETIME and TIMESTAMP as time.Time.
	cc.ParseTime = true
	// MariaDB 11.4+ sends some events with position 0; this makes go-mysql
	// work out the right position.
	cc.FillZeroLogPos = true
	cc.Logger = canalLogger(c.cfg.Logger)
	return cc
}

// canalLogger: go-mysql logs every connection detail as info. To keep users'
// logs clean, only warnings and errors pass, unless the Logger is at debug.
func canalLogger(base *slog.Logger) *slog.Logger {
	min := slog.LevelWarn
	if base.Enabled(context.Background(), slog.LevelDebug) {
		min = slog.LevelDebug
	}
	return slog.New(minLevel{Handler: base.Handler(), min: min}).With("component", "go-mysql")
}

// minLevel is a slog.Handler that drops messages below a level.
type minLevel struct {
	slog.Handler
	min slog.Level
}

func (h minLevel) Enabled(ctx context.Context, l slog.Level) bool {
	return l >= h.min && h.Handler.Enabled(ctx, l)
}

// Handle downgrades to debug the parse error for writes to system tables
// (the mysql schema). The common case is the RDS for MariaDB heartbeat,
// "SET STATEMENT max_statement_time=60 FOR INSERT INTO mysql.rds_heartbeat2
// ...": go-mysql's parser does not understand SET STATEMENT, logs an error
// and skips the event on every heartbeat. Skipping is harmless: go-mysql
// only uses QueryEvents to detect DDL, and a write to the mysql schema is not
// DDL on a captured table. Other parse errors stay errors, because a skipped
// DDL leaves the cached schema out of date.
func (h minLevel) Handle(ctx context.Context, r slog.Record) error {
	if r.Level >= slog.LevelError && r.Message == canalParseErrorMsg && writesSystemSchema(r) {
		if !h.Enabled(ctx, slog.LevelDebug) {
			return nil
		}
		r.Level = slog.LevelDebug
	}
	return h.Handler.Handle(ctx, r)
}

// canalParseErrorMsg is the message go-mysql logs when it cannot parse a
// QueryEvent's query (canal/sync.go).
const canalParseErrorMsg = "error parsing query, will skip this event"

// systemSchemaWrite matches INSERT, REPLACE, UPDATE and DELETE whose target is
// a table in the mysql schema, with or without backticks.
var systemSchemaWrite = regexp.MustCompile("(?i)\\b(?:INSERT(?:\\s+(?:LOW_PRIORITY|DELAYED|HIGH_PRIORITY|IGNORE))*(?:\\s+INTO)?|REPLACE(?:\\s+(?:LOW_PRIORITY|DELAYED))*(?:\\s+INTO)?|UPDATE(?:\\s+(?:LOW_PRIORITY|IGNORE))*|DELETE(?:\\s+(?:LOW_PRIORITY|QUICK|IGNORE))*\\s+FROM)\\s+`?mysql`?\\s*\\.")

// writesSystemSchema reports whether the record's "query" attribute is a
// write to a table in the mysql schema.
func writesSystemSchema(r slog.Record) bool {
	found := false
	r.Attrs(func(a slog.Attr) bool {
		if a.Key == "query" {
			found = systemSchemaWrite.MatchString(a.Value.String())
			return false
		}
		return true
	})
	return found
}

func (h minLevel) WithAttrs(attrs []slog.Attr) slog.Handler {
	return minLevel{Handler: h.Handler.WithAttrs(attrs), min: h.min}
}

func (h minLevel) WithGroup(name string) slog.Handler {
	return minLevel{Handler: h.Handler.WithGroup(name), min: h.min}
}
