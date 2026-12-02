package mariadb

import (
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"net"
	"regexp"
	"strconv"
	"strings"

	"github.com/lucasrochagit/changezilla/store"
)

// Config tells the consumer which database to read from and how to behave.
// Tables are not here: they come from the routes registered with On.
type Config struct {
	// Host is the MariaDB address: an IP, a host name or an IPv6 address
	// (without brackets). If empty, DefaultHost (127.0.0.1) is used.
	Host string

	// Port is the MariaDB port. If zero, DefaultPort (3306) is used.
	Port uint16

	// User and Password are the credentials. The user needs the
	// REPLICATION SLAVE and BINLOG MONITOR privileges, and SELECT on the
	// captured tables. User is required; Password may be empty if the user
	// has no password.
	User     string
	Password string

	// ServerID identifies this consumer to the server, as if it were a
	// replica. It must differ from the server's server_id and from every
	// other replica or consumer connected to it.
	//
	// If zero, a random number between RandomServerIDMin and
	// RandomServerIDMax is drawn when the consumer is created. Set a fixed
	// number (for example in the 1001 to 1999 range) when running the same
	// consumer twice by mistake must not go unnoticed: with a fixed number
	// the server drops one of the connections, with random numbers both run
	// and every event is processed twice.
	ServerID uint32

	// Name identifies this consumer, e.g. "customers". It names the default
	// position file, "changezilla-position-<Name>.json", so it is required
	// when PositionStore is nil. It accepts letters, digits, _ and -.
	Name string

	// PositionStore keeps track of how far the binlog has been processed. If
	// nil, a local file in the process's working directory is used,
	// "changezilla-position-<Name>.json". In a container, mount a volume for
	// that file or set another store.
	PositionStore store.PositionStore

	// StartFromCurrent only matters when there is no saved position: instead
	// of failing with ErrNoPosition, the consumer starts from the current
	// moment. Turn it on for the first run only; leaving it on hides a lost
	// position.
	StartFromCurrent bool

	// Logger receives the consumer's logs. If nil, slog.Default() is used.
	// Any logging library with a slog.Handler adapter (zap, zerolog...) can
	// be plugged in through slog.New(adapter).
	Logger *slog.Logger
}

// Values used when Host and Port are not set.
const (
	DefaultHost = "127.0.0.1"
	DefaultPort = 3306
)

// Range of the random ServerID drawn when Config.ServerID is zero. Six-digit
// numbers stay readable in logs, are far from the small numbers servers and
// replicas use and from the 1001 to 1999 range suggested for fixed IDs, and
// leave 900,000 options, so two random consumers rarely collide.
const (
	RandomServerIDMin uint32 = 100_000
	RandomServerIDMax uint32 = 999_999
)

// ErrInvalidConfig is returned (wrapped) when the config has problems.
// Check it with errors.Is(err, mariadb.ErrInvalidConfig).
var ErrInvalidConfig = errors.New("invalid config")

// validate checks the config and returns every problem at once, so the user
// can fix them all in a single round.
func (c Config) validate() error {
	var errs []error
	if c.User == "" {
		errs = append(errs, errors.New("User is required"))
	}
	switch {
	case c.Name != "" && !consumerName.MatchString(c.Name):
		errs = append(errs, fmt.Errorf("Name %q: use letters, digits, _ and -", c.Name))
	case c.Name == "" && c.PositionStore == nil:
		errs = append(errs, errors.New("Name is required when PositionStore is not set: it names the default position file"))
	}
	if len(errs) > 0 {
		return fmt.Errorf("%w: %w", ErrInvalidConfig, errors.Join(errs...))
	}
	return nil
}

// withDefaults returns a copy of the config with the default values filled
// in. It does not change the caller's Config.
func (c Config) withDefaults() Config {
	if c.Host == "" {
		c.Host = DefaultHost
	}
	if c.Port == 0 {
		c.Port = DefaultPort
	}
	if c.ServerID == 0 {
		c.ServerID = randomServerID()
	}
	if c.PositionStore == nil {
		c.PositionStore = store.NewFile(defaultPositionFile(c.Name))
	}
	if c.Logger == nil {
		c.Logger = slog.Default()
	}
	return c
}

// consumerName accepts what is safe in a file name on any system: letters,
// digits, _ and -.
var consumerName = regexp.MustCompile(`^[A-Za-z0-9_-]+$`)

// defaultPositionFile is the file used when Config.PositionStore is nil. The
// consumer's Name keeps two consumers in the same directory from sharing a
// file. The ServerID cannot do that: a random one changes on every start.
func defaultPositionFile(name string) string {
	return fmt.Sprintf("changezilla-position-%s.json", name)
}

// randomServerID draws a number between RandomServerIDMin and
// RandomServerIDMax, both inclusive.
func randomServerID() uint32 {
	return RandomServerIDMin + rand.Uint32N(RandomServerIDMax-RandomServerIDMin+1)
}

// addr joins host and port in the format the connection expects
// ("host:port"). JoinHostPort adds brackets to IPv6: "::1" becomes
// "[::1]:3306".
func (c Config) addr() string {
	return net.JoinHostPort(c.Host, strconv.Itoa(int(c.Port)))
}

// identifierPart accepts letters, digits, _, $ and the * wildcard. Names with
// other characters (possible in MariaDB only between backticks) are not
// supported.
var identifierPart = regexp.MustCompile(`^[A-Za-z0-9_$*]+$`)

// compileTable turns a "schema.table" name into an anchored regular
// expression that matches the full table name and nothing else.
//
//	"shop.customers" -> ^shop\.customers$
//	"shop.*"         -> ^shop\..*$
//	"shop.order*"    -> ^shop\.order.*$
//
// The same expression has two uses: telling go-mysql which tables to capture,
// and deciding, for each event, which routes to call.
func compileTable(name string) (*regexp.Regexp, error) {
	schema, table, ok := strings.Cut(name, ".")
	if !ok || !identifierPart.MatchString(schema) || !identifierPart.MatchString(table) {
		return nil, fmt.Errorf(`table %q: use the "schema.table" format, with letters, digits, _, $ and the * wildcard`, name)
	}
	return regexp.Compile("^" + wildcard(schema) + `\.` + wildcard(table) + "$")
}

// wildcard escapes the special characters of a name and turns * into ".*"
// ("any sequence of characters").
func wildcard(s string) string {
	return strings.ReplaceAll(regexp.QuoteMeta(s), `\*`, ".*")
}
