package mariadb

import (
	"errors"
	"log/slog"
	"strings"
	"testing"

	"github.com/lucasrochagit/changezilla/store"
)

func validConfig() Config {
	return Config{User: "cdc", Password: "secret", ServerID: 1001, Name: "customers"}
}

func TestValidate(t *testing.T) {
	tests := []struct {
		name    string
		change  func(c *Config)
		wantErr []string // pieces the error message must contain
	}{
		{name: "valid", change: func(*Config) {}},
		{name: "empty password is allowed", change: func(c *Config) { c.Password = "" }},
		{name: "host and port are optional", change: func(c *Config) { c.Host, c.Port = "", 0 }},
		{name: "server id is optional", change: func(c *Config) { c.ServerID = 0 }},
		{name: "name is optional with a PositionStore", change: func(c *Config) { c.Name, c.PositionStore = "", store.NewMemory() }},
		{name: "name with _ and -", change: func(c *Config) { c.Name = "shop_customers-v2" }},
		{name: "missing user", change: func(c *Config) { c.User = "" }, wantErr: []string{"User"}},
		{name: "missing name without PositionStore", change: func(c *Config) { c.Name = "" }, wantErr: []string{"Name"}},
		{name: "name with a slash", change: func(c *Config) { c.Name = "../customers" }, wantErr: []string{"Name"}},
		{name: "name with a space", change: func(c *Config) { c.Name = "shop customers" }, wantErr: []string{"Name"}},
		{
			name:    "all problems at once",
			change:  func(c *Config) { *c = Config{} },
			wantErr: []string{"User", "Name"},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := validConfig()
			tt.change(&c)
			err := c.validate()
			if len(tt.wantErr) == 0 {
				if err != nil {
					t.Fatalf("unexpected error: %v", err)
				}
				return
			}
			if !errors.Is(err, ErrInvalidConfig) {
				t.Fatalf("err = %v, want ErrInvalidConfig", err)
			}
			for _, want := range tt.wantErr {
				if !strings.Contains(err.Error(), want) {
					t.Errorf("error %q does not mention %q", err, want)
				}
			}
		})
	}
}

func TestWithDefaults(t *testing.T) {
	c := Config{User: "cdc", Name: "customers"}
	got := c.withDefaults()
	if got.Host != "127.0.0.1" || got.Port != 3306 || got.Logger == nil {
		t.Errorf("defaults = host %q, port %d, logger %v", got.Host, got.Port, got.Logger)
	}
	if fs, ok := got.PositionStore.(*store.File); !ok || fs.Path() != "changezilla-position-customers.json" {
		t.Errorf("default PositionStore = %#v, want File changezilla-position-customers.json", got.PositionStore)
	}
	if got.ServerID < RandomServerIDMin {
		t.Errorf("random ServerID = %d, want >= %d", got.ServerID, RandomServerIDMin)
	}
	if c.Host != "" || c.Port != 0 || c.ServerID != 0 || c.Logger != nil || c.PositionStore != nil {
		t.Error("withDefaults changed the caller's Config")
	}

	custom := slog.New(slog.DiscardHandler)
	mem := store.NewMemory()
	c.Host, c.Port, c.ServerID, c.Logger, c.PositionStore = "db.internal", 3307, 1001, custom, mem
	got = c.withDefaults()
	if got.Host != "db.internal" || got.Port != 3307 || got.ServerID != 1001 || got.Logger != custom || got.PositionStore != mem {
		t.Errorf("set values were replaced: %+v", got)
	}
}

func TestRandomServerID(t *testing.T) {
	seen := map[uint32]bool{}
	for range 1000 {
		id := randomServerID()
		if id < RandomServerIDMin || id > RandomServerIDMax {
			t.Fatalf("randomServerID() = %d, out of [%d, %d]", id, RandomServerIDMin, RandomServerIDMax)
		}
		seen[id] = true
	}
	// With 900,000 options, 1000 draws repeat less than once on average.
	// A few repeats are possible; many repeats mean the draw is broken.
	if len(seen) < 990 {
		t.Errorf("only %d distinct values in 1000 draws", len(seen))
	}
}

func TestAddr(t *testing.T) {
	tests := []struct {
		host string
		port uint16
		want string
	}{
		{"", 0, "127.0.0.1:3306"},
		{"db.internal", 0, "db.internal:3306"},
		{"", 3307, "127.0.0.1:3307"},
		{"::1", 3306, "[::1]:3306"}, // IPv6 gets brackets
	}
	for _, tt := range tests {
		c := Config{Host: tt.host, Port: tt.port}.withDefaults()
		if got := c.addr(); got != tt.want {
			t.Errorf("addr(%q, %d) = %q, want %q", tt.host, tt.port, got, tt.want)
		}
	}
}

func TestCompileTable(t *testing.T) {
	tests := []struct {
		pattern string
		match   []string
		noMatch []string
	}{
		{
			pattern: "shop.customers",
			match:   []string{"shop.customers"},
			// without anchors and escaping, "shop.customers" would match all of these
			noMatch: []string{"shop.customers_old", "myshop.customers", "shop.orders", "shopXcustomers"},
		},
		{
			pattern: "shop.*",
			match:   []string{"shop.customers", "shop.orders"},
			noMatch: []string{"crm.customers", "shopping.customers"},
		},
		{
			pattern: "shop.order*",
			match:   []string{"shop.orders", "shop.order_items", "shop.order"},
			noMatch: []string{"shop.customers"},
		},
		{
			pattern: "*.customers",
			match:   []string{"shop.customers", "crm.customers"},
			noMatch: []string{"shop.orders"},
		},
		{
			pattern: "app$1.t_2",
			match:   []string{"app$1.t_2"},
			noMatch: []string{"app1.t_2"}, // $ is literal, not "end of text"
		},
	}
	for _, tt := range tests {
		t.Run(tt.pattern, func(t *testing.T) {
			re, err := compileTable(tt.pattern)
			if err != nil {
				t.Fatal(err)
			}
			for _, name := range tt.match {
				if !re.MatchString(name) {
					t.Errorf("%s should match %s", re, name)
				}
			}
			for _, name := range tt.noMatch {
				if re.MatchString(name) {
					t.Errorf("%s should not match %s", re, name)
				}
			}
		})
	}
}

func TestCompileTableInvalid(t *testing.T) {
	for _, name := range []string{
		"",
		"customers",                   // no schema
		"shop.",                       // no table
		".customers",                  // no schema
		"shop.customers.old",          // extra dot
		`^shop\.(customers|orders)$`,  // a regex instead of a name
		"shop.customers;DROP TABLE x", // characters outside the allowed set
		"shop.order items",            // space
	} {
		if _, err := compileTable(name); err == nil {
			t.Errorf("compileTable(%q) should fail", name)
		}
	}
}
