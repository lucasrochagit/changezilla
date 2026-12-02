package main

import (
	"strings"
	"testing"

	"github.com/lucasrochagit/changezilla/store"
)

func TestLoadConfigDefaults(t *testing.T) {
	t.Setenv("CDC_DB_PASSWORD", "secret")
	c, err := loadConfig()
	if err != nil {
		t.Fatal(err)
	}
	if strings.Join(c.tables, ",") != "app.users,app.user_addresses" {
		t.Errorf("tables = %v", c.tables)
	}
	if c.cdc.User != "cdc" || c.cdc.ServerID != 0 || c.cdc.StartFromCurrent || c.cdc.Host != "" || c.cdc.Port != 0 || c.catchUp {
		t.Errorf("config = %+v catchUp=%v", c.cdc, c.catchUp)
	}
	if fs, ok := c.cdc.PositionStore.(*store.File); !ok || fs.Path() != "data/position.json" {
		t.Errorf("position store = %#v", c.cdc.PositionStore)
	}
}

func TestLoadConfigFromEnv(t *testing.T) {
	t.Setenv("CDC_DB_PASSWORD", "secret")
	t.Setenv("CDC_DB_PORT", "3307")
	t.Setenv("CDC_SERVER_ID", "1001")
	t.Setenv("CDC_TABLES", " app.users , ,shop.* ")
	t.Setenv("CDC_START_FROM_CURRENT", "true")
	t.Setenv("CDC_MODE", "catchup")
	c, err := loadConfig()
	if err != nil {
		t.Fatal(err)
	}
	if c.cdc.Port != 3307 || c.cdc.ServerID != 1001 || !c.cdc.StartFromCurrent || !c.catchUp || strings.Join(c.tables, ",") != "app.users,shop.*" {
		t.Errorf("config = %+v tables %v catchUp=%v", c.cdc, c.tables, c.catchUp)
	}
}

func TestLoadConfigErrors(t *testing.T) {
	t.Setenv("CDC_DB_PASSWORD", "")
	t.Setenv("CDC_DB_PORT", "99999")
	t.Setenv("CDC_START_FROM_CURRENT", "maybe")
	t.Setenv("CDC_MODE", "batch")
	_, err := loadConfig()
	for _, want := range []string{"CDC_DB_PASSWORD", "CDC_DB_PORT", "CDC_START_FROM_CURRENT", "CDC_MODE"} {
		if err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("error should mention %s: %v", want, err)
		}
	}
}
