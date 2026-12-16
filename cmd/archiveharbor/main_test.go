package main

import (
	"context"
	"encoding/json"
	"github.com/yanjie233/ArchiveHarbor/internal/config"
	"os"
	"path/filepath"
	"testing"
)

func TestInitializeStoreCreatesDurableUsers(t *testing.T) {
	d := t.TempDir()
	c := config.Default()
	c.Telegram = config.Telegram{OwnerIDs: []int64{7}, AllowedUserIDs: []int64{8}}
	c.Storage = config.Storage{WorkDir: filepath.Join(d, "work"), Database: filepath.Join(d, "state", "db.sqlite"), Session: filepath.Join(d, "state", "session")}
	db, s, e := initializeStore(context.Background(), c)
	if e != nil {
		t.Fatal(e)
	}
	defer db.Close()
	for _, uid := range []int64{7, 8} {
		if _, e = s.GetUser(context.Background(), uid); e != nil {
			t.Fatalf("user %d not initialized: %v", uid, e)
		}
	}
}
func TestExampleConfigIsValidJSON(t *testing.T) {
	b, e := os.ReadFile(filepath.Join("..", "..", "config.example.json"))
	if e != nil {
		t.Fatal(e)
	}
	var c config.Config
	if e = json.Unmarshal(b, &c); e != nil {
		t.Fatal(e)
	}
	if c.Runtime.BotTokenEnv != "ARCHIVEHARBOR_BOT_TOKEN" || c.Runtime.APIHashEnv != "ARCHIVEHARBOR_API_HASH" {
		t.Fatal(c.Runtime)
	}
}
