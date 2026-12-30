package config

import (
	"os"
	"path/filepath"
	"testing"
)

func TestLoadDefaultsAndRejectUnsafeConfig(t *testing.T) {
	p := filepath.Join(t.TempDir(), "config.json")
	os.WriteFile(p, []byte(`{"telegram":{"api_id":1,"api_hash":"example","bot_token":"1:example","history_channel_id":-1001,"required_channel_id":-1002,"join_url":"https://t.me/example","owner_ids":[1]},"storage":{"work_dir":"/opt/test/work","database":"/opt/test/db","session":"/opt/test/session"}}`), 0600)
	c, e := Load(p)
	if e != nil {
		t.Fatal(e)
	}
	if c.Runtime.Workers != 2 || c.Runtime.StatusIntervalSeconds != 10 {
		t.Fatal(c)
	}
	c.Telegram.OwnerIDs = nil
	if c.Validate() == nil {
		t.Fatal("ownerless config accepted")
	}
}
func TestMembershipChannelMustBeConfigured(t *testing.T) {
	c := Default()
	c.Telegram = Telegram{APIID: 1, APIHash: "h", BotToken: "1:t", HistoryChannelID: -100, RequiredChannelID: -200, JoinURL: "https://t.me/join", OwnerIDs: []int64{1}}
	c.Storage = Storage{WorkDir: "/opt/a/work", Database: "/opt/a/db", Session: "/opt/a/session"}
	if e := c.Validate(); e != nil {
		t.Fatal(e)
	}
	c.Telegram.JoinURL = ""
	if c.Validate() == nil {
		t.Fatal("missing join URL accepted")
	}
}
func TestValidateRejectsUnsafeChannelAndCompressionConfig(t *testing.T) {
	c := Default()
	c.Telegram = Telegram{APIID: 1, APIHash: "h", BotToken: "1:t", HistoryChannelID: -100, RequiredChannelID: -100, JoinURL: "https://t.me/join", OwnerIDs: []int64{1}}
	c.Storage = Storage{WorkDir: "/opt/a/work", Database: "/opt/a/db", Session: "/opt/a/session"}
	if c.Validate() == nil {
		t.Fatal("same channels accepted")
	}
	c.Telegram.RequiredChannelID = -200
	c.Telegram.JoinURL = "not-a-url"
	if c.Validate() == nil {
		t.Fatal("invalid join URL accepted")
	}
	c.Telegram.JoinURL = "https://t.me/join"
	c.Limits.MaxCompressionRatio = 0
	if c.Validate() == nil {
		t.Fatal("non-positive compression ratio accepted")
	}
}
