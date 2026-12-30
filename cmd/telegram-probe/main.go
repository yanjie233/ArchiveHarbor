package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"os"
	"strings"
	"time"

	"github.com/yanjie233/ArchiveHarbor/internal/telegram"
)

type fileConfig struct {
	Telegram struct {
		APIID             int32  `json:"api_id"`
		APIHash           string `json:"api_hash"`
		BotToken          string `json:"bot_token"`
		HistoryChannelID  int64  `json:"history_channel_id"`
		RequiredChannelID int64  `json:"required_channel_id"`
	} `json:"telegram"`
}

func main() {
	log.SetFlags(log.LstdFlags | log.Lmicroseconds)
	f, err := os.Open("/etc/archiveharbor/config.json")
	if err != nil {
		log.Fatal(err)
	}
	var cfg fileConfig
	if err = json.NewDecoder(f).Decode(&cfg); err != nil {
		log.Fatal(err)
	}
	_ = f.Close()
	bot, err := telegram.New(telegram.Config{APIID: cfg.Telegram.APIID, APIHash: cfg.Telegram.APIHash, BotToken: cfg.Telegram.BotToken, ChannelID: cfg.Telegram.HistoryChannelID, RequiredChannelID: cfg.Telegram.RequiredChannelID, SessionPath: "/var/lib/archiveharbor/e2e-probe.session"})
	if err != nil {
		log.Fatal(err)
	}
	defer bot.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Minute)
	defer cancel()
	err = bot.Start(ctx, telegram.Handlers{Message: func(ctx context.Context, in telegram.Inbound) {
		if in.SenderID != 8095391868 {
			return
		}
		log.Printf("PROBE_RECEIVED id=%d sender=%d chat=%d text=%q", in.MessageID, in.SenderID, in.ChatID, in.Text)
		if strings.TrimSpace(strings.SplitN(in.Text, "@", 2)[0]) != "/start" {
			return
		}
		member, memberErr := bot.IsMember(ctx, cfg.Telegram.RequiredChannelID, in.SenderID)
		log.Printf("PROBE_MEMBERSHIP member=%t error=%v", member, memberErr)
		id, sendErr := bot.SendText(ctx, in.ChatID, fmt.Sprintf("ArchiveHarbor probe: received; member=%t; membership_error=%v", member, memberErr), nil)
		log.Printf("PROBE_SEND id=%d error=%v", id, sendErr)
	}})
	if err != nil {
		log.Fatal(err)
	}
	log.Print("PROBE_READY")
	<-ctx.Done()
	log.Printf("PROBE_DONE error=%v", ctx.Err())
}
