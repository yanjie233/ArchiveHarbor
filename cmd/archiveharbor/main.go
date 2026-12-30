package main

import (
	"context"
	"database/sql"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"path/filepath"
	"syscall"
	"time"

	gogram "github.com/amarnathcjd/gogram/telegram"
	_ "github.com/mattn/go-sqlite3"
	"github.com/yanjie233/ArchiveHarbor/internal/app"
	"github.com/yanjie233/ArchiveHarbor/internal/billing"
	"github.com/yanjie233/ArchiveHarbor/internal/config"
	"github.com/yanjie233/ArchiveHarbor/internal/service"
	"github.com/yanjie233/ArchiveHarbor/internal/telegram"
)

var version = "0.1.5"

func initializeStore(ctx context.Context, c config.Config) (*sql.DB, *billing.Store, error) {
	for _, d := range []string{c.Storage.WorkDir, filepath.Dir(c.Storage.Database), filepath.Dir(c.Storage.Session)} {
		if err := os.MkdirAll(d, 0700); err != nil {
			return nil, nil, err
		}
	}
	db, err := sql.Open("sqlite3", c.Storage.Database+"?_busy_timeout=5000&_journal_mode=WAL&_txlock=immediate")
	if err != nil {
		return nil, nil, err
	}
	db.SetMaxOpenConns(1)
	if err = db.PingContext(ctx); err != nil {
		db.Close()
		return nil, nil, err
	}
	if _, err = db.ExecContext(ctx, "PRAGMA foreign_keys=ON"); err != nil {
		db.Close()
		return nil, nil, err
	}
	limits := billing.Limits{FreeDaily: 10_000_000_000, FreeWeekly: 50_000_000_000, PremiumDaily: 20_000_000_000, PremiumWeekly: 100_000_000_000, FreeQueue: c.Runtime.FreeQueue, PremiumQueue: c.Runtime.PremiumQueue}
	store, err := billing.New(db, limits)
	if err != nil {
		db.Close()
		return nil, nil, err
	}
	for _, uid := range c.Telegram.AllowedUserIDs {
		if err = store.AddUser(ctx, uid, "free"); err != nil {
			db.Close()
			return nil, nil, err
		}
	}
	for _, uid := range c.Telegram.OwnerIDs {
		if err = store.AddUser(ctx, uid, "admin"); err != nil {
			db.Close()
			return nil, nil, err
		}
		if err = store.SetMembership(ctx, uid, "admin", time.Time{}, 0, 0, 0); err != nil {
			db.Close()
			return nil, nil, err
		}
	}
	return db, store, nil
}
func run(ctx context.Context, c config.Config) error {
	db, store, err := initializeStore(ctx, c)
	if err != nil {
		return err
	}
	defer db.Close()
	bot, err := telegram.New(telegram.Config{APIID: c.Telegram.APIID, APIHash: c.Telegram.APIHash, BotToken: c.Telegram.BotToken, ChannelID: c.Telegram.HistoryChannelID, RequiredChannelID: c.Telegram.RequiredChannelID, SessionPath: c.Storage.Session})
	if err != nil {
		return err
	}
	defer bot.Close()
	if err = bot.Check(ctx); err != nil {
		return fmt.Errorf("Telegram preflight: %w", err)
	}
	if err = bot.SetCommands(ctx, &gogram.BotCommandScopeDefault{}, []telegram.Command{{Name: "start", Description: "开始使用"}, {Name: "me", Description: "个人中心和额度"}, {Name: "task", Description: "任务列表"}, {Name: "admin", Description: "管理员后台"}, {Name: "about", Description: "机器人说明"}}); err != nil {
		return fmt.Errorf("register bot commands: %w", err)
	}
	engine := service.New(c, store, bot)
	application := app.New(c, bot, engine)
	engine.BindApp(application)
	slog.Info("ArchiveHarbor started", "version", version, "workers", c.Runtime.Workers, "history_channel", c.Telegram.HistoryChannelID, "required_channel", c.Telegram.RequiredChannelID)
	err = application.Run(ctx)
	if errors.Is(err, context.Canceled) {
		return nil
	}
	return err
}

func main() {
	configPath := flag.String("config", "config.json", "config JSON path")
	showVersion := flag.Bool("version", false, "print version")
	flag.Parse()
	if *showVersion {
		fmt.Println(version)
		return
	}
	c, err := config.Load(*configPath)
	if err != nil {
		slog.Error("config invalid", "error", err)
		os.Exit(2)
	}
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	if err = run(ctx, c); err != nil {
		slog.Error("shutdown", "error", err)
		os.Exit(1)
	}
}
