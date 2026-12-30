package config

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
)

type Config struct {
	Telegram Telegram `json:"telegram"`
	Storage  Storage  `json:"storage"`
	Limits   Limits   `json:"limits"`
	Runtime  Runtime  `json:"runtime"`
}

type Telegram struct {
	APIID             int32   `json:"api_id"`
	APIHash           string  `json:"api_hash"`
	BotToken          string  `json:"bot_token"`
	HistoryChannelID  int64   `json:"history_channel_id"`
	RequiredChannelID int64   `json:"required_channel_id"`
	JoinURL           string  `json:"join_url"`
	OwnerIDs          []int64 `json:"owner_ids"`
	AllowedUserIDs    []int64 `json:"allowed_user_ids"`
}

type Storage struct {
	WorkDir  string `json:"work_dir"`
	Database string `json:"database"`
	Session  string `json:"session"`
}

type Limits struct {
	MaxArchiveBytes     int64 `json:"max_archive_bytes"`
	MaxExtractedBytes   int64 `json:"max_extracted_bytes"`
	MaxEntries          int   `json:"max_entries"`
	MaxSingleFileBytes  int64 `json:"max_single_file_bytes"`
	MaxCompressionRatio int   `json:"max_compression_ratio"`
	DiskReserveBytes    int64 `json:"disk_reserve_bytes"`
}

type Runtime struct {
	Workers               int    `json:"workers"`
	FreeQueue             int    `json:"free_queue"`
	PremiumQueue          int    `json:"premium_queue"`
	QueueTimeoutHours     int    `json:"queue_timeout_hours"`
	StatusIntervalSeconds int    `json:"status_interval_seconds"`
	SevenZip              string `json:"seven_zip"`
	FFmpeg                string `json:"ffmpeg"`
	FFprobe               string `json:"ffprobe"`
	BotTokenEnv           string `json:"bot_token_env"`
	APIHashEnv            string `json:"api_hash_env"`
}

func Default() Config {
	return Config{
		Storage: Storage{WorkDir: "./data/work", Database: "./data/archiveharbor.db", Session: "./data/archiveharbor.session"},
		Limits:  Limits{MaxArchiveBytes: 1_900_000_000, MaxExtractedBytes: 8_000_000_000, MaxEntries: 300, MaxSingleFileBytes: 1_900_000_000, MaxCompressionRatio: 1000, DiskReserveBytes: 1_000_000_000},
		Runtime: Runtime{Workers: 2, FreeQueue: 2, PremiumQueue: 5, QueueTimeoutHours: 12, StatusIntervalSeconds: 10, SevenZip: "7zz", FFmpeg: "ffmpeg", FFprobe: "ffprobe"},
	}
}

func Load(path string) (Config, error) {
	c := Default()
	f, err := os.Open(path)
	if err != nil {
		return c, err
	}
	defer f.Close()
	if err = json.NewDecoder(f).Decode(&c); err != nil {
		return c, err
	}
	tokenEnv := c.Runtime.BotTokenEnv
	if tokenEnv == "" {
		tokenEnv = "ARCHIVEHARBOR_BOT_TOKEN"
	}
	if token := os.Getenv(tokenEnv); token != "" {
		c.Telegram.BotToken = token
	}
	hashEnv := c.Runtime.APIHashEnv
	if hashEnv == "" {
		hashEnv = "ARCHIVEHARBOR_API_HASH"
	}
	if hash := os.Getenv(hashEnv); hash != "" {
		c.Telegram.APIHash = hash
	}
	return c, c.Validate()
}

func (c Config) Validate() error {
	if c.Telegram.APIID <= 0 || c.Telegram.APIHash == "" || c.Telegram.BotToken == "" || c.Telegram.HistoryChannelID == 0 || c.Telegram.RequiredChannelID == 0 || c.Telegram.JoinURL == "" || len(c.Telegram.OwnerIDs) == 0 {
		return errors.New("telegram api, archive/history channel, required membership channel, join URL and owners are required")
	}
	if c.Telegram.HistoryChannelID == c.Telegram.RequiredChannelID {
		return errors.New("history and required membership channels must be distinct")
	}
	join, err := url.ParseRequestURI(c.Telegram.JoinURL)
	if err != nil || (join.Scheme != "https" && join.Scheme != "http") || join.Host == "" {
		return errors.New("join URL must be an absolute HTTP(S) URL")
	}
	if c.Storage.WorkDir == "" || c.Storage.Database == "" || c.Storage.Session == "" {
		return errors.New("storage paths must be set")
	}
	if c.Limits.MaxArchiveBytes <= 0 || c.Limits.MaxExtractedBytes <= 0 || c.Limits.MaxEntries <= 0 || c.Limits.MaxSingleFileBytes <= 0 || c.Limits.MaxCompressionRatio <= 0 || c.Limits.DiskReserveBytes < 0 {
		return errors.New("invalid archive limits")
	}
	if c.Runtime.Workers < 1 || c.Runtime.FreeQueue < 1 || c.Runtime.PremiumQueue < 1 || c.Runtime.QueueTimeoutHours < 1 || c.Runtime.StatusIntervalSeconds < 1 {
		return errors.New("invalid runtime limits")
	}
	for _, id := range append(append([]int64{}, c.Telegram.OwnerIDs...), c.Telegram.AllowedUserIDs...) {
		if id <= 0 {
			return fmt.Errorf("invalid Telegram user id %d", id)
		}
	}
	for _, p := range []string{c.Storage.WorkDir, c.Storage.Database, c.Storage.Session} {
		if !filepath.IsAbs(p) {
			return fmt.Errorf("storage path must be absolute: %s", p)
		}
	}
	return nil
}
