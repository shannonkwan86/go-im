package config

import (
	"os"
	"strconv"
	"time"
)

// Config holds runtime configuration for a gateway instance.
// All fields can be overridden via environment variables so multiple
// gateway instances can run side-by-side (e.g. NODE_ID=gw-1 HTTP_ADDR=:8081).
type Config struct {
	NodeID       string
	HTTPAddr     string
	MySQLDSN     string
	RedisAddr    string
	RedisPass    string
	RedisDB      int
	HeartbeatTTL time.Duration
	SessionTTL   time.Duration
	SendBufSize  int
	AuthSecret   string
}

func Load() *Config {
	return &Config{
		NodeID:       getEnv("NODE_ID", "gw-1"),
		HTTPAddr:     getEnv("HTTP_ADDR", ":8081"),
		MySQLDSN:     getEnv("MYSQL_DSN", "root:root123@tcp(127.0.0.1:3306)/go_im?charset=utf8mb4&parseTime=True&loc=Local"),
		RedisAddr:    getEnv("REDIS_ADDR", "127.0.0.1:6379"),
		RedisPass:    getEnv("REDIS_PASS", ""),
		RedisDB:      getEnvInt("REDIS_DB", 0),
		HeartbeatTTL: time.Duration(getEnvInt("HEARTBEAT_TTL_SEC", 15)) * time.Second,
		SessionTTL:   time.Duration(getEnvInt("SESSION_TTL_SEC", 60)) * time.Second,
		SendBufSize:  getEnvInt("SEND_BUF_SIZE", 256),
		AuthSecret:   getEnv("AUTH_SECRET", ""),
	}
}

func getEnv(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

func getEnvInt(key string, fallback int) int {
	if v := os.Getenv(key); v != "" {
		if n, err := strconv.Atoi(v); err == nil {
			return n
		}
	}
	return fallback
}
