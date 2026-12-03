package config

import (
	"os"
	"reflect"
	"strconv"
	"testing"
	"time"
)

func TestLoadDefaults(t *testing.T) {
	want := Config{
		NodeID: "gw-1", HTTPAddr: ":8081",
		MySQLAddr: "127.0.0.1:3306", MySQLUser: "go_im",
		RedisAddr: "127.0.0.1:6379", HeartbeatTTL: 15 * time.Second,
		SessionTTL: 60 * time.Second, SendBufSize: 256, AuthTokenTTL: 5 * time.Minute, OperationTimeout: 3 * time.Second,
	}
	for _, tc := range []struct {
		name  string
		unset bool
	}{{"unset", true}, {"empty", false}} {
		t.Run(tc.name, func(t *testing.T) {
			for _, key := range []string{
				"NODE_ID", "HTTP_ADDR", "MYSQL_DSN", "REDIS_ADDR", "REDIS_PASS",
				"REDIS_DB", "HEARTBEAT_TTL_SEC", "SESSION_TTL_SEC", "SEND_BUF_SIZE", "AUTH_SECRET",
				"MYSQL_ADDR", "MYSQL_USER", "MYSQL_PASSWORD", "ALLOW_INSECURE_DEV_AUTH", "AUTH_TOKEN_TTL_SEC", "ALLOWED_ORIGINS", "OPERATION_TIMEOUT_SEC",
			} {
				t.Setenv(key, "")
				if tc.unset {
					if err := os.Unsetenv(key); err != nil {
						t.Fatal(err)
					}
				}
			}
			if got := *Load(); !reflect.DeepEqual(got, want) {
				t.Fatalf("Load() = %+v, want %+v", got, want)
			}
		})
	}
}

func TestLoadEnvironmentOverrides(t *testing.T) {
	for key, value := range map[string]string{
		"NODE_ID": "gw-staging", "HTTP_ADDR": "127.0.0.1:9090", "MYSQL_DSN": "test-dsn",
		"REDIS_ADDR": "cache:6380", "REDIS_PASS": " cache password ", "REDIS_DB": "7",
		"HEARTBEAT_TTL_SEC": "30", "SESSION_TTL_SEC": "120", "SEND_BUF_SIZE": "32",
		"AUTH_SECRET": "test-secret", "MYSQL_ADDR": "database:3306", "MYSQL_USER": "gateway", "MYSQL_PASSWORD": "mysql-password",
		"ALLOW_INSECURE_DEV_AUTH": "true", "ALLOWED_ORIGINS": "https://one.test, http://two.test:8080 ", "AUTH_TOKEN_TTL_SEC": "75", "OPERATION_TIMEOUT_SEC": "8",
	} {
		t.Setenv(key, value)
	}
	want := Config{
		NodeID: "gw-staging", HTTPAddr: "127.0.0.1:9090", MySQLDSN: "test-dsn",
		RedisAddr: "cache:6380", RedisPass: " cache password ", RedisDB: 7,
		HeartbeatTTL: 30 * time.Second, SessionTTL: 120 * time.Second,
		SendBufSize: 32, AuthSecret: "test-secret",
		MySQLAddr: "database:3306", MySQLUser: "gateway", MySQLPassword: "mysql-password",
		AllowInsecureDevAuth: true, AllowedOrigins: []string{"https://one.test", "http://two.test:8080"}, AuthTokenTTL: 75 * time.Second, OperationTimeout: 8 * time.Second,
	}
	if got := *Load(); !reflect.DeepEqual(got, want) {
		t.Fatalf("Load() = %+v, want %+v", got, want)
	}
}

func TestLoadIntegerParsing(t *testing.T) {
	maxInt := int(^uint(0) >> 1)
	for _, tc := range []struct {
		name, value string
		wantBuf     int
	}{
		{"zero", "0", 0},
		{"negative", "-1", -1},
		{"plus sign", "+12", 12},
		{"decimal leading zero", "010", 10},
		{"max int", strconv.Itoa(maxInt), maxInt},
		{"min int", strconv.Itoa(-maxInt - 1), -maxInt - 1},
		{"overflow", strconv.Itoa(maxInt) + "0", 256},
		{"surrounding spaces", " 12 ", 256},
		{"fraction", "1.5", 256},
		{"hexadecimal", "0x10", 256},
		{"text", "invalid", 256},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv("SEND_BUF_SIZE", tc.value)
			t.Setenv("REDIS_DB", "bad")
			t.Setenv("HEARTBEAT_TTL_SEC", "1.5")
			t.Setenv("SESSION_TTL_SEC", "-1")
			got := Load()
			if got.SendBufSize != tc.wantBuf {
				t.Errorf("SEND_BUF_SIZE %q parsed as %d, want %d", tc.value, got.SendBufSize, tc.wantBuf)
			}
			if got.RedisDB != 0 || got.HeartbeatTTL != 15*time.Second || got.SessionTTL != -time.Second {
				t.Errorf("unexpected parsed Redis DB and TTLs: %d, %s, %s", got.RedisDB, got.HeartbeatTTL, got.SessionTTL)
			}
		})
	}
}

func TestValidateRejectsInvalidEnvironment(t *testing.T) {
	for _, tc := range []struct{ key, value string }{
		{"HTTP_ADDR", ":0"}, {"HTTP_ADDR", ":65536"}, {"HTTP_ADDR", ":http"},
		{"REDIS_ADDR", "redis:-1"}, {"REDIS_DB", "-1"}, {"SEND_BUF_SIZE", "many"},
		{"HEARTBEAT_TTL_SEC", "1"}, {"SESSION_TTL_SEC", "-1"},
		{"AUTH_TOKEN_TTL_SEC", "0"}, {"AUTH_TOKEN_TTL_SEC", "9999999999999999999"},
		{"OPERATION_TIMEOUT_SEC", "-1"}, {"ALLOWED_ORIGINS", "https://example.test/path"},
	} {
		t.Run(tc.key+"/"+tc.value, func(t *testing.T) {
			t.Setenv(tc.key, tc.value)
			if Load().Validate() == nil {
				t.Fatal("invalid configuration passed validation")
			}
		})
	}
}
