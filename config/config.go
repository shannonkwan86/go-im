package config

import (
	"fmt"
	"math"
	"net"
	"net/url"
	"os"
	"strconv"
	"strings"
	"time"
)

const (
	DefaultAuthTokenTTL     = 5 * time.Minute
	DefaultOperationTimeout = 3 * time.Second
)

// Config holds runtime configuration for a gateway instance.
type Config struct {
	NodeID               string
	HTTPAddr             string
	MySQLDSN             string
	MySQLAddr            string
	MySQLUser            string
	MySQLPassword        string
	RedisAddr            string
	RedisPass            string
	RedisDB              int
	HeartbeatTTL         time.Duration
	SessionTTL           time.Duration
	SendBufSize          int
	AuthSecret           string
	AllowInsecureDevAuth bool
	AllowedOrigins       []string
	AuthTokenTTL         time.Duration
	OperationTimeout     time.Duration

	parseErr error
}

func Load() *Config {
	cfg := &Config{
		NodeID:               getEnv("NODE_ID", "gw-1"),
		HTTPAddr:             getEnv("HTTP_ADDR", ":8081"),
		MySQLDSN:             os.Getenv("MYSQL_DSN"),
		MySQLAddr:            getEnv("MYSQL_ADDR", "127.0.0.1:3306"),
		MySQLUser:            getEnv("MYSQL_USER", "go_im"),
		MySQLPassword:        os.Getenv("MYSQL_PASSWORD"),
		RedisAddr:            getEnv("REDIS_ADDR", "127.0.0.1:6379"),
		RedisPass:            os.Getenv("REDIS_PASS"),
		AuthSecret:           os.Getenv("AUTH_SECRET"),
		AllowInsecureDevAuth: os.Getenv("ALLOW_INSECURE_DEV_AUTH") == "true",
	}
	cfg.RedisDB = cfg.envInt("REDIS_DB", 0)
	cfg.SendBufSize = cfg.envInt("SEND_BUF_SIZE", 256)
	cfg.HeartbeatTTL = cfg.envSeconds("HEARTBEAT_TTL_SEC", 15*time.Second)
	cfg.SessionTTL = cfg.envSeconds("SESSION_TTL_SEC", time.Minute)
	cfg.AuthTokenTTL = cfg.envSeconds("AUTH_TOKEN_TTL_SEC", DefaultAuthTokenTTL)
	cfg.OperationTimeout = cfg.envSeconds("OPERATION_TIMEOUT_SEC", DefaultOperationTimeout)
	if origins := strings.TrimSpace(os.Getenv("ALLOWED_ORIGINS")); origins != "" {
		for _, origin := range strings.Split(origins, ",") {
			cfg.AllowedOrigins = append(cfg.AllowedOrigins, strings.TrimSpace(origin))
		}
	}
	return cfg
}

// Validate checks settings before opening any backend connections.
func (c *Config) Validate() error {
	if c.parseErr != nil {
		return c.parseErr
	}
	for _, address := range []struct{ key, value string }{
		{"HTTP_ADDR", c.HTTPAddr}, {"REDIS_ADDR", c.RedisAddr}, {"MYSQL_ADDR", c.MySQLAddr},
	} {
		if address.key == "MYSQL_ADDR" && c.MySQLDSN != "" {
			continue
		}
		_, port, err := net.SplitHostPort(address.value)
		n, convErr := strconv.ParseUint(port, 10, 16)
		if err != nil || convErr != nil || n == 0 {
			return fmt.Errorf("%s must have a port between 1 and 65535", address.key)
		}
	}

	switch {
	case c.HeartbeatTTL <= time.Second:
		return fmt.Errorf("HEARTBEAT_TTL_SEC must exceed the minimum heartbeat interval of 1 second")
	case c.SessionTTL <= 0:
		return fmt.Errorf("SESSION_TTL_SEC must be positive")
	case c.AuthTokenTTL <= 0:
		return fmt.Errorf("AUTH_TOKEN_TTL_SEC must be positive")
	case c.OperationTimeout <= 0:
		return fmt.Errorf("OPERATION_TIMEOUT_SEC must be positive")
	case c.RedisDB < 0:
		return fmt.Errorf("REDIS_DB must be nonnegative")
	case c.SendBufSize <= 0:
		return fmt.Errorf("SEND_BUF_SIZE must be positive")
	}
	for _, origin := range c.AllowedOrigins {
		if _, err := ParseOrigin(origin); err != nil {
			return fmt.Errorf("ALLOWED_ORIGINS must contain HTTP or HTTPS origins")
		}
	}
	return nil
}

// ParseOrigin accepts a serialized HTTP or HTTPS origin and normalizes its default port.
func ParseOrigin(value string) (*url.URL, error) {
	u, err := url.Parse(value)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Hostname() == "" ||
		u.User != nil || u.Path != "" || u.RawQuery != "" || u.ForceQuery || strings.Contains(value, "#") ||
		strings.HasSuffix(u.Host, ":") || strings.ContainsAny(u.Host, "%,\\") {
		return nil, fmt.Errorf("invalid origin")
	}
	port := u.Port()
	if port == "" {
		port = "80"
		if u.Scheme == "https" {
			port = "443"
		}
	}
	n, err := strconv.ParseUint(port, 10, 16)
	if err != nil || n == 0 {
		return nil, fmt.Errorf("invalid origin port")
	}
	u.Host = net.JoinHostPort(strings.ToLower(u.Hostname()), strconv.FormatUint(n, 10))
	return u, nil
}

func getEnv(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

func (c *Config) envInt(key string, fallback int) int {
	value := os.Getenv(key)
	if value == "" {
		return fallback
	}
	n, err := strconv.Atoi(value)
	if err != nil {
		c.parseErr = fmt.Errorf("%s must be an integer", key)
		return fallback
	}
	return n
}

func (c *Config) envSeconds(key string, fallback time.Duration) time.Duration {
	n := int64(c.envInt(key, int(fallback/time.Second)))
	if n > math.MaxInt64/int64(time.Second) || n < math.MinInt64/int64(time.Second) {
		c.parseErr = fmt.Errorf("%s is out of range", key)
		return fallback
	}
	return time.Duration(n) * time.Second
}
