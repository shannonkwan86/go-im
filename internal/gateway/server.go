package gateway

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"log"
	"net"
	"net/http"
	"strconv"
	"time"

	"go-im/config"

	"github.com/gin-gonic/gin"
	"github.com/gorilla/websocket"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

// Server exposes WebSocket, health check, Prometheus metrics, and a minimal web demo UI.
type Server struct {
	nodeID               string
	hub                  *Hub
	handler              PacketHandler
	sendBufSize          int
	router               *gin.Engine
	authSecret           string
	allowInsecureDevAuth bool
	allowedOrigins       map[string]struct{}
	authTokenTTL         time.Duration
	operationTimeout     time.Duration
	pingPeriod           time.Duration
	upgrader             websocket.Upgrader
}

func NewServer(nodeID string, hub *Hub, handler PacketHandler, sendBufSize int) *Server {
	router := gin.New()
	router.Use(gin.LoggerWithConfig(gin.LoggerConfig{SkipQueryString: true}), gin.CustomRecoveryWithWriter(nil, func(c *gin.Context, _ any) {
		log.Print("[gateway] HTTP handler panic")
		c.AbortWithStatus(http.StatusInternalServerError)
	}))
	s := &Server{
		nodeID:           nodeID,
		hub:              hub,
		handler:          handler,
		sendBufSize:      sendBufSize,
		router:           router,
		authTokenTTL:     config.DefaultAuthTokenTTL,
		operationTimeout: config.DefaultOperationTimeout,
		pingPeriod:       pingPeriod,
	}
	s.upgrader = websocket.Upgrader{
		ReadBufferSize: 4096, WriteBufferSize: 4096,
		HandshakeTimeout: 5 * time.Second, CheckOrigin: s.checkOrigin,
	}
	s.registerRoutes()
	return s
}

// ConfigureWebSocket applies validated settings before serving requests.
func (s *Server) ConfigureWebSocket(cfg *config.Config) {
	s.authSecret = cfg.AuthSecret
	s.allowInsecureDevAuth = cfg.AllowInsecureDevAuth
	s.authTokenTTL = cfg.AuthTokenTTL
	s.operationTimeout = cfg.OperationTimeout
	s.pingPeriod = min(pingPeriod, cfg.SessionTTL/3)
	s.allowedOrigins = nil
	if len(cfg.AllowedOrigins) > 0 {
		s.allowedOrigins = make(map[string]struct{}, len(cfg.AllowedOrigins))
	}
	for _, value := range cfg.AllowedOrigins {
		if origin, err := config.ParseOrigin(value); err == nil {
			s.allowedOrigins[origin.String()] = struct{}{}
		}
	}
}

func (s *Server) checkOrigin(r *http.Request) bool {
	values := r.Header.Values("Origin")
	if len(values) == 0 {
		// Non-browser clients can authenticate with a ticket without an Origin header.
		return true
	}
	if len(values) != 1 {
		return false
	}
	origin, err := config.ParseOrigin(values[0])
	if err != nil {
		return false
	}
	if s.allowedOrigins != nil {
		_, allowed := s.allowedOrigins[origin.String()]
		return allowed
	}

	scheme := "http"
	if r.TLS != nil {
		scheme = "https"
	}
	target, err := config.ParseOrigin(scheme + "://" + r.Host)
	if err != nil || origin.Scheme != target.Scheme {
		return false
	}
	return origin.Host == target.Host ||
		(isLoopback(origin.Hostname()) && isLoopback(target.Hostname()))
}

func isLoopback(host string) bool {
	return host == "localhost" || net.ParseIP(host).IsLoopback()
}

func (s *Server) validTicket(userID, ts, sig string, now time.Time) bool {
	if s.authSecret == "" {
		return s.allowInsecureDevAuth
	}
	issued, err := strconv.ParseInt(ts, 10, 64)
	if err != nil || issued < now.Add(-s.authTokenTTL).Unix() || issued > now.Add(s.authTokenTTL).Unix() {
		return false
	}
	signature, err := hex.DecodeString(sig)
	if err != nil {
		return false
	}
	mac := hmac.New(sha256.New, []byte(s.authSecret))
	_, _ = mac.Write([]byte(userID + ":" + ts))
	return hmac.Equal(signature, mac.Sum(nil))
}

func (s *Server) registerRoutes() {
	s.router.GET("/healthz", func(c *gin.Context) {
		c.JSON(http.StatusOK, gin.H{
			"status":  "ok",
			"node_id": s.nodeID,
			"online":  s.hub.OnlineCount(),
		})
	})

	s.router.GET("/metrics", gin.WrapH(promhttp.Handler()))
	s.router.GET("/ws", s.handleWS)

	// Minimal browser test page for quick two-tab single-chat testing.
	s.router.StaticFile("/", "./web/index.html")
}

func (s *Server) handleWS(c *gin.Context) {
	userID := c.Query("uid")
	if userID == "" {
		c.JSON(http.StatusUnauthorized, gin.H{"error": "missing uid query parameter"})
		return
	}
	// 检验
	if !s.validTicket(userID, c.Query("ts"), c.Query("sig"), time.Now()) {
		c.JSON(http.StatusUnauthorized, gin.H{"error": "invalid ticket"})
		return
	}
	// 停机
	if !s.hub.beginHandshake() {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "gateway shutting down"})
		return
	}
	defer s.hub.endHandshake()

	// 协议升级
	conn, err := s.upgrader.Upgrade(c.Writer, c.Request, nil)
	if err != nil {
		return
	}

	// 创建对象，初始化
	client := NewClient(userID, conn, s.hub, s.handler, s.sendBufSize)
	client.operationTimeout = s.operationTimeout
	client.pingPeriod = s.pingPeriod
	// 注册和写 redis 路由
	err = s.hub.Register(c.Request.Context(), client)
	// 顺手踢掉旧设备
	if errors.Is(err, errHubClosing) {
		client.Close()
		return
	}
	// Routing can degrade to local-only while Redis is unavailable.

	client.Start(c.Request.Context())
}

func (s *Server) Handler() http.Handler {
	return s.router
}
