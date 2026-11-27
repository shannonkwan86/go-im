package gateway

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"log"
	"net/http"

	"github.com/gin-gonic/gin"
	"github.com/gorilla/websocket"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

var upgrader = websocket.Upgrader{
	ReadBufferSize:  4096,
	WriteBufferSize: 4096,
	// Allow all origins for local MVP testing.
	CheckOrigin: func(r *http.Request) bool { return true },
}

// Server exposes WebSocket, health check, Prometheus metrics, and a minimal web demo UI.
type Server struct {
	nodeID      string
	hub         *Hub
	handler     PacketHandler
	sendBufSize int
	router      *gin.Engine
	authSecret  string
}

func NewServer(nodeID string, hub *Hub, handler PacketHandler, sendBufSize int) *Server {
	router := gin.New()
	router.Use(gin.LoggerWithConfig(gin.LoggerConfig{SkipQueryString: true}), gin.Recovery())
	s := &Server{
		nodeID:      nodeID,
		hub:         hub,
		handler:     handler,
		sendBufSize: sendBufSize,
		router:      router,
	}
	s.registerRoutes()
	return s
}

// SetAuthSecret configures signature verification before the server starts.
func (s *Server) SetAuthSecret(secret string) {
	s.authSecret = secret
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
	if s.authSecret != "" {
		signature, err := hex.DecodeString(c.Query("sig"))
		mac := hmac.New(sha256.New, []byte(s.authSecret))
		_, _ = mac.Write([]byte(userID))
		if err != nil || !hmac.Equal(signature, mac.Sum(nil)) {
			c.JSON(http.StatusUnauthorized, gin.H{"error": "invalid signature"})
			return
		}
	}

	conn, err := upgrader.Upgrade(c.Writer, c.Request, nil)
	if err != nil {
		log.Printf("[gateway] websocket upgrade failed for uid=%s: %v", userID, err)
		return
	}

	client := NewClient(userID, conn, s.hub, s.handler, s.sendBufSize)
	if err := s.hub.Register(c.Request.Context(), client); err != nil {
		// Allow local connection even if Redis is briefly unavailable (graceful degradation).
		log.Printf("[gateway] register warning for uid=%s: %v", userID, err)
	}

	client.Start(c.Request.Context())
}

func (s *Server) Handler() http.Handler {
	return s.router
}
