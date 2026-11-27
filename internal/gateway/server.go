package gateway

import (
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
}

func NewServer(nodeID string, hub *Hub, handler PacketHandler, sendBufSize int) *Server {
	router := gin.Default()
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
	// Simple MVP auth via query param: ws://localhost:8081/ws?uid=alice
	// TODO(auth): replace with JWT token verification in query/header or first auth frame.
	userID := c.Query("uid")
	if userID == "" {
		c.JSON(http.StatusUnauthorized, gin.H{"error": "missing uid query parameter"})
		return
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
