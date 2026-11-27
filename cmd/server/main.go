package main

import (
	"context"
	"errors"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"go-im/config"
	"go-im/internal/gateway"
	"go-im/internal/message"
	"go-im/internal/protocol"
	"go-im/internal/registry"
	"go-im/internal/session"

	"github.com/redis/go-redis/v9"
	"gorm.io/driver/mysql"
	"gorm.io/gorm"
)

func main() {
	cfg := config.Load()
	log.Printf("[boot] starting go-im gateway node=%s addr=%s", cfg.NodeID, cfg.HTTPAddr)

	// 1. Connect to MySQL (GORM) and run AutoMigrate.
	db, err := gorm.Open(mysql.Open(cfg.MySQLDSN), &gorm.Config{})
	if err != nil {
		log.Fatalf("[boot] connect mysql failed: %v", err)
	}
	msgStore := message.NewMySQLStore(db)
	if err := msgStore.AutoMigrate(); err != nil {
		log.Fatalf("[boot] mysql automigrate failed: %v", err)
	}

	// 2. Connect to Redis.
	rdb := redis.NewClient(&redis.Options{
		Addr:     cfg.RedisAddr,
		Password: cfg.RedisPass,
		DB:       cfg.RedisDB,
	})
	pingCtx, cancelPing := context.WithTimeout(context.Background(), 5*time.Second)
	if err := rdb.Ping(pingCtx).Err(); err != nil {
		cancelPing()
		log.Fatalf("[boot] connect redis failed: %v", err)
	}
	cancelPing()
	defer rdb.Close()

	// 3. Initialize core modules: Registry, Session, StreamTransport, Hub, MessageService.
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	reg := registry.NewRedisRegistry(rdb, cfg.HeartbeatTTL)
	if err := reg.Register(ctx, cfg.NodeID, cfg.HTTPAddr); err != nil {
		log.Fatalf("[boot] register node failed: %v", err)
	}
	reg.StartHeartbeat(ctx, cfg.NodeID, cfg.HTTPAddr)

	sessMgr := session.NewRedisManager(rdb, cfg.SessionTTL)
	streamTransport := message.NewRedisStreamTransport(rdb)
	hub := gateway.NewHub(cfg.NodeID, sessMgr)
	hub.SetCrossNodeKickHandler(func(ctx context.Context, targetNodeID, userID string) error {
		return streamTransport.PublishToGateway(ctx, targetNodeID, protocol.Packet{Type: protocol.TypeKick, To: userID})
	})
	msgSvc := message.NewService(cfg.NodeID, msgStore, sessMgr, reg, streamTransport, hub)

	// Start consuming packets addressed to this gateway.
	if err := streamTransport.StartConsumer(ctx, cfg.NodeID, func(ctx context.Context, pkt protocol.Packet) error {
		if pkt.Type == protocol.TypeKick {
			node, err := sessMgr.GetUserGateway(ctx, pkt.To)
			if err != nil {
				return err
			}
			if node != cfg.NodeID {
				hub.KickLocalUser(pkt.To)
			}
			return nil
		}
		online, queued := hub.QueueLocalPacket(pkt.To, pkt)
		if !online {
			return message.ErrRecipientOffline
		}
		if !queued {
			return errors.New("local send queue unavailable")
		}
		return nil
	}); err != nil {
		log.Fatalf("[boot] start stream consumer failed: %v", err)
	}

	// 4. Start HTTP / WebSocket server.
	gwServer := gateway.NewServer(cfg.NodeID, hub, msgSvc, cfg.SendBufSize)
	gwServer.SetAuthSecret(cfg.AuthSecret)
	httpSrv := &http.Server{
		Addr:    cfg.HTTPAddr,
		Handler: gwServer.Handler(),
	}

	go func() {
		log.Printf("[boot] listening on %s (ws: /ws?uid=alice, metrics: /metrics, ui: /)", cfg.HTTPAddr)
		if err := httpSrv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Fatalf("[boot] http server error: %v", err)
		}
	}()

	// 5. Graceful shutdown on SIGINT / SIGTERM.
	quit := make(chan os.Signal, 1)
	signal.Notify(quit, syscall.SIGINT, syscall.SIGTERM)
	<-quit

	log.Printf("[shutdown] stopping node=%s ...", cfg.NodeID)
	cancel()

	shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer shutdownCancel()

	if err := reg.Unregister(shutdownCtx, cfg.NodeID); err != nil {
		log.Printf("[shutdown] unregister node failed: %v", err)
	}
	if err := httpSrv.Shutdown(shutdownCtx); err != nil {
		log.Printf("[shutdown] http shutdown failed: %v", err)
	}
	log.Printf("[shutdown] done")
}
