package main

import (
	"context"
	"database/sql"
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

	mysqlDriver "github.com/go-sql-driver/mysql"
	"github.com/redis/go-redis/v9"
	"gorm.io/driver/mysql"
	"gorm.io/gorm"
	"gorm.io/gorm/logger"
)

func main() {
	cfg := config.Load()
	if err := cfg.Validate(); err != nil {
		log.Fatalf("[boot] invalid configuration: %v", err)
	}
	log.Printf("[boot] starting go-im gateway node=%s addr=%s", cfg.NodeID, cfg.HTTPAddr)

	db, pool, err := openMySQL(cfg)
	if err != nil {
		log.Fatal("[boot] connect mysql failed: check the database settings and connectivity")
	}
	defer pool.Close()
	msgStore := message.NewMySQLStore(db)
	migrationCtx, cancelMigration := context.WithTimeout(context.Background(), time.Minute)
	err = msgStore.AutoMigrate(migrationCtx)
	cancelMigration()
	if err != nil {
		log.Fatal("[boot] mysql migration failed: check the database schema and migration permissions")
	}

	// Connect to Redis.
	rdb := redis.NewClient(&redis.Options{
		Addr:                  cfg.RedisAddr,
		Password:              cfg.RedisPass,
		DB:                    cfg.RedisDB,
		ContextTimeoutEnabled: true,
	})
	pingCtx, cancelPing := context.WithTimeout(context.Background(), 5*time.Second)
	if err := rdb.Ping(pingCtx).Err(); err != nil {
		cancelPing()
		log.Fatalf("[boot] connect redis failed: %v", err)
	}
	cancelPing()
	defer rdb.Close()

	// Initialize core modules: Registry, Session, StreamTransport, Hub, MessageService.
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	reg := registry.NewRedisRegistry(rdb, cfg.HeartbeatTTL)
	registerCtx, cancelRegister := context.WithTimeout(ctx, cfg.OperationTimeout)
	err = reg.Register(registerCtx, cfg.NodeID, cfg.HTTPAddr)
	cancelRegister()
	if err != nil {
		log.Fatalf("[boot] register node failed: %v", err)
	}
	heartbeatDone := reg.StartHeartbeat(ctx, cfg.NodeID, cfg.HTTPAddr)

	sessMgr := session.NewRedisManager(rdb, cfg.SessionTTL)
	streamTransport := message.NewRedisStreamTransport(rdb)
	hub := gateway.NewHub(cfg.NodeID, sessMgr)
	hub.SetCrossNodeKickHandler(func(ctx context.Context, targetNodeID, userID string) error {
		return streamTransport.PublishToGateway(ctx, targetNodeID, protocol.Packet{Type: protocol.TypeKick, To: userID})
	})
	msgSvc := message.NewService(cfg.NodeID, msgStore, sessMgr, reg, streamTransport, hub)

	// Start consuming packets addressed to this gateway.
	consumerDone, err := streamTransport.StartConsumer(ctx, cfg.NodeID, func(ctx context.Context, pkt protocol.Packet) error {
		if pkt.Type == protocol.TypeKick { // 跨机踢人
			node, err := sessMgr.GetUserGateway(ctx, pkt.To)
			if err != nil {
				return err
			}
			if node != cfg.NodeID {
				hub.KickLocalUser(pkt.To)
			}
			return nil
		}
		online, queued := hub.QueueLocalPacket(pkt.To, pkt) // 区分没有塞进去的两种情况
		if !online {
			return message.ErrRecipientOffline
		}
		if !queued {
			return errors.New("local send queue unavailable")
		}
		return nil
	})
	if err != nil {
		log.Fatalf("[boot] start stream consumer failed: %v", err)
	}

	// Start HTTP and WebSocket serving.
	gwServer := gateway.NewServer(cfg.NodeID, hub, msgSvc, cfg.SendBufSize)
	gwServer.ConfigureWebSocket(cfg)
	httpSrv := &http.Server{
		Addr:              cfg.HTTPAddr,
		Handler:           gwServer.Handler(),
		ReadHeaderTimeout: 10 * time.Second,
	}

	go func() {
		log.Printf("[boot] listening on %s (ws: /ws, metrics: /metrics, ui: /)", cfg.HTTPAddr)
		if err := httpSrv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Fatalf("[boot] http server error: %v", err)
		}
	}()

	// Graceful shutdown on SIGINT or SIGTERM.
	quit := make(chan os.Signal, 1)
	signal.Notify(quit, syscall.SIGINT, syscall.SIGTERM)

	// 取数据不赋值纯阻塞等待
	<-quit

	log.Printf("[shutdown] stopping node=%s", cfg.NodeID)

	httpCtx, cancelHTTP := context.WithTimeout(context.Background(), 5*time.Second)
	// 关闭 http 连接
	if err := httpSrv.Shutdown(httpCtx); err != nil {
		log.Printf("[shutdown] http shutdown failed: %v", err)
		_ = httpSrv.Close()
	}
	cancelHTTP()

	wsCtx, cancelWS := context.WithTimeout(context.Background(), 5*time.Second)
	// 关闭 WebSocket 连接，删除 Redis 会话。
	if err := hub.CloseAll(wsCtx); err != nil {
		log.Printf("[shutdown] websocket shutdown failed: %v", err)
	}
	cancelWS()

	cancel()
	workersCtx, cancelWorkers := context.WithTimeout(context.Background(), 5*time.Second)
	for _, done := range []<-chan struct{}{consumerDone, heartbeatDone} {
		select {
		// 空管道读数据会阻塞 ，关闭就放行。要么协程退出干净了，要么 5s 倒计时到了。
		case <-done:
		case <-workersCtx.Done():
			log.Printf("[shutdown] background task shutdown timed out")
		}
	}
	cancelWorkers()

	registryCtx, cancelRegistry := context.WithTimeout(context.Background(), min(cfg.OperationTimeout, 5*time.Second))
	defer cancelRegistry()
	// 删除节点 nodeID
	if err := reg.Unregister(registryCtx, cfg.NodeID); err != nil {
		log.Printf("[shutdown] unregister node failed: %v", err)
	}
}

func openMySQL(cfg *config.Config) (*gorm.DB, *sql.DB, error) {
	driverConfig := mysqlDriver.NewConfig()
	if cfg.MySQLDSN != "" {
		var err error
		driverConfig, err = mysqlDriver.ParseDSN(cfg.MySQLDSN)
		if err != nil {
			return nil, nil, err
		}
	} else {
		driverConfig.User = cfg.MySQLUser
		driverConfig.Passwd = cfg.MySQLPassword
		driverConfig.Net = "tcp"
		driverConfig.Addr = cfg.MySQLAddr
		driverConfig.DBName = "go_im"
		driverConfig.Params = map[string]string{"charset": "utf8mb4"}
	}
	driverConfig.ParseTime = true
	for _, timeout := range []*time.Duration{&driverConfig.Timeout, &driverConfig.ReadTimeout, &driverConfig.WriteTimeout} {
		if *timeout == 0 {
			*timeout = cfg.OperationTimeout
		}
	}
	connector, err := mysqlDriver.NewConnector(driverConfig)
	if err != nil {
		return nil, nil, err
	}
	pool := sql.OpenDB(connector)
	pool.SetMaxOpenConns(32)
	pool.SetMaxIdleConns(8)
	pool.SetConnMaxLifetime(5 * time.Minute)

	db, err := gorm.Open(mysql.New(mysql.Config{Conn: pool}), &gorm.Config{Logger: logger.Default.LogMode(logger.Silent)})
	if err != nil {
		_ = pool.Close()
		return nil, nil, err
	}
	return db, pool, nil
}
