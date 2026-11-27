# go-im — 分布式即时通信系统（MVP 骨架）

基于 **Go + WebSocket + MySQL + Redis + Prometheus** 的分布式 IM 架构骨架。采用**模块化单体 + 多实例水平扩展**设计，核心模块全部面向 `interface` 解耦，便于快速跑通 MVP 并在后续平滑补齐 Redis Stream 可靠投递与群聊能力。

## 架构与目录结构

```text
go-im/
├── cmd/server/main.go            # 入口：初始化 MySQL/Redis、注册节点、启动网关与优雅退出
├── config/config.go              # 环境变量配置（支持同一二进制启动多实例）
├── internal/
│   ├── protocol/packet.go        # 统一 WebSocket JSON 协议帧（chat/ack/sync/kick/ping/pong）
│   ├── gateway/                  # WebSocket 接入、Hub 管理、单写协程+独立发送队列、重复登录踢人
│   ├── registry/                 # Redis TTL 节点注册与心跳续约（宕机自动摘除）
│   ├── session/                  # Redis 用户->网关路由表（Lua CAS 安全清理，防重连竞态）
│   ├── message/                  # MySQL 唯一 msg_id 幂等落库、单聊路由、离线补拉、Stream 扩展点
│   └── metrics/                  # Prometheus 监控指标（在线连接数、消息状态计数、队列丢包）
├── deploy/
│   ├── docker-compose.yml        # 一键启动 MySQL 8.0 + Redis 7 + Prometheus
│   ├── init.sql                  # messages 表结构（uk_msg_id 幂等约束）
│   └── prometheus.yml            # Prometheus 采集配置
└── web/index.html                # 极简双端 WebSocket 测试页
```

## 快速启动

### 1. 无需中间件，直接跑单元测试（验证单聊、幂等与离线补拉）

```bash
go test -v ./...
```

### 2. 安装 Docker 后，一键启动中间件并运行网关

```bash
# 1. 启动 MySQL / Redis / Prometheus
docker compose -f deploy/docker-compose.yml up -d

# 2. 启动网关实例 1
NODE_ID=gw-1 HTTP_ADDR=:8081 go run ./cmd/server

# （可选）另开终端启动网关实例 2
NODE_ID=gw-2 HTTP_ADDR=:8082 go run ./cmd/server
```

启动后访问：
- 测试页面：`http://localhost:8081/`（开两个浏览器标签页，分别用 `alice` 和 `bob` 登录即可测试单聊、重复登录踢人、断线后离线补拉）
- 健康检查：`http://localhost:8081/healthz`
- Prometheus 指标：`http://localhost:8081/metrics`（Prometheus UI：`http://localhost:9090`）

## 后续扩展路线（代码内均已预留接口与 TODO）

1. **Redis Stream 跨实例可靠投递**（`internal/message/stream.go`）：
   - `PublishToGateway` 已实现 `XADD im:stream:gw:{nodeID}`。
   - 下一步在 `StartConsumer` 中补齐 `XGROUP CREATE` + `XREADGROUP` + `XACK` + `XPENDING/XAUTOCLAIM` 超时重试与断线降级。
2. **群聊扩散**（`internal/message/service.go` & `mysql_store.go`）：
   - 新增 `group_members` 表并实现 `ListGroupMembers`，在 `handleGroupChat` 中按成员扇出投递。
3. **跨网关重复登录踢人**（`internal/gateway/hub.go`）：
   - `Bind` 返回 `prevNode != nodeID` 时，向 `prevNode` 的 Stream 发送 `kick` 控制消息。
4. **故障演练**：
   - 验证重复 `msg_id` 投递、网关 `kill -9` 后 TTL 自动摘除、Redis 短时不可用降级等场景。
