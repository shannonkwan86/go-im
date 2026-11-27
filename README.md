# go-im — 分布式即时通信系统（MVP 骨架）

基于 **Go + WebSocket + MySQL + Redis + Prometheus** 的分布式 IM 架构骨架。采用**模块化单体 + 多实例水平扩展**设计，核心模块全部面向 `interface` 解耦，支持单聊、群聊和 Redis Stream 跨网关投递。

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
│   ├── message/                  # MySQL 唯一 msg_id 幂等落库、单聊和群聊路由、离线补拉、Stream 消费
│   └── metrics/                  # Prometheus 监控指标（在线连接数、消息状态计数、队列丢包）
├── deploy/
│   ├── docker-compose.yml        # 双网关、MySQL、Redis 和 Prometheus
│   ├── init.sql                  # 消息表、群成员表和 g1 示例数据
│   └── prometheus.yml            # Prometheus 采集配置
└── web/index.html                # 极简双端 WebSocket 测试页
```

## 快速启动

### 1. 无需中间件，直接跑单元测试（验证单聊、幂等与离线补拉）

```bash
go test -v ./...
```

### 2. 用 Docker Compose 启动双网关和中间件

```bash
docker compose -f deploy/docker-compose.yml up -d --build --wait
```

如果之前用 `go run` 启动了网关，先停止它以释放对应端口。已有 MySQL 数据卷时，可运行下面的命令补齐示例群 `g1` 的 alice、bob、charlie 成员关系。

```bash
docker exec -i go-im-mysql mysql -uroot -proot123 < deploy/init.sql
```

- 双网关测试页分别位于 `http://localhost:8081/` 和 `http://localhost:8082/`，两个标签页用不同用户连接可测试跨网关单聊。
- 每个网关提供 `/healthz` 和 `/metrics`。访问 `http://localhost:9090/targets` 查看采集状态。
- `AUTH_SECRET` 为空时，演示页可直接连接。启用后，WebSocket 客户端需在 URL 中附带 `sig`，其值为使用该密钥对 `uid` 计算的 HMAC-SHA256 十六进制字符串。

## 4 个故障场景手动验证清单

在本地测试环境执行。先打开演示页的浏览器控制台并运行以下代码。使用新的 `id` 重跑整套演练。

```js
const ws = (port, uid) => {
  const socket = new WebSocket(`ws://localhost:${port}/ws?uid=${uid}`);
  socket.onmessage = e => console.log(JSON.parse(e.data));
  return socket;
};
const send = (socket, packet) => socket.send(JSON.stringify(packet));
const id = 'drill-' + Date.now();
const alice = ws(8081, 'alice');
let bob = ws(8082, 'bob');
```

1. **重复投递幂等**。连接打开后，在浏览器控制台执行两次 `send(alice, {type:'chat',msg_id:id,to:'bob',content:'dedupe'})`。预期 alice 收到两个相同序号的 ACK，bob 只收到一条消息。执行 `docker exec go-im-mysql mysql -uroot -proot123 go_im -e "SELECT msg_id, COUNT(*) FROM messages WHERE content='dedupe' GROUP BY msg_id;"`，当前 ID 对应一行，计数为 1。
2. **网关宕机与离线补拉**。执行 `docker kill gateway-2`，等超过默认的 15 秒节点 TTL，再执行 `docker exec go-im-redis redis-cli EXISTS im:node:gw-2`，预期返回 0。用 alice 执行 `send(alice,{type:'chat',msg_id:id+'-down',to:'bob',content:'offline'})`。执行 `docker start gateway-2`，在浏览器执行 `bob = ws(8082,'bob')`，等打开后执行 `send(bob,{type:'sync',last_seq:0})`，预期包含 `id+'-down'`。
3. **消费者重启清理 Pending**。在终端执行以下命令，为已停止的消费者预置未确认条目。首次 `XPENDING` 预期大于 0，重启后重跑最后一条命令，预期归零。该实验使用离线收件人，恢复时按离线策略确认条目。

   ```bash
   docker stop gateway-2
   docker exec go-im-redis redis-cli XADD im:stream:gw:gw-2 '*' payload '{"type":"chat","to":"drill-offline"}'
   docker exec go-im-redis redis-cli XREADGROUP GROUP gw-group gw-2 COUNT 32 STREAMS im:stream:gw:gw-2 '>'
   docker exec go-im-redis redis-cli XPENDING im:stream:gw:gw-2 gw-group
   docker start gateway-2
   docker exec go-im-redis redis-cli XPENDING im:stream:gw:gw-2 gw-group
   ```

4. **Redis 短时不可用与恢复**。先在浏览器重新连接 bob，再执行 `docker pause go-im-redis`。在浏览器执行 `send(alice,{type:'chat',msg_id:id+'-redis',to:'bob',content:'redis paused'})`，等 alice 收到入库 ACK，预期 bob 未实时收到。执行 `docker unpause go-im-redis`，用 bob 执行 `send(bob,{type:'sync',last_seq:0})`，预期可补拉该消息。等心跳续期后，再发送一条新消息，预期恢复实时投递。
