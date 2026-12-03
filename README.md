# go-im — 分布式即时通信系统（MVP）

go-im 是基于 **Go、WebSocket、MySQL、Redis 和 Prometheus** 的即时通信系统。每个网关进程都包含连接管理、消息服务和 Stream 消费者。多个实例共用 MySQL 和 Redis，各自管理本机 WebSocket 连接，按用户路由跨网关转发。

## 核心特性

- **单聊与群聊**。单聊使用 `to`；带 `group_id` 的消息走群聊。群聊先查询 MySQL 成员关系并校验发送者身份，成功入库后向除发送者外的成员逐一投递。
- **幂等落库与离线补拉**。MySQL 对 `msg_id` 建立全局唯一索引，自增主键 `id` 用作消息序号 `seq`。相同发送者以相同目标和内容重试时，返回原序号和时间戳。冲突或查库失败会返回错误。客户端可发送 `sync`，按序号补拉已落库的消息。
- **跨网关投递**。消息服务先查用户路由，本机连接直接入队，远端节点存活时写入目标节点的 Redis Stream。目标网关用消费组读取消息，重启时先处理本消费者已有的 Pending 条目，再读新消息，并定期用 `XAUTOCLAIM` 回收超时 Pending。
- **节点注册与会话管理**。网关在 Redis 注册带 TTL 的节点键，定期续约。用户路由也带 TTL，断开和续期通过 Lua 同时校验网关节点与连接 ID。同节点重复登录由 Hub 踢旧连接，跨节点通过 Stream 发送 `kick`。
- **WebSocket 握手鉴权与监控**。`/ws` 默认要求含时间戳的 HMAC-SHA256 票据，并校验浏览器 Origin。每个网关都暴露 Prometheus 指标，覆盖在线连接、消息路由结果、发送队列丢包、Stream 消费和消息处理耗时。

## 系统架构

`Message Service` 和 `Protocol` 随网关进程运行。图中的 Redis 节点注册、用户路由和 Stream 共用同一个 Redis 服务。

```mermaid
flowchart TD
    A["客户端 / 测试页（8081）"]
    B["客户端 / 测试页（8082）"]

    subgraph GW1["网关实例 gw-1（8081）"]
        E1["服务入口（启动 / 停机 / 消费回调）"]
        S1["Gateway Server（HTTP / WebSocket）"]
        H1["Hub（本机连接表）"]
        C1["Client（读循环 / 单写协程 / 发送队列）"]
        M1["Message Service（落库 / 路由 / 补拉）"]
        P1["Protocol（JSON 帧）"]
        T1["Redis Stream Transport（发布 / 消费）"]
        E1 -->|"启动 HTTP 服务"| S1
        S1 --> C1
        S1 --> H1
        H1 -->|"本机投递 / 踢人"| C1
        C1 -->|"chat / sync"| M1
        C1 --- P1
        M1 --- P1
        M1 -->|"本机投递"| H1
        M1 -->|"发布 chat"| T1
        H1 -->|"通过回调发布 kick"| T1
        T1 -->|"交给消费回调"| E1
        E1 -->|"本机入队 / 踢人"| H1
    end

    subgraph GW2["网关实例 gw-2（8082）"]
        E2["服务入口（启动 / 停机 / 消费回调）"]
        S2["Gateway Server（HTTP / WebSocket）"]
        H2["Hub（本机连接表）"]
        C2["Client（读循环 / 单写协程 / 发送队列）"]
        M2["Message Service（落库 / 路由 / 补拉）"]
        P2["Protocol（JSON 帧）"]
        T2["Redis Stream Transport（发布 / 消费）"]
        E2 -->|"启动 HTTP 服务"| S2
        S2 --> C2
        S2 --> H2
        H2 -->|"本机投递 / 踢人"| C2
        C2 -->|"chat / sync"| M2
        C2 --- P2
        M2 --- P2
        M2 -->|"本机投递"| H2
        M2 -->|"发布 chat"| T2
        H2 -->|"通过回调发布 kick"| T2
        T2 -->|"交给消费回调"| E2
        E2 -->|"本机入队 / 踢人"| H2
    end

    subgraph INFRA["共享基础设施"]
        DB["MySQL（messages / group_members）"]
        PROM["Prometheus（每 5 秒采集）"]
        subgraph REDIS["Redis"]
            N["节点注册 im:node:{nodeID}"]
            R["用户路由 im:session:{uid}"]
            Q["网关 Stream im:stream:gw:{nodeID}"]
        end
    end

    A <-->|"HTTP / WebSocket"| S1
    B <-->|"HTTP / WebSocket"| S2
    M1 --> DB
    M2 --> DB
    E1 -->|"注册 / 心跳 / 注销"| N
    M1 -->|"查询节点存活"| N
    E2 -->|"注册 / 心跳 / 注销"| N
    M2 -->|"查询节点存活"| N
    H1 -->|"绑定 / 续期 / 清理"| R
    H2 -->|"绑定 / 续期 / 清理"| R
    M1 -->|"查询用户路由"| R
    E1 -->|"收到 kick 后核对归属"| R
    M2 -->|"查询用户路由"| R
    E2 -->|"收到 kick 后核对归属"| R
    T1 <-->|"发布到目标节点 / 消费本节点"| Q
    T2 <-->|"发布到目标节点 / 消费本节点"| Q
    PROM -->|"GET /metrics"| S1
    PROM -->|"GET /metrics"| S2
```

网关入口启动时连接 MySQL 并执行 GORM `AutoMigrate`，随后探测 Redis、注册节点并启动心跳和 Stream 消费者，最后启动 HTTP 服务。节点键 `im:node:{nodeID}` 的值为 HTTP 监听地址，正常退出时主动删除，进程宕机时靠 TTL 到期。默认每 5 秒续约，间隔取节点 TTL 的三分之一，最短为 1 秒。

## 核心时序

### 图 1 · 连接建立、鉴权与重复登录

```mermaid
sequenceDiagram
    participant U as 客户端
    participant G as Gateway Server
    participant H as 当前网关 Hub
    participant N as 新 Client
    participant R as Redis Session
    participant S as 旧网关 Redis Stream
    participant O as 旧网关消费者 / Hub
    participant C as 旧 Client

    U->>G: GET /ws?uid=alice&ts=...&sig=...
    G->>G: 检查 uid、票据时间戳和 HMAC-SHA256
    alt 缺少 uid 或签名无效
        G-->>U: HTTP 401
    else 校验通过
        G->>G: 校验 Origin 并尝试 WebSocket 升级
        alt 升级失败
            G-->>U: 握手错误
        else 升级成功
            G-->>U: HTTP 101
            G->>H: 注册新 Client，更新本机连接表
            opt 本机已有同一用户的连接
                H->>C: 尝试将 kick 放入旧 Client 的踢人通道
            end
            H->>R: SET 会话并附带 TTL 和 GET 选项
            alt 绑定失败
                R-->>H: 返回错误
                H-->>G: 返回绑定错误，网关记录警告
            else 绑定成功
                R-->>H: 返回原节点 ID（可能为空）
                opt 原节点是另一台网关
                    H->>S: 尝试 XADD kick 到原节点
                end
                H-->>G: 注册完成
            end
            G->>N: 启动写协程并进入读循环
        end
    end

    opt kick 已发布到旧网关
        Note over N,O: 旧网关异步消费
        O->>S: XREADGROUP 读取 kick
        S-->>O: 返回 kick
        O->>R: GET 重新读取用户归属
        alt 查询成功
            R-->>O: 返回当前节点 ID 或空值
            opt 路由已不指向旧网关且旧连接仍存在
                O->>C: 尝试将 kick 放入旧 Client 的踢人通道
            end
            O->>S: XACK
        else 查询失败
            R-->>O: 返回错误，交由 Stream 消费者重试
        end
    end
    opt 旧 Client 收到踢人通知
        C->>C: 写协程尝试发送 kick 帧后关闭连接
    end
    opt 同节点旧 Client 断开
        C->>H: Unregister，检查本机连接表
        H->>R: 保留本机新 Client，按旧连接所有权尝试清理
    end
    opt 跨节点旧 Client 断开，仍是旧网关本机的当前连接
        C->>O: Unregister，从旧网关的连接表删除
        O->>R: Lua CAS，仅当节点和旧连接 ID 都匹配时删除
    end
    opt 新 Client 断开，仍是当前网关本机的当前连接
        N->>H: 读循环退出并调用 Unregister
        H->>R: Lua CAS，仅当节点和当前连接 ID 都匹配时删除
    end
```

应用层 `ping` 和 WebSocket 控制帧 `Pong` 都会尝试刷新会话 TTL，Redis 中的节点与连接 ID 必须同时匹配。每个连接通过单写协程发送消息，有独立的有界发送队列，队列满时记录丢包指标。

### 图 2 · 消息落库、跨网关投递与离线补拉

```mermaid
sequenceDiagram
    participant A as 发送者
    participant G as 发送方 Client
    participant M as 发送方 Message Service
    participant D as MySQL
    participant R as Redis 路由 / 节点注册
    participant L as 发送方本机 Hub
    participant S as 目标网关 Redis Stream
    participant T as 目标网关消费者 / Hub
    participant F as 收件人 Client / Message Service
    participant B as 收件人

    A->>G: chat（msg_id、to 或 group_id、content）
    G->>M: HandleChat，使用连接绑定的 uid 作为 from
    opt 群聊
        M->>D: 查询群成员
        D-->>M: 返回成员列表或查询错误
    end
    break 单聊缺少 to，或群成员查询失败，或发送者不在群内
        M-->>G: 返回错误
        G-->>A: error
    end
    M->>D: 按唯一 msg_id 幂等写入 messages
    alt 写入失败
        D-->>M: 返回错误
        M-->>G: 返回错误
        G-->>A: error
    else 落库成功或命中已有记录
        D-->>M: 返回新序号或查询已有记录
        opt 首次写入
            loop 逐个收件人，群聊排除发送者
                M->>R: GET 用户所在节点
                R-->>M: 返回节点 ID、空值或错误
                alt 收件人在本机
                    M->>L: 本机投递
                    L->>F: 尝试将 chat 加入发送队列
                else 收件人在另一节点
                    M->>R: EXISTS 检查目标节点存活
                    R-->>M: 返回状态或错误
                    opt 目标节点存活
                        M->>S: 尝试 XADD chat 到目标 Stream
                        S-->>M: 返回成功或错误
                    end
                else 无路由或 Redis 查询失败
                    Note over M,D: 已保存的消息可由收件人补拉
                end
            end
        end
        M-->>G: 返回 ack（msg_id、seq）
        G-->>A: 写协程尝试发送已入队的 ack
    end

    opt 已写入目标 Stream
        Note over G,T: 目标消费与发送方 ack 异步进行
        T->>S: XREADGROUP 消费 chat
        S-->>T: 返回 chat
        T->>F: 尝试将 chat 加入本机发送队列
        alt 入队成功
            T->>S: XACK
        else 收件人已离线
            T->>S: XACK，待收件人补拉
        else 连接存在但入队失败
            Note over S,T: 条目保留为 Pending
            T->>S: XAUTOCLAIM 回收超时条目并重试
            opt 重试次数达到上限
                T->>S: XACK，待收件人补拉
            end
        end
    end

    opt 实时 chat 已入队
        F-->>B: 写协程尝试发送 chat
    end
    opt 收件人主动补拉
        B->>F: 发送 sync（last_seq）
        F->>D: 查询 id 大于 last_seq 的可见消息，升序最多 50 条
        alt 查询成功
            D-->>F: 返回单聊与当前群成员可见的群消息
            F-->>B: 写协程尝试发送已入队的 chat
        else 查询失败
            D-->>F: 返回错误
            F-->>B: error
        end
    end
```

`ack` 确认消息已落库。首次写入后，发送方网关先完成路由尝试，再尝试将 `ack` 加入发送队列。目标网关实时消息入队后即可 `XACK`，WebSocket 写协程独立运行。

`sync` 由客户端主动发起，按 `last_seq` 查询发给自己的单聊，以及当前所在群里由其他成员发送的消息。每次最多返回 50 个 `chat` 帧，客户端可用收到的最后一个消息序号继续补拉。测试页仅用包含 `history: true` 的历史消息更新游标，切换 UID 时从零开始。复现离线补拉时，可用控制台显式发送 `last_seq: 0`。

## 目录结构与模块职责

```text
go-im/
├── .github/workflows/ci.yml         # Go 格式检查、vet、竞态测试和构建
├── .gitignore
├── README.md
├── Dockerfile                       # 多阶段构建网关二进制，运行镜像包含测试页
├── go.mod                           # Go 版本与依赖
├── go.sum                           # 依赖校验和
├── cmd/server/main.go               # 装配各模块、启动网关和消费者、处理退出信号
├── config/config.go                 # 读取环境变量与默认值
├── internal/
│   ├── gateway/
│   │   ├── server.go                # HTTP 路由、HMAC 校验和 WebSocket 升级
│   │   ├── hub.go                   # 本机连接表、会话绑定、踢人与本地投递
│   │   └── client.go                # WebSocket 读写循环、发送队列与协议分派
│   ├── message/
│   │   ├── model.go                 # 消息、群成员及对应索引的 GORM 模型
│   │   ├── store.go                 # 消息存储接口
│   │   ├── mysql_store.go           # 自动迁移、幂等写入、群成员查询和离线查询
│   │   ├── service.go               # 单聊、群聊扇出、路由及离线补拉
│   │   ├── service_test.go          # 单聊幂等、群聊扇出及补拉的单元测试
│   │   └── stream.go                # Redis Stream 发布、消费组及 Pending 恢复
│   ├── metrics/metrics.go           # Prometheus 指标定义与注册
│   ├── protocol/packet.go           # WebSocket JSON 帧结构与类型常量
│   ├── registry/
│   │   ├── registry.go              # 节点注册与存活查询接口
│   │   └── redis_registry.go        # Redis TTL 注册、心跳续期、注销与发现
│   └── session/
│       ├── session.go               # 用户路由管理接口
│       └── redis_session.go         # 带 TTL 的 Redis 绑定和 Lua CAS 删除与续期
├── deploy/
│   ├── docker-compose.yml           # 双网关、MySQL、Redis 与 Prometheus
│   ├── init.sql                     # 数据库、消息表、群成员表与 g1 示例成员
│   └── prometheus.yml               # 网关采集目标与间隔
└── web/index.html                   # 手动连接、单聊和补拉的浏览器测试页
```

## 配置

下表为 `config/config.go` 中的默认值。环境变量未设置或为空时采用默认值。非法数值、端口或 Origin 会使启动失败。Compose 为网关配置容器内的 MySQL 与 Redis 地址，并从环境读取凭据。

| 环境变量 | 默认值 | 类型 / 单位 | 用途 |
| --- | --- | --- | --- |
| `NODE_ID` | `gw-1` | 字符串 | 网关节点 ID，参与节点注册、用户路由和 Stream 命名。多实例各用独立 ID。 |
| `HTTP_ADDR` | `:8081` | 字符串，监听地址 | HTTP 和 WebSocket 共用的监听地址，也写入节点注册键。 |
| `MYSQL_DSN` | 空字符串 | 字符串 | 可选的完整 DSN。设置时覆盖以下 MySQL 连接设置。 |
| `MYSQL_ADDR` | `127.0.0.1:3306` | 主机和端口 | MySQL 连接地址，默认数据库为 `go_im`。 |
| `MYSQL_USER` | `go_im` | 字符串 | 网关的 MySQL 应用账号。 |
| `MYSQL_PASSWORD` | 空字符串 | 字符串 | MySQL 应用账号的密码，Compose 要求设置。 |
| `REDIS_ADDR` | `127.0.0.1:6379` | 字符串，主机和端口 | Redis 连接地址，用于节点注册、会话和 Stream。 |
| `REDIS_PASS` | 空字符串 | 字符串 | Redis 连接密码。 |
| `REDIS_DB` | `0` | 整数，库编号 | Redis 逻辑库编号。 |
| `HEARTBEAT_TTL_SEC` | `15` | 整数，秒 | 网关节点注册 TTL，也用于计算续约间隔。 |
| `SESSION_TTL_SEC` | `60` | 整数，秒 | 用户路由绑定和续期的 TTL。 |
| `SEND_BUF_SIZE` | `256` | 整数，帧数 | 每个 WebSocket 连接的发送队列容量。 |
| `AUTH_SECRET` | 空字符串 | 字符串 | WebSocket 票据签名密钥。默认拒绝空密钥握手。 |
| `ALLOW_INSECURE_DEV_AUTH` | `false` | 布尔 | 本地开发时可显式设为 `true`，允许空密钥模式。 |
| `ALLOWED_ORIGINS` | 空字符串 | 逗号分隔的 Origin | 默认允许同源，或同协议的回环地址互访。 |
| `AUTH_TOKEN_TTL_SEC` | `300` | 整数，秒 | WebSocket 票据相对网关时间允许的偏差。 |
| `OPERATION_TIMEOUT_SEC` | `3` | 整数，秒 | WebSocket 单次后端操作的超时，亦用作 MySQL 默认网络超时。 |

已认证的签发端按 UID 原文生成 `hex(HMAC-SHA256(AUTH_SECRET, uid + ":" + ts))`，其中 `ts` 为 Unix 秒。客户端连接 `/ws?uid=<uid>&ts=<ts>&sig=<hex>`，或在内置测试页填入短期票据。公开部署时通过 TLS 代理提供 WSS，并在 `ALLOWED_ORIGINS` 中填写浏览器访问的 HTTPS Origin。代理日志应省略握手 URL 的查询串。

## 快速启动与本地开发

以下命令均从项目根目录运行。本地 Go 版本要求见 `go.mod`（Go 1.26.0）。

### 1. 无需中间件，运行单元测试

```bash
go test -v ./...
go test -race -v ./...
go vet ./...
```

消息服务测试使用内存存储与 MySQL 回调替身。前端游标与日志测试可用 `node web/index_test.js` 运行。节点注册与会话测试通过 Redis 客户端钩子验证命令参数和响应处理，指标测试读取 Prometheus 默认注册表。

### 2. 本地运行网关

宿主机运行 `go run ./cmd/server` 时，将 `MYSQL_ADDR`、`MYSQL_USER`、`MYSQL_PASSWORD`、`REDIS_ADDR` 和 `REDIS_PASS` 指向本机可访问的开发实例。下方 Compose 的 MySQL 和 Redis 只在容器网络中可用。

### 3. 用 Docker Compose 启动双网关

先在环境中设置独立的 `MYSQL_ROOT_PASSWORD`、`MYSQL_PASSWORD` 和 `REDIS_PASSWORD`，并配置 `AUTH_SECRET`。仅在隔离的本地演示环境中使用 `ALLOW_INSECURE_DEV_AUTH=true`。

```bash
docker compose -f deploy/docker-compose.yml up -d --build --wait
```

Compose 启动 MySQL 8.4、Redis 7、双网关（8081、8082）和 Prometheus（9090）。MySQL 首次初始化数据卷时创建应用账号、导入表结构和示例群 `g1`。已有数据卷升级前请备份，并在 MySQL 中轮换旧 root 凭据、撤销远程 root 账号、创建或更新应用账号。MySQL 镜像的环境变量在首次初始化时生效。网关启动迁移会更新存量标识符列的排序规则，应用账号需有相应迁移权限。

打开 [gw-1 测试页](http://localhost:8081/) 和 [gw-2 测试页](http://localhost:8082/)，分别以 `alice` 和 `bob` 连接。群聊可通过 WebSocket 客户端发送以下 JSON，发送者需为 `g1` 成员，每条新消息应使用新的 `msg_id`。

```json
{"type":"chat","msg_id":"demo-group-001","group_id":"g1","content":"你好，g1"}
```

### 健康检查与 Prometheus

```bash
curl -fsS http://localhost:8081/healthz
curl -fsS http://localhost:8082/healthz
curl -fsS http://localhost:8081/metrics
curl -fsS http://localhost:8082/metrics
```

- `/healthz` 返回 HTTP 200 和 JSON 字段 `status`、`node_id`、`online`，反映网关 HTTP 服务与本机 Hub 在线用户数。
- `/metrics` 暴露网关进程指标。Compose 中的 Prometheus 每 5 秒采集 `gateway-1:8081` 和 `gateway-2:8082`，可在 [Prometheus Targets](http://localhost:9090/targets) 查看采集状态。

| 指标 | 含义 |
| --- | --- |
| `im_active_connections` | 本机 Hub 跟踪的在线连接数。 |
| `im_messages_total{chat_type,status}` | 按单聊或群聊及处理状态统计，例如本地入队、Stream 转发、离线降级和单聊重复提交。群聊按成员记录路由结果。 |
| `im_send_queue_dropped_total` | 发送队列已满时丢弃的帧数。 |
| `im_stream_consume_total{status}` | Stream 消费计数，包括 `ack`、`retry`、`invalid` 和 `degraded`。 |
| `im_message_delivery_duration_seconds` | 网关处理入站 `chat` 的耗时直方图，单位为秒。 |

## 4 个故障场景手动验证清单

使用上面的隔离本地 Compose 环境，设置 `ALLOW_INSECURE_DEV_AUTH=true` 并保持 `AUTH_SECRET` 为空。在测试页的浏览器控制台运行下方代码。每次重跑整套验证时刷新页面，以关闭上次的连接并生成新的消息 ID。

```js
const drillSocket = (port, uid) => {
  const socket = new WebSocket(`ws://localhost:${port}/ws?uid=${encodeURIComponent(uid)}`);
  socket.onopen = () => console.log(uid, 'connected');
  socket.onmessage = e => console.log(uid, JSON.parse(e.data));
  return socket;
};
const sendDrill = (socket, packet) => socket.send(JSON.stringify(packet));
const drillId = 'drill-' + Date.now();
const drillAlice = drillSocket(8081, 'alice');
let drillBob = drillSocket(8082, 'bob');
```

1. **重复投递幂等**。等两个连接打开后，执行两次 `sendDrill(drillAlice, {type:'chat',msg_id:drillId,to:'bob',content:'dedupe'})`。预期 alice 收到两个相同序号的 `ack`，bob 收到一条 `chat`。用下面的 SQL 检查本次 `drillId` 的计数为 1。

   ```bash
   docker exec go-im-mysql sh -c 'MYSQL_PWD="$MYSQL_PASSWORD" mysql -u "$MYSQL_USER" go_im -e "SELECT msg_id, COUNT(*) FROM messages GROUP BY msg_id;"'
   ```

2. **网关宕机与离线补拉**。执行 `docker kill gateway-2`，等待超过默认的 15 秒节点 TTL，再运行 `docker exec go-im-redis redis-cli EXISTS im:node:gw-2`，预期返回 0。执行 `sendDrill(drillAlice, {type:'chat',msg_id:drillId+'-down',to:'bob',content:'offline'})` 并等到 `ack`。执行 `docker start gateway-2`，等 `8082/healthz` 可访问后，在控制台执行 `drillBob = drillSocket(8082, 'bob')`。连接打开后执行 `sendDrill(drillBob, {type:'sync',last_seq:0})`，预期补拉到 `drillId+'-down'`。如果已有较多历史消息，用每页末条消息的 `seq` 继续补拉。

3. **消费者重启清理 Pending**。停止目标网关，通过 `XREADGROUP` 以同名消费者 `gw-2` 领取测试条目，使其进入 Pending。首次 `XPENDING` 预期大于 0。重启后重复执行最后一条命令，预期 Pending 数归零。这里的测试条目直接写入 Redis，收件人 `drill-offline` 应保持离线，以验证消费者对离线条目的确认行为。

   ```bash
   docker stop gateway-2
   docker exec go-im-redis redis-cli XADD im:stream:gw:gw-2 '*' payload '{"type":"chat","to":"drill-offline"}'
   docker exec go-im-redis redis-cli XREADGROUP GROUP gw-group gw-2 COUNT 32 STREAMS im:stream:gw:gw-2 '>'
   docker exec go-im-redis redis-cli XPENDING im:stream:gw:gw-2 gw-group
   docker start gateway-2
   docker exec go-im-redis redis-cli XPENDING im:stream:gw:gw-2 gw-group
   ```

4. **Redis 短时不可用与恢复**。等 `gateway-2` 恢复服务，执行 `drillBob = drillSocket(8082, 'bob')` 并等到连接打开，然后执行 `docker pause go-im-redis`。发送 `sendDrill(drillAlice, {type:'chat',msg_id:drillId+'-redis',to:'bob',content:'redis paused'})`，等路由查询超时并收到 `ack`，预期 bob 未实时收到该消息。执行 `docker unpause go-im-redis`，再用 bob 发送 `sendDrill(drillBob, {type:'sync',last_seq:0})` 补拉该消息。待节点心跳恢复后，若 bob 的路由键在暂停期间过期，重新连接 bob 以建立路由。再发送一条带新 `msg_id` 的消息，预期恢复实时投递。
