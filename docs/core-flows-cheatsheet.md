# go-im 核心链路全景速查卡

> 覆盖整个 `go-im` 系统的 4 条核心业务链路、代码位置与面试高频设计亮点，适合快速复盘与面试前速览。

---

## 链路 1：发单聊消息（Alice 发给 Bob）

**核心文件**：`internal/gateway/client.go` → `internal/message/service.go` → `internal/message/mysql_store.go` → `cmd/server/main.go`

**完整流程**：
`Alice 浏览器` → `gw-1 的 Client.readPump 收包` → `Service 先写 MySQL（msg_id 唯一索引幂等 + 自增主键当 seq）` → `查 Redis 路由 im:session:bob`：
- **离线**：直接结束（靠 MySQL 离线补拉兜底）
- **同机（也在 `gw-1`）**：直接塞进本机 Bob 的 `sendCh`（不走 Redis Stream）
- **跨机（在 `gw-2`）**：先查 `gw-2` 存活（`IsNodeAlive`）→ `XADD` 写进 `gw-2` 的 Redis Stream → `gw-2` 消费塞进 Bob 的 `sendCh` → Bob 的唯一写协程 `writePump` 推出去，同时给 Alice 回 `ACK`

**核心设计亮点**：
- **先落库再推送**：消息只要成功写入 MySQL 就绝对不会丢；客户端重发相同 `msg_id` 时，MySQL 触发 1062 唯一键冲突，反查并核对一致后只补回原 `seq` 的 `ACK`，不再重复推给 Bob。
- **单写协程 + `sendCh` 背压**：每个连接只有一个 `writePump` 写 WebSocket（杜绝并发写 socket 竞争 + 保证消息 FIFO 有序）；`Enqueue` 队列满时通过 `select + default` 非阻塞丢包并记指标，防止慢客户端拖死上游协程。

---

## 链路 2：上线鉴权 + 同机/跨机重复登录互踢

**核心文件**：`internal/gateway/server.go` → `internal/gateway/hub.go` → `internal/session/redis_session.go` → `internal/gateway/client.go`

**完整流程**：
`客户端连 /ws?uid=&ts=&sig=` → `server.go 验 HMAC-SHA256 票据 & 停机门禁 beginHandshake` → `升级 WebSocket` → `新建 Client 会话替身` → `Hub.Register`：
- **本机有旧连接**：直接往旧连接 `kickCh` 塞踢人包
- **写 Redis 路由 `im:session:{uid} = nodeID + connID`**（`SET ... GET` 原子拿到旧节点 `prevNode`）
- **旧连接在另一台网关**：发 `kick` 到旧网关的 Redis Stream → 旧网关消费前**二次回查 Redis**，确认当前归属已不在本机才踢旧连接

**核心设计亮点**：
- **64 槽分段锁 + 内存短锁**：按 `UserID` 哈希分段加锁串行化同一用户的并发登录；全局锁 `h.mu` 改完内存立刻释放，绝不在持有全局锁时做 Redis 网络 IO，保障高并发吞吐。
- **Redis Lua 原子 CAS 防误删**：路由值拼接每次连接随机生成的 `connID`，旧连接断开清理或心跳续期时用 Lua 原子比对 `nodeID + connID`，防止同机或跨机旧连接误删新连接会话。

---

## 链路 3：群聊扇出 + 离线消息补拉

**核心文件**：`internal/message/service.go` → `internal/message/mysql_store.go` → `internal/gateway/client.go`

**完整流程**：
- **群聊**：查 MySQL 群成员 → 校验发送者在群内 → **MySQL 只存 1 份消息** → 遍历群成员（跳过发送者自己），逐个复用链路 1 的 `deliverToUser` 在线扇出。
- **离线补拉**：用户重连发 `sync(last_seq)` → 查 MySQL `id > last_seq`（含单聊 + 所在群聊），**每次最多分页拉 50 条** → 标上 `History=true` 推回客户端。

**核心设计亮点**：
- **写一份存储 + 在线推送扇出**：不管群里有多少人，数据库只插 1 条记录不浪费磁盘，在线推送直接复用单聊投递链路。
- **分页限制 50 条/次**：防止用户长时间离线积压大量消息，上线一次性拉取打爆内存和 `sendCh`（默认容量 256）。

---

## 链路 4：节点心跳、Stream 故障恢复与优雅停机

**核心文件**：`internal/registry/redis_registry.go` → `internal/message/stream.go` → `cmd/server/main.go`

**完整流程**：
- **节点保活（租约机制）**：每个网关启动后往 Redis 写 `im:node:{nodeID}`（带 TTL，如 15s），后台每 `TTL/3`（5s）续命；若进程宕机，TTL 到期自动摘除，其他节点查 `IsNodeAlive` 即可感知并降级。
- **跨机故障恢复（两道保险）**：
  1. **第一道（Redis Stream 尽力实时送达）**：消费组取消息后留在 Pending 未签收列表，塞进 `sendCh` 成功才 `XACK`；崩溃重启先补读 Pending（`"0"`）再读新消息（`">"`）；定时 `XAUTOCLAIM` 捞超时消息，最多重试 3 次。
  2. **第二道（MySQL 终极兜底）**：重试满 3 次仍失败或用户已离线，强制 `XACK` 放过防止队列死循环，靠 MySQL 持久化 + `seq` + `sync` 保证绝对不丢消息。
- **优雅停机（4 步顺序）**：收到退出信号（`SIGINT`/`SIGTERM`）→ ① 停 HTTP 拒接新连接 → ② 关所有在线 WS 连接并清 Redis 会话 → ③ `cancel()` 叫停后台 Stream 消费者和心跳协程并等它们退出（`<-done`，带超时防卡死，防止僵尸节点复活）→ ④ 最后 `Unregister` 主动删掉节点键。
