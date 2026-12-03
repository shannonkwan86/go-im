# go-im 面试复盘与高频问答笔记

> 持续更新的面试自测记录：每通过一个问题就沉淀下来，考前直接通读即可。

---

## Q1：多网关架构（`gw-1` / `gw-2`）定位与内存隔离

**面试官问题**：
> 你项目里的 `gw-1` 和 `gw-2` 是现成中间件（比如 Nginx）吗？为什么要起两个？它们之间内存互通吗？

**你的回答**：
- 这两个不是现成的中间件，而是自己写并启动的多网关可水平扩展架构。
- 目的是解决 WebSocket 长连接单机连接数上限等问题。
- 它们之间内存不能互通。

**补充与加分口径**：
1. **高可用兜底**：除了扛单机长连接数上限，多实例还能避免单点故障——挂了一台网关，客户端重连到另一台还能继续通信。
2. **自然引出后续架构**：答完“内存不互通”后，顺嘴接一句：*“正因为内存不互通，所以引入 Redis 维护全局的 `用户 -> 网关` 路由表（`im:session:{uid}`），并用 Redis Stream 做跨网关消息转发与踢人。”*
3. **和 Nginx 区分**：Nginx/Kong 是通用 HTTP 反向代理网关；我们这里的 Gateway 是**自研长连接接入服务器**，需要自己维护连接池、单写协程、心跳和踢人状态。

**对应代码位置**：
- 容器编排与双实例环境变量：[docker-compose.yml](file:///home/gsh/Code/Projects/go-im/deploy/docker-compose.yml#L33-L58)
- 网关启动入口：[main.go](file:///home/gsh/Code/Projects/go-im/cmd/server/main.go#L25-L108)

---

## Q2：为什么采用“独立发送队列 + 单写协程”模型

**面试官问题**：
> 假设多人同时给连在 `gw-1` 上的 Alice 发消息，为什么不能让多个协程各自直接调 `WriteMessage` 往连接里写？你们是怎么解决的？

**你的回答**：
- 多协程直接写会导致信息错乱和同时踩入缓冲的问题。
- 每个连接只起一个写协程，用队列维护要发送的信息，按写入的时间顺序依次发送。

**补充与加分口径**：
1. **点明底层约束**：`gorilla/websocket` 明确不支持并发写，多协程同时写会触发数据竞争甚至直接 `panic` / 帧损坏；单写协程（`writePump`）把并发写收口成串行写，同时天然保证同一连接上消息严格 FIFO 有序。
2. **背压隔离（高频追问点）**：每个连接独享一个带缓冲 channel（`sendCh`，容量 256），写入端用 `select + default` **非阻塞入队**；如果某个慢客户端网络卡死导致队列满，直接丢弃并记录 `im_send_queue_dropped_total` 指标（后续靠 MySQL 离线补拉兜底），不会阻塞消息分发协程、避免一个慢连接拖垮整台网关。
3. **优雅踢人（`kickCh`）**：踢人也交给同一个 `writePump` 通过独立的 `kickCh` 处理，确保先把 `TypeKick` 帧写完再关闭 socket，不和业务消息并发抢写。

**对应代码位置**：
- `Enqueue` 非阻塞背压与 `writePump` 单写协程：[client.go](file:///home/gsh/Code/Projects/go-im/internal/gateway/client.go#L60-L137)

---

## Q3：断线清理的跨节点竞态与 Lua CAS 防误删

**面试官问题**：
> Alice 原来连在 `gw-2`，闪断并在 1 秒内重连到 `gw-1`（Redis 已更新为 `gw-1`）。5 秒后 `gw-2` 才发现旧连接断开，触发断线清理：
> 1. 直接执行 `DEL im:session:alice` 会导致什么后果？
> 2. 为什么不能先 `GET` 判断再 `DEL`？
> 3. 项目里是怎么彻底防住的？

**你的回答**：
- 会把新重连到 `gw-1` 的状态误删掉。
- 因为存在并发，`GET` 完之后值可能被改掉，导致 `DEL` 删错。
- 使用了 Redis 解决。

**纠正与加分口径**：
1. **精准描述后果**：直接 `DEL` **不会断开 `gw-1` 的连接**，但会把 Redis 里的全局路由删空，导致系统误判 Alice 离线，后续实时消息全部无法推送（只能落库等离线补拉）。
2. **非原子窗口**：Go 里分两次发 `GET` 和 `DEL` 是两次独立网络往返，中间窗口可能被 `gw-1` 的 `Bind` 插入。
3. **核心关键词（必背）**：**利用 Redis 单线程原子执行 Lua 脚本的特性，把 `GET` 比对和 `DEL` 打包成一个原子 CAS（Compare-And-Delete）操作**——仅当 `GET == "gw-2"` 时才 `DEL`，否则返回 `0` 什么也不干。
4. **同机补充**：本地 `Hub.Unregister` 删 `map[userID]*Client` 时，同样先比对指针 `h.clients[uid] == client` 才删除，防止同机重连被旧连接误删。

**对应代码位置**：
- Redis Lua CAS 脚本：[redis_session.go](file:///home/gsh/Code/Projects/go-im/internal/session/redis_session.go#L14-L55)
- 本地指针比对清理：[hub.go](file:///home/gsh/Code/Projects/go-im/internal/gateway/hub.go#L84-L105)

---

## Q4：WebSocket 无状态 HMAC-SHA256 鉴权与局限

**面试官问题**：
> 假设黑客抓包看到了 Alice 连网关的完整地址 `ws://.../ws?uid=alice&sig=e3b0c4...`：
> 1. 把 `uid=alice` 改成 `uid=bob`（`sig` 不变）去连，能连上吗？为什么？
> 2. 啥也不改，直接原样拿 Alice 的这个地址去连，能连上吗？这暴露了极简 HMAC 鉴权的什么局限？

**你的回答**：
- 不能，因为 `sig` 是用 `alice` 和密钥一起哈希计算得到的值，`bob` 对应的不是这个 `sig`。
- 原样拿去连能连上，暴露了没有时间因素，所以可以被复用。

**补充与加分口径**：
1. **无状态验签优势**：网关不需要查数据库或维护 Token 状态表，只要多台网关配置同一个 `AUTH_SECRET`，就能各自独立用 `HMAC-SHA256(uid, secret)` 现场验签，天然适合多实例水平扩展。
2. **工程安全细节**：
   - 使用 `hmac.Equal` 做常量时间比对，防时序攻击；
   - Gin 日志配置 `SkipQueryString: true`，防止 `?sig=...` 被写入访问日志泄露。
3. **生产演进方案**：针对“抓包复用 / 无过期时间”的局限，生产环境直接上 **WSS（TLS 加密传输防抓包）** + **JWT（载荷内带 `uid` 与 `exp` 过期时间并签名）**，网关侧依然保持无状态验签，架构无需改动。

**对应代码位置**：
- 日志脱敏与 HMAC-SHA256 校验：[server.go](file:///home/gsh/Code/Projects/go-im/internal/gateway/server.go#L33-L81)

---

## Q5：跨网关重复登录踢人为什么要二次查 Redis

**面试官问题**：
> Alice 从 `gw-2` 换设备连上了 `gw-1`，`gw-1` 往 `gw-2` 的 Redis Stream 发了一条 `kick` 消息。为什么 `gw-2` 消费到这条 `kick` 后，不能直接把本地的 Alice 踢掉，还要先查一次 Redis 里的 `im:session:alice`？

**你的回答**：
- 确认 Alice 是真掉线了还是登上其他网关了，登着 `gw-1` 就不应该执行直接删除 session 的操作。

**纠正与加分口径**：
1. **先分清动作**：`gw-2` 收到 `TypeKick` 时**不是去删 Redis session**，而是决定**要不要把本机（`gw-2`）上 Alice 的 WebSocket 连接踢掉**。
2. **核心竞态时间线（必记）**：
   - `t=0`：Alice 连在 `gw-2`；
   - `t=1`：Alice 登录 `gw-1` → Redis 改为 `gw-1`，`gw-1` 往 `gw-2` 发 `kick`；
   - `t=2`：**在 `kick` 还没送达 `gw-2` 前**，Alice 又切回 `gw-2` 重连，Redis 变回 `gw-2`，`gw-2` 持有的是**最新合法连接**；
   - `t=3`：`t=1` 那条延迟的 `kick` 才送到 `gw-2`。
3. **二次校验的作用**：`gw-2` 消费到 `TypeKick` 后先查 `sessMgr.GetUserGateway(ctx, pkt.To)`，**只有确认当前路由 `!= "gw-2"` 时才调用 `hub.KickLocalUser`**；如果查出来已经是 `gw-2`，说明用户已合法重连回来，直接忽略这条过期踢人消息，避免误杀新连接。
4. **优雅踢人收尾**：真正踢人时往 `client.kickCh` 投递，`writePump` 先写出 `TypeKick` 提示帧再关闭底层 socket。

**对应代码位置**：
- 跨节点踢人回调与二次查 Redis：[main.go](file:///home/gsh/Code/Projects/go-im/cmd/server/main.go#L66-L82)
- `KickLocalUser` 与 `kickCh` 优雅关闭：[hub.go](file:///home/gsh/Code/Projects/go-im/internal/gateway/hub.go#L72-L81)、[client.go](file:///home/gsh/Code/Projects/go-im/internal/gateway/client.go#L55-L64)

---

## Q6：消息幂等持久化（`msg_id` + `INSERT IGNORE`）与“先落库再投递”

**面试官问题**：
> 1. 为什么唯一消息 ID（`msg_id`）必须由客户端生成，而不能由服务端生成？
> 2. 为什么用 `UNIQUE KEY` + `INSERT IGNORE`（`OnConflict DoNothing`）防重，而不在代码里先 `SELECT` 再 `INSERT`？发现重复时为什么还要回正常 `ACK`？
> 3. 为什么要“先写 MySQL 落库，再推送给对方”，不能反过来？

**你的回答**：
- 为了幂等性考虑，客户端重发时携带同一个 UUID，服务端才能识别出是同一条消息。
- 并发场景下（如跨网关重连重发、旧连接未断新连接重发）两次 `SELECT` 可能同时查到空再同时 `INSERT`，违背幂等；改用唯一索引 + `INSERT IGNORE` 由数据库原子防重。重复时返回正常 `ACK` 让客户端确认已收到、停止重试。
- 先落库再推送，防止断网断电等异常导致消息丢失。

**补充与加分口径**：
1. **并发来源（面试追问点）**：单写协程 `writePump` 只管下行写回客户端；上行在用户**跨网关闪断重连重发**（`gw-1` 还没返回，`gw-2` 收到重发）或同机重连瞬间，依然会出现多协程/多实例并发写同一个 `msg_id`。
2. **重复请求的两步处理**：`RowsAffected == 0` 时，一方面 `SELECT` 查回原 `seq` 返回正常 `ACK` 终止客户端重试；另一方面 `service.go` 看到 `inserted == false` **直接 `return` 跳过 `deliverToUser`**，确保接收方绝不收到第二条。
3. **防止“幽灵消息”**：如果先推送再写库，一旦写库失败，对方屏幕上看到了消息但历史记录里没有（数据不一致）；先写库后推送，只要 MySQL 成功就具备权威落盘，后面任何投递失败都能靠重连 `sync` 补拉兜底。
4. **自增 `id` 当 `seq` 的演进**：单库下自增 `id` 天然单调递增且命中 `(to_user_id, id)` 联合索引；未来分库分表时可演进为雪花算法或按会话维度的 Redis `INCR` 发号。

**对应代码位置**：
- `OnConflict DoNothing` 幂等落库：[mysql_store.go](file:///home/gsh/Code/Projects/go-im/internal/message/mysql_store.go#L25-L44)
- 重复消息直接回 ACK 跳过投递：[service.go](file:///home/gsh/Code/Projects/go-im/internal/message/service.go#L75-L109)

---

## Q7：群聊读扩散扇出与 Redis TTL 故障节点自动摘除

**面试官问题**：
> 1. 100 人的群发 1 条群消息，MySQL `messages` 表存几条记录？这是读扩散还是写扩散？扇出时为什么要拷贝包并改写 `memberPkt.To`？
> 2. 网关节点租约 TTL 是 15 秒，为什么每 5 秒（`TTL / 3`）续期一次，而不是每 15 秒续一次？
> 3. Redis 里已经有 `im:session:bob -> gw-2`（TTL 60 秒）了，为什么转发前还要多查一次 `im:node:gw-2`（TTL 15 秒）？

**你的回答**：
- 存储层只写 1 条、多人读取，属于读扩散，避免写扩散带来过多写入与复杂度；扇出改写 `To` 用于复用单聊路由逻辑。
- 心跳续约卡 15 秒太死容易出问题。
- 网关宕机后的第 16~60 秒之间，节点已死但用户路由 `im:session` 还没过期，多查一步 `im:node` 可以避免路由到已死节点。

**补充与加分口径**：
1. **读扩散存储 + 在线扇出推送**：存储层只插 1 条群消息避免写放大；推送层遍历 `group_members`（跳过发送者）复用 `deliverToUser`，**关键是群消息原始包 `To` 为空（只有 `GroupID`）**，跨网关发到 `gw-2` Stream 后消费端按 `pkt.To` 查本地 `Hub`，所以必须拷贝副本并改写 `memberPkt.To = memberID`。
2. **大群演进（顺带提一句加分）**：几百人小群实时扇出足够快；万人大群扇出开销大，可演进为弱通知 + 客户端按群游标主动拉取。
3. **`TTL / 3` 续约容错**：留出网络抖动和短暂 GC 停顿的容错余量——丢 1~2 次心跳不会把活节点误判宕机，而真宕机最多 15 秒自动过期摘除。
4. **双 TTL 配合防死节点堆积**：`im:session`（60s）与 `im:node`（15s）分离，转发前先 `IsNodeAlive` 校验，一旦节点宕机 15 秒内即识别并直接走 `node_down_degraded` 降级离线，等用户重连后从 MySQL 补拉。

**对应代码位置**：
- 群聊校验、读扩散落库与成员扇出：[service.go](file:///home/gsh/Code/Projects/go-im/internal/message/service.go#L112-L186)
- 节点 TTL 注册与 `TTL / 3` 心跳续约：[redis_registry.go](file:///home/gsh/Code/Projects/go-im/internal/registry/redis_registry.go#L33-L71)
