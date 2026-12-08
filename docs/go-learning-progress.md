# Go + go-im 学习进度单

> 每次过完一小关就打勾 `[x]` 并记下核心一句话，下次直接接着 `[ ]` 往下学，绝不重头来。

---

## 阶段一：Go 极简语法过关（每步只学 1 个概念）

- [x] **第 1 步：变量与函数**
  - 定义变量用 `:=`，修改用 `=`
  - 函数参数“名字在前，类型在后”：`func sayHi(name string) string`
- [x] **第 2 步：`if`、`for`、多返回值与 `_`**
  - `if` / `for` 不加小括号；死循环直接写 `for {}`
  - Go 没有 `try/catch`，函数常返回 `(结果, error)`：没出错 `err == nil`，出错了 `err != nil`
  - 不需要的返回值用 `_` 丢弃
- [x] **第 3 步：结构体 `struct`、方法与指针 `* / &`**
  - `struct` 把字段打包在一起；Go 传参默认复印一份（值传递）
  - `&u` 取地址，`*User` 是指针类型；想修改原件就传 `&u`，函数参数写 `*User`
- [x] **第 4 步：切片 `slice` 与哈希表 `map`**
  - 切片 `[]T` 用 `append` 追加，遍历只取值写 `for _, v := range list`
  - `map` 用 `make(map[K]V)` 初始化，查值用 `val, ok := m[k]`，注意 `map` 非并发安全（需加锁）
- [x] **第 5 步：接口 `interface` 与 `defer`**
  - Go 是隐式接口：结构体只要实现了接口里的所有方法，就自动满足该接口（无需 `implements`）
  - `defer` 延迟到函数退出前执行，多个 `defer` 按后进先出（倒序）执行
- [x] **第 6 步：并发三件套 `go`、`chan`、`select`**
  - `go` 启动轻量级协程；`chan` 管道传数据（数据顺着箭头流动，`close` 后读不阻塞但不可重复 close）
  - `select` 多路监听管道：无 `default` 时阻塞等待，有 `default` 时非阻塞

---

## 阶段二：按链路吃透 `go-im` 项目源码

- [x] **链路 1：发单聊消息 → MySQL 幂等落库 → 跨网关送达**
  - 完整闭环：`Client.readPump` 收包 → `Service` 先用 MySQL `msg_id` 唯一索引幂等落库拿 `seq` → 查 Redis 路由（离线跳过 / 本机直塞 `sendCh` / 跨机查节点存活后写 Redis Stream）→ 目标网关消费塞进 Bob 的 `sendCh` → `writePump` 推给浏览器，同时回 `ACK` 给 Alice
  - 关键兜底：目标网关消费时发现用户已下线（`!online`）直接 `XACK` 放过，靠 MySQL 离线补拉兜底
- [x] **链路 2：上线鉴权 + 同机/跨机重复登录互踢**
  - `server.go`：校验 HMAC 票据 + `beginHandshake` 停机门禁 → 升级 WebSocket → 建 `Client` 替身 → `Hub.Register` → `Client.Start`
  - `hub.go`：64 槽分段锁按 `UserID` 串行化绑定，全局锁 `h.mu` 改完内存立刻释放（不等 Redis 网络 IO）；同机直接塞 `kickCh`，跨机靠 Redis `SET ... GET` 拿到 `prevNode` 发 `kick` 到旧网关 Stream（旧网关消费前二次回查 Redis 确认归属）
  - `redis_session.go`：会话值存 `nodeID + connID`，断开清理和续期用 Redis Lua 原子 CAS 比对，防止同机/跨机旧连接误删新连接会话
- [x] **链路 3：群聊扇出 + 离线消息补拉 `sync`**
  - 群聊：查群成员校验权限 → MySQL 只存 1 份（写一份存储）→ 遍历成员跳过自己，复用 `deliverToUser` 在线扇出
  - 离线补拉：按 `id > last_seq` 每次最多查 50 条（分页防打爆内存和 `sendCh`），标 `History=true` 推回客户端
- [x] **链路 4：节点心跳、Redis Stream 恢复与优雅停机**
  - 节点保活（`redis_registry.go`）：写入带 TTL 的 `im:node:{nodeID}`，每 `TTL/3` 续命；宕机后 TTL 到期自动摘除
  - Stream 故障恢复（`stream.go`）：消费组取消息后留在 Pending，成功才 `XACK`；重启先补 Pending（`"0"`）再读新消息（`">"`），定时 `XAUTOCLAIM` 捞超时，最多重试 3 次或用户离线就强制 `XACK` 降级靠 MySQL 补拉
  - 优雅停机（`main.go`）：停 HTTP 拒新连 → 关 WS 清 Redis 会话 → `cancel()` 停消费者和心跳并等它们退出 → 最后 `Unregister` 删节点键

---

## 阶段三：面试冲刺

- [ ] **Go 面试高频底层 5 题**：Slice / Map / Channel / GMP / GC ← **当前进度**
- [ ] **`go-im` 模拟面试拷打**

---

## 易错小笔记
- `divide(10, 0)` 因为触发了 `b == 0` 报错，所以返回的 `err` 是 **非空**（`err != nil`）；只有正常没出错时，`err` 才是 `nil`（空）。
