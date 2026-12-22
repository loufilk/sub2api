# backend/AGENTS.md — Sub2API Go 后端架构、计费不变量与高并发数据面规范

> **前置关联**：本文件涵盖 `backend/`（`cmd/`、`internal/`、`ent/`、`migrations/`）全部 Go 规范。跨模块仓库谱系、安全脱敏规范与 Go `1.27.5` 同步清单见 [`../AGENTS.md`](../AGENTS.md)；若操作员环境已安装本地运维压测技能 `~/.agents/skills/sub2api-ops-perf/SKILL.md`（`sub2api-ops-perf`），执行节点运维或离线压测前须一并加载。**严禁写入任何真实密钥或连接生产库执行迁移/测试**。

---

## 1. 四层架构边界、`depguard` 禁令与代码生成

### 1.1 目录职责与 `depguard` 强制分层（`backend/.golangci.yml`）

- **分层流向**：`internal/server` + `internal/handler` → `internal/service` → `internal/repository` + `internal/pkg`（外加 `cmd/server` Wire 组装与 `internal/regional` 跨区槽位/账本控制面）：
  - `cmd/server/`：入口、`VERSION`、迁移 CLI 与 Wire（`wire.go` → `wire_gen.go`；`cmd/` 另含 `cleanup-ingress-reject-logs`、`jwtgen`、`profit-preview`、`fullapp-fixture`、`issue1166-fixture`）。
  - `internal/server/`：HTTP/H2C/优雅停机（`graceful`/`drain`）、路由（`routes/`）与中间件（`middleware/`：API Key 准入、请求体预算、SSE `[DONE]` 扫描）。
  - `internal/handler/`：协议网关（`openai_chat_completions.go`、`openai_gateway_handler.go`、`failover_loop.go`、`gateway_handler*.go`、`openai_live.go`）、管理接口（`handler/admin/`）及 `dto/`。
  - `internal/service/`：选路调度、实时准入（`openai_turn_admission.go`）、协议转换/改写、时区绑定、异步/合并计费（`gateway_usage_billing.go`、`usage_billing_outbox.go`）、`token-guard-v2`、风控监控。
  - `internal/repository/`：PG/Ent/SQL 快照与计费事务（`usage_billing_*.go`、`gateway_request_admission.go`、`migrations_runner.go`）、Redis 槽位/粘性会话/缓存、上游传输（`http_upstream*.go`）。
  - `internal/pkg/`：无状态协议与工具（`apicompat`、`openai`、`claude`、`gemini`、`geminicli`、`httputil`、`poolguard`、`tlsfingerprint`、`timezone`）。
- **`depguard` 导入红线（`golangci-lint` `v2.14.0` 强拦截）**：
  1. `internal/handler/**` **严禁直接导入** `internal/repository`、`gorm.io/gorm` 或 `github.com/redis/go-redis/v9`。
  2. `internal/service/**`（除 `.golangci.yml` 显式豁免的 `wire.go` 与 5 个 `ops_*` 文件外）**严禁直接导入** `internal/repository`、`gorm.io/gorm` 或 `github.com/redis/go-redis/v9`。所有持久化与外部传输依赖必须在 `internal/service` 定义接口，由 `internal/repository` 实现并通过 Wire 注入。
  3. **接口变更同步补桩**：向任何 `service` / `repository` 接口新增方法后，必须全局检索并补齐所有测试桩：
     `grep -rn "type.*Stub.*struct\|type.*Mock.*struct" backend/internal/`
     必须同时覆盖带 `//go:build unit` 与 `//go:build integration` 的测试文件。

### 1.2 Go 工具链、Linter 与新模型接入规范

- **Go `1.27.5` 与 `go.mod` `replace` 契约**：严禁移除 `backend/go.mod` 中的 4 条 `replace`（`gin v1.9.1` 锁定 `Context.Get(string)` 契约、`validator/v10 v10.14.0`、`./third_party/glebarez-go-sqlite` 单次纯 Go SQLite 驱动注册、`./third_party/bepusdt`）；升级 Go 版本必须同步根 `AGENTS.md` §3 所列全部 8 个文件。
- **静态检查细则（`.golangci.yml`）**：使用 `any` 替代 `interface{}`；切片尾部省略 `len(a)`；所有类型断言必须检查 `ok`（`errcheck.check-type-assertions: true`）；生产代码新增 `//nolint:gosec` 必须注明信任边界说明。
- **新模型接入完整度**：新增或升级模型不能只加价格（含本地兜底价卡 `backend/resources/model-pricing/model_prices_and_context_window.json`），必须同步覆盖推理档位（effort）与别名归一、协议转换后的目标模型与 effort、请求/实际用量记录、显式分组策略，以及不支持型号/服务档位/折扣继承的反例回归（至少覆盖最高推理档位经转发后的准确记录）。

---

## 2. 计费、配额与钱包结算安全不变量（Billing & Settlement Invariants）

### 2.1 严禁静默丢账：`definite_failure` vs `outcome_unknown`

1. **故障确定性精确分类**：计费失败绝不能仅打一行采样日志了事，必须在可观测性与恢复路径上严格区分：
   - **`definite_failure`（确定未扣费）**：入队丢弃（`queue_drop`）、等待 SQL 许可超时（`wait_sql_permit`）、`BeginTx` 失败、或 `Commit` 前 SQL 执行报错并已回滚；
   - **`outcome_unknown`（提交状态未知）**：`tx.Commit()` 返回断连/超时错误（含 legacy 恢复提交分支及 `ErrUsageBillingOutcomeUnknown`），且探针无法证实事务已回滚。
2. **未知状态严禁盲目重扣（幂等去重铁律）**：处于 `outcome_unknown` 的请求**严禁直接重复扣款或手工盲补历史账**；一切自动恢复必须先通过幂等去重表 `usage_billing_dedup`（唯一键 `(request_id, api_key_id)` / `(request_id, api_key_id, user_id)`）认领——若原事务实际已提交，补偿事件必须转为 `legacy` 跳过扣款，确保 **0 重复扣费**。
3. **高基数 ID 禁入指标标签**：`internal_request_id` 与 `billing_request_id` 仅允许写入受控结构化错误日志，**严禁作为 Prometheus / 监控指标标签**；故障统计使用按 `stage × certainty` 聚合的进程内非采样原子计数器。
4. **计费上下文与客户端断连解耦**：只要上游响应已交付或已产生有效用量，异步记账与持久结算必须使用 `context.WithoutCancel(ctx)` 配合独立有界超时（如 `15s~20s`），绝不能因客户端收完末包后断开连接而取消计费事务。

### 2.2 消除单用户 `users` 热点行锁、合并结算与 Outbox 规范

高并发集中在单一 `user_id`（如蒸馏客户 3,000+ RPM）时，逐请求同步 `UPDATE users SET balance = balance - $1` 会造成严重 PostgreSQL 行锁排队，占满 `max_open_conns` 并级联引发选路 `gateway candidate read unavailable`（503）。所有计费实现必须严守：

1. **事务语句加锁顺序铁律（Lock-Free `INSERT`s Before Row-Locking `UPDATE`s）**：
   - 在 `applyWithUsage` 事务内，**必须先执行无热点行锁的写入**（`writeUsageBillingQuote` 报价插入、`usage_logs` 插入），**再执行持锁更新**（`applyUsageBillingEffects` 钱包 / API Key / 账号 / 平台配额扣减），最后写入 `billing_balance_pending` 分片（128 stripes），将行锁持有时间压缩到临近 `COMMIT` 的最短窗口。
   - **数据库事务内严禁执行任何网络 RPC 或慢 I/O**。
2. **个人余额合并结算边界（`canQueueBalance`）与安全回滚排空顺序**：
   - `balance_merge_settlement_enabled` 仅对**主站个人钱包、普通按 Token 计费且有报价**的请求生效（对 `users` 取不互斥的 `FOR KEY SHARE`）。
   - 一旦请求携带团队（`TeamID`）、个人转账租约（`FundingLeaseID` / `personal_transfer_leases`）、代理分成（`agent_pricing`）、订阅（`subscription_id`）或非 Token 媒体计费，**自动绕过合并队列回退到直接扣费路径**。
   - 纳入合并结算的用户在准入检查时会绕过 Redis 余额缓存，直查数据库 `balance - pending`。
   - **回滚排空铁律**：关闭或回滚合并结算时，**必须先将 `balance_merge_settlement_enabled` 设为 `false`，同时完整保留 `balance_merge_settlement_user_ids` 原名单**，待 `SELECT count(*) FROM billing_balance_settlements;` 清零后，才允许清空名单或回退旧版二进制（旧版无法消费残留事件）。
3. **进程内按钱包单通道合并与有界持久补偿**：
   - 对未走合并队列的个人钱包直接结算（参见 `usage_billing_staged_lanes.go` / `usage_billing_lane.go`），同一进程同一钱包同一时刻最多运行 **1 个**计费事务（排队期间在内存等待，不占数据库连接与全局 SQL 许可，单批最多合并 128 笔为单次 `users UPDATE`）。
   - 可重试失败落入 `usage_billing_events` 持久补偿表，且补偿重试必须设硬上限（如 `stagedBillingMaxAttempts = 60` 次 × `30s`，耗尽后置为 `state='blocked', failure_code='retry_exhausted'` 留待人工核销，严禁无限死循环重试）。
4. **`users` 表 PostgreSQL HOT 更新索引红线**：
   - **严禁在 `users` 表的任何索引上包含高频变动的余额/并发列或添加 `WHERE balance > 0` 等依赖余额列的谓词**！否则每次扣费更新 `users.balance` 都会破坏 PostgreSQL Heap-Only Tuple（HOT）更新，引发全索引写放大。
5. **本地 SQLite Outbox Group Commit 与连续排空（`usage_billing_outbox.go`）**：
   - SQLite Outbox 在 `MaxOpenConns(1)` + `WAL` + `synchronous=FULL` 下，**严禁每笔正常请求串行执行两次独立写事务**（`stage` `INSERT` 一次 `fsync` + `outboxDone` `DELETE` 一次 `fsync`），必须采用微批 Group Commit 合并刷盘。
   - `recoverBatch` 取满单批（32 条）后必须循环连续排空，不得被 `1s` `Ticker` 硬限在 32 笔/秒；同时必须妥善处理 `Close()` 生命周期以防并发调用触发 channel panic。缩容或迁机前须确认无待重放记录及未核销 `outboxBlocked`（`state=2`）记录。

---

## 3. 网关高并发数据面热点性能约束（Multi-MiB 请求体铁律）

针对高并发批量推理与蒸馏场景中单请求常达 **`1~10 MiB`（上限 `64 MiB`）** 的超大请求体特征，转发热路径（`/v1/chat/completions` 直通及 Chat ↔ Responses/Codex 桥接）必须遵守：

1. **禁止多遍 `gjson` 全包扫描与 JSON `Marshal/Unmarshal` 深克隆往返**：
   - 只读提取少量字段优先单遍扫描、窄子路径或复用已索引信封，**严禁在 `handler`/`service` 对同一百万字节 `body` 分散调 10~20+ 次独立 `gjson.GetBytes`**（目标键不存在或在巨大 `messages` 之后时每次都全包线性扫一遍）。
   - **严禁用 `json.Marshal` + `json.Unmarshal` 深克隆大请求结构体**（1.3~8 MiB 报文上对 `ChatCompletionsRequest` JSON 深克隆 + 全包 `sha256.Sum256(body)` 会带来 `21×` 分配放大与 `+4%~+11%` CPU 倒退）；跨重试防污染须用**顶层结构体浅拷贝 + 共享只读 `json.RawMessage` 切片**。
   - **严禁将刚序列化的 multi-MiB `responsesBody` 再 `Unmarshal` 到 `map[string]any` 后重 `Marshal`**（如注入 `prompt_cache_key` 或改 Codex OAuth/Sol 字段）；必须在序列化前于类型化结构体一步到位或做零拷贝信封拼接。
   - **流式哈希替代大串拼接**：计算 `compatPromptCacheKey` 种子哈希时，严禁将首条大 User 消息 `Unmarshal(any) → Marshal → strings.Join`，应直接流式写入 `sha256.New()`。
2. **单请求缓存载体（`*gin.Context`）与跨租户绝对隔离**：
   - 单请求周期的解析结果或种子缓存**必须挂载在稳定的 `*gin.Context`（`c.Set` / `c.Get`）上**，随请求结束释放（严禁跨请求共享）。**切勿仅挂载在 `ForwardAsChatCompletions` 派生的局部 `forwardCtx` 上**——`handler` 每轮同号重试或跨号 failover 都会从 `c.Request.Context()` 重新派生 attempt context，局部 `ctx` 缓存会在重试时静默失效。
   - 缓存键必须严格区分正文版本与平台解析模式（如 `PlatformKimi` vs 常规解析），并将正文不变种子与尝试级动态维度（`upstreamModel`、目标协议族、租户 `apiKeyID` / `isolateOpenAISessionID`）解耦，**严禁发生跨租户缓存键串号**。
3. **出口时区绑定三路径快路径跳过（`BindOpenAIRequestTimezone`）**：
   - 修改发送前时区改写时，必须同时覆盖 **Responses（`openai_gateway_forward.go`）、Passthrough（`openai_gateway_passthrough.go`）和原生 CC 直通（`openai_gateway_cc_pipeline.go`）** 三条请求构造路径。
   - 预扫描元数据快路径在无时区目标（`<environment_context>` 的 `<timezone>` 与 `tools[*]` 的 `web_search` `user_location.timezone`）或目标时区未变时，直接复用 `bytes.NewReader(rawBody)`（`O(1)` 分配，跳过 `io.ReadAll`）；预扫描须兼容 `gjson` 大小写不敏感键匹配（如 `INPUT`/`TOOLS`）及多目标异值场景，并在切号切换出口代理时重新评估 Header 与正文，不在内存中保留多份历史大正文副本。
4. **流式编解码池化与内存预算保护**：
   - 入站 `zstd` / `gzip` 解压器与出站 `gzip.Writer` 必须通过 `sync.Pool` 复用；**归还 `gzip.Writer` 入池前必须执行 `w.Reset(io.Discard)`** 切断底层连接/缓冲区引用以防内存泄漏。
   - 避免在上游长推理等待期（常见数十秒至百秒级耗时）持续持有瞬态大请求缓冲区虚占 `gateway.request_body_memory_budget_bytes`。

---

## 4. 实时准入终检、429 重试/切号、上游治理与数据库迁移

### 4.1 实时准入终检、外层事务复用与连接池保护

1. **禁止跨请求缓存准入结论**：`admitOpenAITurn` 发送前终检**绝不允许跨请求缓存授权或账号可用性结论**（账号暂停 `status` / `performancePaused` / `AIOpsRuntime.Paused`、分组撤权 `AccountGroup` 解绑 / `Group.DeletedAt`、Shadow 父账号失效必须实时拦截）。
2. **单 `RepeatableRead` 快照与外层 Ent 事务复用**：
   - 将终检涉及的 `Account`、`Parent`、`AccountGroup`、`Proxy`、`AIOpsRuntime` 与 `Group` 合并进**同一个 `RepeatableRead` 只读事务**按明确投影列读取（切勿遗漏 `Credentials`、`Extra`、`ModelRouting`、`ModelAllowlist`、`RequireOAuthOnly` 等选路必选列，亦勿将 `accounts.credentials` 额外序列化进 JSON 聚合字段）。
   - **若调用链 `ctx` 中已存在外层 Ent 事务，必须直接复用，严禁嵌套开启新事务抢占连接池导致死锁**。
3. **非计费 SQL 并发信号量**：对非计费准入快照查询施加有界并发信号量（基于 `sql.DBStats.MaxOpenConnections` 为计费预留保底连接；`MaxOpenConnections <= 0` 或 `sqlmock` 单测时回退安全上限如 `64`，等待超时按 `latest_state_unavailable` fail-closed）。
4. **`parentCacheL2` 负缓存有界超时保护**：调度回查父账号（`readSchedulingAccount`）时，**仅当 `err == nil || errors.Is(err, ErrAccountNotFound)` 时才允许将 `nil` 写入 `parentCacheL2[id]`**；严禁将瞬时 SQL `2s` 超时错误负缓存为父账号不存在！

### 4.2 429 同号重试与跨号 Failover 严格解耦

1. **单号 `Retry-After` 禁阻断跨号切换**：
   - 仅在 **同号重试（`sameAccount == true`）** 时校验上游 `Retry-After <= openAIOAuth429MaxRetryDelay`（`8s`）与单号 `SameAccountRetryDeadline` 并退避等待；
   - 当同号重试因配额耗尽型长 `Retry-After`（`30s~3600s`）、次数达上限或单号截止时间不足被拒时，**严禁将请求级 429 预算置为 `stopped = true`，更严禁在切换到健康新账号前原地 `sleep` 旧账号的 `Retry-After`**——必须立即进入跨账号 Failover（否则单号长限流会锁死整次请求预算或阻塞健康号池切换，引发全局 `503` 风暴）。
2. **全入口覆盖、截止边界、禁重放与 WebSocket Turn 预算**：
   - OAuth 429 同号重试配置（`gateway.openai_oauth_429_same_account_max_retries`：`0` 默认、`N > 0` 最多 `N` 次、`-1` 禁用）与预算守卫必须同步覆盖：`failover_loop.go`、`openai_chat_completions.go`、`openai_gateway_handler.go`（HTTP 与 WebSocket）、`openai_images.go`、`openai_alpha_search.go`、`grok_media.go` 及 `/v1/realtime/calls`（`openai_live.go`）。
   - 等待判定必须严格满足 `now.Add(retryDelay).Before(deadline)`（`now + delay >= reqDeadline` 含相等边界一律零 sleep 拒绝）。
   - **已输出字节严禁重放**：一旦 `streamStarted` 或 `c.Writer.Size() != writerSizeBeforeForward`（或状态未知），绝对禁止同号重试或跨号重放。
   - **WebSocket 按 Turn 独立预算**：`GET /v1/responses` WebSocket 长连接必须**按每个 Turn 独立初始化/重置 429 重试预算**，严禁全连接共用同一计数器。
   - **先读错误 Body 再算退避 & Antigravity 防双扣**：通用转发器（Anthropic/Bedrock/Forward）须先读出 `respBody` 再调 `planGateway429Retry`（解析 JSON 内 `retry_after` / `resets_in_seconds`），提前退出时用 `bytes.NewReader(respBody)` 恢复 `resp.Body`；Antigravity 仅在确认同号重放前扣一次预算，且源头为 429 的 `AntigravityAccountSwitchError` 必须保留 `upstream429` 标记（防止无号可切时降级为 `503`）。
   - **API Key 槽位 TTL 一致性**：共享同一 Redis 命名空间的所有实例必须使用相同的 `gateway.api_key_slot_ttl_seconds`，变更或回退前必须完整 drain 旧实例，禁长短 TTL 混跑。

### 4.3 上游错误代理归属与 OAuth 账号三表原子清理

1. **`OpsUpstreamErrorEvent` 代理归属契约（`backend/dev-docs/upstream-error-proxy-attribution.md`）**：写入 `ops_error_logs.upstream_errors` 的每个事件必须在发生当下快照写入 `ProxyID` 与 `ProxyName`（真实代理名、`direct/no_proxy` 或 `unknown`；当且仅当 `proxy_id == null` 时取两个哨兵值之一；无账号代理的 WebSocket 错误与传输前凭据获取失败一律记为 `unknown`，严禁记为 `direct/no_proxy`）。严禁存代理 URL/IP/端口/账密，严禁事后 join `accounts.proxy_id` 伪造历史归属；新增错误点必须 `grep` 核实所有非测试 `OpsUpstreamErrorEvent{` 已赋值 `ProxyName`。
2. **OpenAI 代理模式语义（`GLOSSARY.md`）**：严格区分单代理（`proxy_id`）、BPS 会话固定与代理组按逻辑请求分散模式（启用按请求分散时 OAuth callback 必须沿用并校验授权尝试选定的同一出口；账号总并发上限与代理组大小无关）。严禁在后台混选不同平台账号批量编辑覆盖 Codex 映射。
3. **失效 OAuth 账号三表原子软删**：软删除失效账号（如 `Token revoked (401)` / `deactivated_workspace`）必须在**同一数据库事务**内原子更新三张表：① `accounts`（`deleted_at = NOW(), schedulable = false`）；② `account_groups`（`DELETE` 分组绑定）；③ `account_token_guard_v2_accounts`（`enabled = false, auto_relogin_enabled = false`），防止 `token-guard-v2` 持续探测已删账号。

### 4.4 数据库迁移与 Ent / Wire 生成物规范

1. **顺序前向迁移不可变（`backend/migrations/`）**：命名 `NNN_description.sql`；`migrations_runner.go` 在 `schema_migrations` 校验每个文件的 SHA-256——**任何已在任一环境执行过的迁移文件严禁修改、重命名、删减或重排**（修正只能新增下一编号 `.sql`）；**严禁在同一 `.sql` 文件中编写 `Down` 回滚语句**（执行器不解析 `goose` 分段注释）。
2. **`_notx.sql` 并发索引专用规则**：凡含 `CREATE INDEX CONCURRENTLY` 或 `DROP INDEX CONCURRENTLY` 的迁移，文件名**必须以 `_notx.sql` 结尾**，且仅允许幂等并发索引语句（`IF NOT EXISTS` / `IF EXISTS`），严禁混入 `BEGIN/COMMIT` 或其他 DDL/DML；中断重跑可能遗留 invalid 索引时须在 `migrations_runner.go` 注册预清理。若迁移删除并重建了业务表（如 `accounts` 或 `billing_balance_pending`），需同步核查外部只读监控角色的最小列级 `SELECT` 授权是否需要重新赋予。
3. **Ent 与 Wire 同步生成**：修改 `backend/ent/schema/*.go` 或 `backend/cmd/server/wire.go` / `backend/internal/service/wire.go` 后，必须执行 `make -C backend generate`（`go generate ./ent && go generate ./cmd/server`）并提交全部生成物（Go 1.27 下 `json.RawMessage` 生成为 `jsontext.Value` 属预期行为）。

### 4.5 后端测试验证命令（`-tags=unit` 强制门禁）

- **必传 Build Tags**：大量 `sqlmock` 仓库层与中间件单测带 `//go:build unit`，裸跑 `go test` 会静默跳过！必须显式传入 **`-tags=unit`**（集成测试传 `-tags=integration`），并确认输出**不是** `no tests to run`。
- **`-race` 下 `gin.SetMode` 禁令**：严禁在子测试或并发 goroutine 中调用 `gin.SetMode()`（全局写竞态），统一在包级 `TestMain` 初始化一次。`internal/handler` 全包 `-tags=unit` 较慢，全包跑须加 `-timeout 45m`。

```bash
# 1. 开发期高频定向单测 + 竞态检测（从仓库根目录执行）
(cd backend && GOCACHE=/tmp/sub2api-gocache go test -tags=unit -race -count=1 ./internal/service ./internal/repository ./internal/handler -run 'TestTargetPattern')

# 2. 多 Worker 并行防 OOM 单包定向测试（合并后再串行跑 -race）
(cd backend && GOMAXPROCS=2 GOCACHE=/tmp/gocache-w1 go test -p 1 -gcflags='all=-c=2' -tags=unit -count=1 ./internal/service -run 'TestTargetPattern')

# 3. 全量单元测试（含内嵌 third_party/bepusdt test-collection）与 Linter
make -C backend test-unit
(cd backend && golangci-lint run --timeout=30m ./...)

# 4. 集成测试（需本地 Docker testcontainers 可用，核查日志无意外 skip）
make -C backend test-integration
```
