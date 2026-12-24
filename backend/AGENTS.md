# backend/AGENTS.md — Sub2API Go 后端架构、计费与高并发规范

> **前置关联**：涵盖 `backend/`（`cmd/`、`internal/`、`ent/`、`migrations/`）。谱系、脱敏、Go `1.27.5` 八文件同步与 `go.mod` 四条 `replace` 见 [`../AGENTS.md`](../AGENTS.md) §3；本机若有 `~/.agents/skills/sub2api-ops-perf/SKILL.md`（`sub2api-ops-perf`），运维/压测前先加载。**严禁写密钥或连生产库**。

## 1. 分层、`depguard` 与编码门禁

- **分层与 `depguard`（`golangci-lint` `v2.14.0`，`backend/.golangci.yml`）**：`internal/server` + `internal/handler` → `internal/service` → `internal/repository` + `internal/pkg`（含 `cmd/server` Wire 与 `internal/regional`）。`internal/handler/**` 与 `internal/service/**`（除豁免的 `wire.go` 及 5 个 `ops_*` 文件）**严禁导入** `internal/repository`、`gorm.io/gorm`、`github.com/redis/go-redis/v9`；由 `internal/service` 定接口、`internal/repository` 实现并经 Wire 注入。改接口必跑 `grep -rn "type.*Stub.*struct\|type.*Mock.*struct" backend/internal/`，补齐 `//go:build unit` 与 `//go:build integration` 测试桩。
- **Linter 与新模型**：`.golangci.yml` 要求 `any` 替 `interface{}`、切片尾省 `len(a)`、类型断言检 `ok`（`errcheck.check-type-assertions: true`）、生产 `//nolint:gosec` 注明信任边界。新模型除价格（含 `backend/resources/model-pricing/model_prices_and_context_window.json`）外，须覆盖 effort/别名归一、转换目标模型与 effort、请求/实际用量、分组策略及不支持型号/档位/折扣继承反例（含最高 effort 转发记录）。

## 2. 计费与钱包结算不变量（Billing & Settlement）

1. **`definite_failure` vs `outcome_unknown` 与零重扣**：
   - 禁采样日志吞错，须区分 **`definite_failure`**（`queue_drop`、`wait_sql_permit` 超时、`BeginTx` 失败、`Commit` 前报错已回滚）与 **`outcome_unknown`**（`tx.Commit()` 断连/超时，含 legacy 恢复提交与 `ErrUsageBillingOutcomeUnknown` 且探针未证实回滚）。
   - `outcome_unknown` **禁直接重扣或手工盲补**；恢复先经 `usage_billing_dedup`（唯一键 `(request_id, api_key_id)` / `(request_id, api_key_id, user_id)`）认领——原事务已提交则转 `legacy` 跳过扣款（**0 重扣**）。
   - `internal_request_id`/`billing_request_id` 仅入错误日志，**禁作指标标签**（用 `stage × certainty` 非采样原子计数器）。已交付或产生有效用量后，用 `context.WithoutCancel(ctx)` + 有界超时（`15s~20s`）解耦断连。
2. **消除单用户 `users` 热点行锁（防 3,000+ RPM 锁排队占满 `max_open_conns` 致选路 503 `gateway candidate read unavailable`）**：
   - **加锁顺序**：`applyWithUsage` 内**先无行锁 `INSERT`**（`writeUsageBillingQuote`、`usage_logs`），**再持锁 `UPDATE`**（`applyUsageBillingEffects` 钱包/Key/账号/平台配额），最后写 `billing_balance_pending`（128 stripes）紧贴 `COMMIT`。**事务内禁网络 RPC 或慢 I/O**。
   - **合并结算（`canQueueBalance`）与回滚排空**：`balance_merge_settlement_enabled` 仅对**主站个人钱包、普通 Token 计费且有报价**生效（`users` 取 `FOR KEY SHARE`）；含 `TeamID`、`FundingLeaseID`（`personal_transfer_leases`）、`agent_pricing`、`subscription_id` 或媒体计费时**回退直接扣费**。纳入用户准入绕过 Redis 余额缓存，直查 DB `balance - pending`。**回滚铁律**：先置 `balance_merge_settlement_enabled = false` **保留 `balance_merge_settlement_user_ids`**，待 `SELECT count(*) FROM billing_balance_settlements;` 为 `0` 后再清名单或退旧版。
   - **按钱包单通道与有界补偿**：直接结算（`usage_billing_staged_lanes.go` / `usage_billing_lane.go`）按进程×钱包串行最多 **1 个**事务（内存等待不占连接/SQL 许可，`<= 128` 笔合为 1 次 `users UPDATE`）。可重试失败写 `usage_billing_events`，达 `stagedBillingMaxAttempts = 60`（×`30s`）置 `state='blocked', failure_code='retry_exhausted'` 待核销，禁死循环。
   - **`users` PG HOT 红线**：**禁在 `users` 任何索引含余额/并发列或 `WHERE balance > 0` 谓词**，防扣费破坏 Heap-Only Tuple（HOT）更新。
   - **SQLite Outbox（`usage_billing_outbox.go`）**：`MaxOpenConns(1)` + `WAL` + `synchronous=FULL` 下禁单笔拆两次写事务（`stage` `INSERT` + `outboxDone` `DELETE` 双 `fsync`），须微批 Group Commit；`recoverBatch` 满批（32 条）连续循环排空（禁被 `1s` `Ticker` 限 32/s）；`Close()` 防并发 channel panic；缩容/迁机前确认零待重放与零未核销 `outboxBlocked`（`state=2`）。

## 3. Multi-MiB 热路径铁律（`1~10 MiB`，上限 `64 MiB`）

1. **禁多遍全扫与深克隆**：只读提取用单遍/窄子路径/索引信封，**禁对大 `body` 散调 10~20+ 次 `gjson.GetBytes`**；**禁用 `json.Marshal`+`json.Unmarshal` 深克隆结构体或算全包 `sha256.Sum256(body)`**（`ChatCompletionsRequest` 重试用**顶层浅拷贝 + 共享只读 `json.RawMessage`**）；**禁将 `responsesBody` 再 `Unmarshal` 到 `map[string]any` 重 `Marshal`**（`prompt_cache_key` 或 Codex OAuth/Sol 字段在序列化前结构体完成或零拷贝拼接）；`compatPromptCacheKey` 种子直写流式 `sha256.New()`（禁 `Unmarshal(any) → Marshal → strings.Join`）。
2. **`*gin.Context` 缓存与租户隔离**：单请求缓存**必挂 `*gin.Context`（`c.Set`/`c.Get`）**（禁跨请求共享），**禁仅挂 `ForwardAsChatCompletions` 局部 `forwardCtx`**（重试/切号从 `c.Request.Context()` 重派生致失效）。键区分正文版本与平台模式（`PlatformKimi` vs 常规），并将正文种子与尝试维度（`upstreamModel`、协议族、租户 `apiKeyID`/`isolateOpenAISessionID`）解耦，**禁跨租户串号**。
3. **三路径时区快路径（`BindOpenAIRequestTimezone`）**：覆盖 **Responses（`openai_gateway_forward.go`）、Passthrough（`openai_gateway_passthrough.go`）、原生 CC（`openai_gateway_cc_pipeline.go`）**。无时区目标（`<environment_context>` `<timezone>` 与 `tools[*]` `web_search` `user_location.timezone`）或未变时直返 `bytes.NewReader(rawBody)`（`O(1)`，跳 `io.ReadAll`）；兼容大小写不敏感 `gjson`（`INPUT`/`TOOLS`）与多目标异值，切号换代理重算 Header/正文且不留多份大正文。
4. **池化与内存释放**：`zstd`/`gzip` 解压器与 `gzip.Writer` 走 `sync.Pool`，**归还 `gzip.Writer` 前必调 `w.Reset(io.Discard)`**；长推理等待前释放瞬态大缓冲，防虚占 `gateway.request_body_memory_budget_bytes`。

## 4. 实时准入、429 解耦、治理与迁移测试

1. **`admitOpenAITurn` 与负缓存保护**：
   - **禁跨请求缓存准入结论**（实时拦截 `status`/`performancePaused`/`AIOpsRuntime.Paused`、`AccountGroup` 解绑/`Group.DeletedAt`、Shadow 父失效）。
   - `Account`、`Parent`、`AccountGroup`、`Proxy`、`AIOpsRuntime`、`Group` 合入**单 `RepeatableRead` 只读事务**投影（勿漏 `Credentials`、`Extra`、`ModelRouting`、`ModelAllowlist`、`RequireOAuthOnly` 等选路列，勿将 `accounts.credentials` 额外塞进 JSON 聚合）。**`ctx` 已有外层 Ent 事务时必须复用，禁嵌套新事务死锁连接池**。
   - 非计费快照加有界并发信号量（基于 `sql.DBStats.MaxOpenConnections`，`<=0`/`sqlmock` 回退 `64`，超时 `latest_state_unavailable` fail-closed）。`readSchedulingAccount` **仅 `err == nil || errors.Is(err, ErrAccountNotFound)` 可写 `parentCacheL2[id] = nil`**（禁负缓存 `2s` SQL 超时）。
2. **429 同号重试与跨号 Failover 解耦**：
   - 仅 `sameAccount == true` 验 `Retry-After <= openAIOAuth429MaxRetryDelay`（`8s`）与 `SameAccountRetryDeadline`；长 `Retry-After`（`30s~3600s`）、次数达限或截止不足被拒时，**禁置请求级预算 `stopped = true`，禁切新号前 `sleep` 旧号 `Retry-After`**（立即跨号 Failover 防 `503` 风暴）。
   - `gateway.openai_oauth_429_same_account_max_retries`（`GATEWAY_MAX_SAME_ACCOUNT_RETRIES_OPENAI_OAUTH_429`：`0`/`N>0`/`-1`）全覆盖 **7 入口**：`failover_loop.go`、`openai_chat_completions.go`、`openai_gateway_handler.go`（HTTP+WS）、`openai_images.go`、`openai_alpha_search.go`、`grok_media.go`、`openai_live.go`（`/v1/realtime/calls`）。
   - 严格 `now.Add(retryDelay).Before(deadline)`（`>=` 零 sleep 拒）；`streamStarted` 或 `c.Writer.Size() != writerSizeBeforeForward`（或未知）**禁重放**；`GET /v1/responses` WS **按 Turn 独立重置 429 预算**。
   - 通用转发器（Anthropic/Bedrock/Forward）先读 `respBody` 再调 `planGateway429Retry`（解析 `retry_after`/`resets_in_seconds`），提前退出用 `bytes.NewReader(respBody)` 恢复 `resp.Body`；Antigravity 仅确认同号重放前扣 1 次预算，429 源 `AntigravityAccountSwitchError` 保留 `upstream429`（防无号降级 `503`）。同 Redis 命名空间 `gateway.api_key_slot_ttl_seconds` 须一致（改前先 drain）。
3. **代理归属与 OAuth 三表软删**：写 `ops_error_logs.upstream_errors` 的 `OpsUpstreamErrorEvent`（`backend/dev-docs/upstream-error-proxy-attribution.md`）须当场快照 `ProxyID`+`ProxyName`（真实名、`direct/no_proxy` 或 `unknown`；仅 `proxy_id == null` 取哨兵，无账号 WS 错误与传输前凭据失败必记 `unknown`；禁存 URL/IP/端口/账密，禁事后 join `accounts.proxy_id`；`grep` 核实非测试 `OpsUpstreamErrorEvent{` 均赋 `ProxyName`）。OpenAI 代理模式见 `GLOSSARY.md`（单 `proxy_id`/BPS 固定/按请求分散——callback 复用并验授权出口，总并发与组大小无关）；禁跨平台批量编辑覆盖 Codex 映射。失效 OAuth（`Token revoked (401)`/`deactivated_workspace`）同事务软删三表：`accounts`（`deleted_at = NOW(), schedulable = false`）、`account_groups`（`DELETE`）、`account_token_guard_v2_accounts`（`enabled = false, auto_relogin_enabled = false`）。
4. **迁移、生成与测试**：`backend/migrations/NNN_description.sql` 由 `migrations_runner.go` 验 `schema_migrations` SHA-256——已执行文件**禁改/删/重命名/重排**（仅追加新号），**禁写 `Down`**；`CREATE/DROP INDEX CONCURRENTLY` 必用 `*_notx.sql`（仅含 `IF NOT EXISTS`/`IF EXISTS` 索引语句，禁 `BEGIN/COMMIT` 或其他 DDL/DML，invalid 索引在 `migrations_runner.go` 预清）；删表重建（`accounts`、`billing_balance_pending`）须核查外部只读角色列级 `SELECT` 重授权。改 `backend/ent/schema/*.go` 或 `backend/cmd/server/wire.go`、`backend/internal/service/wire.go` 跑 `make -C backend generate`（`go generate ./ent && go generate ./cmd/server`，Go 1.27 `json.RawMessage`→`jsontext.Value` 属预期）。单测必传 **`-tags=unit`**（集成 `-tags=integration`，确认非 `no tests to run`）；`gin.SetMode()` **仅在 `TestMain` 调一次**；`internal/handler` 全包加 `-timeout 45m`。

```bash
(cd backend && GOCACHE=/tmp/sub2api-gocache go test -tags=unit -race -count=1 ./internal/service ./internal/repository ./internal/handler -run 'TestTargetPattern')
(cd backend && GOMAXPROCS=2 GOCACHE=/tmp/gocache-w1 go test -p 1 -gcflags='all=-c=2' -tags=unit -count=1 ./internal/service -run 'TestTargetPattern')
make -C backend test-unit && (cd backend && golangci-lint run --timeout=30m ./...)
make -C backend test-integration
```
