---
trigger: model_decision
description: "Gateway hot paths, multi-MiB JSON, *gin.Context cache, BindOpenAIRequestTimezone, admitOpenAITurn, 429 retry/failover, OpsUpstreamErrorEvent proxy attribution, and OAuth soft-delete (backend/internal/{handler,service}/*)"
---

# Sub2API 网关热路径、准入与 429 容错

## 1. Multi-MiB 热路径（`1~10 MiB`，上限 `64 MiB`）

1. **禁全扫与深克隆**：只读提取用单遍/窄路径/索引信封，**禁散调 10~20+ 次 `gjson.GetBytes`**；**禁用 `json.Marshal`+`json.Unmarshal` 深克隆或算 `sha256.Sum256(body)`**（`ChatCompletionsRequest` 重试用**浅拷贝+共享只读 `json.RawMessage`**）；**禁把 `responsesBody` `Unmarshal` 到 `map[string]any` 重 `Marshal`**（`prompt_cache_key` 与 Codex OAuth/Sol 字段在结构体完成或零拷贝拼接）；`compatPromptCacheKey` 直写 `sha256.New()`（禁 `Unmarshal(any) → Marshal → strings.Join`）。
2. **`*gin.Context` 缓存与隔离**：请求缓存**必挂 `*gin.Context`（`c.Set`/`c.Get`）**（禁跨请求共享），**禁仅挂 `ForwardAsChatCompletions` 局部 `forwardCtx`**（重试/切号从 `c.Request.Context()` 重派生失效）。键区分正文版本与平台（`PlatformKimi` vs 常规），解耦正文种子与尝试维度（`upstreamModel`、协议族、`apiKeyID`/`isolateOpenAISessionID`），**禁跨租户串号**。
3. **三路径时区（`BindOpenAIRequestTimezone`）**：覆盖 **Responses（`openai_gateway_forward.go`）、Passthrough（`openai_gateway_passthrough.go`）、CC（`openai_gateway_cc_pipeline.go`）**。无目标（`<environment_context>` `<timezone>` 与 `tools[*]` `web_search` `user_location.timezone`）或未变直返 `bytes.NewReader(rawBody)`（`O(1)` 跳 `io.ReadAll`）；兼容大小写不敏感 `gjson`（`INPUT`/`TOOLS`）与多目标异值，切号换代理重算 Header/正文且不留多份副本。
4. **池化与释放**：`zstd`/`gzip` 解压器与 `gzip.Writer` 走 `sync.Pool`，**归还 `gzip.Writer` 前必调 `w.Reset(io.Discard)`**；长推理等待前释放瞬态大缓冲，防虚占 `gateway.request_body_memory_budget_bytes`。

## 2. `admitOpenAITurn` 准入与负缓存

- **单事务快照与复用**：**禁跨请求缓存准入**（实时拦 `status`/`performancePaused`/`AIOpsRuntime.Paused`、`AccountGroup` 解绑/`Group.DeletedAt`、Shadow 父失效）。`Account`、`Parent`、`AccountGroup`、`Proxy`、`AIOpsRuntime`、`Group` 合入**单 `RepeatableRead` 只读事务**（含 `Credentials`、`Extra`、`ModelRouting`、`ModelAllowlist`、`RequireOAuthOnly` 选路列，禁把 `accounts.credentials` 塞进 JSON 聚合）。**`ctx` 已有外层 Ent 事务必复用，禁嵌套新事务死锁连接池**。
- **信号量与负缓存**：非计费快照加信号量（按 `sql.DBStats.MaxOpenConnections`，`<=0`/`sqlmock` 回退 `64`，超时 `latest_state_unavailable` fail-closed）。`readSchedulingAccount` **仅 `err == nil || errors.Is(err, ErrAccountNotFound)` 可写 `parentCacheL2[id] = nil`**（禁负缓存 `2s` SQL 超时）。

## 3. 429 同号重试与跨号 Failover 解耦

- **预算解耦**：仅 `sameAccount == true` 验 `Retry-After <= openAIOAuth429MaxRetryDelay`（`8s`）与 `SameAccountRetryDeadline`；长 `Retry-After`（`30s~3600s`）、达限或截止不足被拒时，**禁置请求级 `stopped = true`，禁切新号前 `sleep` 旧号 `Retry-After`**（立即 Failover 防 `503` 风暴）。
- **7 入口与重放**：`gateway.openai_oauth_429_same_account_max_retries`（`GATEWAY_MAX_SAME_ACCOUNT_RETRIES_OPENAI_OAUTH_429`：`0`/`N>0`/`-1`）覆盖 `failover_loop.go`、`openai_chat_completions.go`、`openai_gateway_handler.go`（HTTP+WS）、`openai_images.go`、`openai_alpha_search.go`、`grok_media.go`、`openai_live.go`（`/v1/realtime/calls`）。严格 `now.Add(retryDelay).Before(deadline)`（`>=` 零 sleep 拒）；`streamStarted` 或 `c.Writer.Size() != writerSizeBeforeForward`（或未知）**禁重放**；`GET /v1/responses` WS **按 Turn 独立重置 429 预算**。
- **通用转发、Antigravity 与 TTL**：通用转发（Anthropic/Bedrock/Forward）先读 `respBody` 再调 `planGateway429Retry`（解 `retry_after`/`resets_in_seconds`），早退用 `bytes.NewReader(respBody)` 恢复 `resp.Body`；Antigravity 仅确认同号重放前扣 1 次预算，429 源 `AntigravityAccountSwitchError` 留 `upstream429`（防无号降 `503`）。同 Redis 命名空间 `gateway.api_key_slot_ttl_seconds` 须一致（改前 drain）。

## 4. 代理归属与 OAuth 三表软删

- **`OpsUpstreamErrorEvent`**：写 `ops_error_logs.upstream_errors`（`backend/dev-docs/upstream-error-proxy-attribution.md`）当场快照 `ProxyID`+`ProxyName`（真实名、`direct/no_proxy` 或 `unknown`；仅 `proxy_id == null` 取 `direct/no_proxy`，无账号 WS 错误与传输前凭据失败必记 `unknown`；禁存 URL/IP/端口/账密或事后 join `accounts.proxy_id`；`grep` 核实非测试 `OpsUpstreamErrorEvent{` 均赋 `ProxyName`）。OpenAI 代理模式见 `GLOSSARY.md`（单 `proxy_id`/BPS 固定/按请求分散——callback 复用并验授权出口，总并发与组大小无关）；禁跨平台批量编辑覆盖 Codex 映射。
- **OAuth 三表软删**：失效 OAuth（`Token revoked (401)`/`deactivated_workspace`）同事务软删：`accounts`（`deleted_at = NOW(), schedulable = false`）、`account_groups`（`DELETE`）、`account_token_guard_v2_accounts`（`enabled = false, auto_relogin_enabled = false`）。
