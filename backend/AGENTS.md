# backend/AGENTS.md — Sub2API Go 后端架构、分层与测试规范

> **前置关联**：涵盖 `backend/`（`cmd/`、`internal/`、`ent/`；OpenAI `/v1/chat/completions`、`/v1/responses` HTTP+WS、`/v1/realtime/calls`、`/v1/images/*`、`/v1/embeddings`、`/v1/models`，Anthropic `/v1/messages`、`/v1/messages/count_tokens`，Gemini/Antigravity `/v1beta/*`，xAI Grok）。谱系、脱敏、Go `1.27.5` 八文件同步与 `backend/go.mod` 四条 `replace` 见 [`../AGENTS.md`](../AGENTS.md) §2–§3；本机若有 `~/.agents/skills/sub2api-ops-perf/SKILL.md`（`sub2api-ops-perf`），运维/压测前先加载。**禁写密钥或连生产库**。

> **后端领域按需必读门禁（Claude Code / Codex / Pi / AGY）**
> 1. **迁移、并发索引与表权限**（`backend/migrations/`、`migrations_runner.go`、`*_notx.sql`）→ [`migrations/AGENTS.md`](./migrations/AGENTS.md)
> 2. **计费、结算、去重、`users` 行锁/HOT 与 SQLite Outbox**（`usage_billing*`、`canQueueBalance`）→ [`../.agents/rules/billing-settlement.md`](../.agents/rules/billing-settlement.md)
> 3. **热路径、Multi-MiB JSON、时区、`admitOpenAITurn`、429 重试/切号、代理归属与 OAuth 软删** → [`../.agents/rules/gateway-hotpath.md`](../.agents/rules/gateway-hotpath.md)

## 1. 四层架构与 `depguard` 门禁

- **依赖方向（`golangci-lint` `v2.14.0`，`backend/.golangci.yml`）**：`internal/server` + `internal/handler` → `internal/service` → `internal/repository` + `internal/pkg`（含 `cmd/server` Wire 与 `internal/regional`）。
- **`depguard` 禁导红线**：`internal/handler/**` 与 `internal/service/**`（除豁免的 `wire.go` 及 5 个 `ops_*` 文件）**严禁导入** `internal/repository`、`gorm.io/gorm`、`github.com/redis/go-redis/v9`；统一由 `internal/service` 定接口、`internal/repository` 实现并经 Wire 注入。
- **测试桩同步**：改 `internal/service` 接口必跑 `grep -rn "type.*Stub.*struct\|type.*Mock.*struct" backend/internal/`，补齐 `//go:build unit` 与 `//go:build integration` 测试桩。

## 2. Linter、新模型完整性与代码生成

- **`.golangci.yml` 规范**：用 `any` 替 `interface{}`；切片上界省 `len(a)`；类型断言必检 `ok`（`errcheck.check-type-assertions: true`）；生产 `//nolint:gosec` 必注信任边界。
- **新模型完整性**：除定价（含 `backend/resources/model-pricing/model_prices_and_context_window.json`）外，须覆盖 effort/别名归一、转换目标模型与 effort、请求/实际用量、分组策略及不支持型号/档位/折扣继承反例（含最高 effort 转发记录）。
- **Ent 与 Wire 生成**：改 `backend/ent/schema/*.go`、`backend/cmd/server/wire.go` 或 `backend/internal/service/wire.go` 必跑 `make -C backend generate`（`go generate ./ent && go generate ./cmd/server`；Go 1.27 下 `json.RawMessage`→`jsontext.Value` 属预期）。

## 3. 构建标签与验证命令

- **强制标签**：单测**必传 `-tags=unit`**（集成传 `-tags=integration`），确认输出非 `no tests to run`；`gin.SetMode()` **仅在 `TestMain` 调一次**；`internal/handler` 全包测试须加 `-timeout 45m`。

```bash
(cd backend && GOCACHE=/tmp/sub2api-gocache go test -tags=unit -race -count=1 ./internal/service ./internal/repository ./internal/handler -run 'TestTargetPattern')
(cd backend && GOMAXPROCS=2 GOCACHE=/tmp/gocache-w1 go test -p 1 -gcflags='all=-c=2' -tags=unit -count=1 ./internal/service -run 'TestTargetPattern')
make -C backend test-unit && (cd backend && golangci-lint run --timeout=30m ./...)
make -C backend test-integration
```
