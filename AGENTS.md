# AGENTS.md — Sub2API 总纲与门禁

> **安全红线**：仓库/夹具/Issue/PR/输出**禁含密码、API Key、JWT、OAuth Token、DSN 密码、密钥或私钥**，公开库**禁写私有 IP、域名、SSH 端口或内部路径**。未获授权，**禁 `git push`、禁连生产机/代理/库/Redis、禁发付费上游调用（哪怕 1 次）或盲扣历史账**；`encryption_key` **仅比字节长或 `sha256` 前缀**。

> **必读路由（Claude Code / Codex / Pi / AGY）**
> - `backend/`（`cmd/`、`internal/`、`ent/`）→ [`backend/AGENTS.md`](backend/AGENTS.md)
> - `backend/migrations/` / SQL → [`backend/migrations/AGENTS.md`](backend/migrations/AGENTS.md)
> - 计费/合并结算/`users` 锁与 HOT/Outbox → [`.agents/rules/billing-settlement.md`](.agents/rules/billing-settlement.md)
> - 热路径/Multi-MiB/时区/`admitOpenAITurn`/429/代理/软删 → [`.agents/rules/gateway-hotpath.md`](.agents/rules/gateway-hotpath.md)
> - `frontend/`（Vue 3、`pnpm`、`NewFeatureBadge`、i18n）→ [`frontend/AGENTS.md`](frontend/AGENTS.md)
> - 运维/凭据/压测 → `~/.agents/skills/sub2api-ops-perf/SKILL.md`

## 1. 栈与谱系

- **栈**：多源订阅池与网关/计费（槽位/粘性 Failover、CC↔Responses/Codex、`accounts.proxy_id`/`GLOSSARY.md` 出口、去重异步/合并结算、`token-guard-v2`；巡检仅读 `/health`、进程/systemd 及无 `accounts.credentials` 指标）。Go **`1.27.5`** + Gin `v1.9.1` + Ent `v0.14.5` + Wire + PG 18 + `go-redis/v9` + `./third_party/glebarez-go-sqlite`（`usage_billing_outbox`/`bepusdt`）；Vue 3.5 + TS + Vite 5 + `pnpm`（`Node >=22`，`go build -tags embed` 嵌 `backend/internal/web/dist/`）；含 `deploy/`、`prism-adapter/`、`skills/sub2api-admin/`、`openspec/`。
- **谱系**：上游 `Wei-Shaw/sub2api`（Module `github.com/Wei-Shaw/sub2api`）；主线 `ranxi2001/sub2api`（默认/PR base **`production`**，配 `ranxi2001/sub2api-operate`，PR 前 `git remote -v` 防提 `main`）。`AGENTS.md` 与 `.agents/rules/*.md` 入库（配 `DEV_GUIDE.md`、`CONTRIBUTING.md`）；`.gitignore` 忽略 `CLAUDE.md` 供本地软链 `CLAUDE.md -> AGENTS.md`。

## 2. 隔离与脱敏

1. **隔离与模板**：开发/`go run`/测试用单测、`sqlmock` 或合成夹具，**禁连生产库/Redis**（启动跑不可逆迁移）；`outcome_unknown` 幂等去重。新变量同步 `deploy/config.example.yaml`、`deploy/.env.example`、`deploy/mihomo-codex.config.example.yaml`；`backend/config.yaml`、`deploy/config.yaml`、`.env*`、`**/credential-operations.key`、`**/*.sealed` 未跟踪。
2. **PG 敏感列（禁 `SELECT *`/日志）**：`accounts.credentials`（`api_key`、OAuth `access_token`/`refresh_token`/`session_key`——仅投 `id, name, platform, type, status, schedulable, proxy_id, error_message, rate_limit_reset_at` 或 `credentials->>'plan_type'`/`'pool_mode'`/`'pool_mode_retry_count'`）、`openai_siwc_credentials`、`openai_excel_oauth_credentials`、`auth_connections`、`api_keys.key`（元数据/`left(key, 8)`）、`users.password_hash`、`users.totp_secret_encrypted`、`proxies` 认证列、`settings` 密钥。
3. **高敏变量与 CLI**：`JWT_SECRET`、`TOTP_ENCRYPTION_KEY`、`SUB2API_ADMIN_API_KEY`、`SUB2API_JWT`、`ADMIN_PASSWORD`、`POSTGRES_PASSWORD`、`REDIS_PASSWORD`、`UPDATE_GITHUB_TOKEN`、`GEMINI_OAUTH_CLIENT_SECRET`、`GEMINI_CLI_OAUTH_CLIENT_SECRET`、`ANTIGRAVITY_OAUTH_CLIENT_SECRET` 及 `config.yaml` `encryption_key`（迁库须一致，防 `OPENAI_REAUTH_CONFIG_DECRYPT_FAILED`）。`skills/sub2api-admin/scripts/sub2api-admin.js`（`SUB2API_BASE_URL`+`SUB2API_ADMIN_API_KEY`/`SUB2API_JWT`）`accounts export` **必传 `--file` 写 `0600` 文件并用毕删，禁出 stdout**。

## 3. 版本、PR 与多 Worktree

1. **Go `1.27.5` 八处同改**：1)`backend/go.mod`；2)`.github/workflows/backend-ci.yml`(L109/L213/L369 3 处)；3)`.github/workflows/release.yml`(L157)；4)`.github/workflows/security-scan.yml`(L64)；5)`.github/workflows/video-task-evidence.yml`(L113；`issue765-image-scheduler.yml` 归 `.github/workflow-archive/`)；6)`Dockerfile`(L11 `ARG GOLANG_IMAGE`)；7)`deploy/Dockerfile`(L10 `ARG GOLANG_IMAGE`)；8)`backend/Dockerfile`(L1 `FROM golang:`)。
2. **`backend/go.mod` 四 `replace`**：①`github.com/gin-gonic/gin v1.9.1`(锁 `Context.Get(string)`)；②`github.com/go-playground/validator/v10 v10.14.0`；③`./third_party/glebarez-go-sqlite`；④`./third_party/bepusdt`。
3. **PR**：Issue/PR 写明 **Agent 名称、完整模型 ID、推理强度与参与范围**（base `production`），提交前 `git diff --check`。
4. **多 Worktree**：`<= 4` 互斥 Worktree，Worker 跑 `GOMAXPROCS=2 GOCACHE=/tmp/gocache-<worker_id> go test -p 1 -gcflags='all=-c=2' -tags=unit -count=1 ./internal/<pkg> -run 'Test...'`，合入串行 `-race`；**禁裸 `git stash`/`git stash pop`**（用 WIP 或 `git stash push -u -m "<tag>"`+`git stash apply <sha>`）；性能优化拆为可 `git revert --no-commit` 提交。
