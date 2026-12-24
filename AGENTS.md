# AGENTS.md — Sub2API 仓库总纲、安全红线与跨模块规范

> **安全红线（Security Gate）**：文档、注释、夹具、提交、Issue/PR 及输出**严禁含真实密码、API Key、JWT、OAuth Token、DB DSN 密码、加密密钥（`encryption_key` / `JWT_SECRET` / `TOTP_ENCRYPTION_KEY` / `SUB2API_ADMIN_API_KEY`）或私钥**。未经运维负责人逐次授权，**严禁 `git push`、严禁触碰或直连生产主机/边缘代理/生产库/Redis、严禁发起真实付费上游调用（哪怕 1 次）或手工盲扣历史账**。

> **按需必读门禁（Mandatory Read Gates — Claude Code / Codex / AGY）**
> 1. **`backend/`**（`cmd/`、`internal/`、`ent/`、`migrations/`、Go 测试/热路径/计费）→ **必读 [`backend/AGENTS.md`](./backend/AGENTS.md)**。
> 2. **`frontend/`**（Vue 3、Vite、Pinia、Tailwind、`pnpm`、i18n、`NewFeatureBadge`）→ **必读 [`frontend/AGENTS.md`](./frontend/AGENTS.md)**。
> 3. **节点运维、凭据核查与离线压测** → 本机若有 `~/.agents/skills/sub2api-ops-perf/SKILL.md`（`sub2api-ops-perf`），动手前**必先加载**；**严禁将私有主机 IP、域名、SSH 端口或服务器内部路径写入本公开仓库跟踪文件**。

## 1. 项目定位与仓库谱系

- **定位与栈**：多供应商订阅池与 API 统一网关及计费平台，兼容 OpenAI（`/v1/chat/completions`、`/v1/responses` HTTP+WS、`/v1/realtime/calls`、`/v1/images/*`、`/v1/embeddings`、`/v1/models`）、Anthropic（`/v1/messages`、`/v1/messages/count_tokens`）、Gemini/Antigravity（`/v1beta/*`）、xAI Grok，支持并发槽位、粘性会话与切号（Failover）、CC ↔ Responses/Codex 桥接、出口绑定、去重异步/合并结算及 `token-guard-v2` 重登。栈：Go **`1.27.5`** + Gin `v1.9.1` + Ent `v0.14.5` + Wire + PG 18 + Redis（`go-redis/v9`）+ 纯 Go SQLite（`./third_party/glebarez-go-sqlite`，供 `usage_billing_outbox` 与 `bepusdt` 共用）；前端 Vue 3.5 + TS + Vite 5 + `pnpm`（`Node >=22`，`go build -tags embed` 嵌入 `backend/internal/web/dist/`）；含 `deploy/`、`prism-adapter/`、`skills/sub2api-admin/`、`openspec/`。
- **谱系与分支**：上游 `Wei-Shaw/sub2api`（Module 固定 `github.com/Wei-Shaw/sub2api`）；主线 `ranxi2001/sub2api`（默认与 PR base 固定 **`production`**，配套 `ranxi2001/sub2api-operate`，提 PR 前跑 `git remote -v` 防误提至上游 `main`）。`AGENTS.md`、`backend/AGENTS.md`、`frontend/AGENTS.md` 随库跟踪（配 `DEV_GUIDE.md`、`CONTRIBUTING.md`）；`.gitignore` 忽略 `CLAUDE.md` 供本地建 `CLAUDE.md -> AGENTS.md` 软链。
- **出口与巡检**：账号经 `accounts.proxy_id`（或 `GLOSSARY.md` 代理组）固定出口防风控；外部巡检按最小权限仅采 `/health`、进程/systemd 状态及不含 `accounts.credentials` 的只读状态/积压指标。

## 2. 运维隔离与敏感数据脱敏

1. **环境隔离与摘要比对**：本地开发、`go run` 与测试默认用单测、`sqlmock` 或合成夹具，**严禁连生产库/Redis**（启动自动跑不可逆前向迁移）。`outcome_unknown` 账务走幂等去重恢复。跨实例核对 `encryption_key` **仅比对字节长度或 `sha256` 前缀摘要**，禁打印/传输明文。
2. **配置模板与未跟踪文件**：增改配置/环境变量同步 `deploy/config.example.yaml`、`deploy/.env.example`（运行/调优变量全集见此模板；按需同步 `deploy/mihomo-codex.config.example.yaml`）并用占位值；`backend/config.yaml`、`deploy/config.yaml`、`.env*`、`**/credential-operations.key`、`**/*.sealed` 须未跟踪。
3. **PG 敏感列脱敏（禁 `SELECT *` 或入日志/附件）**：
   - `accounts.credentials`（JSONB：上游 `api_key`、OAuth `access_token`/`refresh_token`/`session_key`）——仅投影状态列（`id, name, platform, type, status, schedulable, proxy_id, error_message, rate_limit_reset_at`）或策略子键（`credentials->>'plan_type'`、`'pool_mode'`、`'pool_mode_retry_count'`）；
   - `openai_siwc_credentials`、`openai_excel_oauth_credentials`、`auth_connections`（加密重登凭据与 2FA 种子）；
   - `api_keys.key`（仅查元数据或 `left(key, 8)`）；`users.password_hash`、`users.totp_secret_encrypted`、`proxies` 认证列、`settings` 密钥项。
4. **高敏变量与管理 CLI**：
   - **高敏变量**：`JWT_SECRET`、`TOTP_ENCRYPTION_KEY`、`SUB2API_ADMIN_API_KEY`、`SUB2API_JWT`、`ADMIN_PASSWORD`、`POSTGRES_PASSWORD`、`REDIS_PASSWORD`、`UPDATE_GITHUB_TOKEN`、`GEMINI_OAUTH_CLIENT_SECRET`、`GEMINI_CLI_OAUTH_CLIENT_SECRET`、`ANTIGRAVITY_OAUTH_CLIENT_SECRET`，及 `config.yaml` `encryption_key`（跨实例迁库须一致，否则报 `OPENAI_REAUTH_CONFIG_DECRYPT_FAILED`）。
   - **管理 CLI（`skills/sub2api-admin/scripts/sub2api-admin.js`）**：凭 `SUB2API_BASE_URL` + `SUB2API_ADMIN_API_KEY`（或 `SUB2API_JWT`）鉴权；`accounts export` 含原始凭据，**必传 `--file` 写 `0600` 临时文件并用毕即删，严禁直出 stdout**。

## 3. 版本同步、交付门禁与多 Worktree 铁律

1. **Go `1.27.5` 八文件同步**（升级须同提交改齐 8 处）：
   1) `backend/go.mod`；2) `.github/workflows/backend-ci.yml`（**3 处**：L109、L213、L369）；3) `.github/workflows/release.yml`（L157）；4) `.github/workflows/security-scan.yml`（L64）；5) `.github/workflows/video-task-evidence.yml`（L113；`issue765-image-scheduler.yml` 已归档至 `.github/workflow-archive/`）；6) 根 `Dockerfile`（L11 `ARG GOLANG_IMAGE`）；7) `deploy/Dockerfile`（L10 `ARG GOLANG_IMAGE`）；8) `backend/Dockerfile`（L1 `FROM golang:`）。
2. **`backend/go.mod` 四条必留 `replace`**：① `github.com/gin-gonic/gin v1.9.1`（锁 `Context.Get(string)`）；② `github.com/go-playground/validator/v10 v10.14.0`；③ `./third_party/glebarez-go-sqlite`（单次纯 Go SQLite 驱动注册）；④ `./third_party/bepusdt`。
3. **跨栈交付与 PR 纪律（`CONTRIBUTING.md` & `DEV_GUIDE.md`）**：新模型补齐 effort/别名、转换后模型/effort、请求/实际用量、分组策略及反例测试；管理员新功能同 PR 登记 `frontend/src/constants/newFeatureNotices.ts` 接入 `NewFeatureBadge`；公开 Issue/PR 披露 **Agent 名称、完整模型 ID、推理强度与参与范围**（base `production`），提交前跑 `git diff --check`。
4. **多 Worktree 防 OOM**：并行 `<= 4` 个隔离 Worktree（文件互斥），Worker 内跑低内存无 `-race` 定向单测：
   `GOMAXPROCS=2 GOCACHE=/tmp/gocache-<worker_id> go test -p 1 -gcflags='all=-c=2' -tags=unit -count=1 ./internal/<pkg> -run 'Test...'`
   合并后串行跑 `-race`。**严禁裸 `git stash` / `git stash pop`**（改用 WIP 提交或 `git stash push -u -m "<tag>"` + `git stash apply <sha>`）。性能优化拆分为可独立 `git revert --no-commit` 的原子提交。
