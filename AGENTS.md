# AGENTS.md — Sub2API 仓库总纲、安全红线与跨模块工程规范

> **安全红线（Mandatory Security Gate）**：仓库文档、代码注释、测试夹具、提交说明、Issue/PR 及任何 Agent 会话输出中**严禁写入任何真实密码、API Key、JWT、OAuth Token、数据库连接串密码、加密密钥（`encryption_key` / `JWT_SECRET` / `TOTP_ENCRYPTION_KEY` / `SUB2API_ADMIN_API_KEY`）或私钥原文**。未经运维负责人逐次明确授权，**严禁执行 `git push`、严禁连接或变更生产环境与生产数据库、严禁发起真实付费上游推理调用或擅自手工补扣历史账务**。

> **按需必读门禁（Mandatory Directory & Skill Read Gates — Claude Code / Codex / AGY）**
> 为保持单文件 `< 22,000` 字节上限并实现零规则截断，专项规范按子目录拆分。进入对应领域动手前**必须**先完整读取：
> 1. **`backend/`**（`cmd/`、`internal/`、`ent/`、`migrations/`、Go 测试/高并发热路径/计费结算）→ **必读 [`backend/AGENTS.md`](./backend/AGENTS.md)**。
> 2. **`frontend/`**（Vue 3、Vite、Pinia、Tailwind、`pnpm`、i18n、`NewFeatureBadge`）→ **必读 [`frontend/AGENTS.md`](./frontend/AGENTS.md)**。
> 3. **部署节点运维、凭据位置核查与高并发/Outbox 离线压测**（仅限安装了本地运维技能的环境）→ 若本机存在 `~/.agents/skills/sub2api-ops-perf/SKILL.md`（技能 `sub2api-ops-perf`），执行运维或压测任务前**必须**先行加载。

---

## 1. 仓库概览与架构

### 1.1 项目定位与仓库谱系

**Sub2API** 是面向多供应商订阅号池与 API 渠道的统一 AI API 网关与调度计费平台，对外提供兼容 OpenAI（`/v1/chat/completions`、`/v1/responses`、WebSocket `/v1/responses`、`/v1/realtime/calls`、`/v1/images/*`、`/v1/embeddings`、`/v1/models`）、Anthropic（`/v1/messages`、`/v1/messages/count_tokens`）、Google Gemini / Antigravity（`/v1beta/*`）、xAI Grok 等标准协议入口，对内承载多账号并发槽位控制、粘性会话与故障切号（Failover）、协议桥接转换（如 Chat Completions ↔ Responses/Codex）、多出口代理绑定、精确到请求去重的异步/合并结算以及凭证守护自动重登（`token-guard-v2`）。

| 维度 | 说明 |
|---|---|
| **原始上游** | `Wei-Shaw/sub2api`（Go Module 路径保持 `github.com/Wei-Shaw/sub2api`） |
| **社区主线基座** | `ranxi2001/sub2api`（默认分支为 `production`，独立运维脚本仓库为 `ranxi2001/sub2api-operate`） |
| **默认分支与 PR 目标** | **`production`**（准备分支或提交 PR 前先通过 `git remote -v` 核实远端，避免误向原始上游 `main` 发起 PR） |
| **`AGENTS.md` / `CLAUDE.md` 约定** | 模块化规范 `AGENTS.md`、`backend/AGENTS.md`、`frontend/AGENTS.md` 随仓库版本化维护（配合 `DEV_GUIDE.md` 与 `CONTRIBUTING.md`）；`.gitignore` 保留忽略 `CLAUDE.md`，以便本地按需建立 `CLAUDE.md -> AGENTS.md` 软链而不污染工作树 |

### 1.2 技术栈与目录结构速查

- **后端 (`backend/`，详见 `backend/AGENTS.md`)**：Go **`1.27.5`**、Gin `v1.9.1`（`go.mod` `replace` 保持 `Context.Get(string)` 契约）、Ent `v0.14.5`（`backend/ent/`）、Wire（`cmd/server/wire.go` → `wire_gen.go`）、`golangci-lint` `v2.14.0`；PostgreSQL（CI `testcontainers` PG 18）+ Redis（6–8，`go-redis/v9`）+ 纯 Go SQLite（`./third_party/glebarez-go-sqlite` 复用 `modernc` 驱动，供本地 `usage_billing_outbox` 与 `./third_party/bepusdt` 共用）。核心目录：`cmd/server/`（及 `cleanup-ingress-reject-logs`、`jwtgen`、`profit-preview`、`fullapp-fixture`、`issue1166-fixture`）、`internal/{server,handler,service,repository,pkg,regional}/`、`migrations/`、`resources/model-pricing/model_prices_and_context_window.json`。
- **前端 (`frontend/`，详见 `frontend/AGENTS.md`)**：Vue `3.5.x` + TypeScript `~5.6.0` + Vite `5` + Pinia + Vue Router + Tailwind `3.4` + `vue-i18n` `11.4.25` + Vitest；**仅允许使用 `pnpm`**（Node `>=22`，CI Node 22 + `pnpm 9 --frozen-lockfile`，Docker 构建阶段 Node 24），构建产物嵌入 `backend/internal/web/dist/`（配合 `go build -tags embed`）。
- **周边子模块**：`deploy/`（systemd 单元、Docker Compose、Apple `container`、K3s 清单与配置示例模板）、`prism-adapter/`（Python 浏览器复用与多路桥接）、`skills/sub2api-admin/`（内置管理 CLI `scripts/sub2api-admin.js`）、`openspec/`（规格变更提案 `openspec/changes/<id>/`）。

### 1.3 高并发网关数据流与典型大报文负载模型

```mermaid
flowchart LR
    Client["下游高并发客户端 (Multi-MiB JSON / zstd / SSE / WS)"] -->|"HTTPS / HTTP"| Edge["反向代理边缘层 (限流 / 请求体缓冲 / TLS)"]
    Edge -->|"HTTP/1.1 Keepalive"| GW["Sub2API 网关服务 (127.0.0.1:8080)"]
    GW -->|"准入快照 / 异步与合并结算"| PG[("PostgreSQL")]
    GW -->|"并发槽位 / 粘性会话"| RD[("Redis")]
    GW -->|"本地持久缓冲 / Group Commit"| OB[("Local SQLite Outbox")]
    GW -->|"按账号绑定 proxy_id"| Egress["出站代理层 / 代理组"]
    Egress -->|"稳定源出口"| Up["上游供应商 (OpenAI / Anthropic / Gemini / Grok)"]
```

- **大报文与长推理并发特征**：在批量推理与蒸馏类高并发场景下，`/v1/chat/completions` 请求体常达 **`1~10 MiB`（单请求上限默认可达 `64 MiB`）**，包含 `zstd`/`gzip` 压缩与裸 JSON 混合入站流量，上游推理等待时间长且伴随高频 OAuth `429` 切号竞争。因此转发与计费路径必须避免多遍全包 JSON 扫描、深拷贝放大与热点单用户行锁排队（详见 `backend/AGENTS.md` §2–§4）。
- **出站代理绑定与只读监控原则**：上游账号应通过 `accounts.proxy_id`（或 `GLOSSARY.md` 定义的代理组模式）保持确定性出口路由，避免同一凭证在多个出口 IP 间无序跳变触发风控；外部健康巡检应遵循最小权限原则（仅采集 `/health`、systemd/进程状态与不含 `accounts.credentials` 的只读状态/待结算积压指标）。

---

## 2. 运维与凭据安全规范（Operational & Credential Safety Rules）

### 2.1 运维操作与测试环境隔离红线

1. **禁止未经授权触碰生产环境**：任何针对生产主机、边缘反向代理、生产数据库或 Redis 的写操作、服务重启、流量切换或数据库直连查询/迁移，**每次**均须事先列明完整操作并获得运维负责人明确授权；**严禁将本地开发环境、`go run` 或集成测试套件连接到生产数据库/缓存**（应用启动会自动执行不可逆前向迁移）。
2. **禁止擅自发起付费上游调用与手工盲补账务**：本地开发与验证默认使用单元测试、`sqlmock` 或离线合成夹具；未经明确批准严禁发起哪怕 **1 次**真实付费上游模型调用。遇到 `outcome_unknown` 计费异常时，必须走幂等去重恢复机制，严禁手工盲扣历史账务。
3. **零明文密钥与摘要核验原则**：严禁在源码、测试、日志、终端回显、提交历史或 PR/Issue 中暴露任何真实凭据；排查跨实例配置（如 `encryption_key`）一致性时，仅允许比对字节长度或 `sha256` 前缀摘要，严禁打印或传输明文。
4. **运维环境技能加载约定**：在配置了本地运维技能的操作员环境中，涉及具体部署节点、systemd/Nginx 单元、凭据存放路径或离线高并发/SQLite Outbox 基准测试前，请加载 `~/.agents/skills/sub2api-ops-perf/SKILL.md`（`sub2api-ops-perf`）；**严禁将私有主机 IP、域名、SSH 端口或服务器内部路径写入本公开仓库的任何跟踪文件**。

### 2.2 配置模板、敏感数据库列与环境变量脱敏规范

1. **仓库配置模板与本地文件隔离**：
   - 新增或变更配置项与环境变量时，同步维护仓库脱敏模板 `deploy/config.example.yaml`、`deploy/.env.example`（及按需维护 `deploy/mihomo-codex.config.example.yaml`），使用明显虚构的占位值。
   - 本地 `backend/config.yaml`、`deploy/config.yaml`、`.env*`、`**/credential-operations.key` 与 `**/*.sealed` 必须保持未跟踪状态，严禁提交入库。
2. **PostgreSQL 敏感表列脱敏红线（严禁裸查 `SELECT *` 或写入日志/附件）**：
   - `accounts.credentials`（JSONB：含上游 `api_key`、OAuth `access_token` / `refresh_token` / `session_key`）——排障仅允许投影状态列（`id, name, platform, type, status, schedulable, proxy_id, error_message, rate_limit_reset_at`）或非敏感策略子键（`credentials->>'plan_type'`、`'pool_mode'`、`'pool_mode_retry_count'`）；
   - `openai_siwc_credentials`、`openai_excel_oauth_credentials`、`auth_connections`（加密存储的上游重登凭据与 2FA 种子）；
   - `api_keys.key`（下游密钥仅允许查看元数据列或脱敏前缀如 `left(key, 8)`）；
   - `users.password_hash`、`users.totp_secret_encrypted`、`proxies` 表认证字段及 `settings` 表中的密钥配置项。
3. **核心环境变量与内置管理 CLI 脱敏规则**：
   - **高敏密钥变量（严禁回显或硬编码）**：`JWT_SECRET`、`TOTP_ENCRYPTION_KEY`、`SUB2API_ADMIN_API_KEY`、`SUB2API_JWT`、`ADMIN_PASSWORD`、`POSTGRES_PASSWORD`、`REDIS_PASSWORD`、`UPDATE_GITHUB_TOKEN`、`GEMINI_OAUTH_CLIENT_SECRET`、`GEMINI_CLI_OAUTH_CLIENT_SECRET`、`ANTIGRAVITY_OAUTH_CLIENT_SECRET`，以及 `config.yaml` 中的 `encryption_key`（跨实例迁移数据库时必须保持 `encryption_key` 一致，否则会触发 `OPENAI_REAUTH_CONFIG_DECRYPT_FAILED`）。
   - **常用运行与网关调优变量**：`CONFIG_FILE`、`DATA_DIR`、`SERVER_HOST`、`SERVER_PORT`、`GIN_MODE`、`RUN_MODE`、`RUNTIME_ROLE`、`AUTO_SETUP`、`ADMIN_EMAIL`、`SERVER_TRUSTED_PROXIES`、`DATABASE_HOST`、`DATABASE_PORT`、`POSTGRES_USER`、`POSTGRES_DB`、`DATABASE_MAX_OPEN_CONNS`、`DATABASE_MAX_IDLE_CONNS`、`DATABASE_MIGRATION_MODE`、`REDIS_HOST`、`REDIS_PORT`、`REDIS_USERNAME`、`REDIS_DB`、`REDIS_ENABLE_TLS`、`REDIS_POOL_SIZE`、`REDIS_MIN_IDLE_CONNS`、`GEMINI_OAUTH_CLIENT_ID`、`GOMAXPROCS`、`GOMEMLIMIT`、`GOGC`、`GATEWAY_MAX_BODY_SIZE`、`GATEWAY_UPSTREAM_GZIP_REQUEST_HOSTS`、`GATEWAY_MAX_ACCOUNT_SWITCHES`、`GATEWAY_MAX_SAME_ACCOUNT_RETRIES_OPENAI_OAUTH_429`（对应 YAML `gateway.openai_oauth_429_same_account_max_retries`）、`GATEWAY_SCHEDULING_STICKY_SESSION_WAIT_TIMEOUT`、`GATEWAY_SCHEDULING_FALLBACK_WAIT_TIMEOUT`、`GATEWAY_SCHEDULING_LOAD_BATCH_ENABLED`。
   - **内置管理 CLI（`skills/sub2api-admin/scripts/sub2api-admin.js`）**：通过 `SUB2API_BASE_URL` + `SUB2API_ADMIN_API_KEY`（或 `SUB2API_JWT`）鉴权；执行 `accounts export` 会导出原始上游凭据，**必须显式指定 `--file` 写入权限 `0600` 的受限临时文件并在用毕后立即安全删除，严禁直接输出到标准输出**。

---

## 3. 跨模块工具链、版本同步与多 Worktree 协作铁律

1. **Go `1.27.5` 八文件精确同步清单**：
   - 后端强制要求精确版本 **Go `1.27.5`**。若升级 Go 版本，**必须在同一提交同步更新全部 8 处文件**：
     1. `backend/go.mod`；
     2. `.github/workflows/backend-ci.yml`（**3 处**：L109、L213、L369）；
     3. `.github/workflows/release.yml`（**1 处**：L157）；
     4. `.github/workflows/security-scan.yml`（**1 处**：L64）；
     5. `.github/workflows/video-task-evidence.yml`（**1 处**：L113；注：旧 `DEV_GUIDE.md` 提及的 `issue765-image-scheduler.yml` 已归档至 `.github/workflow-archive/`）；
     6. 根目录 `Dockerfile`（L11 `ARG GOLANG_IMAGE`）；
     7. `deploy/Dockerfile`（L10 `ARG GOLANG_IMAGE`）；
     8. `backend/Dockerfile`（L1 `FROM golang:`）。
2. **`backend/go.mod` 四条必留 `replace` 指令**：
   - **严禁删除或破坏** `backend/go.mod` 中的 4 条 `replace`：① `github.com/gin-gonic/gin v1.9.1`（锁定 `Context.Get(string)` 契约）；② `github.com/go-playground/validator/v10 v10.14.0`；③ `./third_party/glebarez-go-sqlite`（单次纯 Go SQLite 驱动注册）；④ `./third_party/bepusdt`（内嵌收款引擎）。
3. **跨前后端交付完整度与 PR 规范（`CONTRIBUTING.md` & `DEV_GUIDE.md`）**：
   - **新模型接入完整度**：新增/升级模型严禁只加价格，必须同步覆盖推理档位（effort）与别名归一、协议转换后的目标模型与 effort、请求/实际用量记录、显式分组策略，以及不支持型号/档位/折扣继承的反例回归。
   - **管理员新功能提示门禁**：新增管理员可见功能/菜单/页签/设置项，必须在同一 PR 登记 `frontend/src/constants/newFeatureNotices.ts` 并接入 `NewFeatureBadge`（详见 `frontend/AGENTS.md`）。
   - **Issue/PR 披露与基线分支**：所有向公开仓库提交的 Issue/PR 必须按 `CONTRIBUTING.md` 披露 **Agent 名称、完整模型 ID、推理强度与参与范围**，PR 目标 base 分支固定为 `production`；提交前必跑 `git diff --check` 自检空白、临时文件与敏感信息。
4. **多 Worktree 并行防本机 OOM 与禁用裸 `git stash`**：
   - 多 Agent/Worker 并行开发最多开 **4 个**隔离 Git Worktree，严格保持文件所有权互斥；Worker 内统一跑无 `-race` 的低内存定向单测：
     `GOMAXPROCS=2 GOCACHE=/tmp/gocache-<worker_id> go test -p 1 -gcflags='all=-c=2' -tags=unit -count=1 ./internal/<pkg> -run 'Test...'`
     合并后再在集成树上**串行**执行 `-race` 门禁。
   - **严禁在 Git Worktree 中使用裸 `git stash` / `git stash pop`**（所有 Worktree 共享同一 stash 栈，极易误弹他人改动）；临时保存请用 WIP 提交，或 `git stash push -u -m "<unique-tag>"` 并按精确 SHA `git stash apply <sha>`。
   - 性能优化改动必须按原子提交拆分，确保每一提交均可独立 `git revert --no-commit` 无冲突回退。
