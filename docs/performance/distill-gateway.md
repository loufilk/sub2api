# 蒸馏站网关构建

`distill` 是专用的 Go 构建标签。普通构建继续提供完整的网关接口。专用版本保留管理后台、用户历史记录、请求准入、内容审核、计费和恢复流程，不执行数据库结构变更。

## 构建

使用与常规发布相同的前端资源。已有 `backend/internal/web/dist` 时可直接执行最后一条命令。

```sh
pnpm --dir frontend install --frozen-lockfile
pnpm --dir frontend build
make -C backend build-distill
```

输出为 `backend/sub2api-distill`，对应 Linux amd64，使用 `embed,distill`。通用版本仍用 `make -C backend build-linux`。默认 Docker 构建只使用 `embed`。只切换分支不会启用精简路由。

## 兼容范围

| 功能 | 蒸馏版 |
| --- | --- |
| Chat Completions、Responses、Codex Responses、WebSocket、Messages、模型列表、用量、分组健康与计费查询 | 保留已有入口和兼容路径 |
| 图片生成、编辑、异步任务、批处理、取消、下载、清理、图片中继 | 保留所有方法和路径，包括无 `/v1` 前缀的既有别名 |
| 多模态消息、文件、OCR、Gemini 和 Antigravity 图像入口 | 保留 |
| 独立视频生成与查询、独立语音与实时通话、向量、System One、独立搜索、抓取、语音工具 | 不注册这些独立接口，调用会收到 404 |

仅统计网关路由的 HTTP 方法和路径组合。完整构建有 142 条，蒸馏版有 68 条，两个版本都有 22 条路径中含 `image` 的接口。共用的聊天处理器仍处理兼容请求里的工具及媒体字段。管理端的开关和页面保持原状，启用页面上的选项不会注册缺少的服务端路由。

## 运行差异

- Chat 入口共用当前请求的校验结果和消息位置。请求体改写后重新读取。遇到键名歧义、未知结构和需要特殊处理的图片字段，继续走原来的完整转换。
- 普通文本分片只解析一次。遇到用量、模型、错误、拒绝、工具等扩展字段，调用完整事件处理器。仍核对终止事件和用量。
- 第一个候选不可用时，按现有顺序小批读取 Redis 详情。预读只存在于本次筛选。选中账号后仍执行数据库复核、并发槽位确认及发送前校验。
- `database.prepare_route_reads` 在蒸馏版默认开启，在通用版默认关闭。每条 PostgreSQL 连接最多保留 12 个参数化读取计划，每次执行仍读取当前数据。事务内读取、受观察员权限范围限制的读取、计费写入均沿用原路径。不支持会话级预处理语句的连接池应设置 `database.prepare_route_reads: false`。查询失败时该次复核返回错误。
- 只对已经启用 Codex 请求压缩的账号使用 zstd。蒸馏版选择速度优先的级别，部分内容的压缩结果可能稍大。发出的内容、重试正文和长度必须一致。
- 旧会话键的迁移配置不变。仅当已有的 `gateway.openai_ws.session_hash_read_old_fallback` 和 `gateway.openai_ws.session_hash_dual_write_old` 都关闭时，符合条件的 Chat 请求省去旧键的计算。当前会话键和上游缓存键不变。

## 复验

从 `backend` 目录运行。进程内测试使用模拟的上游和内存计数器。`parts-000`、`parts-050` 和 `parts-100` 指含有内联图片字段的合成请求比例。三个比例用于评估敏感性，不能从访问日志还原真实的图片占比。

```sh
go test -tags unit,distill ./internal/pkg/jsonspan ./internal/pkg/apicompat ./internal/pkg/httputil
go test -tags unit,distill -run 'Test(DistillGatewayRoutes|EveryGatewayPOSTRouteIsClassifiedForPromptAuditCoverage)' ./internal/server/routes
go test -tags unit,distill -run 'Test(IndexedChat|SelectionPage|SimpleTextDelta|ApplyCodexRequestCompression)' ./internal/service
GOMAXPROCS=4 go test -tags unit,distill -run '^TestDistillMixedContract$' \
  -bench '^BenchmarkDistillHandler$' -benchmem -benchtime=600x -count=3 ./internal/handler
```

数据库实验只使用独立、可丢弃的测试环境。测试会创建临时数据库，运行迁移并在结束时清理。提供 `SUB2API_TEST_POSTGRES_DSN` 和 `SUB2API_TEST_REDIS_URL`，PostgreSQL 测试账号需要创建数据库的权限。不要指向生产实例。

```sh
GOMAXPROCS=4 DISTILL_DB_REPLAY=1400 DISTILL_DB_CONCURRENCY=16 \
  DISTILL_DB_FRAMES=268 DISTILL_DB_IMAGE_PERCENT=50 \
  go test -tags integration,distill -v -count=1 -timeout=12m \
  -run '^Test(PreparedRouteAdmissionIsLive|PreparedRouteStatementBound|DistillHTTPWithLedger)$' ./internal/repository
```

`TestDistillHTTPWithLedger` 使用两个回环 HTTP 端点、真实鉴权、调度、并发控制、用量队列、Redis 和 PostgreSQL。测试账号属于一个钱包，两个独立分组由不同的密钥访问，以固定上游比例。每 100 次合成请求包含 59 次 OAuth、41 次中转网关、26 次流式返回、44 次压缩入站。端点使用合成分片，省去公网和模型推理等待。图片字段是合成传输数据，图片解码、真实尺寸和权限由专项测试另行覆盖。

实验会核对实际转发次数、HTTP 响应和分片、独立请求数量、用量记录与报价、计费去重指纹、输出 token、单笔扣款和钱包总差额。`seconds` 截止最后一个 HTTP 响应，`including_ledger` 包括等待入账、轮询和对账。`DISTILL_DB_PLANS=off` 可在相同测试程序上关闭查询计划复用。`DISTILL_DB_LEGACY=off` 只调整测试环境的两项旧会话键选项。

版本对比应使用同一套测试输入和相同的并发、CPU、数据库设置，交替运行两个版本。进程内处理能力、带计费的本地吞吐和线上成功 RPM 要分别报告。上线前检查需要的路径及连接池兼容性，上线后再核对相同时间窗口的成功请求、耗时分位数、错误率、在途、计费积压和对账差额。
