# backend/migrations/AGENTS.md — Sub2API 数据库迁移与索引规范

> **前置关联**：管辖 `backend/migrations/NNN_description.sql` 与 `backend/internal/repository/migrations_runner.go`。启动自动跑不可逆前向迁移，本地开发与测试**严禁直连生产库**（见 [`../../AGENTS.md`](../../AGENTS.md)、[`../AGENTS.md`](../AGENTS.md)）。

## 1. 顺序不可变迁移（`NNN_description.sql`）

- **SHA-256 强校验**：`migrations_runner.go` 校验 `schema_migrations` 表记录的 SHA-256 摘要。已合入或在任一环境执行过的 `.sql` **严禁修改、删除、重命名或重排编号**；订正或回滚一律追加新序号前向迁移。
- **禁同文件 `Down`**：执行器原样运行文件全部 SQL（不解析 goose `Up`/`Down`），**严禁在同一文件写入 `Down` 语句**。

## 2. 并发索引与 `*_notx.sql` 契约

- **强制 `_notx.sql`**：含 `CREATE/DROP INDEX CONCURRENTLY` 的迁移**必用 `*_notx.sql`**（非事务逐条执行）且幂等（`IF NOT EXISTS` / `IF EXISTS`）；**仅含并发索引语句**，禁混入 `BEGIN/COMMIT` 或其他 DDL/DML，并在 `internal/repository/migrations_runner.go` 登记异常中断遗留 `INVALID` 索引预清理。

## 3. `users` PG HOT 红线与巡检权限

- **`users` 索引禁令**：**严禁在 `users` 任何索引含余额/并发列或 `WHERE balance > 0` 谓词**，防扣费破坏 PG Heap-Only Tuple（HOT）更新（见 [`../../.agents/rules/billing-settlement.md`](../../.agents/rules/billing-settlement.md)）。
- **删表重建权限**：删表重建（如 `accounts`、`billing_balance_pending`）会丢失旧 ACL，须复核外部只读巡检角色的最小 `SELECT` 重授权（禁暴露 `accounts.credentials`）。

```bash
(cd backend && GOCACHE=/tmp/sub2api-gocache go test -tags=unit -count=1 ./migrations/... ./internal/repository -run 'TestMigration|TestMigrationsRunner')
make -C backend test-integration
```
