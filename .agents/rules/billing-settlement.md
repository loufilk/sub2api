---
trigger: model_decision
description: "Sub2API billing, wallet settlement, definite_failure vs outcome_unknown dedup, users row-lock & PG HOT index rules, canQueueBalance merge-settlement, per-wallet lanes, and SQLite Outbox invariants (backend/internal/service/usage_billing*, backend/internal/repository/*billing*, users schema)"
---

# Sub2API 计费与钱包结算不变量（Billing & Settlement Rules）

触及计费、配额扣减、幂等恢复、合并结算、`users` 表余额锁/索引或 SQLite Outbox（`usage_billing*`、`billing_balance_*`）时，动手前**必须完整遵守本文件全部不变量**。

## 1. `definite_failure` vs `outcome_unknown` 与零重扣

1. **错误确定性分级**：严禁通过采样日志吞掉计费异常，必须严格区分：
   - **`definite_failure`**：`queue_drop`、`wait_sql_permit` 超时、`BeginTx` 失败，以及 `Commit` 前报错且已明确回滚；
   - **`outcome_unknown`**：`tx.Commit()` 阶段发生断连/超时（含 legacy 恢复提交及 `ErrUsageBillingOutcomeUnknown` 且探针尚未证实回滚）。
2. **幂等去重恢复（0 重扣）**：对 `outcome_unknown` **严禁直接重扣或手工盲补历史账**；恢复流程必须先经 `usage_billing_dedup`（唯一键 `(request_id, api_key_id)` / `(request_id, api_key_id, user_id)`）认领——若探明原事务已提交，则转为 `legacy` 并跳过钱包扣款。
3. **指标低基数与断连解耦**：`internal_request_id` / `billing_request_id` 仅允许写入错误日志，**严禁作为监控指标标签**（指标统一使用 `stage × certainty` 非采样原子计数器）。一旦上游已交付响应或产生有效计费用量，结算必须使用 `context.WithoutCancel(ctx)` + 有界超时（`15s~20s`）与客户端断连解耦。

## 2. 消除单用户 `users` 热点行锁与合并结算

为防止 3,000+ RPM 高并发下单用户 `users` 行锁排队占满 `max_open_conns`、进而拖垮网关选路引发 `503 gateway candidate read unavailable`：

1. **事务内加锁顺序（`applyWithUsage`）**：**先执行无行锁 `INSERT`**（`writeUsageBillingQuote`、`usage_logs`），**再执行持锁 `UPDATE`**（`applyUsageBillingEffects` 钱包/Key/账号/平台配额），最后写入 `billing_balance_pending`（128 stripes）紧贴 `COMMIT`。**事务内严禁发起任何网络 RPC 或慢 I/O**。
2. **合并结算边界（`canQueueBalance`）与回滚排空铁律**：
   - `balance_merge_settlement_enabled` 仅对**主站个人钱包、普通 Token 计费且有报价**的请求生效（`users` 表仅取 `FOR KEY SHARE`）；凡含 `TeamID`、`FundingLeaseID`（`personal_transfer_leases`）、`agent_pricing`、`subscription_id` 或媒体计费时，**必须回退直接扣费**。
   - 纳入合并结算名单的用户在准入校验时绕过 Redis 余额缓存，直查 DB `balance - pending`。
   - **回滚排空顺序**：回滚时必须**先置 `balance_merge_settlement_enabled = false` 并保留 `balance_merge_settlement_user_ids`**，待 `SELECT count(*) FROM billing_balance_settlements;` 降至 `0` 后，方可清空用户名单或回退旧版二进制。
3. **按钱包单事务通道与有界补偿**：
   - 直接结算（`usage_billing_staged_lanes.go` / `usage_billing_lane.go`）按 `进程 × 钱包` 串行最多持有 **1 个**活跃数据库事务（内存排队期间不占 DB 连接与 SQL 许可，单批 `<= 128` 笔合并为 1 次 `users UPDATE`）。
   - 可重试失败落盘 `usage_billing_events`，达最大重试次数 `stagedBillingMaxAttempts = 60`（× `30s`）后置 `state='blocked', failure_code='retry_exhausted'` 待人工核销，严禁无限死循环重试。
4. **`users` 表 PG HOT 红线**：**严禁在 `users` 表的任何索引中包含余额/并发列或 `WHERE balance > 0` 谓词**，防止余额扣减破坏 PostgreSQL Heap-Only Tuple（HOT）页内更新。

## 3. SQLite Outbox 组提交与排空（`usage_billing_outbox.go`）

- **微批 Group Commit**：在纯 Go SQLite（`./third_party/glebarez-go-sqlite`）`MaxOpenConns(1)` + `WAL` + `synchronous=FULL` 约束下，**严禁单笔拆成两次独立写事务**（`stage` `INSERT` + `outboxDone` `DELETE` 双倍 `fsync`），必须走微批 Group Commit。
- **连续满批排空与安全停机**：`recoverBatch` 只要单批取满（32 条）必须立即循环继续排空（严禁被 `1s` `Ticker` 限速在 32 笔/秒）；`Close()` 必须防范并发关闭/写入 channel panic；实例缩容或迁机前必须确认 Outbox 零待重放且零未核销 `outboxBlocked`（`state=2`）。
