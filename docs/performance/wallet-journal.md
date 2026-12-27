# 个人钱包入账与积压恢复

适用于已启用余额合并结算的个人 token 用量。保留原报价、热表与归档去重、配额检查、余额待结算明细和事务边界。无需数据库迁移。订阅、媒体、团队、代理结算及 SQLite 备用存储沿用原路径。

## 写入和恢复

- 普通写入仍在 PostgreSQL 同步提交后返回票据编号。交错的插入与状态更新达到四段时，先在同一事务查询更新涉及的票据编号，确认它们都存在、互不重复，且关联的请求号和 API Key 编号与新票无交集。只有这时才把写入合并为两组，结果按原位置返回。重复请求、同一票据多次转换、未知编号和交叉重投都按原顺序执行。
- 每轮恢复总量仍不超过 128 条。每页最多 32 条，剩余预算小于两秒时降至 16 条，不足半秒就停止领取。每页确认提交成功后才取下一页。确认失败不主动释放租约，未开始的工作等原有租约到期再取。
- 待处理票据按用户组批，复用实时入账的串行入口和 SQL 并发预算。同一用户最多一个执行批次和一个收集批次，每批上限 64。独立的恢复批次无需等候凑批。实时收集窗口保持 1 毫秒。
- 若发现历史请求，先回滚当前批次。旧凭据单独核查，连续的新请求可重新组批并再次检查幂等键。只拆分一次。提交响应丢失时只查凭据，不按提交前失败拆分。仅待缓存的票据不会再次扣款。指纹不符、无有效凭据的归档冲突以及超出恢复预算的票据仍交人工核对。

## 观察和核对

启用运维监控后，以管理员身份读取 `GET /api/v1/admin/ops/runtime/billing`，查看 `postgres_journal`。统计为本进程累计值，比较同一进程内的增量。查询接口本身不发起钱包表扫描。

| 字段 | 解释 |
|---|---|
| `queue.sampled_ms`、`queue.oldest_ms` | 最近一次成功采样的 Unix 毫秒时间和当时最老的待处理时长。后台以 10 秒为正常采样间隔，查询预算 250 毫秒。缺失或过期表示未知 |
| `queue.pending`、`queue.cache_only`、`queue.blocked`、`queue.due` | 状态 0、仅待缓存、人工核对、当前可重取数量。可重取是前两类的子集 |
| `handoff_ns`、`completion_ns`、`collect_ns` | 已接收操作交给写入器前和接收后等待结果的累计时间，以及写入器按批次累计的收集时间 |
| `intake_errors`、`ack_errors`、`fallbacks` | 新票写入失败、状态写入失败涉及的操作数、写入备用存储的次数。重复请求引起的逻辑错误也可能计入 |
| `recovery_pages`、`claimed`、`recovered`、`retry_errors` | 已领取的非空页、已领取票据、成功清理的票据和恢复重试错误 |
| `sql.pool_max`、`sql.pool_in_use`、`sql.pool_waits`、`sql.pool_wait_ns` | 钱包日志所用连接池的容量、使用量和累计等待次数与时间 |
| `sql.attempts`、`sql.begin_ns`、`sql.execute_ns`、`sql.commit_ns` | 票据写入的事务尝试次数及各阶段累计耗时。开始事务含获取连接 |
| `sql.write_groups`、`sql.compacted_batches` | 写入操作组数和合并批次数。操作组数不含检查查询，也不能直接当作数据库往返总数 |
| `sql.receipt_batches`、`sql.receipt_calls`、`sql.receipt_wait_ns`、`sql.receipt_fallbacks` | 同钱包的批次数、调用数、批次从创建到开始处理的累计等待时间、改用历史核查或逐条处理的批次数 |

建议用最老待处理时长、到期数和净增长率联合判断积压。持续超过 30 秒时排查写入与连接等待，超过 120 秒或出现隔离票据时核查凭据。状态 0 包含已入账但尚未完成确认的情况。核账时匹配原请求号、API Key 编号、指纹、付款用户及实扣金额，另查 `billing_balance_settlements` 和 `billing_balance_pending`。不得根据失败日志数或队列长度直接补扣。

## 隔离验证

在 backend 目录运行。集成测试需要独立的 PostgreSQL 和 Redis 测试环境，以及创建临时测试数据库的权限。请勿使用生产连接。

```sh
go test -race -tags unit ./internal/service ./internal/repository -run '^Test(PostgresWallet|Wallet|UsageOutbox|BalanceSettlement|UsageBilling)' -count=1
go test -tags integration ./internal/repository -run '^Test(WalletJournal|PendingWallet|UsageOutbox|BalanceSettlement|UsageBilling)' -count=1 -timeout=45m
WALLET_LOAD_SECONDS=1800 go test -v -tags integration ./internal/repository -run '^TestWalletJournal(RecoveryUnderLoad|CollectionWindows)$' -count=1 -timeout=45m
```

负载测试使用一个钱包和四把合成 Key，预置 4,000 张到期票据，再以每秒 120 笔写入新账，最后分别以每秒 60 和 150 笔各跑五秒。缩短验证可将时长设为 60。核对账本余额、配额、用量、扣款凭据、指纹、去重和队列。新账回执耗时计至 `ApplyUsage` 返回，余额合并扣款可能稍后提交，最终余额在排空后核对。该测试不包含网关转发、供应商或真实 Redis 压力。

上线时先用一小部分流量观察。若入账或核账出现异常，停止扩大流量，保留持久化票据并切回原版本。新旧版本使用相同的票据格式和幂等键，交接时仍要核对未完成的租约。
