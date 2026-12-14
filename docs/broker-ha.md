# Broker HA

## 身份与授权

Broker ID 是稳定配置身份，进程启动建立新的 `BrokerSession`。MySQL 命名锁用于隔离相同身份的并发进程；成员健康信息帮助判断运行情况，但心跳本身不是 Bucket 写授权。

SQL 身份锁丢失会永久使当前 Session 失效。即使网络恢复，也不能复活旧 Session；必须建立新 Session，通常通过重启进程恢复。所有 Broker 必须直接连接同一个实际 MySQL 服务，不能通过读副本或不保留命名锁连接语义的代理部署。

Bucket 的持久化 owner、Epoch 和 Lease 决定调度写权。`BucketLeaseManager` 续租，`BucketWriteGuard` 在事务边界验证授权。旧 owner 即使内存仍认为自己存活，也不能绕过数据库授权写入。

三个令牌分别服务于不同竞争域：

| 令牌 | 保护范围 |
|---|---|
| Bucket Epoch | Broker 对该 Bucket 的业务写权 |
| TaskAttempt Fencing Token | Worker 具体执行尝试的内部状态写权 |
| Rebalance 协调 Epoch | 正常迁移协调者的计划推进权 |

## 自动故障接管

```text
Broker 不再续租 → 数据库确认 Bucket Lease 过期
              → 存活 Broker 条件竞争接管
              → owner / Epoch 更新
              → 接续 Schedule、Occurrence、执行恢复
```

`BrokerFailoverScanner` 受扫描批量和并发上限约束，不能单靠本地时钟推定过期。竞争接管必须由事务条件决定唯一胜者，旧 Broker 后续操作因过期授权被拒绝。

接管后的业务恢复保留已生成 Occurrence、Run/Job/Task/Attempt、Fixed Delay 完成反馈、Broadcast 目标和 DAG 释放事实。不得因为更换 owner 重建一整套执行记录，也不能将有效旧 Attempt 直接改成失败。

延期占用保存在 Bucket 行。重启、接管或交接继续使用该行的额度和已用数量，当前 owner 通过原 Task CAS 释放延期。旧 epoch 无权占用或归还名额。

Worker 拒收后的延期次数保存在 Task 上。接管使用原预算，保留未开始的终态 Attempt。旧 owner 的拒收 ACK 受原 Bucket grant 和 Attempt 身份校验约束。

Bucket 默认 Lease 为 30s，续租周期 10s；Execution Lease 默认也是 30s，但它们是独立授权。故障注入用的短租约仅用于测试，不能作为生产恢复耗时承诺。

## 正常 Rebalance 与退出

正常自动 Rebalance 在成员稳定后，由持有协调租约的 Broker 计划有限数量迁移，通过持久化迁移意图、DRAINING 和排空完成 handoff。人工迁移与自动迁移共享所有权约束，不能直接编辑 owner 或 Epoch。

管理入口包括 Broker 列表、Bucket 列表、Rebalance 状态、`POST /api/v1/brokers/{id}/drain` 及 `/drain/cancel`，以及 `/api/v1/bucket-transfers` 的创建、详情和取消。drain 是有状态过程，不能用“HTTP 已响应”代替排空或迁移完成。

协调者崩溃后，新协调者依据持久化状态恢复；旧协调 Epoch 不能继续推进计划。关闭进程仍需区分退役、停止续租和已完成业务排空，不能把一次 shutdown 当作全部 Task 已终止的证据。

## 保证的局限

- 租约过期保证旧授权不可继续修改 Asteria 内部状态，不证明旧业务线程已停止。
- JVM 暂停时若持有数据库事务或锁，接管可能被阻塞；没有固定恢复 SLA。
- 数据库不可用时不能凭缓存或本地时间擅自宣称新的所有权；同 Broker 恢复也不能复活已失效 Session。
- 单机多 JVM 可以验证进程故障、连接故障和竞争，不等于物理主机、机房或 MySQL 自身高可用证明。
- Worker 自适应选路和容量准入使用各 Broker 独立观察的容量快照。自动扩缩容和跨数据库容灾仍留待后续阶段。

## 现有验证

P4-M6 HA 矩阵有十个场景标签、九份物理故障证明；`pause-long` 与 `automatic-rebalance-failover` 共享物理证明，不能累计成十次独立故障。包含六类 BROKER_FENCED 操作与四类 STALE_ATTEMPT 门禁证据。

证据整理器的 99 个合成契约用例检验报告完整性和拒绝错误证据，不是 99 次真实 HA 故障。完整测试结果、定点补验和 Linux 阻塞见 [验证](validation.md)。
