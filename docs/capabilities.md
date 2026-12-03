# 能力清单

状态以当前源码与已记录测试为准。IMPLEMENTED 表示已有实现和相应证据，不代表消除所有运行风险；DEFERRED 表示当前范围之外或尚未完成。

| 能力 | 状态 | 当前实现或限制 |
|---|---|---|
| Trigger 草稿、发布版本、启停和手动触发 | IMPLEMENTED | TriggerService、TriggerController |
| Cron / Fixed Rate / Fixed Delay | IMPLEMENTED | ScheduleService、ScheduleCalculator；五段补秒 |
| Schedule → Occurrence → Run | IMPLEMENTED | 两阶段持久化调度 |
| Run → Job → Task → TaskAttempt | IMPLEMENTED | 聚合与物理尝试分层 |
| Worker 注册、心跳、离线、启停 | IMPLEMENTED | WorkerRegistry、WorkerController、Worker runtime |
| Worker 连接全部 Broker | IMPLEMENTED | 双向 Netty 长连接，协议 v3 共 15 类消息 |
| Random / RoundRobin / ConsistentHash / Appoint | IMPLEMENTED | worker selection；未引入 EWMA |
| Broadcast | IMPLEMENTED | Broker 协调目标，全部 Task 成功才成功 |
| Workflow/DAG 普通节点、手动/定时触发 | IMPLEMENTED | WorkflowService；不支持广播节点 |
| executionId / Attempt / attemptNo | IMPLEMENTED | 跨重试稳定身份与独立尝试记录 |
| Timeout / Cancel / UNKNOWN | IMPLEMENTED | Cancel ACK 不等于实际退出 |
| Retry Policy / Backoff / Jitter / DEAD | IMPLEMENTED | 兼容旧固定间隔；无独立 MQ DLQ |
| DEAD Task 分页、Attempt 历史、人工重试 | IMPLEMENTED | TaskController；人工增加一次机会 |
| Handler 执行上下文 | IMPLEMENTED | 提供 executionId，业务负责外部幂等 |
| Execution Lease / Renewal / Fencing / LOST | IMPLEMENTED | TaskAttempt 授权和 RecoveryScanner |
| Broker Session 与成员健康 | IMPLEMENTED | 身份锁丢失永久失效，需新 Session |
| Bucket Lease / Epoch / Broker Fencing | IMPLEMENTED | 数据库授权与事务门禁 |
| 自动 Bucket Failover、接管后恢复 | IMPLEMENTED | BrokerFailoverScanner 与持久化恢复链 |
| 人工迁移、DRAINING、正常自动 Rebalance | IMPLEMENTED | 协调租约、迁移意图、排空与 handoff |
| 真 MySQL/Netty/多 JVM HA 故障验证 | IMPLEMENTED | P4-M6 原完整执行＋唯一定点补验；保留全量 FAIL |
| Linux systemd 部署模板 | IMPLEMENTED | 文本模板已提供，Linux 实机验收未完成 |
| Linux 全量 E2E 测试设施适配 | DEFERRED | Windows mysqld/参数及诊断 .exe 路径阻塞 |
| Trigger soft delete / 元数据管理 | DEFERRED | 当前管理面缺口；不误称已有完整 CRUD |
| 通用 Trigger / Workflow / Run 列表 | DEFERRED | 详情查询不等于通用列表 |
| 应用 / Worker / Executor 查询管理 | DEFERRED | 注册和 Worker 启停不等于完整查询面 |
| 人工 Run / Job Cancel HTTP | DEFERRED | 执行层 Cancel 能力不等于已有该入口 |
| Schedule 起止时间 | DEFERRED | 管理能力缺口 |
| Worker 负载、Adaptive / EWMA | DEFERRED | Phase 5；当前选择和容量是静态的 |
| Admission、持久化 DELAYED、有限积压/REJECT | DEFERRED | Phase 5；不将有界线程池称作集群准入 |
| Broker/Worker 双层背压 | DEFERRED | Phase 5；无过载稳定性保证 |
| 性能 Metrics/Tracing 与 Benchmark | DEFERRED | Phase 6；已有 HA 证据工具不等于性能基准 |
| Task Sharding、复杂 DAG、RBAC、Console、MQ、Outbox | DEFERRED | 不在当前实现范围 |

早期 Fluxion → Asteria 映射、阶段性 TODO 与完整 Phase 1 Capability Checklist 保存在 [历史文档包](archive/phase1-4-documents.zip)。历史状态反映当时里程碑，不能用它覆盖本表或将暂时缺少消费者的能力直接解释为 REMOVED。

本次整理保留十个 Maven 模块、现有源代码/测试、POM 和 V1～V19，没有借文档整理补做 Phase 5/6 运行机制。后续每次仍只实施用户明确指定的一个里程碑。
