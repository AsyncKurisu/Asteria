# 架构

Asteria 以 MySQL 持久化业务状态与调度所有权，以 Netty 双向连接执行任务。Phase 1 借鉴 Fluxion 的职责和业务层次后独立实现；当前仓库不包含 Fluxion 副本。

## 模块

| 模块 | 职责 |
|---|---|
| asteria-common | JSON、时间与线程基础工具 |
| asteria-protocol | 消息类型、DTO 和 wire 契约 |
| asteria-remote | Netty 帧编解码、请求响应和连接管理 |
| asteria-storage | JDBC Repository、状态转换、所有权事务和 Flyway |
| asteria-broker-core | Trigger、Schedule、Task、Workflow、Worker 选择与恢复 |
| asteria-broker-server | Spring Boot 启动、HTTP 管理入口和 Broker 生命周期 |
| asteria-worker-core | Executor、执行上下文、执行控制、报告和续租 |
| asteria-worker-starter | Worker 的 Spring Boot 接入与配置 |
| asteria-example | 可运行示例 Worker 与 Handler |
| asteria-test | 真 MySQL/Netty/多 JVM 场景和 HA 证据工具 |

模块是代码组织边界；业务能力可跨模块推进。后续开发仍须指定单一里程碑和 DESIGN/IMPLEMENT 模式。

## 业务链

```text
Trigger 草稿 → 发布不可变 Revision → 启用 Schedule
                                  ↓
Schedule → Occurrence → Run → Job → Task → TaskAttempt
                          ↑
                    Manual / Workflow
```

`TriggerService` 管理触发配置和发布；`ScheduleService` 与 `ScheduleCalculator` 计算并推进调度，Occurrence 保留一次到期事实，再生成聚合 Run。五段 Cron 先补秒 `0`，内部按六段处理；Fixed Delay 的下一次调度依赖完成反馈，不能简单改成 Fixed Rate。

Run 是一次触发的聚合；Job 是普通执行单元或 DAG 节点；Task 是逻辑 Worker 工作单元；TaskAttempt 是一次物理尝试。`TaskService` 负责分发、结果、重试和恢复衔接；`WorkflowService` 管理工作流定义与发布，`JdbcTaskStore.advanceWorkflow()` 在运行事务中检查依赖并推进节点。普通 Job 通常一个 Task；Broadcast 由 Broker 确定目标并创建多个 Task，全部成功才使 Job 成功。

Workflow 支持手动和定时触发及普通节点 DAG，不支持广播节点。重复和旧 Attempt 回调不得重复释放后继节点；Broadcast 重试不得重跑已经成功的目标 Task。

## 通信

Worker 主动连接配置中的每个 Broker，并分别注册、心跳。Broker 通过这些已有长连接下发任务；Worker 不提供供 Broker 主动连接的任务监听端口，配置中的 Worker port 是元数据。

协议当前为 v3，共 15 类消息：REGISTER/ACK、HEARTBEAT/ACK、DISPATCH_TASK/ACK、TASK_STARTED、TASK_SUCCESS、TASK_FAILED、CANCEL_TASK、CANCEL_RESULT、TASK_STOPPED、REPORT_ACK、LEASE_RENEW/ACK。协议版本及稳定消息码属于兼容契约，不能通过枚举顺序推导 wire code。

RPC ACK、业务开始、业务结束和结果入库是不同事实。断连或 ACK 超时不能直接证明执行失败；不确定状态由租约与恢复链处理。

## 自适应 Worker 路由

在普通任务或 Workflow 普通节点的发布配置中指定 `"dispatch": {"loadBalanceType": "ADAPTIVE"}`。Broker 先检查应用、在线与启用状态、Executor、标签和容量，再从合格节点中择优。缺省策略仍为 Random，原有 RoundRobin、ConsistentHash、Appoint 和 Broadcast 固定目标规则继续适用。

Worker 将共享执行池的占用及排队数和注册容量用于报告当前负载。每个 Worker 进程聚合全部 Executor 的业务耗时和完成结果。EWMA 使用首样本作为初值，随后每次按 20% 的新样本权重更新。计时围绕 Handler 调用，排队、STARTED 确认、结果编码和 RPC 往返时间均在计时范围之外。成功和失败率基于最近 60 秒内最多 64 次合格完成。业务异常和转换为失败报告的超限结果记失败，未完成、拒绝、取消、已知放弃或失权的执行不入样。连续 60 秒无合格完成时重置耗时基线。同一任务的报告重发不产生新样本。

指标通过心跳的可选 `metrics` 对象传输，包含连接内递增的 `sequence`、`sampleCount`、`failureCount`，有样本时附带 `ewmaLatencyMillis`。Broker 按当前注册连接保存单个合规快照，使用本地单调时间判断新鲜度。重复和倒序样本不会刷新指标。可选指标不合规时，基础心跳仍按原有身份与容量校验处理。断连或重新注册会撤下旧视图，进程重启从空窗口开始。Broker 各自使用收到的快照，允许短时间内观察到不同容量和样本。

分数是线程占用比例、队列占用比例、归一化 EWMA 和错误率的加权和，越低越优。耗时使用 `EWMA / (EWMA + latency-reference)` 归一化；实际队列上限为零时队列项为零。少于五个样本或指标缺失、过期时，耗时和错误项各取 `0.5`，容量项仍可参与比较。成熟和冷启动候选同时存在时，5% 的选择机会用于在合格冷启动节点中探索。最低分并列时均匀选择。

Broker 配置示例：

```yaml
asteria:
  scheduler:
    adaptive:
      utilization-weight: 0.35
      queue-weight: 0.30
      latency-weight: 0.25
      error-weight: 0.10
      latency-reference: 1s
      metrics-max-age: 9s
```

权重须有限、非负，且至少一项为正。时间参数须为正且可转换到计算使用的单位。上线时先升级所有 Broker，再发布使用 ADAPTIVE 的任务配置。旧 Worker 可继续使用基础心跳，按冷启动规则参与选择。容量仍为近似快照，最终受理由 Worker 有界执行池决定。

## Broker 准入控制

Broker 在创建物理 Attempt 前检查业务资格和容量。无业务候选沿用原路由失败规则。Appoint 只考虑指定 Worker，广播子 Task 只考虑原固定目标。业务候选均不可接收工作时，本轮暂缓；否则从通过准入的候选中运行现有负载均衡策略。

```yaml
asteria:
  scheduler:
    admission:
      enabled: true
      max-running-utilization: 0.90
      max-queue-utilization: 0.85
      capacity-max-age: 9s
      delay-min-interval: 250ms
      delay-max-interval: 1s
      delay-scan-interval: 250ms
      delay-batch-size: 64
      max-delayed-tasks: 4096
      max-delay-count: 20
```

单个 Worker 必须还有运行或排队槽，并且运行与队列占用率均**严格低于**各自阈值。占用率分别以注册的执行并发和队列上限为分母。实际队列上限为零时，队列占用率和可用排队槽均为零。阈值须有限且位于 `(0,1]`，容量有效期须为正并可转换为纳秒。关闭开关恢复原选路和分发行为。默认值是初始配置，尚无生产调优结论。

容量来自当前注册连接最近一次有效基础心跳，Broker 使用单调时钟计算时效。缺失或达到有效期的容量不能用于准入，旧连接及倒序心跳也不能刷新容量。只发送基础心跳的 Worker 仍可通过准入。Adaptive 的 EWMA 和错误率有独立的样本有效期。

临时超载、容量快照不可用或 Broker 本地队列暂满时，逻辑 Task 进入 `DELAYED`。Task 保存 `nextDispatchAt`、`delayReason` 和累计 `delayCount`。延期时在配置区间均匀抽取整数毫秒，以数据库时间计算到期时间，并限制在原总截止以内。时间参数须至少为一毫秒，最大等待须不小于最小等待，批次范围是 `1..256`。

当前 Bucket owner 有界扫描到期任务，用原 Task 版本和 Bucket grant 在事务内释放至 `READY` 或 `RETRY_WAIT`。释放后重新检查容量。关闭准入开关会停止新延期，已有延期仍可释放。创建 Attempt 前的延期保留原历史、重试预算和总截止。

### 积压与拒绝

全局上限必须至少覆盖持久 Bucket 数，余数按 Bucket ID 从小到大分配。默认 64 个 Bucket 各有 64 个名额。首次启动固化上限，全部 Broker 使用相同值。额度固定属于 Bucket，热点桶用满自身额度后不能借用空闲桶的名额。

进入和离开 `DELAYED` 时，在同一 Bucket Fencing、Task CAS 和聚合事务内更新占用。运行期通过 Bucket 主键读取当前占用，不扫描 Task 表计数，也不锁全局计数行。到期释放、取消和超时都归还名额。

启用准入时，满额 Bucket 的手动触发在创建 Run 前返回 429，响应包含 `reason=DELAYED_BACKLOG_FULL`、`bucketId`、`retryable=true`，以及响应头 `Retry-After: 1`。手动受理时检查额度，实际需要延期时才占用。已受理 Task 未到总截止且需延期时，满额会落为 `DEAD` 并保存 `rejectionReason`。定时 Occurrence 保留原子领取及唯一 Run，执行结果通过 Run 和 Task 查询。总截止已到的 Task 按超时收尾。

Broker 分发池固定 4 个线程与 256 个排队位。每个分发线程至多等待一个 `DISPATCH_TASK` 请求，完成或退出等待时清理请求。Worker 按配置限制执行并发和等待队列。Recovery 默认每批 100，Occurrence 每轮最多领取 64。Hikari 默认每 Broker 10 个连接，容量缓存按 Worker 注册连接管理并受心跳时效限制。积压限额计入当前延期，终态历史与定时义务保留。

### Worker 受理与容量反馈

运行中的 Worker 有界池拒绝提交时，`DISPATCH_ACK` 返回 `accepted=false` 和可选 `rejectionCode=QUEUE_FULL_BEFORE_START`。Broker 只在配对请求和四元身份、当前连接及数据库授权均有效时使用该证据。在一次事务中保存 `FAILED` Attempt 和 `REJECTED_BEFORE_START` 错误码，再应用容量等待策略。下次分发使用新序号和原 `executionId`。普通负 ACK 和关闭准入时的拒收沿用历史策略。ACK 丢失或超时由 Execution Lease 与 Recovery 处理。

Broker 预判、Broker 本地队满和 Worker 明确拒收共享持久 `delayCount`。默认每 Task 最多 20 次，配置范围为 1–1000，各 Broker 须使用相同值。每次实际延期使用原有有界 Jitter 和总截止。无延期预算时再遇到超载会终结为 `DEAD`，错误原因为 `CAPACITY_DELAY_LIMIT_EXHAUSTED`。分桶额度耗尽继续使用 `DELAYED_BACKLOG_FULL`。增量迁移保留已有的计数和计划时间。

匹配的队满 ACK 使接收 Broker 暂停使用该注册连接的容量建议。等待至少最小延期间隔后，由请求序号更新且新鲜的心跳重新建立容量资格。Worker 健康状态、业务标签和业务错误采样沿用原规则。Broker 日志周期记录准入、延期、拒绝、观察到的 Worker 队满和业务重试的进程计数，同时记录数据库的全局延期占用。Worker 独立报告实际队满次数。

## 存储和所有权

使用 MySQL、Flyway 与 JDBC。V1～V7 建立基础业务，V8 引入 Bucket，V9～V11 引入 Attempt 与人工重试，V12～V14 引入执行租约与 LOST，V15～V19 增加 Broker HA，V20 增加 Task 延期持久化，V21 增加延期计数及拒绝原因，V22 扩展容量拒收的原因约束。

部署时使用完整产物执行 Flyway。V20、V21 升级前停止旧 Broker 并备份，统一升级后恢复运行。V21 根据已有 `DELAYED` 回填各 Bucket 占用，保留运行及归属。若回填占用超过拟定配额，首次启动拒绝固化上限，应使用能够容纳已有积压的配置。回退须协调数据库与运行版本。

Broker `BrokerSession`、`BucketWriteGuard` 与持久化 Bucket 授权共同约束写操作。`BucketLeaseManager` 续租；`BrokerFailoverScanner` 接管过期 Bucket；`RecoveryScanner` 恢复过期执行。正常 Rebalance 通过协调租约、迁移意图与排空推进，详见 [Broker HA](broker-ha.md)。

Bucket Epoch、TaskAttempt Fencing Token、Rebalance 协调 Epoch 属于不同层次，不能互相替代。所有权时间判断采用数据库时间。应用启动完成、HTTP 可访问、Broker ready 和拥有可写 Bucket 也不是同一条件。

## 管理入口与边界

HTTP 位于 `/api/v1`，涵盖 Trigger 发布/启停/触发、Workflow 定义、Run 详情、Task/Attempt/DEAD 查询与人工重试、Worker 启停、Broker/Bucket 状态、迁移和 drain。具体缺口见 [能力清单](capabilities.md)。

管理 API 没有完整认证授权层，应只在受控私网或由外部访问控制保护的入口使用。当前没有 Console、RBAC、通用插件平台、Task Sharding 或性能容量保证。
