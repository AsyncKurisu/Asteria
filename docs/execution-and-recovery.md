# 执行与恢复

## 身份和聚合

```text
Run → Job → Task(executionId 稳定)
             ├─ Attempt #1
             ├─ Attempt #2
             └─ Attempt #3
```

executionId 是跨自动重试和人工重试稳定的逻辑执行身份，不能以 Run/Job/Task 数据库主键或 Attempt ID 冒充。Handler 可从执行上下文获取该身份，作为业务幂等键的输入。Attempt 保存具体 Worker、attemptNo、执行状态、Fencing Token 和租约事实，已确认终态事实不可被后来的消息改写。

Task 是逻辑单元，Attempt 是物理尝试；Task DEAD 不等于额外创建了 DLQ 消息系统。系统通过 DEAD 查询与人工重试提供死信处理语义。

## 状态和证据

| 事实 | Attempt 处理 |
|---|---|
| 创建分发尝试 | DISPATCHING |
| Worker 接收 | DISPATCHED；不能倒退覆盖已开始状态 |
| 确认业务开始 | RUNNING |
| 可信成功/失败报告 | SUCCESS / FAILED |
| 达到生命周期超时 | CANCEL_REQUESTED，发送 Cancel |
| 确认实际退出且匹配超时意图 | TIMED_OUT |
| 分发、连接或停止证据不确定 | UNKNOWN |
| 租约过期且恢复事务撤销旧执行权 | LOST |

`AttemptStateMachine` 根据当前状态和事件判断 APPLIED、DUPLICATE 或 REJECTED。重复终态必须匹配既有事实；旧 attemptNo、身份或 Token 不能覆盖当前 Attempt。不能把所有网络错误都转换成 FAILED，也不能把 Cancel 请求 ACK 当成线程已经退出。

## 超时与重试

Task 的 `timeoutMillis` 是逻辑 Task 总生命周期超时，自动重试不重置窗口。达到总截止后发送 Cancel，实际退出确认使 Attempt 进入 TIMED_OUT、Task 进入 DEAD；无法确认退出则进入 UNKNOWN，等待租约过期后撤权为 LOST，并因总截止已到收敛为 DEAD。只有总截止尚未到、预算仍允许等条件成立时，其他明确失败或 LOST 才能进入 RETRY_WAIT，不能把总超时当作刷新执行窗口的机会。

Retry Policy 支持已发布旧固定间隔语义，以及指数退避、Jitter 和有限次数；不能静默改变旧配置行为。重试机会耗尽进入 DEAD。人工重试只增加一次机会，并按既有实现建立新的超时窗口，保留 executionId 与历史 Attempt。

容量满且无法占用延期名额时，未分配 Task 以 `DELAYED_BACKLOG_FULL` 进入 DEAD，保留原 Attempt、自动重试预算和执行身份。查询返回 `rejectionReason` 和错误摘要。人工重试过载 DEAD 时，启用准入的 Bucket 若仍满额会返回 429；重新受理后清除当前拒绝原因，将原错误摘要留在人工操作记录。

Worker 明确队满拒收时，已分配的 Attempt 保留为 `FAILED`，错误码为 `REJECTED_BEFORE_START`，开始时间为空。启用准入时，该证据可以让逻辑 Task 进入容量延期。延期计数跨自动重试、人工重开和接管保留。人工机会已经分配 Attempt 后遇到明确队满，则该机会以 `WORKER_QUEUE_FULL` 结案。旧 Attempt 序号和 token 保留在历史中。

`attemptNo` 为物理分发历史编号，`maxAttempts = maxRetry + 1` 仍表达原失败链的预算。启用准入时，明确队满可以使物理 Attempt 总数超过 `maxAttempts`，这部分新增历史由独立的 `max-delay-count` 约束。

已有 HTTP 入口包括 `GET /api/v1/tasks/dead`、`GET /api/v1/tasks/{id}`、`GET /api/v1/tasks/{id}/attempts`、`POST /api/v1/tasks/{id}/manual-retry`。是否可重试仍由状态、版本和并发条件校验，不能通过直接修改表来强行恢复。

## Execution Lease

Broker 给 Attempt 分配执行租约与单调 Fencing Token；Worker 用身份、Token 和续租序号申请续租。续租接受与否以持久化事实和数据库时间为准。原连接确认关闭，或收到完整关联的 STALE_ATTEMPT/LEASE_EXPIRED 续约拒绝时，Worker 尝试协作停止；BROKER_FENCED 拒绝停止相关报告重发或续约，不额外证明或强制 Handler 退出。Worker 不得仅因本地连接恢复就继续声称持有旧租约。

`RecoveryScanner` 扫描过期执行，在事务内确认过期及当前所有权，把旧 Attempt 标记为 LOST，再按 Task 剩余时间和重试策略推进。旧 Worker 迟到的结果、续租和状态报告均需通过门禁，不能修改新的执行事实。

Broker Bucket 接管与执行租约是两级恢复：新 Broker 获得 Bucket 不代表可以无条件立即重复执行仍有效的 Attempt；应接续已有执行和调度状态，再通过执行租约判断恢复时机。新 owner 可以在当前 Attempt 完整身份/Token、未过期 Execution Lease 和既有证据规则下接受可信终态；旧来源 STARTED、分发确认和续租仍被禁止，不能概括为所有旧 Bucket Epoch 终态一律拒绝。Worker 旧 Attempt 的报告和续租绑定原连接，只有有限重发，没有持久结果队列。

## 并发与边界

回调、超时、续租、恢复扫描和人工重试可能同时到达。Repository 使用条件更新、事务和锁保护当前 Attempt、Task 及聚合状态；Bucket 写事务还需满足当前 Broker Session、Epoch 和租约条件。结果入库及聚合更新必须拒绝过期身份，避免 Broadcast 重复执行已成功目标或 DAG 重复释放后继。

进程崩溃、响应丢失或提交结果不确定时，调用方不得根据一次 RPC 失败自行推导“数据库未提交”。恢复依据持久化状态重新判断，避免制造第二套内存事实。

保证是 **At-Least-Once Delivery + Idempotent Execution Support**。旧执行失去 Asteria 内部写权时，业务线程可能仍在运行，已经发生的数据库外副作用不能回滚。支付、通知等外部系统需要业务幂等或外部 Fencing，不宣称 Exactly-Once。

首次执行和到期重试均在分配 Attempt 前经过容量准入。临时超载会持久化 `DELAYED`，Failover 接纳该 Run 时保留延期时间并由新 owner 到期释放。单纯延期和释放只更新 Task，Job/Run 仍按原等待语义聚合。总截止到达或 Broker 内部取消时，未分配的 Task 收敛为 DEAD，保存结束原因和最近延期原因，并按既有规则聚合。已下发的 Attempt 继续遵循执行租约规则。实际故障证据见 [验证](validation.md)。

