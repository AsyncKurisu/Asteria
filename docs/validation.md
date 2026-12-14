# 验证

## 环境和执行命令

历史验收环境为 Windows、完整 JDK 17、Maven 3.9.11、MySQL 8.0.43，使用真 MySQL、真 Netty 和多个 JVM。Python 3 负责 HA 证据整理；故障设施需要 JDI、jcmd 和进程控制能力。

从项目根目录直接运行三个 Maven 层次：

```bash
mvn clean test
mvn -Pintegration verify
mvn -Pe2e -Dasteria.ha.runId=<unique-run-id> verify
```

`<unique-run-id>` 每次使用新的标识。Unit、Integration、E2E 需要分别记录实际命令和结果；profile 会包含部分共同测试，不能将三层数量相加当成不同业务用例总数。`mvn clean package` 默认测试也不能代替 Integration/E2E。

Integration/E2E 需要独立测试数据库环境：`ASTERIA_TEST_MYSQL_URL`、`ASTERIA_TEST_MYSQL_USER`、`ASTERIA_TEST_MYSQL_PASSWORD`。不要与运行时的 `ASTERIA_MYSQL_*` 混用。账号需能创建/删除夹具拥有的一次性 schema，禁止使用生产库。OwnedMysqlServer 还会启动其拥有的真实 MySQL 进程。

仓库不强制 Maven 本地缓存或镜像。依赖下载问题先检查执行主机 settings；一次性 `-s` 或 `-Dmaven.repo.local` 仅是该次命令环境，不是仓库默认配置。

## Linux 当前阻塞

Linux 全量 E2E 状态为 **DEFERRED**。`OwnedMysqlServer.java` 硬编码 `C:/Program Files/MySQL/MySQL Server 8.0/bin/mysqld.exe` 并传入 Windows 专用 `--no-monitor`；`ClusterFixture` 的诊断逻辑还使用 `java.exe`/`jcmd.exe`。仅转换 shell 命令或增加 systemd 模板不能消除这些依赖。

后续需单独适配真实 MySQL 进程生命周期、工具发现和诊断行为，再在 Linux 运行完整断言。当前不跳过或禁用测试来宣称 Linux 可移植，不将 Windows 结果等同于 Linux 验收。Linux JVM 部署模板本身也未在本次 Windows 会话实机验证。

## P5-M6 高并发治理验收

### 受控对照

以下表格取自同一次 `CapacityGovernanceE2ETest` 专项运行的 14 组 `evidence.jsonl`。全量回归单独计数。Windows、JDK 17、MySQL 8.0.43、两个 Broker、三个 Worker 均在同一台主机。各子 JVM 使用 SerialGC、128 MiB 最大堆和两个可见处理器。每个 Worker 有两个执行线程和一个排队位。全局延期上限为 64，每桶一个名额。所有负载均走真实 HTTP、Netty 和 MySQL。

每秒投递 12 次，第一轮先 RoundRobin 后 Adaptive，第二轮反序。切换策略时重启 Worker 并预热。空操作和固定 50 ms 各投递 60 次。长尾组用种子 5106 打乱 70 个 10 ms、20 个 100 ms 和 10 个 1000 ms 任务，A/B/C 在 Handler 内分别额外耗时 0/80/240 ms。两策略使用相同的任务顺序和节点资源。

排队时间取 Task 创建至首次 STARTED，含调度、延期和网络时间。端到端取 Run 创建至终态。单位为毫秒，HTTP 429 不进入分位数。成功吞吐为成功数除以计划时长与实际收尾时长中的较大值。方差为三个 Worker 各自平均活动线程占比的总体方差。末列为实际发送相对计划时刻的滞后。

| 轮 | 负载 | 策略 | 投递 | 成功/受理 | 排队 P50/95/99 | 端到端 P95/99 | 利用率方差 | 单机队列峰值 | 成功/s | 启动 A/B/C | 投递滞后 P95/99 |
|---|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | fixed-50ms | ADAPTIVE | 60 | 60/60 | 32/37/46 | 121/127 | 0.00996 | 0 | 11.92 | 19/21/20 | 14/15 |
| 1 | fixed-50ms | ROUND_ROBIN | 60 | 60/60 | 34/42/56 | 128/148 | 0.00027 | 0 | 11.90 | 20/20/20 | 15/16 |
| 1 | long-tail | ADAPTIVE | 100 | 98/98 | 31/44/715 | 1131/1296 | 0.00287 | 0 | 11.33 | 45/38/15 | 14/15 |
| 1 | long-tail | ROUND_ROBIN | 100 | 94/94 | 32/46/921 | 1065/1301 | 0.00154 | 1 | 10.76 | 33/39/22 | 15/18 |
| 1 | no-op | ADAPTIVE | 60 | 60/60 | 32/40/70 | 68/96 | 0.00169 | 0 | 12.00 | 49/0/11 | 14/17 |
| 1 | no-op | ROUND_ROBIN | 60 | 60/60 | 33/45/64 | 69/91 | 0.00009 | 0 | 12.00 | 20/20/20 | 13/17 |
| 2 | fixed-50ms | ADAPTIVE | 60 | 60/60 | 32/39/49 | 121/146 | 0.00080 | 0 | 11.92 | 19/15/26 | 15/19 |
| 2 | fixed-50ms | ROUND_ROBIN | 60 | 60/60 | 31/37/45 | 121/135 | 0.00027 | 0 | 11.94 | 21/20/19 | 14/15 |
| 2 | long-tail | ADAPTIVE | 100 | 100/100 | 32/39/47 | 1070/1297 | 0.00084 | 1 | 11.26 | 48/36/16 | 14/15 |
| 2 | long-tail | ROUND_ROBIN | 100 | 91/91 | 33/49/1122 | 1241/2044 | 0.00957 | 0 | 10.50 | 35/32/24 | 15/16 |
| 2 | no-op | ADAPTIVE | 60 | 60/60 | 34/48/61 | 80/100 | 0.00116 | 0 | 12.00 | 0/47/13 | 14/14 |
| 2 | no-op | ROUND_ROBIN | 60 | 60/60 | 32/42/48 | 68/74 | 0.00009 | 0 | 12.00 | 20/20/20 | 14/16 |

长尾两轮中，Adaptive 都将更多任务送往 A，C 的启动次数从 22、24 降至 15、16。成功数和排队 P99 都有改善。第一轮端到端 P95 从 1065 升至 1131 ms，利用率方差也更高。空操作下 Adaptive 的任务分布明显偏斜。各组受理数不同，短样本的 P99 容易受单个任务影响，结果只能说明本次负载下的选择与代价。

### 背压开关

固定 RoundRobin、350 ms Handler、总截止 3500 ms、最多一次业务重试。每阶段三秒，投递速率依次为 6、18、32、6 次/秒，每组共 186 次。只切换 Broker 准入开关，Worker 本地有界保护始终生效。发生器限制每组 200 次、计划窗口 15 秒、8 个发送线程和 16 个排队位。停止投递后最多等待 45 秒收尾。

| 准入 | 投递 | 受理 | 成功 | 失败 | 成功/s | 曾延期 | 延期峰值 | 429 | 持久拒绝 | Worker 队列峰值 | Broker 待分发峰值 | 堆 MiB B/W | GC ms B/W | 超时率 | 重试率 | 清积压 ms |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| DISABLED | 186 | 186 | 135 | 51 | 11.02 | 0 | 0 | 0 | 0 | 1 | 3 | 33.2/12.0 | 110/5 | 0.0% | 45.7% | 799 |
| ENABLED | 186 | 91 | 91 | 0 | 7.43 | 10 | 2 | 95 | 0 | 1 | 1 | 33.5/11.8 | 93/7 | 0.0% | 0.0% | 935 |

B/W 分别指 Broker 和 Worker。每次采样完成后间隔 200 ms，堆为同类进程中最高采样值，瞬时峰值可能漏采。GC 为同类进程 SerialGC 收集时间增量之和，用作暂停开销估计，无法给出单次暂停分位数。超时率按终态错误中的超时消息计，重试率按 retryCount 大于零计，分母均为受理数。清积压时间从恢复每秒 6 次开始，直到此前已受理的所有 Run 收尾。

各阶段关闭准入时成功 18/49/50/18 次，开启时成功 18/30/28/15 次，另有 0/24/68/3 次 429。开启后物理 Attempt 从 244 降至 93，业务预算扣减从 85 降至 0，两次 Worker 明确拒收得到记录。此配置用更严格的入口拒绝降低重试压力，成功吞吐也下降，清积压时间增加 136 ms。单轮短时阶梯无法推断持续负载的容量上限。

### 故障接管与隔离

修正测试夹具的 Workflow 边字段后，`CapacityFailoverE2ETest` 在三个桶分别持久化普通、广播和菱形 DAG 的延期工作。杀停源 Broker 后，观察到全部接纳用时 27.673 秒，三个桶 epoch 均从 2 变为 3。容量恢复后到期前的下发帧为零，三个任务分别在各自原截止点后 246、270、235 ms 下发，各创建一次 Attempt，保留原执行身份、业务预算和总超时。已成功广播目标的历史保持一致，汇合节点第二次尝试期间旧结果被判为 `STALE_ATTEMPT`，后继仅释放一次。三个 Run 最终成功。此处验证错峰延期跨接管被保留，同一时刻大量任务到期的峰值仍受分发和准入条件影响。

可用 `mvn -Pe2e -pl asteria-test -am "-Dtest=CapacityGovernanceE2ETest,CapacityFailoverE2ETest" -Dsurefire.failIfNoSpecifiedTests=false verify` 复测。原始请求、进程样本和结果位于 `asteria-test/target/e2e/*/evidence.jsonl`，执行 clean 前需归档。本轮专项原始记录保存在本机忽略目录 `.cache/p5-m6/focused-evidence/`。

### 完整回归与复测

2026-12-12 在 Windows 本机通过 Maven 3.9.11 离线缓存执行。首次编译发现测试进程变量重名，首次接管专项因 Workflow 边字段错误返回 400。修正夹具后重新运行，以下三层均为最终构建，JUnit XML 中没有失败后重跑通过的记录。各层含重复单测，分别统计。

| Maven 命令 | 测试数 | 失败 / 错误 / 跳过 |
|---|---:|---:|
| `mvn clean test` | 331 | 0 / 0 / 0 |
| `mvn -Pintegration -Dsurefire.rerunFailingTestsCount=1 verify` | 711 | 0 / 0 / 0 |
| `mvn -Pe2e -Dsurefire.rerunFailingTestsCount=1 -Dasteria.ha.runId=p5-m6-final verify` | 426 | 0 / 0 / 0 |

集成阶段 `BrokerFailoverPublicationIT` 期间一次集群维护事务超时，日志记录归属保持原值，该类 3 项断言均通过。指标过期由 `WorkerRoutingIT` 的真实连接用例覆盖，快照缺失或过期时以 `CAPACITY_SNAPSHOT_UNAVAILABLE` 延期，收到新鲜空闲心跳后再分发。负载用例核对每个已受理 Run 的 Task、延期次数上限 20、物理尝试上限 21 加业务重试预算、Broker 待分发上限 260 和 Worker 队列上限 1。

完整 E2E 再次运行上述对照，长尾组每轮各投递 100 次。下表按 RoundRobin / Adaptive 列出。

| 轮 | 成功 | 排队 P95 ms | 排队 P99 ms | 端到端 P99 ms | C 启动次数 |
|---|---:|---:|---:|---:|---:|
| 1 | 94 / 93 | 363 / 218 | 937 / 1001 | 1690 / 1455 | 23 / 14 |
| 2 | 95 / 97 | 53 / 46 | 1162 / 875 | 1303 / 1306 | 21 / 15 |

合计四轮，Adaptive 每轮都减少了最慢节点 C 的启动次数，排队 P95 均降低，P99 和成功数有波动。背压复测中，关闭与开启准入分别成功 135 和 93 次，HTTP 429 分别为 0 和 93 次，重试率分别为 40.3% 和 0%，清积压用时分别为 738 和 681 ms。两次背压实验的清积压耗时变化方向相反，无法据此推断稳定加速。验收范围为受控负载下的调度行为、资源边界和恢复正确性。

## P5-M5 Worker 明确拒收与双层背压

本轮使用 Windows、JDK 17、Maven 3.9.11 和专用 MySQL 8.0.43。专项 E2E 使用两个真实 Broker、三个 Worker、Netty 帧代理及持久化状态查询。日志、JUnit XML、故障证据和源码哈希保留在本机受忽略目录 `.cache/p5-m5/`。

| 专项 | 总项 / 失败 / 错误 / 跳过 |
|---|---:|
| Worker 与协议隔离构建 | 129 / 0 / 0 / 0 |
| 容量状态机 | 10 / 0 / 0 / 0 |
| V22 与真实 MySQL 拒收竞争、回滚、接管 | 5 / 0 / 0 / 0 |
| `AdmissionControlE2ETest` 首轮 | 6 / 1 / 0 / 0 |
| 正负 ACK 丢失专项复验 | 1 / 0 / 0 / 0 |

双 Broker 使用同一 Worker 的旧空闲快照竞争时，专项记录一次明确队满拒收。原 Attempt 无开始时间，容量恢复后 Attempt #2 成功，延期占用回到 0。持续队满场景配置一次延期额度，观察到 `delayCount=1`、`retryCount=0`、实际下发一次，最终以延期预算耗尽结案。Worker 测试另核对实际队满计数，以及关闭池不增加该计数。Broker 延期占用来自数据库全局合计，其余累计计数按进程区分。

ACK 丢失专项首轮已观察到到期前 `UNKNOWN`、到期后 `LOST`。测试助手曾要求历史 token 与 Task 当前 token 相等，修正后要求实际撤权使当前 token 精确加一，同时保留历史 token 和到期前无替代 Attempt 的断言。

| 全量命令 | 总项 / 失败 / 错误 / 跳过 |
|---|---:|
| `mvn clean test` | 331 / 0 / 0 / 0 |
| `mvn -Pintegration -Dsurefire.rerunFailingTestsCount=1 verify`（首轮） | 711 / 2 / 0 / 0，另有 1 项重试通过 |
| `mvn -Pe2e -Dsurefire.rerunFailingTestsCount=1 -Dasteria.ha.runId=p5-m5-full verify` | 423 / 0 / 0 / 0，未发生重试 |
| 两项队满 Integration 专项复验 | 2 / 0 / 0 / 0 |
| `mvn -Pintegration -Dsurefire.rerunFailingTestsCount=1 verify`（完整复验） | 711 / 0 / 0 / 0，未发生重试 |

Integration 首轮两处失败来自 `OrdinaryTaskIT` 与 `WorkerRoutingIT`。用例等待过时的 Run FAILED，实际队满已进入容量延期。两项用例改为验证未开始的 Attempt 历史、业务预算不变、容量恢复后以同一执行身份创建新 Attempt，以及 APPOINT 目标保持不变。首轮 `WorkerRoutingIT#publishedRoutingSelectsRealWorkersAndKeepsOldRevision` 的选路断言重试后通过，保留首次失败证据。

完整复验中，RoundRobin 每轮先等待两台 Worker 提供新鲜的空闲心跳，再逐次核对原交替序列。APPOINT 队满场景实际观测到 Broker 已准入 1 次、Worker 队满 ACK 1 次、已提交延期至少 1 次、终态过载拒绝和业务失败重试均为 0。容量恢复后累计准入 2 次，数据库延期占用回到 0。完整 E2E 之后的源码变化仅涉及这两份 Integration 测试。

## P5-M4 有界积压与显式拒绝

验收使用 Windows、JDK 17、Maven 3.9.11 和专用 MySQL 8.0.43。专项使用单桶一个延期名额，以独立 JDBC 事务和 JDI 断点验证并发竞争。多 JVM 场景使用两个真实 Broker、三个 Worker 与 Netty，验证一方取得延期名额、另一方留下明确失败、后续手动请求在创建 Run 前返回 429，以及另一 Bucket 仍可推进。定时测试使用真实 Schedule 领取夹具创建的到期 Occurrence，并检查唯一 Run、DEAD 查询和 Fixed Delay 完成反馈。

源码和迁移审查以 P5-M3 验收时的构建输入哈希为基线。日志、JUnit XML 和验收统计保存在本机受忽略目录 `.cache/p5-m4/`。测试进程使用有界 JVM 参数，Maven 使用该环境的离线缓存。所有数据库故障或并发注入均在测试专用 schema 和进程中执行。

| 专项 | 通过口径（总项 / 失败 / 错误 / 跳过） |
|---|---|
| 状态机、配置和 V21 迁移 | 14 / 0 / 0 / 0 |
| MySQL 计数竞争、回滚、分区隔离与恢复 | 47 / 0 / 0 / 0 |
| `AdmissionControlE2ETest` 首轮 | 4 / 0 / 1 / 0 |
| `AdmissionControlE2ETest` 专项复验 | 4 / 0 / 0 / 0 |
| `BrokerRebalanceE2ETest#drainingRejectsContinuousRootsAndRetainsTheWaitingOccurrence` 专项复验 | 1 / 0 / 0 / 0 |

首轮接管用例已确认延期 Task 由新 owner 接纳并完成，随后新增的 HTTP 查询仍访问已终止的旧 Broker。测试改为查询当前 owner，保留额度释放及新 Run 成功断言。复验场景记录了 61 次连续的 429，同时观察到 Bucket 续租、另一桶的 Task 按原截止结案，以及持久延期数量保持在额度内。

| 全量命令 | 结果（总项 / 失败 / 错误 / 跳过） |
|---|---|
| `mvn clean test` | 322 / 0 / 0 / 0 |
| `mvn -Pintegration verify`（首轮） | 421 / 1 / 0 / 0，Reactor 在 storage 后停止 |
| `mvn -Pe2e -Dasteria.ha.runId=p5-m4-full verify`（首轮） | 412 / 1 / 0 / 0 |
| `mvn -Pintegration -Dsurefire.rerunFailingTestsCount=1 verify`（完整复验） | 697 / 0 / 0 / 0，未发生重试 |
| `mvn -Pe2e -Dsurefire.rerunFailingTestsCount=1 -Dasteria.ha.runId=p5-m4-final verify`（完整复验） | 412 / 0 / 0 / 0，未发生重试 |

Integration 首轮的唯一失败来自 V16 历史夹具：沿用默认目标版本会同时应用 V21，导致按整行比较时看到新增的 `delayed_task_count` 列。该测试固定为 V15→V16，保留整行相等断言，V21 由独立新装与升级用例验证。

E2E 首轮完成了全部 412 项。唯一失败发生在 Rebalance 用例收尾，读到 Trigger Bucket 的 owner 后，正常交接先于禁用请求提交，HTTP 返回了 409。测试夹具在确认是同一 Bucket 的归属冲突后重新读取 owner，在有限时间内完成禁用并校验响应。原 DRAINING、409 和 WAITING 断言保留。

## P5-M3 持久化延期与恢复（2026-12-11）

使用 Windows、JDK 17、Maven 3.9.11、专用 MySQL 8.0.43 和逐文件校验一致的隔离源码副本。专项与全量 profile 串行执行，避免同一测试 Broker ID 争用 MySQL 会话锁。

| 执行 | Tests / Failures / Errors / Skipped |
|---|---|
| `mvn clean test`（首轮） | **319 / 0 / 0 / 0** |
| `mvn -Pintegration -Dtest=DelayedTaskMigrationIT,BrokerExecutionRecoveryStoreIT,JdbcTaskQueryStoreIT,WorkerRoutingIT -Dsurefire.failIfNoSpecifiedTests=false verify` | **33 / 0 / 0 / 0** |
| `mvn -Pe2e -Dtest=AdmissionControlE2ETest -Dsurefire.failIfNoSpecifiedTests=false -Dasteria.ha.runId=p5-m3-focused-20261211 verify` | **3 / 0 / 0 / 0** |
| `mvn -Pintegration -Dsurefire.rerunFailingTestsCount=1 verify`（首轮） | **415 / 11 / 2 / 0**，后续模块未执行 |
| `mvn -Pe2e -Dsurefire.rerunFailingTestsCount=1 -Dasteria.ha.runId=p5-m3-20261211 verify`（首轮） | **408 / 0 / 0 / 0**，无重试 |
| `mvn clean test`（时钟边界修正后） | **320 / 0 / 0 / 0** |
| `mvn -Pintegration -Dtest=BrokerScopeIT,JdbcTaskStoreIT,TaskAttemptStoreIT,TaskDelayStateMachineTest,BrokerExecutionRecoveryStoreIT -Dsurefire.failIfNoSpecifiedTests=false verify` | **76 / 0 / 0 / 0** |
| `mvn -Pintegration -Dsurefire.rerunFailingTestsCount=1 verify`（时钟边界修正后） | **691 / 2 / 0 / 0** |
| `mvn -Pe2e -Dsurefire.rerunFailingTestsCount=1 -Dasteria.ha.runId=p5-m3-final-20261211 verify`（时钟边界修正后） | **409 / 0 / 0 / 0**，无重试 |
| `mvn -Pintegration -Dtest=OrdinaryTaskIT#ignoredInterruptAndExpiredStopConfirmationBecomeUnknownWithoutRetry+timeoutInterruptsRunningBusinessAndWaitsForStoppedReport -Dsurefire.failIfNoSpecifiedTests=false verify` | **2 / 0 / 0 / 0** |
| `mvn -Pintegration -Dsurefire.rerunFailingTestsCount=1 verify`（最终复验） | **691 / 0 / 0 / 0**，1 项自动重试通过 |

首轮完整 Integration 显示，以 MySQL 时间检查所有分配截止扩大了 P5-M3 的行为变更，导致从未延期的 Task 无法按原事件时间契约分配。新增失败测试复现后，数据库时间检查限定在仍有延期原因的释放后 Task。执行租约仍由数据库时间授予，所有延期、释放、延期取消及相关超时写入继续使用锁后的数据库时间。

时钟边界修正后的全量 Integration 通过原存储失败组，并执行了全部下游模块。剩余两项测试原本要验证运行中超时，触发时却只等待了注册，未等待容量心跳。测试夹具改为先等有效容量，保留原超时、停止确认和 UNKNOWN 断言。

最终完整 Integration 中，两个短超时用例均首次通过。`WorkerRoutingIT#publishedRoutingSelectsRealWorkersAndKeepsOldRevision` 首次观察到的六次选路与固定 RoundRobin 交替序列不同，Surefire 保留原断言重试一次后通过。最终 691 项无失败、错误或跳过，已保留该次波动的 XML 记录。最终 E2E 使用相同生产源码，之后的改动仅涉及两个 Integration 用例的容量心跳前置条件。

真实多 JVM 专项验证延期保存、容量恢复、同 ID 重启及异 Broker 接管。重启后关闭准入，原延期仍按持久化时间释放。真实 MySQL 专项验证 V19 升级和新装、索引、延期查询、旧 epoch 拒绝、重复领取、取消及超时竞争。原始日志、失败 XML 和逐文件哈希保存在本机受忽略目录 `.cache/p5-m3/`。

## P5-M2 Broker 容量准入（2026-12-09 至 2026-12-10）

本轮在 Windows、JDK 17、Maven 3.9.11 和专用 MySQL 8.0.43 上验证。使用与工作区逐文件校验一致的隔离源码副本和本地 Maven 依赖缓存。最终源码的通过结果按 Maven profile 分别记录。

| 执行 | Tests / Failures / Errors / Skipped |
|---|---|
| `mvn clean test` | **309 / 0 / 0 / 0** |
| `mvn -Pe2e -Dtest=AdmissionControlE2ETest -Dsurefire.failIfNoSpecifiedTests=false -Dasteria.ha.runId=p5-m2-admission-20261209 verify` | **1 / 0 / 0 / 0** |
| `mvn -Pintegration -Dtest=BrokerScopeIT,WorkerRoutingIT,OrdinaryTaskIT -Dsurefire.failIfNoSpecifiedTests=false verify`（初轮） | **43 / 2 / 9 / 0** |
| `mvn -Pintegration -Dtest=WorkerRoutingIT#fullBrokerDispatchQueueLeavesImmediatelySubmittedTaskPending,OrdinaryTaskIT#heartbeatOfflineOnlyFiltersNewWorkWhileCurrentLeaseAndReportsRemainValid+timeoutCancelUsesBoundConnectionEvenWhenHeartbeatHasExpired -Dsurefire.failIfNoSpecifiedTests=false verify` | **3 / 0 / 0 / 0** |
| `mvn -Pintegration verify`（首轮） | **402 / 1 / 0 / 0**，后续模块未执行 |
| `mvn -Pintegration -Dtest=BrokerSessionIT#twoRealJvmProcessesCannotShareTheSameBrokerId -Dsurefire.failIfNoSpecifiedTests=false verify` | **1 / 0 / 0 / 0** |
| `mvn -Pintegration -Dsurefire.rerunFailingTestsCount=1 verify`（全量复验） | **673 / 0 / 0 / 0**，无自动重试 |
| `mvn -Pe2e -Dasteria.ha.runId=p5-m2-20261209 verify`（首轮） | **396 / 2 / 0 / 0** |
| `mvn -Pe2e -Dtest=BrokerRebalanceE2ETest#expandsFromTwoToThreeToFourWithoutRestartingWorkers -Dsurefire.failIfNoSpecifiedTests=false -Dasteria.ha.runId=p5-m2-expansion-recheck-20261210 verify` | **1 / 0 / 0 / 0** |
| `mvn -Pe2e -Dtest=BrokerExecutionRecoveryE2ETest#newOwnerCrashBetweenBoundedRunAdoptionBatchesResumesAtNextEpoch,AdmissionControlE2ETest -Dsurefire.failIfNoSpecifiedTests=false -Dasteria.ha.runId=p5-m2-adoption-recheck-20261210 verify` | **2 / 0 / 0 / 0** |
| `mvn -Pe2e -Dsurefire.rerunFailingTestsCount=1 -Dasteria.ha.runId=p5-m2-e2e-replay-20261210 verify`（全量复验） | **396 / 0 / 0 / 0**，1 项自动重试通过 |

五 JVM 专项中，两个 Broker 根据尚有效的空闲快照并发分发，真实 Worker 有界队列拒绝超量 Attempt。接收满载心跳后，同一目标的新 Task 等待至原截止，未创建 Attempt。对照 P5-M1 源码运行该用例时，旧链路在收到满载快照后立即报无候选，确认测试命中新增准入分支。

初轮专项的两项失败发生在模拟心跳丢失前，Worker 尚未发出首个容量心跳。夹具调整为先观察首个心跳，再用帧代理丢弃后续心跳，原续租及取消断言保留。另九项错误来自两个测试进程同时使用专用 MySQL 上的 `test-broker` 命名锁，最终 profile 串行执行。队列满回归先复现原 Task 被改为 DEAD，再检查修正后保留原状态和 Attempt 历史。

首轮完整 Integration 在 Broker 会话互斥测试中未读到首个子 JVM 的完整就绪标记，失败现场随后存在完整 `READY` 标记。原断言定点复验通过，全量复验执行了全部下游模块。

首轮完整 E2E 的恢复用例要求两轮阻塞中的广播同时持有六个 Attempt，一个执行槽的 Worker 在启用准入后会暂缓第二轮。该场景的测试 Worker 改为两个执行槽，准入仍开启，恢复断言保持。另一项扩容用例在 `3 → 4` 扩容时观察到 17 个 Bucket 换 owner，原断言期望 16 个。未修改用例或生产实现，原断言定点复验通过。

完整 E2E 复验通过上述两项。Phase 1 心跳隔离用例首次在慢心跳 Worker 的替换进程注册阶段超时，由 Surefire 保留原断言重试一次后通过。Maven 最终退出码为 0，按 XML 的不同 `<testcase>` 核对为 396 项，含 1 项 `<flakyFailure>`，没有最终失败、错误或跳过。重试后该 XML 的 suite 属性只计重试用例，逐用例汇总见 `full-e2e-replay-reports/case-level-summary.json`。

Phase 1 核心回归夹具显式关闭准入以保留历史排队、拒绝场景及原断言。新增准入专项使用默认开启配置。原始日志与 JUnit 报告保存在本机受忽略的 `.cache/p5-m2/`。

## P5-M1 Worker Metrics 与 Adaptive（2026-12-09）

在 Windows、JDK 17、Maven 3.9.11 和专用 MySQL 8.0.43 上验证。Maven 使用本机已有缓存和一次性中立 settings。全仓工作区首次 `clean test` 在 Worker Starter 的两个 Spring 构造绑定测试报错，生成的 `WorkerProperties.class` 缺少参数名，日志显示 Maven 已配置 `-parameters`。生成文件为何缺少元数据尚未查明。后续在与工作区逐文件校验一致的隔离源码副本中构建，不复用 IDE 的生成类。

| 执行 | Tests / Failures / Errors / Skipped |
|---|---|
| `mvn clean test`（隔离副本） | **301 / 0 / 0 / 0** |
| `mvn -Pintegration -Dtest=WorkerRoutingIT -Dsurefire.failIfNoSpecifiedTests=false verify` | **9 / 0 / 0 / 0** |
| `mvn -Pe2e -Dtest=AdaptiveRoutingE2ETest -Dsurefire.failIfNoSpecifiedTests=false verify` | **1 / 0 / 0 / 0** |
| `mvn -Pintegration verify`（隔离副本） | **657 / 0 / 0 / 0** |
| `mvn -Pe2e -Dasteria.ha.runId=p5-m1-20261209 verify`（隔离副本） | **387 / 1 / 0 / 0** |
| `mvn -Pe2e -Dtest=BrokerRebalanceE2ETest#targetRestartCannotConsumeOldTargetSession -Dsurefire.failIfNoSpecifiedTests=false -Dasteria.ha.runId=p5-m1-rebalance-recheck verify` | **1 / 0 / 0 / 0** |

专项 Integration 检查实际业务耗时、队列占用和执行失败如何改变 Worker 选择，并通过 MySQL 中的 Attempt 对应真实执行目标。专项 E2E 使用两个 Broker JVM、三个 Worker JVM 和真实 Netty，在不同 Broker 上观察不同快照和选路，检查重新注册及 JVM 替换后的统计。样本和评分为近似调度输入，测试结果不代表集群准入或容量承诺。

完整 E2E 包含 13 项故障注入与 22 项 Phase 1 核心回归，均通过。唯一失败的 Rebalance 用例 `BrokerRebalanceE2ETest#targetRestartCannotConsumeOldTargetSession` 在重启目标 Broker 后等待 `A=22, B=21, C=21` 超时。失败现场的 64 个 Bucket 均为 ACTIVE，实际为 `A=21, B=21, C=22`，与数据库保存的当期布局一致。旧目标对应的交接已取消，原 Run 和 Attempt 均已成功。P4-M6 的 v2 原始报告也记录过同一断言失败。本轮保留原测试和 Rebalance 实现。

定点复验使用相同构建输入、测试环境及断言，通过三 Broker JVM 和三 Worker JVM 的原场景。按 JUnit 类名和用例名核对，两次运行合计覆盖同一组 387 个不同用例的通过证据。完整轮次的失败原样保留，完整 E2E 的单轮全绿仍未获得。

本机日志与独立报告保存在受忽略的 `.cache/p5-m1/`，包括首次构建错误、回归 XML 和源码哈希。

## 本次仓库整理验证（2026-12-03）

在原 Windows 主机运行 `package`，包含默认单测并生成两个可执行 JAR。最终 **287 / 0 / 0 / 0，BUILD SUCCESS**，11:33:42（+08:00）结束，耗时 01:59；57 份新鲜 JUnit XML 与 Maven 汇总独立核对一致。本次没有重跑 Integration 或完整 E2E。

移除项目强制 settings 后，首次离线构建因主机全局 alimaven 镜像与既有 central 缓存来源不符，在编译前失败。一次性指定中立 settings 后，发现已有 `WorkerProperties.class` 缺少构造参数名，两个绑定测试报错；未将问题归因到某个未经确认的编译工具。备份并移除 434 个可再生 `.class`，由未变更的 POM 重新编译后通过，未删除历史报告或故障原始产物。

最终实际 Maven 参数如下；它们仅用于复用这台主机的离线缓存，**不是 Linux 的标准构建命令或仓库默认设置**：

```text
mvn -o --settings .cache/repository-preparation-20261203/before-tree/.mvn/settings.xml
  --global-settings .cache/repository-preparation-20261203/before-tree/.mvn/settings.xml
  -Dmaven.repo.local=D:/Coding/Java/backend/asteria/.cache/m2 package
```

当前源码、测试、公开 Python 脚本、POM 和资源共 310 个受保护文件的字节校验不变；Fluxion 未改动。Git 暂存区保持原样，未暂存、提交或推送。归档、文档链接、忽略规则、部署模板及环境示例做了静态检查；systemd 未在 Linux 执行。构建日志与 XML 保存在本机受忽略的 `.cache/repository-preparation-20261203/`，并非远程附件。

## P4-M6 最终验收口径

计数顺序为 Tests / Failures / Errors / Skipped。

| 运行 | 日期 | 结果 |
|---|---|---|
| v4 Unit，`mvn clean test` | 2026-12-02 | 287 / 0 / 0 / 0，PASS |
| v4 Integration，`mvn -Pintegration verify` | 2026-12-02 | 641 / 0 / 0 / 0，PASS |
| v4 完整 E2E，`mvn -Pe2e -Dasteria.ha.runId=p4-m6-final-v4 verify` | 2026-12-02 | **372 / 1 / 0 / 0，FAIL** |
| 唯一失败项两个 feedback 分支定点补验 | 2026-12-03 | 2 / 0 / 0 / 0，PASS |

原失败是 `BrokerExecutionRecoveryE2ETest#scheduleOwnerCrashPreservesPendingAndCompletedFixedDelayFeedback(boolean)[2]` 在初始 Broker A 原 30s readiness 前置失败，当时尚未创建业务或注入 owner crash。

首次定点补验因原 MySQL 3307 拒绝连接得到 2/0/2/0，尚未开始业务和故障注入；恢复原自有 MySQL 后，第二次补验得到 2/0/0/0。两次历史结果分别保留。定点补验使用原源码、原 30s readiness、原 HA 断言，覆盖 [1] 与 [2]。用户明确接受“原完整执行＋唯一失败项定点补验”口径，并经独立复核完成 P4-M6 验收。逐 JUnit ID 核对，原 372 个不同用例都有通过证据；没有新执行一次完整 372/0，重复 [1] 不累计为 374。原始启动失败原因和间歇性没有被证明修复。

此前 v1/v2 失败、诊断专项失败和暂停轮次均在历史报告中原样保留，不能把后续局部通过追溯改成历史全量成功。本次仓库整理没有重新运行该三层验收，也未改写历史测试结果。

## HA 矩阵与公开工具

矩阵有十个场景标签、九份物理故障证明；pause-long 与 automatic-rebalance-failover 共享物理证明。覆盖六类 BROKER_FENCED 操作和四类 STALE_ATTEMPT 门禁。测试租约/等待参数属于实验条件，不承诺生产 SLA。

在新环境完成相应真实 E2E 后，使用该次 run ID：

```bash
python -B asteria-test/scripts/collect-broker-ha.py <current-run-id>
python -B asteria-test/scripts/test_collect_broker_ha.py <validated-run-id>
```

整理器读取 `asteria-test/target/phase4-ha/<current-run-id>`，验证前使旧 summary 失效，失败时保留原始证据而不留下 PASS summary。契约测试可选第二个参数指定 artifact root，详见 [工具说明](../asteria-test/scripts/README.md)。公开两个 Python 脚本不依赖 `.cache`。

99 个合成契约用例验证缺失、重复、损坏、过期证据和错误重收集等拒绝行为；它们不访问数据库或注入真实故障，不能加入物理 HA 次数。数据库语句时间戳是在提交后可见的证据，不等于精确 commit 时刻；合法 N/A 也不能被填成假测量值。

## 保留的问题

- v4 Integration 有四项未注入的 terminated-EventLoop ERROR，属于 RPC reply 完成监听器关闭竞争局限；具体请求/Task 及回复是否送达没有证明。
- 真实 MultiBroker STOPPED 结果报告重试耗尽在 v4 再现，原因仍未明，不能归类为已证明的预期注入。
- 历史 v1 Integration 有八次未注入 Workflow MySQL deadlock，事务按现有边界回滚；没有完整死锁图，也未逐一证明相关 Task 的最终命运。v4 未重现不代表问题关闭。
- SLF4J NOP-provider 提示限制部分日志可见性。JUnit 通过不消除日志中的并发/进展风险。
- SQL 身份锁丢失永久使 Session 失效；暂停 JVM 持有事务可能阻塞接管，恢复没有固定 SLA。
- 同机多进程不是物理主机 HA 证明，现有 HA 验证也不是吞吐、延迟、扩展性或过载保护 Benchmark。

## 证据保存

原 README 与 97 篇文档已逐字节备份，并以 [ZIP](archive/phase1-4-documents.zip) 和 [SHA256SUMS.json](archive/SHA256SUMS.json) 保存。包内 `docs/phase4/test-report.md` 保留完整命令、时间、各轮失败、定点补验与限制；本页提供聚合入口。

历史原始 `.cache/p4-m6` 日志、JUnit XML、数据库快照和 `target/phase4-ha` 证据仍在原本地环境，未作为 Git 产物发布。ZIP 中引用的本地路径不意味着远程读者可下载原始附件。新执行应保留自己的唯一 run ID、原始输出与校验信息，不复用历史 PASS summary。


