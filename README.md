# Asteria

Asteria 是基于 Java 17、MySQL 和 Netty 的分布式任务调度平台。当前包含 Phase 1～4 的两阶段调度、Workflow、Broadcast、可靠执行和 Broker HA，以及 P5-M1 的自适应 Worker 选路。

执行语义为 **At-Least-Once + 业务幂等支持**。租约和 Fencing 保护 Asteria 内部状态；外部业务副作用仍需业务幂等或外部 Fencing。

```text
Trigger / Published Revision
          ↓
Schedule → Occurrence → Run → Job → Task → TaskAttempt
```

## 当前能力

- Manual、五段/六段 Cron、Fixed Rate、Fixed Delay；草稿与发布版本。
- Worker 主动连接全部配置 Broker，通过双向 Netty 长连接注册、心跳、接收任务和回报结果。
- Random、RoundRobin、ConsistentHash、Appoint 和可选 Adaptive；Broadcast 和普通节点 Workflow/DAG。
- Task 稳定 executionId、多次 Attempt、Retry Policy、退避/Jitter、DEAD 与人工重试。
- Execution Lease、续租、LOST 恢复、旧 Attempt 回调拒绝。
- Broker 身份会话、Bucket Lease/Epoch、Broker Fencing、自动 Failover 和正常自动 Rebalance。

Adaptive 根据心跳容量、业务执行耗时和近期错误率选择 Worker，可通过发布配置 `dispatch.loadBalanceType=ADAPTIVE` 启用。Broker 默认在创建 Attempt 前检查 Worker 容量，临时超载时持久化 `DELAYED`，重启或接管后继续等待原到期时间。延期不消耗业务重试预算。配置、阈值及冷启动规则见 [架构](docs/architecture.md#自适应-worker-路由)和[准入控制](docs/architecture.md#broker-准入控制)。

持久化积压默认限于全局 4096 个同时处于 `DELAYED` 的 Task，额度按 Bucket 切分。启用准入时，已满 Bucket 的手动触发返回 HTTP 429 和 `Retry-After: 1`。已受理的 Task 需要延期且配额已满时可查询到 `DEAD` 和 `DELAYED_BACKLOG_FULL`。定时 Occurrence 仍关联唯一 Run。

Worker 有界队列明确拒收时，启用准入的 Broker 保存已分配的 Attempt，再按容量预算延期。容量等待默认每 Task 最多 20 次，业务重试预算独立。ACK 丢失和超时继续由执行租约裁决。

## 构建

基线环境为完整 JDK 17、Maven 3.9.11、MySQL 8.0.43；Python 3 用于 HA 证据整理。仓库根目录就是本目录，包含十个 `asteria-*` Maven 模块，不依赖 Fluxion 源码。

```bash
mvn clean package
```

可执行产物：

```text
asteria-broker-server/target/asteria-broker-server-0.1.0-SNAPSHOT-exec.jar
asteria-example/target/asteria-example-0.1.0-SNAPSHOT-exec.jar
```

第二个产物是带示例 Handler 的 Worker；业务接入使用 `asteria-worker-starter`。运行配置使用 `ASTERIA_MYSQL_URL`、`ASTERIA_MYSQL_USER`、`ASTERIA_MYSQL_PASSWORD`，以及实例独立的 Broker/Worker properties。见 [Linux 部署](docs/deployment-linux.md)。

## 验证状态

P4-M6 按用户确认的“原完整执行＋唯一失败项定点补验”完成验收。2026-12-02 的 Unit 为 287/0/0/0、Integration 为 641/0/0/0；原完整 E2E 为 **372/1/0/0，FAIL**。2026-12-03 在原源码、原 30s readiness 和原断言下，两个参数分支定点补验 2/0/0/0，覆盖唯一原失败。原 372 个不同 JUnit 用例均有通过证据，但没有一次新的全量 PASS，也不能累计为 374 项。

**Linux 全量 E2E 当前为 DEFERRED**：测试夹具仍硬编码 Windows mysqld、`--no-monitor` 和部分 `.exe` 诊断路径，需要后续单独适配。Linux systemd 模板尚未在 Linux 实机验证。本次仓库整理不改变运行逻辑，也不新增 Linux 验收结论。

## 文档

| 文档 | 内容 |
|---|---|
| [架构](docs/architecture.md) | 模块、调用链、存储与通信 |
| [执行与恢复](docs/execution-and-recovery.md) | executionId、Attempt、超时、租约和幂等边界 |
| [Broker HA](docs/broker-ha.md) | 会话、Bucket、接管、Rebalance 与保证限制 |
| [Linux 部署](docs/deployment-linux.md) | 构建、MySQL、配置、systemd 和迁移 |
| [能力清单](docs/capabilities.md) | 已实现能力、管理面缺口和后续范围 |
| [验证](docs/validation.md) | 命令、历史结果、证据与未解决问题 |

原 README 与 97 篇阶段文档保存在 [历史归档](docs/archive/phase1-4-documents.zip)，逐文件校验信息见 [SHA256SUMS.json](docs/archive/SHA256SUMS.json)。归档保存原有设计、映射、测试报告和 Capability Checklist；阅读当前行为以六篇主文档和实际代码为准。历史原始日志、数据库快照和 `target`/`.cache` 证据保留在原本地环境，不作为远程仓库可下载附件。
