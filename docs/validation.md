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


