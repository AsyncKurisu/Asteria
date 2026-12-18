# Asteria 工程约束

项目能力、运行契约和限制见[系统架构](docs/architecture.md)、[配置参考](docs/configuration.md)、
[HTTP API](docs/api.md)、[Netty 协议](docs/protocol.md)、[数据库模型](docs/database-schema.md)
和[可靠性与限制](docs/reliability-guarantees.md)，修改前应核对实际源码。

## 工作范围

- 先阅读实际源码及调用方，再修改；不得从旧计划推断类、方法或保证已经存在。
- 一次只完成用户授权的任务。设计请求不自动转为实现，完成后不进入后续阶段。
- 用户保留暂存、提交或发布操作时，不执行 `git add`、`git commit` 或 `git push`。
- 不复制 Fluxion 源码；Fluxion 不属于本仓库的构建或运行依赖。
- 不因为 Linux 迁移、目录整理而同时改变业务语义或实施后续功能。

## 必须保留的执行模型

```text
Trigger / Published Revision
          ↓
Schedule → Occurrence → Run → Job → Task → TaskAttempt
```

- Run 是聚合运行；Job 是普通执行单元或 DAG 节点；Task 是逻辑工作单元。
- executionId 属于 Task，跨自动重试及人工重新执行保持稳定。
- attemptNo、fencingToken 和完整 Attempt 历史不能因恢复而重置或覆盖。
- Bucket Lease/Epoch、Execution Lease/Fencing Token、Rebalance 协调 Lease/epoch 相互独立。
- Worker 主动连接所有配置 Broker；不添加隐式转发或旧 Attempt 跨连接续约。

## 状态与并发

- 自动重试不重置 Task 总生命周期截止；人工重试按现有单次机会和新窗口处理。
- RPC timeout、心跳丢失、连接关闭不等于业务执行失败或实际停止。
- Lease 过期并事务撤权才允许 LOST 恢复；这不证明旧 Handler 已物理退出。
- SUCCESS/DEAD 等已确认结果不得被旧 Broker、旧 Attempt 或重复回调覆盖。
- Broadcast 使用原固定目标，不重跑成功目标；DAG 后继与 ScheduleFeedback 不得重复推进。
- 所有权判断使用数据库时间；关键写入必须在事务内授权、CAS 并按既有锁顺序执行。
- 不在数据库事务中等待 RPC，不向热路径添加全局 Rebalance 锁。
- 语义是 At-Least-Once；外部副作用由业务使用 executionId 等方式实现幂等。

## 代码、配置和迁移

- 使用普通 `class`，禁止 Java `record`；仅有真实业务需要时重写对象比较或字符串方法。
- 保持正常格式、校验、不可变性和序列化契约，不压缩源码以追求行数。
- 不建立没有消费者的接口、未来实体、重复执行模型或通用框架。
- 不修改已发布的 V1–V19；未来数据库变化必须使用增量 Flyway migration。
- 不删库、改历史数据或伪造 owner/epoch 以绕过升级和恢复校验。
- 真实密码、数据库目录、JAR、缓存、日志及故障原始产物不提交到源码仓库。

## 验证和交付

- 每次验收总用时至多 1 小时，包含准备、测试、重试、复算、报告和清理。优先短测，先定截止时间，预留收尾时间。预算不足时停止新增轮次，保留已验证证据，明确未覆盖项。不能靠自动续跑、拆分批次或沿用旧长测计划延长验收。

- 按影响范围执行 Unit、真实 MySQL Integration、Netty/多 JVM E2E；分别报告实际命令和结果。
- 环境不满足时明确失败或未执行，不通过删除测试、静默跳过或放宽断言冒充通过。
- 故障注入只操作经身份核验的测试自有进程、端口及数据库；不得停止其他服务。
- Linux 故障测试须先核实测试设施的平台依赖，适配完成前不能声称已通过。
- 历史验收只能按原口径引用；补验不等于新一次全量通过，失败记录和已知限制必须保留。
- 修改后说明文件、Schema/API/协议变化、实际验证、局限及是否完成当前任务。
- 更新当前六份文档；新阶段过程材料优先保留到独立归档，不重复追加多套当前契约。
- 未经授权不得开始自适应、准入、背压或性能基准等工作。
