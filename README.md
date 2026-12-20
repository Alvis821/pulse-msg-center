# PulseMsg — 高并发多渠道消息触达中台

基于 **JDK 21 + Spring Boot 3.2 + MySQL 8 + Redis 7 + RocketMQ 5.1 + Caffeine + JUC + Docker** 构建的高并发多渠道消息触达中台（单体多包精简高并发架构）。支持多级缓存、责任链前置治理、滑动窗口/令牌桶双层 Lua 限流、Outbox 本地消息表事务防丢、双 Topic 物理隔离、JUC 双隔离线程池、消费端三层幂等闭环、策略工厂多渠道路由以及死信告警与一键重放。

## 系统架构

![系统架构图](docs/architecture.png)

## 核心技术亮点

- **多级缓存治理（L1 Caffeine + L2 Redis）**：缓存高频消息模板，落地空值占位防穿透、Redis `SET NX` 互斥锁 + 双检防击穿、随机 TTL 防雪崩、Cache-Aside（先更 DB、再删 L2 后删 L1）、**模板编码统一大写归一化**（防止 MySQL `ai_ci` 大小写不敏感匹配与缓存键大小写敏感分裂导致停用模板脏读）与 Fail-Open 容错降级。
- **责任链前置安检与用户级频控**：利用 Spring IoC 按 `@Order` 自动注入 `List<MessageFilter>`（参数校验与 `${var}` 安全渲染 → 黑名单/敏感词拦截 → **Redis `ZSet` + Lua 原子双阈值滑动窗口频控**），单次请求拦截状态位短路不抛异常、不污染批量循环与频控配额；当后续 DB 事务回滚（如 `biz_msg_id` 唯一键冲突）时按 `member` 尽力执行 `ZREM` 回补已扣减配额。
- **Outbox 本地消息表事务闭环**：单 `@Transactional` 事务原子落库 `send_task` + `send_record(INIT)` + `local_message(PENDING)`，通过 `TransactionSynchronizationManager.afterCommit()` 提交有界线程池（`8/16`，队列 `4000`，队列满时转交扫表补偿、通过 `LongAdder` 记录降级计数并暴露于 `GET /api/monitor/outbox`，配合 5s CAS 时间窗限频 `warn` 日志）即时异步发 MQ；后台 `@Scheduled(fixedDelay = 1000)` 抢占 30s Redis 分布式锁（大于 `10s` 软超时预算 + 单次 `syncSend` 最坏 `9s` 阻塞耗时），在预算内最多连扫 10 批 × `LIMIT 100`（单批全败立即退避），对失败消息按指数退避（`5s → 10s → 20s → 40s`）最多重试 5 次，超限置为 `DEAD(2)` 并打 `error` 告警等待人工介入。
- **RocketMQ 高低优物理隔离与死信自愈**：按模板优先级路由至 `TOPIC_MSG_HIGH`（验证码/系统告警，`consumeThreadNumber=32`）与 `TOPIC_MSG_NORMAL`（营销/常规通知，`consumeThreadNumber=32`）独立消费组；消费失败走 `%RETRY%` 阶梯重试，耗尽后进入 `%DLQ%` 由死信消费者自动收口终态 `FAILED(2)` 并落库 `dlq_alert_log`，支持排障后人工一键重放自愈。
- **JUC 双隔离线程池与动态调参**：显式 7 参数 + 有界 `ArrayBlockingQueue` + 非守护命名 `ThreadFactory`；高优池（`core=8, max=16, queue=8`，总槽位 `24 < 32`）采用自定义 `CallerRunsPolicy`（含关机抛异常防 `Future.get` 死等）保障低延迟，普通批量池（`core=4, max=8, queue=16`，总槽位 `24 < 32`）采用 `AbortPolicy` 借 RocketMQ `%RETRY%` 退避削峰；统一 `submit() + Future.get(timeout)` 避免异步扔进内存队列即提前 ACK 造成的重启丢消息，支持运行期安全顺序热调参、`LongAdder` 分段监控与 `@PreDestroy` 两阶段优雅停机。
- **消费端三层幂等闭环 + 下游令牌桶限流**：Redis 24h 完成态快判 → Redis 30s 短锁（抢锁失败抛异常走 `RECONSUME_LATER`，Redis 故障降级 `DEGRADED_LOCK_TOKEN`）→ MySQL 查库二次确认与短编程式事务原子回写 `send_record(WHERE status=0)` + `send_task.success_count`；配合单 Key `O(1)` 空间 Hash 令牌桶 Lua 脚本（懒惰计算 + 单调推进 `last_refill_ms` 防时钟回拨多发令牌 + 拒绝不回写）保护下游三方网关；`MockSmsController` 侧另按透传的 `bizMsgId` 维护成功回执幂等缓存，模拟真实三方网关应对跨网读超时未知态。
- **策略 + 工厂多渠道路由与连接池复用**：Spring IoC 注入 `List<ChannelSender>` 装配至 `EnumMap` + `Collections.unmodifiableMap` 安全发布与启动期 Fail-Fast（V1 同步开关与 V2 异步消费共用同一策略工厂）；下游 HTTP 客户端采用 JDK 21 原生 `HttpClient`（`JdkClientHttpRequestFactory`）复用长连接池，接入 Mock 短信压测网关、真实邮件（JavaMail SMTP）及钉钉/飞书 Webhook（自动解析 HTTP 200 响应体内非 0 业务码防假成功）。

---

## JMeter 压测与端到端送达实测（控制变量 + 区分两层口径）

> **口径声明**：
> - **V1 同步直发**在 HTTP 线程内同步等待 50ms MockSMS 返回，测的是**端到端同步送达吞吐**；
> - **V2 异步削峰**在落完 Outbox 本地事务后立即返回，JMeter 断言同时校验 HTTP 200 及响应体含 `"code":200`、`"blockedCount":0`、`"failCount":0`，并使用无碰撞递增手机号（0 频控碰撞），因此下表一中 V2 测的是 **HTTP 异步受理削峰能力**（而非短信实时送达吞吐，也不代表 20s 压测结束瞬间全部短信已发出）；
> - 真实下游送达受 `application.yml` 中 SMS 令牌桶（`capacity=200, refill-rate=100.0`）稳态保护，**端到端真实送达与收敛实测**见下表二。

### 1. HTTP 接口吞吐与延迟对比（拆清“连接池调优”与“异步削峰”各自贡献）

- **环境与脚本**：单机 Docker（MySQL 8.0 `innodb_flush_log_at_trx_commit=1` + Redis 7.2 + RocketMQ 5.1.4），MockSMS 延迟 **`50ms`**、故障率 `0%`；脚本 [jmeter/pulse_msg_benchmark.jmx](jmeter/pulse_msg_benchmark.jmx)，20 线程预热 5s 后各持续压测 20s。

| 架构方案、配置与测量口径 | 并发线程数 | 20s 样本数 | 实际 QPS | 平均 RT | P50 | P95 | P99 | Max RT | 错误率 |
| :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| **V1 同步直发（默认 HikariCP=10，端到端送达）** | 50 | 7,932 | 396.1 /s | 117.0 ms | 117 ms | 140 ms | 166 ms | 193 ms | 0.00% |
| **V1 同步直发（默认 HikariCP=10，端到端送达）** | 80 | 8,200 | 408.7 /s | 181.1 ms | 186 ms | 225 ms | 254 ms | 314 ms | 0.00% |
| **V1 同步直发（当前 HEAD：HikariCP=40 + JdkHttpClient，端到端送达）** | 50 | 11,137 | 556.7 /s | 78.9 ms | 78 ms | 90 ms | 98 ms | 126 ms | 0.00% |
| **V1 同步直发（当前 HEAD：HikariCP=40 + JdkHttpClient，端到端送达）** | 80 | 17,353 | 867.0 /s | 80.9 ms | 80 ms | 92 ms | 104 ms | 143 ms | 0.00% |
| **V2 异步受理（默认 HikariCP=10，仅测 HTTP 受理）** | 50 | 17,641 | 882.8 /s | 49.8 ms | 52 ms | 65 ms | 88 ms | 173 ms | 0.00% |
| **V2 异步受理（默认 HikariCP=10，仅测 HTTP 受理）** | 80 | 19,151 | 957.1 /s | 73.3 ms | 79 ms | 90 ms | 141 ms | 177 ms | 0.00% |
| **V2 异步受理（当前 HEAD：HikariCP=40 + 满配并发后台，仅测 HTTP 受理）** | 50 | 25,535 | **1,279.2 /s** | **34.3 ms** | 34 ms | 48 ms | **57 ms** | 98 ms | 0.00% |
| **V2 异步受理（当前 HEAD：HikariCP=40 + 满配并发后台，仅测 HTTP 受理）** | 80 | 34,128 | **1,709.9 /s** | **41.1 ms** | 42 ms | 57 ms | **72 ms** | 108 ms | 0.00% |
| **V2 异步受理（当前 HEAD：HikariCP=40 + 满配并发后台，仅测 HTTP 受理）** | 120 | 36,466 | **1,828.5 /s** | **57.7 ms** | 59 ms | 79 ms | **108 ms** | 187 ms | 0.00% |

> **控制变量拆解（80 并发）**：同为 `HikariCP=10` 时，异步剥离下游 50ms RT 使接口吞吐从 `408.7 → 957.1 QPS`（+134%）；同为 `HikariCP=40 + JdkHttpClient`（当前 `HEAD`）时，V1 同步送达上限为 `867.0 QPS / P99 104ms`，V2 异步受理达 `1,709.9 QPS / P99 72ms`（120 并发峰值 `1,828.5 QPS`），且 3 档压测期间高优池实测扩至 `largestPoolSize=16` 并真实触发 `CallerRunsPolicy` `13,980` 次、数据库 `BLOCKED=0`（无碰撞）。相比审校前轻量后台版本（`afterCommit=4/8/2000`、5s 扫表、`consumeThreadNumber=16`，80 并发 `2,048.4 QPS`），当前 `HEAD` 因后台实时投递与 32 线程消费并发度更高，多占用约 10%～16% 单机 CPU 与数据库连接，实测以当前 `HEAD` 口径为准。

### 2. V2 端到端真实送达、令牌桶削峰与隔离实测（当前 HEAD）

| 验证场景 | 负载条件 | 受理量 / 受理 QPS | 真实送达结果 | 精确池计数与收敛观测 |
| :--- | :--- | :---: | :---: | :--- |
| **低并发端到端全量收敛** | 2 线程持续 `9.94s`，SMS 令牌桶 `200 / 100/s` | `1,736` 条（`174.6 QPS`，Avg `11.1ms`，P99 `33ms`，0 错） | **`1,736 / 1,736` 全部送达（本次实测无丢失）**，MockSMS 实收 `+1,736`、`send_task=COMPLETED` `1,736`、`local_message=SENT` `1,736` | 读取 `/api/monitor/pools/high` 精确计数：`submitted=2,310`、`succeeded=1,736`、令牌桶限流重试 **`failed=574`**（`1,736 + 574 = 2,310`）、`largestPoolSize=16`、`CallerRunsPolicy` `rejected=22`；压测停止后约 **`9.1s`** 排空积压，全链路收敛 **`21.8s`**（吻合 `200 突发 + 100/s 稳态` 模型） |
| **高低优物理隔离与回压自愈** | `normal` 池热调至 `2/2`、MockSMS 延迟 `450ms`，突发灌入 30 条营销短信并同时发 1 条高优验证码 | 30 条普通 + 1 条高优 | **30/30 普通 + 1/1 高优全部送达** | 普通池触发 12 次 `AbortPolicy` 拒绝并经 `%RETRY%` 全部自愈；高优验证码走独立 Topic 与高优池 **`578ms`** 零卡顿送达 |

### 3. 架构收益与已知工程边界

- **收益**：异步化将上游 HTTP 接口与下游 50ms 网络耗时解耦（当前 `HEAD` 80 并发受理达 **`1,709.9 QPS` / P99 `72ms`**，120 并发 **`1,828.5 QPS` / P99 `108ms`**），避免下游三方网关限流或抖动引发上游业务雪崩。
- **边界 1（下游稳态吞吐、重试窗口与积压去向）**：下游 SMS 令牌桶配为 `100 条/秒` 稳态保护，且消费端 `maxReconsumeTimes = 3`（阶梯重试总窗口约 `100s`）。低并发 2 线程（`174.6 QPS`、10s 压入 `1,736` 条）停压后积压仅约 `9.1s`（远小于 `100s` 重试窗口），因此全部自动收敛送达，**但该结论不能外推到持续 `1,700+ QPS`**：若 20s 持续压入 3.4 万+ 条，压测期间仅能送达约 `2,200` 条，按 `100/s` 完全排空需 `300s+`——除部分任务在 `afterCommitExecutor` 队列满时先滞留于 MySQL `local_message(PENDING)` 外（压测实测 `afterCommitDroppedCount` 可通过 `/api/monitor/outbox` 观测），其余消息会在 RocketMQ 与 `%RETRY%` 之间反复触发令牌桶拒绝，超过约 `100s` 重试窗口后耗尽 `maxReconsumeTimes = 3` 进入 `%DLQ%` 并被标记为 `FAILED(2)` 待人工重放（切勿把受理 QPS 说成真实短信送达吞吐；若业务需要超高突发自动排空，需调高重试容忍次数、改用更长延迟档位或在消费拉取侧限速）。
- **边界 2（`local_message` `DEAD(2)` 终态）**：RocketMQ 持续不可用超过约 75～85 秒（5 次指数退避耗尽）时，`local_message` 会置为 `DEAD(2)` 并停止自动扫表、打印 `error` 告警，防止坏数据长期霸占扫表配额；目前仅对消费侧 `%DLQ%` 实现了告警查询与一键重放，生产版本还需补齐 `local_message` `DEAD` 记录的告警查询与人工重放接口。
- **边界 3（单机扫表与锁续期）**：当前单机扫表锁 TTL 为 `30s`（大于 `10s` 软超时预算 + 单次 `syncSend` 最坏 `9s` 耗时），可显著降低普通超时导致的锁过期并发重扫；但极端长时间 JVM GC STW 仍依赖消费端三层幂等兜底，且若 MQ 长时间宕机叠加持续千级 QPS 写入，单机扫表仍会滞后，生产多实例可升级 Redisson 看门狗续期/分片扫表。
- **边界 4（`CallerRunsPolicy` 超时机制与跨网读超时未知态）**：高优池触发 `CallerRunsPolicy` 时，JDK `ThreadPoolExecutor.submit()` 会在调用线程同步跑完任务才返回 `Future`，因此外层 `Future.get(10s)` 无法中断同步回退任务，防下游假死依赖 `HttpClientConfig` 的 2s 连接超时 / 3s 读超时；此外跨网 HTTP 读超时未知态无法仅靠消费端本地锁解决，需要下游网关按透传的 `bizMsgId` 做幂等防重（本项目 `MockSmsController` 已模拟该下游幂等契约）。

---

## 真实工程调优与高并发排障实录

1. **排障案例一：根治 `SimpleClientHttpRequestFactory` 高并发 `TIME_WAIT` 端口耗尽（`46.59% 报错 → 0%`）**
   - **现象**：V1 压测连续调用本地 MockSMS 超过约 1.6 万次后，80 并发突现 `46.59%` 失败，日志刷出大量 `BindException: Address already in use: getsockopt`。
   - **根因**：旧版 `HttpClientConfig` 使用的 `SimpleClientHttpRequestFactory` 底层基于 JDK `HttpURLConnection`，其内置 `KeepAliveCache` 对同一目标主机默认最多仅缓存 5 个空闲连接；80 线程并发请求完毕后反复关闭多余连接，短时间内制造上万 `TIME_WAIT` Socket 打爆 Windows 默认 16,384 个动态临时端口。
   - **解法与验证**：零新增依赖切换为 JDK 21 原生 `java.net.http.HttpClient` + `JdkClientHttpRequestFactory`（显式配置 `HTTP/1.1` 长连接池 + `2s` 连接超时 + `3s` 读超时）；复测 V1 连续发起 **`29,583`** 次同步调用（50t + 80t），`BindExceptionCount = 0`、错误率 **`0.00%`**。

2. **排障案例二：修复高优线程池参数倒挂（`16 <= 8 + 64` 致非核心线程与 `CallerRunsPolicy` 永远不可达）**
   - **现象**：高压期间 `/api/monitor/pools/high` 全程停在 `largestPoolSize=8, queueSize=8, rejectedCount=0`。
   - **根因**：`HighPriorityConsumer` 原配 `consumeThreadNumber = 16` 且同步阻塞在 `Future.get(10s)`，最多只有 16 个并发任务进入 `high` 池（`core=8, queue=64`）；因为 `16 <= 8 + 64` 队列永远装不满，`maxPoolSize=16` 和 `CallerRunsPolicy` 在数学上成为死代码。
   - **解法与验证**：将 `HighPriorityConsumer.consumeThreadNumber` 调为 `32`、`high.queue-capacity` 缩为 `8`（总槽位 `16 + 8 = 24 < 32`）并加入单测不变量断言；复测高压下 `largestPoolSize` 实测扩至 `16`、`CallerRunsPolicy` 真实触发回压（2 线程实测 `22` 次、高压实测 `13,980` 次）。

3. **调优案例三：连接池 + JDBC 组提交调优（同为 80 并发：V1 `408.7 → 867.0` / V2 受理 `957.1 → 1,709.9 QPS`）**
   - **根因与解法**：默认 HikariCP 仅 10 个连接，被主受理写事务、Outbox 回写与消费者更新三路争抢，且压制了 InnoDB `innodb_flush_log_at_trx_commit=1` 的组提交（Group Commit）；调优 HikariCP `16/40` + MySQL JDBC `cachePrepStmts` / `useServerPrepStmts` 服务端预编译缓存 + Lettuce 64（V1 另叠加 `JdkClientHttpRequestFactory` 长连接复用）后，同配置下 V1 80 并发达 `867.0 QPS`（P99 `104ms`），V2 异步受理 80 并发从 `957.1 → 1,709.9 QPS`（P99 `141 → 72ms`）。

4. **调优案例四：20 万行 `send_record` 慢 SQL 联合索引优化（`43.4ms → 0.087ms`）**
   - **场景**：运营后台按模板与状态排查近期失败明细（`GET /api/messages/records?templateCode=AUTH_LOGIN_CODE&status=2`）：`SELECT id, biz_msg_id, receiver, fail_reason, created_at FROM send_record WHERE template_code = 'AUTH_LOGIN_CODE' AND status = 2 ORDER BY created_at DESC LIMIT 20`。
   - **前后对比**：优化前 `EXPLAIN` 为 `type=ALL`、`Using where; Using filesort`，`EXPLAIN ANALYZE` 扫描 20 万行耗时 **`41.5 ~ 43.4 ms`**；新增 `idx_tpl_status_created (template_code, status, created_at)` 后变为 `type=ref`、`Backward index scan`（消除 `Using filesort`），倒序读取 20 行即停，耗时降至 **`0.087 ms`**。

5. **并发排障案例五：根治滑动窗口 Lua 脚本跨毫秒并发超发**
   - **根因与解法**：Java 端生成 `nowMs` 在高并发挂起 0.5ms 时，晚 1ms 写入的 `score=1001` 记录会被原版 `ZCOUNT key (1000-window) 1000` 漏算导致超发；将 `user_sliding_window.lua` 两处 `ZCOUNT` 右边界改为 **`'+inf'`**，同时消除单机跨毫秒乱序与多机 NTP 时钟偏差。

---

## 快速启动

### 方式一：本地开发模式（Docker 仅启 4 个中间件，IDEA 启动应用）

```bash
cd docker
docker compose up -d
cd ..
# 返回项目根目录启动应用或运行全量 60 项自动化测试
mvn spring-boot:run
```

### 方式二：全栈一键容器化部署（5 容器全自动启动）

```bash
cd docker
docker compose -f docker-compose.yml -f docker-compose.full.yml up -d --build
```

> **容器模式切回宿主机开发提醒**：方式二会将 `pulse-rmq-broker` 切换为 `broker-docker.conf`（注册容器网桥内网 IP）；后续如需回到宿主机 IDEA 启动或运行 `mvn test`，请先在 `docker/` 目录执行 `docker compose up -d` 让 Broker 切回 `broker.conf`（`brokerIP1 = 127.0.0.1`）。

启动完成后访问：
- **Knife4j 在线接口文档**：`http://localhost:8080/doc.html`
- **健康检查**：`http://localhost:8080/actuator/health`
- **隔离线程池实时监控**：`GET http://localhost:8080/api/monitor/pools`
- **Outbox 异步投递监控**：`GET http://localhost:8080/api/monitor/outbox`

> 真实邮件与 Webhook 凭证均通过环境变量注入（`MAIL_USERNAME` / `MAIL_PASSWORD` / `PULSE_WEBHOOK_URL`），请勿将明文密钥提交至仓库。

---

## 核心 API 与响应规范

- **统一响应与状态码规范**：成功返回真实 HTTP `200` + `{"code": 200, "message": "ok", "data": ...}`；异常由 `GlobalExceptionHandler` 通过 `ResponseEntity` 返回标准 HTTP 状态码并将 `Result.code` 归一化为相同状态码（`400` 参数校验/缺失/类型错误 / `404` 资源或路径不存在 / `405` 请求方法不支持并携带 RFC 9110 `Allow` 头 / `409` 唯一键或乐观锁冲突 / `415` 不支持的 Content-Type / `500` 未预期系统异常），`MockSmsController` 故障注入返回真实 HTTP `503`。

| 模块 | 方法与路径 | 说明 |
| :--- | :--- | :--- |
| 模板管理 | `POST/GET/PUT/DELETE /api/templates/**` | 模板 CRUD + `GET /api/templates/cache/stats` 查看 L1 命中率 |
| 消息发送 | `POST /api/messages/send` · `POST /api/messages/batch` | 单发 / 批量群发（V1 同步与 V2 异步均走多渠道策略工厂） |
| 进度查询 | `GET /api/messages/tasks/{taskNo}` · `GET /api/messages/records` | 批次主任务进度与发送明细分页查询 |
| 线程池与 Outbox 监控 | `GET/PUT /api/monitor/pools/{poolName}` · `GET /api/monitor/outbox` | 查看高低优池与 Outbox 投递降级指标 + 运行期热调参 |
| 死信运维 | `GET /api/dlq/alerts` · `POST /api/dlq/alerts/{id}/replay\|ignore` | 死信告警查询、幂等忽略与人工一键重放 |
| 压测网关 | `POST /mock/sms/config` · `GET /mock/sms/stats` | 动态注入 Mock 短信延迟（ms）与故障率（0.0~1.0） |
