# PulseMsg — 企业级多渠道消息触达中台

基于 **JDK 21 + Spring Boot 3.2 + MySQL 8 + Redis 7 + RocketMQ 5.1 + Caffeine + JUC + Docker** 构建的高并发多渠道消息触达中台（单体多包精简高并发架构）。支持多级缓存、责任链前置治理、滑动窗口/令牌桶双层 Lua 限流、Outbox 本地消息表事务防丢、双 Topic 物理隔离、JUC 双隔离线程池、消费端三层幂等闭环、策略工厂多渠道路由以及死信告警与一键重放。

## 系统架构

![系统架构图](docs/architecture.png)

## 核心技术亮点

- **多级缓存治理（L1 Caffeine + L2 Redis）**：缓存高频消息模板，落地空值占位防穿透、Redis `SET NX` 互斥锁 + 双检防击穿、随机 TTL 防雪崩、Cache-Aside（先更 DB、再删 L2 后删 L1）与 Fail-Open 容错降级。
- **责任链前置安检与用户级频控**：利用 Spring IoC 按 `@Order` 自动注入 `List<MessageFilter>`（参数校验与 `${var}` 安全渲染 → 黑名单/敏感词拦截 → **Redis `ZSet` + Lua 原子双阈值滑动窗口频控**），单次请求拦截状态位短路不抛异常、不污染批量循环与频控配额。
- **Outbox 本地消息表事务闭环**：单 `@Transactional` 事务原子落库 `send_task` + `send_record(INIT)` + `local_message(PENDING)`，通过 `TransactionSynchronizationManager.afterCommit()` 提交有界线程池（`8/16`，队列 `4000`，队列满时转交扫表补偿、通过 `LongAdder` 记录降级计数并暴露于 `GET /api/monitor/outbox`，配合 5s CAS 时间窗限频 `warn` 日志）即时异步发 MQ；后台 `@Scheduled(fixedDelay = 1000)` 抢占 30s Redis 分布式锁（大于 `10s` 软超时预算 + 单次 `syncSend` 最坏 `9s` 阻塞耗时），在预算内最多连扫 10 批 × `LIMIT 100`（单批全败立即退避），对失败消息按指数退避（`5s → 10s → 20s → 40s`）最多重试 5 次，超限置为 `DEAD(2)` 并打 `error` 告警等待人工介入。
- **RocketMQ 高低优物理隔离与死信自愈**：按模板优先级路由至 `TOPIC_MSG_HIGH`（验证码/系统告警）与 `TOPIC_MSG_NORMAL`（营销/常规通知）独立消费组；消费失败走 `%RETRY%` 阶梯重试，耗尽后进入 `%DLQ%` 由死信消费者自动收口终态 `FAILED(2)` 并落库 `dlq_alert_log`，支持排障后人工一键重放自愈。
- **JUC 双隔离线程池与动态调参**：显式 7 参数 + 有界 `ArrayBlockingQueue` + 非守护命名 `ThreadFactory`；高优池采用自定义 `CallerRunsPolicy`（含关机抛异常防 `Future.get` 死等）保障低延迟，普通批量池采用 `AbortPolicy` 借 RocketMQ `%RETRY%` 退避削峰；统一 `submit() + Future.get(timeout)` 避免异步扔进内存队列即提前 ACK 造成的重启丢消息，支持运行期安全顺序热调参、`LongAdder` 分段监控与 `@PreDestroy` 两阶段优雅停机。
- **消费端三层幂等闭环 + 下游令牌桶限流**：Redis 24h 完成态快判 → Redis 30s 短锁（抢锁失败抛异常走 `RECONSUME_LATER`，Redis 故障降级 `DEGRADED_LOCK_TOKEN`）→ MySQL 查库二次确认与 `WHERE status=0` 状态机乐观锁；配合单 Key `O(1)` 空间 Hash 令牌桶 Lua 脚本（懒惰计算 + 拒绝不回写）保护下游三方网关。
- **策略 + 工厂多渠道路由**：Spring IoC 注入 `List<ChannelSender>` 装配至 `EnumMap` + `Collections.unmodifiableMap` 安全发布与启动期 Fail-Fast；接入 Mock 短信压测网关、真实邮件（JavaMail SMTP）及钉钉/飞书 Webhook（自动解析 HTTP 200 响应体内非 0 业务码防假成功）。

---

## JMeter 压测与端到端送达实测（明确区分两层口径）

> **口径声明**：
> - **V1 同步直发**在 HTTP 线程内同步等待 50ms MockSMS 返回，测的是**端到端同步送达吞吐**；
> - **V2 异步削峰**在落完 Outbox 本地事务后立即返回，JMeter 压测断言校验 HTTP 200 且响应体含 `"code":200`，因此下表一中 V2 测的是 **HTTP 异步受理削峰能力**（而非短信实时送达吞吐，也不代表 20s 压测结束瞬间全部短信已发出）；
> - 真实下游送达受 `application.yml` 中 SMS 令牌桶（`capacity=200, refill-rate=100.0`）稳态保护，**端到端真实送达与收敛实测**见下表二。

### 1. HTTP 接口受理吞吐与延迟（同机同脚本实测）

- **环境与脚本**：单机 Docker（MySQL 8.0 `innodb_flush_log_at_trx_commit=1` + Redis 7.2 + RocketMQ 5.1.4），MockSMS 延迟 **`50ms`**、故障率 `0%`；脚本 [jmeter/pulse_msg_benchmark.jmx](jmeter/pulse_msg_benchmark.jmx)，20 线程预热 5s 后各持续压测 20s。

| 架构方案与测量口径 | 并发线程数 | 20s 样本数 | 实际 QPS | 平均 RT | P50 | P95 | P99 | Max RT | 受理错误率 |
| :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| **V1 同步直发（端到端同步送达）** | 50 | 7,932 | 396.1 /s | 117.0 ms | 117 ms | 140 ms | 166 ms | 193 ms | 0.00% |
| **V1 同步直发（端到端同步送达）** | 80 | 8,200 | 408.7 /s | 181.1 ms | 186 ms | 225 ms | 254 ms | 314 ms | 0.00% |
| **V2 异步受理（默认 HikariCP=10）** | 50 | 17,641 | 882.8 /s | 49.8 ms | 52 ms | 65 ms | 88 ms | 173 ms | 0.00% |
| **V2 异步受理（默认 HikariCP=10）** | 80 | 19,151 | 957.1 /s | 73.3 ms | 79 ms | 90 ms | 141 ms | 177 ms | 0.00% |
| **V2 异步受理（默认 HikariCP=10）** | 120 | 20,599 | 1,026.8 /s | 102.4 ms | 108 ms | 124 ms | 157 ms | 320 ms | 0.00% |
| **V2 异步受理（HikariCP=40 + JDBC 调优）** | 50 | 36,472 | **1,828.8 /s** | **24.0 ms** | 23 ms | 33 ms | **39 ms** | 89 ms | 0.00% |
| **V2 异步受理（HikariCP=40 + JDBC 调优）** | 80 | 40,880 | **2,048.4 /s** | **34.3 ms** | 35 ms | 47 ms | **57 ms** | 91 ms | 0.00% |
| **V2 异步受理（HikariCP=40 + JDBC 调优）** | 120 | 42,825 | **2,145.3 /s** | **49.1 ms** | 51 ms | 66 ms | **91 ms** | 140 ms | 0.00% |

### 2. V2 端到端真实送达、令牌桶削峰与隔离实测

| 验证场景 | 负载条件 | 受理量 / 受理 QPS | 真实送达结果 | 收敛耗时与关键观测 |
| :--- | :--- | :---: | :---: | :--- |
| **低并发端到端全量收敛** | 2 线程持续 `9.93s`，SMS 令牌桶 `200 / 100/s` | `1,756` 条（`176.9 QPS`，Avg `10.8ms`，P99 `19ms`，0 错） | **`1,756 / 1,756` 全部送达（本次实测无丢失）**，MockSMS 实收 `+1,756` | 期间触发 `740` 次令牌桶限流延迟削峰；压测停止后约 `15s` 排空积压，全链路收敛约 **`26s`**，实测送达峰值约 **`118 条/秒`**（吻合 `200 突发 + 100/s 稳态` 令牌桶模型） |
| **高低优物理隔离与回压自愈** | `normal` 池热调至 `2/2`、MockSMS 延迟 `450ms`，突发灌入 30 条营销短信并同时发 1 条高优验证码 | 30 条普通 + 1 条高优 | **30/30 普通 + 1/1 高优全部送达** | 普通池触发 12 次 `AbortPolicy` 拒绝并经 `%RETRY%` 全部自愈；高优验证码走独立 Topic 与高优池 **`578ms`** 零卡顿送达 |

### 3. 架构收益与已知工程边界

- **收益**：异步化将上游 HTTP 接口与下游 50ms 网络耗时解耦（80 并发受理峰值达 **`2,048.4 QPS` / P99 `57ms`**，120 并发 **`2,145.3 QPS` / P99 `91ms`**），避免下游三方网关限流或抖动引发上游业务雪崩。
- **边界 1（下游稳态吞吐、重试窗口与积压去向）**：下游 SMS 令牌桶配为 `100 条/秒` 稳态保护，且消费端 `maxReconsumeTimes = 3`（阶梯重试总窗口约 `100s`）。低并发 2 线程（`176.9 QPS`、10s 压入 `1,756` 条）停压后积压仅约 `15s`（远小于 `100s` 重试窗口），因此全部自动收敛送达，**但该结论不能外推到持续 `2,000 QPS`**：若 20s 持续压入 4 万条，压测期间仅能送达约 `2,200` 条，按 `100/s` 完全排空需约 `400s`——除部分任务在 `afterCommitExecutor` 队列满时先滞留于 MySQL `local_message(PENDING)` 外，其余消息会在 RocketMQ 与 `%RETRY%` 之间反复触发令牌桶拒绝，超过约 `100s` 重试窗口后耗尽 `maxReconsumeTimes = 3` 进入 `%DLQ%` 并被标记为 `FAILED(2)` 待人工重放（切勿把 `2,048 QPS` 说成真实短信送达吞吐；若业务需要超高突发自动排空，需调高重试容忍次数、改用更长延迟档位或在消费拉取侧限速）。
- **边界 2（`local_message` `DEAD(2)` 终态）**：RocketMQ 持续不可用超过约 75～85 秒（5 次指数退避耗尽）时，`local_message` 会置为 `DEAD(2)` 并停止自动扫表、打印 `error` 告警，防止坏数据长期霸占扫表配额；目前仅对消费侧 `%DLQ%` 实现了告警查询与一键重放，生产版本还需补齐 `local_message` `DEAD` 记录的告警查询与人工重放接口。
- **边界 3（单机扫表与锁续期）**：当前单机扫表锁 TTL 为 `30s`（大于 `10s` 软超时预算 + 单次 `syncSend` 最坏 `9s` 耗时），可显著降低普通超时导致的锁过期并发重扫；但极端长时间 JVM GC STW 仍依赖消费端三层幂等兜底，且若 MQ 长时间宕机叠加持续 `2,000 QPS` 写入，单机扫表仍会滞后，生产多实例可升级 Redisson 看门狗续期/分片扫表。

---

## 真实工程调优与高并发排障实录

1. **调优案例一：V2 异步受理连接池瓶颈定位与调优（80 并发 `957.1 → 2,048.4 QPS`）**
   - **现象**：V2 剥离下游 50ms HTTP 后，50/80/120 并发受理 QPS 仅停留在 `882.8 → 957.1 → 1,026.8`，平均 RT 随并发近似线性增长（`49.8ms → 73.3ms → 102.4ms`），呈现固定并发排队特征。
   - **根因**：Spring Boot 默认 HikariCP 仅 10 个连接，但 V2 受理写库事务、`afterCommitExecutor` 回写 `SENT`、消费者状态机更新三路并发抢占同一连接池，且连接数过小抑制了 InnoDB `innodb_flush_log_at_trx_commit=1` 的 Redo Log 组提交（Group Commit）效率。
   - **解法与效果**：将 HikariCP 调优至 `minimum-idle=16 / maximum-pool-size=40`、开启 MySQL JDBC 预编译语句缓存与批处理改写（`cachePrepStmts` / `useServerPrepStmts` / `rewriteBatchedStatements`）并扩充 Lettuce 池至 64；80 并发异步受理吞吐提升至 **`2,048.4 QPS`（+114%）**，P99 从 `141ms` 压至 **`57ms`**。

2. **调优案例二：20 万行 `send_record` 慢 SQL 联合索引优化（`43.4ms → 0.087ms`）**
   - **场景**：运营后台按模板与状态排查近期失败明细：`SELECT id, biz_msg_id, receiver, fail_reason, created_at FROM send_record WHERE template_code = 'AUTH_LOGIN_CODE' AND status = 2 ORDER BY created_at DESC LIMIT 20`。
   - **优化前**：`EXPLAIN` 为 `type=ALL`、`Extra=Using where; Using filesort`，`EXPLAIN ANALYZE` 实测扫描全部 `200,000` 行耗时 **`41.5 ~ 43.4 ms`**。
   - **优化后**：按“等值列放左、排序列放右”新增联合索引 `idx_tpl_status_created (template_code, status, created_at)`；`EXPLAIN` 变为 `type=ref`、`Extra=Backward index scan`（消除 `Using filesort`），实际仅倒序读取 20 行，耗时降至 **`0.087 ms`**（提速 **~500×**）。

3. **并发排障案例：根治滑动窗口 Lua 脚本跨毫秒并发超发**
   - **现象**：20 线程并发抢 3 个频控配额的自动化测试偶发放出 4 条。
   - **根因**：`nowMs` 在 Java 端生成，线程 A 取到 `1000` 后短暂挂起 0.5ms，线程 B/C/D 取到 `1001` 抢先写满 3 条；线程 A 醒来执行原版 `ZCOUNT key (1000-window) 1000` 时，右边界写死 `1000` 漏算了 `score=1001` 的 3 条记录导致超发。
   - **解法**：将 `user_sliding_window.lua` 两处 `ZCOUNT` 右边界改为 **`'+inf'`**，同时消除单机跨毫秒乱序与多机 NTP 时钟偏差。

---

## 快速启动

### 方式一：本地开发模式（Docker 仅启 4 个中间件，IDEA 启动应用）

```bash
cd docker
docker compose up -d
# 返回项目根目录启动应用或运行全量 49 项自动化测试
mvn spring-boot:run
```

### 方式二：全栈一键容器化部署（5 容器全自动启动）

```bash
cd docker
docker compose -f docker-compose.yml -f docker-compose.full.yml up -d --build
```

启动完成后访问：
- **Knife4j 在线接口文档**：`http://localhost:8080/doc.html`
- **健康检查**：`http://localhost:8080/actuator/health`
- **隔离线程池实时监控**：`GET http://localhost:8080/api/monitor/pools`
- **Outbox 异步投递监控**：`GET http://localhost:8080/api/monitor/outbox`

> 真实邮件与 Webhook 凭证均通过环境变量注入（`MAIL_USERNAME` / `MAIL_PASSWORD` / `PULSE_WEBHOOK_URL`），请勿将明文密钥提交至仓库。

---

## 核心 API 与响应规范

- **统一响应与状态码规范**：成功返回真实 HTTP `200` + `{"code": 200, "message": "ok", "data": ...}`；异常由 `GlobalExceptionHandler` 通过 `ResponseEntity` 返回标准 HTTP 状态码并将 `Result.code` 归一化为相同状态码（`400` 参数校验/缺失/类型错误 / `404` 资源或路径不存在 / `405` 请求方法不支持 / `409` 唯一键或乐观锁冲突 / `415` 不支持的 Content-Type / `500` 未预期系统异常），`MockSmsController` 故障注入返回真实 HTTP `503`。

| 模块 | 方法与路径 | 说明 |
| :--- | :--- | :--- |
| 模板管理 | `POST/GET/PUT/DELETE /api/templates/**` | 模板 CRUD + `GET /api/templates/cache/stats` 查看 L1 命中率 |
| 消息发送 | `POST /api/messages/send` · `POST /api/messages/batch` | 单发 / 批量群发（支持 `pulse.send.async-enabled` 切换 V1/V2） |
| 进度查询 | `GET /api/messages/tasks/{taskNo}` · `GET /api/messages/records` | 批次主任务进度与发送明细分页查询 |
| 线程池与 Outbox 监控 | `GET/PUT /api/monitor/pools/{poolName}` · `GET /api/monitor/outbox` | 查看高低优池与 Outbox 投递降级指标 + 运行期热调参 |
| 死信运维 | `GET /api/dlq/alerts` · `POST /api/dlq/alerts/{id}/replay\|ignore` | 死信告警查询、幂等忽略与人工一键重放 |
| 压测网关 | `POST /mock/sms/config` · `GET /mock/sms/stats` | 动态注入 Mock 短信延迟（ms）与故障率（0.0~1.0） |
