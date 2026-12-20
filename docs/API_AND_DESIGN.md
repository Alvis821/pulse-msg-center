# PulseMsg 全局架构设计与完整接口文档

> 本文档为 `pulse-msg-center` 的全局架构设计、中间件键规范与 REST API 契约参考。

---

## 1. 项目定位与解决的 6 大核心痛点

**PulseMsg** 是一个面向业务系统（交易、登录、营销、运维告警/AI Agent）的**高并发多渠道消息触达中台**，统一接管短信、邮件、钉钉/飞书 Webhook 等外部触达通道。

| # | 真实生产痛点 | 本项目对应解法 |
| :---: | :--- | :--- |
| 1 | 每次发消息都查 DB 拿模板，高频请求把 MySQL 读挂 | **Caffeine (L1) + Redis (L2) 多级缓存** + 空值防穿透 + 互斥锁防击穿 + 随机 TTL + 先更 DB 再删缓存 |
| 2 | 恶意刷短信验证码 / 营销消息骚扰用户 | **责任链前置拦截**（参数渲染 → 黑名单/敏感词 → **Redis ZSet + Lua 原子滑动窗口频控**） |
| 3 | 同步调用下游网关耗时 50～300ms，拖垮业务主接口且高并发雪崩 | **Outbox 本地消息表 + RocketMQ 异步削峰**（单事务落库 + `afterCommit` 投递 + `@Scheduled` 扫表防丢补偿） |
| 4 | 10 万条营销群发把登录验证码堵在队列里发不出去 | **RocketMQ 双 Topic 优先级隔离**（`TOPIC_MSG_HIGH` vs `TOPIC_MSG_NORMAL`）+ **JUC 双隔离线程池** |
| 5 | MQ 重复投递导致用户收到 2 条扣费短信；下游限流被打挂 | **三层消费幂等闭环**（Redis `done` 态 + 短 TTL 并发锁 + MySQL `biz_msg_id` 唯一索引乐观锁）+ **Lua 令牌桶限流** |
| 6 | 下游偶发故障或彻底宕机时消息悄悄丢失，无法排查与补发 | **阶梯重试 `%RETRY%` → 死信队列 `%DLQ%` 落库 `dlq_alert_log` → 人工一键重放** |

---

## 2. 系统全局架构与消息全链路

![PulseMsg 系统架构图](architecture.png)

```mermaid
sequenceDiagram
    autonumber
    participant Client as 业务调用方 / JMeter
    participant API as MessageSendController
    participant Cache as TemplateCacheService (L1+L2)
    participant Chain as FilterChain (责任链+Lua频控)
    participant DB as MySQL 8 (5张核心表)
    participant MQ as RocketMQ (High / Normal)
    participant Consumer as 优先级消费者 + 隔离线程池
    participant Redis as Redis 7 (幂等/锁/令牌桶)
    participant Channel as ChannelSender (SMS/Email/Webhook)

    Client->>API: POST /api/messages/send (或 /batch)
    API->>Cache: 按 templateCode 查模板
    Cache-->>API: 命中 Caffeine / Redis / 回源 MySQL
    API->>Chain: 1.参数渲染 -> 2.黑名单 -> 3.ZSet+Lua滑动窗口频控
    alt 被黑名单或频控拦截
        Chain->>DB: 写入 send_record (status=3 BLOCKED)
        API-->>Client: 返回拦截明细 (不入 MQ)
    else 校验通过
        API->>DB: 单事务写 send_task + send_record(INIT) + local_message(PENDING)
        API-->>Client: 立即返回 taskNo / bizMsgId (毫秒级响应)
        API->>MQ: afterCommit 异步投递 TOPIC_MSG_HIGH / TOPIC_MSG_NORMAL
        API->>DB: 更新 local_message.status = 1 (SENT)
    end

    MQ->>Consumer: 推送消息并提交到高优/批量隔离线程池
    Consumer->>Redis: 1. 查 msg:done:{bizMsgId} (已成功直接 ACK)
    Consumer->>Redis: 2. 抢短锁 SET msg:lock:{bizMsgId} NX EX 30
    Consumer->>DB: 3. 查 send_record 二次确认 status != 1
    Consumer->>Redis: 4. channel_token_bucket.lua 下游令牌桶限流
    Consumer->>Channel: 5. 策略工厂路由调用真实渠道 (SMTP/Webhook/MockSMS)
    alt 发送成功
        Consumer->>DB: UPDATE send_record SET status=1 WHERE biz_msg_id=? AND status=0
        Consumer->>Redis: 写 msg:done:{bizMsgId} (TTL 24h) 并释放锁
        Consumer-->>MQ: 返回 CONSUME_SUCCESS
    else 发送失败
        Consumer->>DB: retry_count + 1, 记录 fail_reason 并释放锁
        Consumer-->>MQ: 抛异常触发阶梯重试 (达上限进 %DLQ% 落库 dlq_alert_log)
    end
```

---

## 3. Redis Key 命名规范 & RocketMQ 拓扑

### Redis Key 清单（统一前缀 `pulse:`）

| Key 格式 | 类型 | TTL | 用途 |
| :--- | :--- | :--- | :--- |
| `pulse:tpl:{templateCode}` | String | 30min + 随机 0～5min（空值 2min） | 模板 L2 缓存（编码大写归一） |
| `pulse:tpl:lock:{templateCode}` | String (NX EX) | 5s | 缓存击穿互斥重建锁 |
| `pulse:rl:user:{templateCode}:{receiver}` | ZSet | 窗口 + 60s | Lua 滑动窗口用户频控 |
| `pulse:rl:channel:{channelTag}` | Hash | 60s（可配置） | Lua 下游渠道令牌桶限流 |
| `pulse:outbox:relay:lock` | String (NX EX) | 30s | Outbox 扫表补偿分布式锁 |
| `pulse:msg:done:{bizMsgId}` | String | 24h | 消费完成态快速幂等 |
| `pulse:msg:lock:{bizMsgId}` | String (NX EX) | 30s | 消费中并发防重短锁 |

### RocketMQ 拓扑

| Topic | 用途 | Tag | Consumer Group |
| :--- | :--- | :--- | :--- |
| `TOPIC_MSG_HIGH` | 高优实时（验证码/告警） | `SMS` / `EMAIL` / `WEBHOOK` | `pulse-high-consumer-group` |
| `TOPIC_MSG_NORMAL` | 普通批量（营销/通知） | `SMS` / `EMAIL` / `WEBHOOK` | `pulse-normal-consumer-group` |
| `%DLQ%pulse-high-consumer-group` | 高优死信队列 | `*` | `pulse-high-dlq-consumer-group` |
| `%DLQ%pulse-normal-consumer-group` | 普通死信队列 | `*` | `pulse-normal-dlq-consumer-group` |

---

## 4. 完整 REST API 契约（5 组 20 个接口）

统一响应：`{"code": 200, "message": "ok", "data": ...}`  
HTTP 状态码与 `Result.code` 归一化：`200` 成功 / `400` 参数错误 / `404` 资源或路径不存在 / `405` 方法不支持（附 RFC 9110 `Allow` 头） / `409` 唯一键或乐观锁冲突 / `415` 不支持的 Content-Type / `500` 未预期系统异常；`MockSmsController` 故障注入返回真实 HTTP `503`。

### A. 模板管理（`/api/templates`）
- `POST /api/templates`：创建模板（`TemplateCreateReq`）
- `GET /api/templates/{code}`：按编码查询模板（走 L1+L2 多级缓存）
- `GET /api/templates?pageNum=1&pageSize=10&channelType=&status=`：分页条件查询
- `PUT /api/templates/{code}`：局部更新模板（`TemplateUpdateReq`，支持传入 `version` 乐观锁防并发覆盖）
- `DELETE /api/templates/{code}`：删除模板
- `GET /api/templates/cache/stats`：查看 Caffeine L1 缓存命中率与淘汰统计

### B. Mock 短信压测网关（`/mock/sms`）
- `POST /mock/sms/send`：模拟发短信（`MockSmsSendReq`，按 `delayMs` 延迟、`failRate` 随机返回 `503`，并按 `bizMsgId` 维护成功回执幂等缓存）
- `POST /mock/sms/config`：动态修改延迟与故障率（`MockSmsConfigReq`）
- `GET /mock/sms/stats`：查询当前配置与 `LongAdder` 统计计数

### C. 消息发送与查询（`/api/messages`）
- `POST /api/messages/send`：单条消息发送
- `POST /api/messages/batch`：批量群发消息
- `GET /api/messages/tasks/{taskNo}`：查询批次任务进度
- `GET /api/messages/records?taskId=&templateCode=&status=&receiver=&pageNum=1&pageSize=20`：分页查询发送明细

### D. 线程池与 Outbox 监控（`/api/monitor`）
- `GET /api/monitor/pools`：获取高优池 / 批量池实时运行指标
- `GET /api/monitor/pools/{poolName}`：获取单个隔离线程池实时指标（`high` / `normal`）
- `PUT /api/monitor/pools/{poolName}`：动态调整 `corePoolSize` / `maxPoolSize`（`high` / `normal`）
- `GET /api/monitor/outbox`：查询 Outbox `afterCommit` 异步投递线程池状态与队列满降级计数

### E. 死信告警与一键重放（`/api/dlq/alerts`）
- `GET /api/dlq/alerts?pageNum=1&pageSize=10&handleStatus=`：分页查询死信记录（`handleStatus` 可选：0-待处理 / 1-已重放 / 2-已忽略）
- `POST /api/dlq/alerts/{id}/replay`：重置状态并重新投递原 Topic
- `POST /api/dlq/alerts/{id}/ignore`：幂等标记死信告警为已忽略
