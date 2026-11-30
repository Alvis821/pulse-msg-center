# PulseMsg — 企业级多渠道消息触达中台

基于 **Spring Boot 3 + MySQL 8 + Redis 7 + RocketMQ + JUC + Docker** 构建的高并发多渠道消息触达中台（单体多包精简高并发版）。

## 系统架构

![系统架构图](docs/architecture.png)

## 核心技术亮点

- **多级缓存**：Caffeine（L1）+ Redis（L2）缓存高频消息模板，解决穿透/击穿/雪崩与双写一致性。
- **责任链前置治理**：Spring `@Order` 自动装配责任链（参数渲染 → 黑名单/敏感词 → **Redis ZSet + Lua 滑动窗口频控**）。
- **Outbox 本地消息表**：单事务落库业务明细与 `local_message` + 定时扫表补偿，解决本地事务与发 MQ 原子性。
- **RocketMQ 优先级隔离与容错**：高优实时通道与批量群发通道物理隔离，配合阶梯重试 `%RETRY%` 与死信队列 `%DLQ%` 落库告警重放。
- **高可靠消费幂等**：Redis 完成态缓存 + 短 TTL 防并发锁 + MySQL `biz_msg_id` 唯一索引与状态机乐观锁。
- **JUC 隔离线程池**：自定义 `ThreadPoolExecutor` 按优先级隔离资源，支持回压拒绝策略、优雅停机、动态调参及 `LongAdder` 监控。
- **策略 + 工厂多渠道路由**：支持真实邮件（JavaMail）、钉钉/飞书 Webhook，以及可配延迟与随机失败率的 Mock 短信压测网关。

## 快速启动（本地中间件）

```bash
cd docker
docker compose up -d
```

启动后访问接口文档：`http://localhost:8080/doc.html`

## JMeter 压测对比（待 Day 6 & Day 15 填入真实数据）

| 方案 | 并发线程数 | QPS | 平均 RT (ms) | P99 (ms) | 错误率 |
| :--- | :---: | :---: | :---: | :---: | :---: |
| V1 同步直发基线 | TBD | TBD | TBD | TBD | TBD |
| V2 异步削峰 + 多级缓存 + 隔离线程池 | TBD | TBD | TBD | TBD | TBD |
