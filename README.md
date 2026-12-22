# Novel High-Concurrency Optimization & Engineering Lab

<p align="center">
  <img alt="Java 21" src="https://img.shields.io/badge/Java-21-007396?logo=openjdk&logoColor=white">
  <img alt="Spring Boot 3.3" src="https://img.shields.io/badge/Spring%20Boot-3.3.0-6DB33F?logo=springboot&logoColor=white">
  <img alt="MySQL 8" src="https://img.shields.io/badge/MySQL-8.0-4479A1?logo=mysql&logoColor=white">
  <img alt="Redis 7" src="https://img.shields.io/badge/Redis-7.0-DC382D?logo=redis&logoColor=white">
  <img alt="RabbitMQ" src="https://img.shields.io/badge/RabbitMQ-3.10-FF6600?logo=rabbitmq&logoColor=white">
  <img alt="Elasticsearch 8" src="https://img.shields.io/badge/Elasticsearch-8.x-005571?logo=elasticsearch&logoColor=white">
  <img alt="Spring AI" src="https://img.shields.io/badge/Spring%20AI-1.0.0-6DB33F?logo=spring&logoColor=white">
  <img alt="Unit Tests" src="https://img.shields.io/badge/Unit%20Tests-81%2F81%20passing-10b981?logo=checkmarx&logoColor=white">
</p>

> 基于开源项目 [`201206030/novel`](https://github.com/201206030/novel)（Spring Boot 3 学习版）进行的**高并发改造、可靠性治理、性能压测与深度源码复盘仓库**。  
> 所有优化结论均附带**可复现源码、JMeter Non-GUI 压测脚本、实测对比图表与自动化单元测试**。

---

## 一、核心工程优化总览

| 模块 | 改造前痛点 | 核心工程方案 | 量化实测结果 | 核心源码 | 复盘文档 |
| :--- | :--- | :--- | :--- | :--- | :--- |
| **1. 高并发点击写合并与实时热榜** | 每次阅读直写 MySQL `visit_count = visit_count + 1`，热点书单行 X 锁严重竞争 | Redis Hash 写合并 + ZSet 实时热榜 + Lua 原子 `RENAME` 快照刷盘 + 主键升序 `CASE WHEN` 批量落库 + 异常 `HINCRBY` 归还 + `SmartLifecycle` 优雅停机 + Redisson 冷启动防击穿 | 100 并发压测：**QPS 1,988.7 → 21,801.7/s（10.96×）**，**P99 101.0 → 6.0 ms（-94.1%）**，60s 行锁等待 **235,205 → 0 次** | [BookVisitCountManager](src/main/java/io/github/xxyopen/novel/manager/redis/BookVisitCountManager.java) · [BookVisitCountFlushTask](src/main/java/io/github/xxyopen/novel/core/task/BookVisitCountFlushTask.java) | [复盘 07-08](doc/notes/day07-08-visit-count-high-concurrency.md) |
| **2. 二级缓存重构与分布式锁加固** | 单机 Caffeine 集群脏读；禁用 null 缓存且未判空导致非法 ID 100% 穿透与 HTTP 500；`LockAspect` 缺 `@Order` 与线程归属解锁 | L1 Caffeine（正常 5m / 空哨兵 60s）+ L2 Redis JSON（随机抖动 TTL）+ Redisson 互斥 Double-Check + 事务后 `Pub/Sub` 广播失效；修复 `LockAspect` 优先级、安全解锁与默认错误码 | 50 并发穿透压测：**500 报错率 100% → 0%**，**QPS 6,305.3 → 22,508.9/s（3.57×）**，**P99 23.0 → 4.0 ms（-82.6%）**，DB 回源 **188,849 → 1 次** | [BookInfoCacheManager](src/main/java/io/github/xxyopen/novel/manager/cache/BookInfoCacheManager.java) · [LockAspect](src/main/java/io/github/xxyopen/novel/core/aspect/LockAspect.java) | [复盘 09-10](doc/notes/day09-10-two-level-cache-and-lock.md) |
| **3. RabbitMQ 可靠投递与 ES 消费幂等** | 缺投递确认、自动 ACK 易丢消息、无死信队列兜底、无消费幂等与防乱序、空章节时间 NPE 毒丸循环 | 事务后投递 + Confirm/Returns 回调（先判 `returned`）+ Redis ZSet 指数退避补偿池 + 手动 ACK + DLX/DLQ 死信兜底与点对点重放 + 两态幂等（`PROCESSING`/`DONE`）+ 单调版本号防乱序 | **16 项 MQ/幂等/DLQ 核心单测全绿**；补齐 `/actuator/mqCompensate` 运维端点并修复 `write-numbers-as-strings` 隔离 | [AmqpConfig](src/main/java/io/github/xxyopen/novel/core/config/AmqpConfig.java) · [RabbitQueueListener](src/main/java/io/github/xxyopen/novel/core/listener/RabbitQueueListener.java) · [BookEsSyncIdempotencyManager](src/main/java/io/github/xxyopen/novel/manager/mq/BookEsSyncIdempotencyManager.java) | [复盘 11-12](doc/notes/day11-12-mq-reliability-and-es-idempotency.md) |
| **4. Spring AI SSE 流式写作闭环** | 同步 `.call()` 易超时、缺少防刷管控、续写无前文上下文；全局 Jackson 配置导致流式 `WebClient` 报 400 | `ChatClient.stream()` + `SseEmitter` + 独立干净 `WebClient.Builder`（`JdkClientHttpConnector`）；单段 Redis Lua 滑动窗口限流（10 次/60s）与日额度（50 次/日）+ 首字前退额；Logbook 放行与 `AsyncHandlerInterceptor` 异步 `ThreadLocal` 清理 | **14 项 AI/额度单测全绿**；真实大模型 API 端到端联调 **TTFT 1,797 ms**（支持中断即时停费） | [AiConfig](src/main/java/io/github/xxyopen/novel/core/config/AiConfig.java) · [AiQuotaManager](src/main/java/io/github/xxyopen/novel/manager/redis/AiQuotaManager.java) · [AuthorAiServiceImpl](src/main/java/io/github/xxyopen/novel/service/impl/AuthorAiServiceImpl.java) | [复盘 13-14](doc/notes/day13-14-spring-ai-sse-and-vue3.md) |
| **5. 阅读进度闭环、慢 SQL 与虚拟线程诊断** | 缺少书架/阅读进度异步写合并；高频查询全表扫描与回表；盲开虚拟线程在高并发 JDBC 场景性能倒挂 | Redis 双 Hash 写合并 + Read-Your-Writes 融合读 + 批量 Upsert；10 万行测试库落地 8 个联合/覆盖索引并裁剪 `SELECT` 列；400 并发下用 Arthas 与 `-Djdk.tracePinnedThreads=short` 定位 Pinning | 多条件筛选 **9.78 → 0.91 ms（10.7×）**，评论分页 **18.60 → 0.03 ms（613×）**；实锤 MySQL 驱动 8.3 `synchronized` 致载体线程 Pinning（OS 线程 **-52.4%**） | [UserReadHistoryManager](src/main/java/io/github/xxyopen/novel/manager/redis/UserReadHistoryManager.java) · [索引脚本](doc/sql/day15-16-index-optimization.sql) | [复盘 15-16](doc/notes/day15-16-bookshelf-sql-and-virtual-threads.md) |

---

## 二、系统整体架构

```mermaid
flowchart TB
    Client["Web 门户 / 作家后台 (Vue 3 + Fetch SSE)<br/>流式打字机 | 书架阅读进度 | 实时点击热榜"]

    subgraph Gateway["接入与安全防线 (Filter + Spring MVC Interceptor)"]
        F1["XssFilter + GlobalJsonDeserializer<br/>双层 XSS 转义 (Query/Form + JSON Body)"]
        F2["FlowLimitInterceptor (order=0)<br/>Sentinel 全局匀速排队 + 单 IP 热点防刷 (ASYNC 放行)"]
        F3["AuthInterceptor (AsyncHandlerInterceptor) / TokenParseInterceptor<br/>策略模式多端强鉴权 + 付费章弱解析 + ThreadLocal 异步清理"]
    end

    subgraph App["核心业务与通用能力层 (Java 21 + Spring Boot 3.3)"]
        API["Controller 层: Front / Author / AuthorAI (SSE) / Actuator"]
        SVC["Service 层: Book / User / Author / Search / AI 写作"]
        AOP["AOP 横切: @Lock (Redisson) | @ValidateSortOrder (防 SQL 注入)"]
        MGR["Manager 层: 二级缓存 | MQ 事务同步投递 | 模板方法消息发送"]
    end

    subgraph Cache["缓存与高并发计数层"]
        L1["L1: Caffeine 本地缓存 (正常 5m / 空哨兵 60s)"]
        L2["L2: Redis 7 (JSON 抖动 TTL + Pub/Sub 集群广播<br/>+ Hash/ZSet 写合并 & 热榜 + Lua 限流额度)"]
    end

    subgraph Async["异步解耦与任务调度"]
        MQ["RabbitMQ (FanoutExchange + Confirm/Returns + 手动 ACK + DLX/DLQ)"]
        JOB["XXL-JOB / SmartLifecycle (游标全量对账 + 定时/停机刷盘)"]
    end

    subgraph Storage["持久化与检索层"]
        ES["Elasticsearch 8 (ik_smart 分词 + 权重高亮)"]
        DB["MySQL 8 + ShardingSphere-JDBC<br/>核心表联合覆盖索引 + book_content0..9 水平分表"]
        LLM["大模型网关 (Spring AI OpenAI 兼容 / 干净 WebClient)"]
    end

    Client --> F1 --> F2 --> F3 --> API --> SVC --> MGR
    SVC -.-> AOP
    MGR --> L1
    MGR --> L2
    MGR -->|afterCommit 增量投递| MQ --> ES
    JOB -->|游标分页兜底| DB
    JOB -->|Bulk 写入| ES
    JOB -->|批量回写| L2
    JOB --> DB
    SVC -->|全文检索| ES
    SVC -->|读写核心表 / 分表| DB
    API -->|SSE 流式调用| LLM
```

---

## 三、压测与性能诊断实证

> **压测口径说明**：所有压测均采用 **JMeter Non-GUI 模式**执行，统一通过环境变量 `FLOW_LIMIT_ENABLED=false` 排除限流干扰，并挂载业务响应码断言（`"code":"00000"` 或 `"code":"A2002"`），保证优化前后严格同脚本、同环境对比。  
> 可复现压测脚本：[novel-baseline.jmx](doc/benchmarks/novel-baseline.jmx) ｜ [novel-day15-virtual-threads.jmx](doc/benchmarks/novel-day15-virtual-threads.jmx) ｜ 索引优化脚本：[day15-16-index-optimization.sql](doc/sql/day15-16-index-optimization.sql)

### 1. 点击量高并发写合并（100 线程 × 60s）

![点击量高并发写合并 JMeter 压测对比](doc/benchmarks/charts/visit-count-benchmark.svg)

### 2. 非法 ID 缓存穿透防御（50 线程 × 30s）

![非法 ID 缓存穿透防御 JMeter 压测对比](doc/benchmarks/charts/cache-penetration-benchmark.svg)

### 3. 10 万行测试库慢 SQL 索引优化（`EXPLAIN ANALYZE`）

![10 万行测试库慢 SQL 联合覆盖索引优化对比](doc/benchmarks/charts/sql-explain-analyze.svg)

### 4. Java 21 虚拟线程 vs 平台线程压测与 Arthas Pinning 诊断

![Java 21 虚拟线程 vs 平台线程压测与 Arthas Pinning 诊断](doc/benchmarks/charts/virtual-threads-diagnosis.svg)

JVM 参数 `-Djdk.tracePinnedThreads=short` 捕获的真实栈帧节选（共 6 处 `reason:MONITOR`）：

```text
VirtualThread[#158,tomcat-handler-0]/runnable@ForkJoinPool-1-worker-1 reason:MONITOR
    com.mysql.cj.protocol.ReadAheadInputStream.read(ReadAheadInputStream.java:180) <== monitors:1
    com.mysql.cj.jdbc.ClientPreparedStatement.executeInternal(ClientPreparedStatement.java:889) <== monitors:1
    com.mysql.cj.jdbc.ClientPreparedStatement.execute(ClientPreparedStatement.java:354) <== monitors:1
    org.springframework.web.filter.DelegatingFilterProxy.doFilter(DelegatingFilterProxy.java:268) <== monitors:1
```

---

## 四、单元测试覆盖矩阵（81 / 81 Passing）

一键运行全量单元测试（无需启动外部 MySQL / Redis / RabbitMQ / ES）：

```bash
# Linux / macOS
./mvnw test

# Windows PowerShell
.\mvnw.cmd test
```

| 测试类 | 用例数 | 核心验证场景 |
| :--- | :---: | :--- |
| [BookVisitCountManagerTest](src/test/java/io/github/xxyopen/novel/manager/redis/BookVisitCountManagerTest.java) | 9 | Lua 写合并、原子 `RENAME` 快照、主键升序批量更新、DB 异常增量归还、冷启动防击穿与 Redis 降级 |
| [RabbitQueueListenerTest](src/test/java/io/github/xxyopen/novel/core/listener/RabbitQueueListenerTest.java) | 9 | 手动 ACK、两态幂等（`PROCESSING`/`DONE`）、单调版本号防乱序、本地退避重试耗尽转 DLQ、删除书籍清理 ES |
| [AuthorAiServiceImplTest](src/test/java/io/github/xxyopen/novel/service/impl/AuthorAiServiceImplTest.java) | 8 | SSE 流式生命周期、TTFT 统计、防 IDOR 越权校验、HTML 清洗上下文拼装、首字前异常退额与断流取消订阅 |
| [CommonExceptionHandlerTest](src/test/java/io/github/xxyopen/novel/core/common/exception/CommonExceptionHandlerTest.java) | 7 | `Accept` 内容协商、`text/event-stream` 错误帧兜底、`application/json;q=0` 与常规 JSON 异常响应 |
| [UserReadHistoryManagerTest](src/test/java/io/github/xxyopen/novel/manager/redis/UserReadHistoryManagerTest.java) | 7 | 双 Hash 写合并、时间戳防倒退、批量 Upsert 与失败按版本条件归还、删后防复活 |
| [UserServiceImplTest](src/test/java/io/github/xxyopen/novel/service/impl/UserServiceImplTest.java) | 7 | 书架与阅读历史 Read-Your-Writes 融合读、批量查询消除 N+1、删除同步清理 Redis |
| [BookInfoCacheManagerTest](src/test/java/io/github/xxyopen/novel/manager/cache/BookInfoCacheManagerTest.java) | 6 | 二级缓存读写穿透、空哨兵 60s 差异化 TTL、Redisson Double-Check、事务后 `Pub/Sub` 淘汰与 Redis 降级 |
| [AiQuotaManagerTest](src/test/java/io/github/xxyopen/novel/manager/redis/AiQuotaManagerTest.java) | 6 | 单段 Lua 滑动窗口限流、自然日额度扣减、Fail-Closed 异常拒绝与安全退额 |
| [AmqpMsgManagerTest](src/test/java/io/github/xxyopen/novel/manager/mq/AmqpMsgManagerTest.java) | 5 | 事务 `afterCommit` 投递、`PERSISTENT` 与 `CorrelationData`、严格单调 `eventTimestamp`、补偿池重发标记 |
| [LockAspectTest](src/test/java/io/github/xxyopen/novel/core/aspect/LockAspectTest.java) | 4 | `@Order` 高优先级、线程归属安全解锁、默认失败码修正与无 `@Key` 参数拼接修复 |
| [SortWhitelistUtilTest](src/test/java/io/github/xxyopen/novel/core/common/util/SortWhitelistUtilTest.java) | 4 | 动态 `ORDER BY` 排序列与方向白名单校验（防 SQL 注入） |
| [FlushTaskShutdownLifecycleTest](src/test/java/io/github/xxyopen/novel/core/task/FlushTaskShutdownLifecycleTest.java) | 3 | `SmartLifecycle` 停机阶段早于 Tomcat/Redisson/DataSource 执行兜底刷盘与重复 `stop()` 幂等 |
| [MqCompensateEndpointTest](src/test/java/io/github/xxyopen/novel/core/endpoint/MqCompensateEndpointTest.java) | 2 | `mqCompensate` 端点 ID 合规性、补偿统计与 DLQ/发布重试触发 |
| [BookEsDlqReplayManagerTest](src/test/java/io/github/xxyopen/novel/manager/mq/BookEsDlqReplayManagerTest.java) | 2 | 死信队列点对点重放（不走 `FanoutExchange`）与异常 `basicNack` 回队保底 |
| [BookServiceImplTest](src/test/java/io/github/xxyopen/novel/service/impl/BookServiceImplTest.java) | 2 | 章节详情与书籍查询空值防御（返回规范业务码 `A2002`） |
| **合计** | **81** | **0 Failures / 0 Errors / 0 Skipped（`mvn test` 实测通过）** |

---

## 五、技术复盘与架构文档导航

| 编号 | 文档 | 核心内容 |
| :---: | :--- | :--- |
| 02 | [核心表设计与 HTTP 请求全链路源码剖析](doc/notes/day02-architecture-and-request-flow.md) | 垂直拆表与索引体检、Filter/Interceptor 洋葱链路、策略模式鉴权与 `ThreadLocal` 隐患 |
| 03 | [多级缓存、分布式锁与设计模式源码剖析](doc/notes/day03-cache-lock-and-design-patterns.md) | Caffeine/Redis 选型、`setTransactionAware`、Redisson Watchdog 与 5 大设计模式清单 |
| 04 | [MQ 异步解耦、ES 全文检索与 XXL-JOB 游标同步](doc/notes/day04-mq-es-and-xxljob-sync.md) | `afterCommit` 事务同步、`FanoutExchange` 解耦、ES `filter` vs `must` 与游标分页 |
| 05 | [ShardingSphere-JDBC 水平分表与系统整体架构](doc/notes/day05-shardingsphere-and-architecture.md) | 透明代理原理、`chapter_id % 10` 路由体检、平滑扩容与雪花算法时钟回拨 |
| 06 | [基准压测基线（Baseline）与核心瓶颈诊断](doc/notes/day06-baseline-benchmark-and-week1-review.md) | JMeter Non-GUI 规范、5 组 Baseline 数据、`TIME_WAIT` 尾延迟与小表内存对比分析 |
| 07-08 | [点击量高并发写优化与实时热榜](doc/notes/day07-08-visit-count-high-concurrency.md) | Redis Hash/ZSet + Lua 原子换名快照、升序 `CASE WHEN` 防死锁、10.96× 压测战绩 |
| 09-10 | [Caffeine + Redis 二级缓存与分布式锁加固](doc/notes/day09-10-two-level-cache-and-lock.md) | 差异化 TTL 空哨兵、`Pub/Sub` 集群广播、`LockAspect` 修复与穿透压测对比 |
| 11-12 | [RabbitMQ 可靠投递、死信兜底与 ES 消费幂等](doc/notes/day11-12-mq-reliability-and-es-idempotency.md) | Confirm/Returns 顺序排雷、退避补偿池、两态幂等、单调版本号与 `406` 演进避坑 |
| 13-14 | [Spring AI SSE 流式写作与 Vue 3 全栈闭环](doc/notes/day13-14-spring-ai-sse-and-vue3.md) | 干净 `WebClient.Builder` 隔离、异步拦截器排雷、Lua 限流/退额与 `fetch` 流式解包 |
| 15-16 | [书架/阅读进度闭环、慢 SQL 索引优化与虚拟线程诊断](doc/notes/day15-16-bookshelf-sql-and-virtual-threads.md) | Read-Your-Writes 融合读、10 万行 `EXPLAIN ANALYZE` 实测与 Arthas Pinning 根因定位 |

---

## 六、本地快速启动（已脱敏）

1. **准备环境变量**（`.env` 已被 `.gitignore` 忽略，切勿提交真实密钥）：
   ```powershell
   Copy-Item .env.example .env
   ```
   按需填写 `DB_HOST`、`DB_PASSWORD`、`REDIS_HOST`、`REDIS_PASSWORD` 及 `AI_API_KEY`；仅跑基础链路时可保持 `ES_ENABLED` / `AMQP_ENABLED` / `XXL_JOB_ENABLED` / `SHARDINGSPHERE_ENABLED` 为 `false`。

2. **按需一键拉起中间件**（RabbitMQ + Elasticsearch IK + XXL-JOB Admin，详见 [docker/README.md](docker/README.md)）：
   ```powershell
   docker compose --env-file .env -f docker/docker-compose.yml up -d --build
   ```

3. **运行测试与启动应用**：
   ```powershell
   .\mvnw.cmd test
   .\mvnw.cmd spring-boot:run
   ```

---

## 七、致谢（Upstream Credits）

本项目基础业务骨架与学习版架构源自开源项目 **[`201206030/novel`](https://github.com/201206030/novel)**（Apache/MIT 生态学习型小说平台，原作者 [`xxyopen`](https://github.com/201206030)）。  
在此基础上，本仓库独立完成了高并发计数写合并、二级缓存与锁加固、MQ 可靠投递与 ES 消费幂等、Spring AI SSE 流式改造、阅读进度融合读、慢 SQL 联合/覆盖索引调优、Java 21 虚拟线程压测诊断、81 项自动化单元测试与全套工程复盘文档。
