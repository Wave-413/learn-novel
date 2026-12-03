# Novel 项目复盘 11-12：RabbitMQ 可靠投递、死信兜底与 ES 消费幂等

> **主题定位**：消息队列全链路可靠性与搜索同步幂等治理  
> **涵盖范围**：Confirm/Returns 回调、Redis 退避补偿池、DLX/DLQ 死信拓扑、手动 ACK、两态消费幂等、单调版本号防乱序与 DLQ 点对点重放  
> **核心源码**：[AmqpConfig.java](../../src/main/java/io/github/xxyopen/novel/core/config/AmqpConfig.java)、[AmqpMsgManager.java](../../src/main/java/io/github/xxyopen/novel/manager/mq/AmqpMsgManager.java)、[BookChangeMsgDto.java](../../src/main/java/io/github/xxyopen/novel/dto/mq/BookChangeMsgDto.java)、[BookChangeCorrelationData.java](../../src/main/java/io/github/xxyopen/novel/manager/mq/BookChangeCorrelationData.java)、[MqReliableCompensateManager.java](../../src/main/java/io/github/xxyopen/novel/manager/mq/MqReliableCompensateManager.java)、[BookEsSyncIdempotencyManager.java](../../src/main/java/io/github/xxyopen/novel/manager/mq/BookEsSyncIdempotencyManager.java)、[RabbitQueueListener.java](../../src/main/java/io/github/xxyopen/novel/core/listener/RabbitQueueListener.java)、[BookEsDlqReplayManager.java](../../src/main/java/io/github/xxyopen/novel/manager/mq/BookEsDlqReplayManager.java)、[MqPublishCompensateTask.java](../../src/main/java/io/github/xxyopen/novel/core/task/MqPublishCompensateTask.java)、[BookEsDlqReplayTask.java](../../src/main/java/io/github/xxyopen/novel/core/task/BookEsDlqReplayTask.java)、[MqCompensateEndpoint.java](../../src/main/java/io/github/xxyopen/novel/core/endpoint/MqCompensateEndpoint.java)

---

## 一、MQ 全链路可靠性架构（4 道防线全景图）

```mermaid
flowchart TD
    Biz["写业务 (@Transactional): 发新章/改章/删章"] --> Commit["TransactionSynchronization.afterCommit()"]
    Commit --> Msg["构造 BookChangeMsgDto<br/>UUID + 单调递增 eventTimestamp + PERSISTENT"]
    Msg --> Send["RabbitTemplate.convertAndSend<br/>mandatory=true + BookChangeCorrelationData"]

    Send -->|Broker NACK / 路由失败 Return / 发送异常| FailPool["防线1: Redis Hash 补偿池 + ZSet 指数退避<br/>(30s->60s->120s->240s->480s, 上限5次)"]
    FailPool -->|定时扫描 MqPublishCompensateTask| Resend["resendBookChangeMsg (compensate=true)"]
    Resend -->|Confirm ack=true 且未 Return| CleanPool["清理补偿池闭环"]
    FailPool -->|超 5 次| DeadPool["转入 mq:publishDeadPool 人工告警池"]

    Send -->|正常投递| Ex["防线2: 持久化 EXCHANGE-BOOK-CHANGE (Fanout)"]
    Ex --> Q["持久化 QUEUE-ES-BOOK-UPDATE<br/>绑定 DLX: EXCHANGE-BOOK-CHANGE-DLX"]

    Q -->|"手动 ACK + prefetch=10"| Idem{"防线3: BookEsSyncIdempotencyManager<br/>SET NX EX 60s (PROCESSING) + 版本高水位校验"}
    Idem -->|DUPLICATE_DONE 重复消息| Ack1["直接 basicAck 跳过 (幂等)"]
    Idem -->|STALE_VERSION 乱序旧消息| Ack2["释放占位 + basicAck 丢弃 (防旧覆盖新)"]
    Idem -->|PROCEED 放行| Sync["查 MySQL -> 写 ES (bookId 已删则删除 ES 文档)"]

    Sync -->|成功| Done["标 DONE(24h) + Lua 原子推进版本号 -> basicAck"]
    Sync -->|失败| Retry["本地退避重试 (1s, 2s; 最多 3 次)"]
    Retry -->|第2/3次成功| Done
    Retry -->|3次耗尽| Release["Lua 仅删 PROCESSING 占位 + basicNack(requeue=false)"]
    Release --> DLQ["防线4: 持久化死信队列 QUEUE-ES-BOOK-UPDATE-DLQ<br/>(不挂自动监听, 保留故障现场)"]

    DLQ -->|"ES 恢复后: POST /actuator/mqCompensate 或 XXL-JOB"| Replay["BookEsDlqReplayManager.basicGet -> basicPublish 点对点重投回原队列"]
    Replay --> Q
    Job["终极对账兜底: BookToEsTask (id > maxId LIMIT 30)"] -.-> Sync
```

纯文本兼容流程图：

```text
[防线 1：生产者不丢]
@Transactional COMMIT ─▶ afterCommit() ─▶ BookChangeMsgDto(UUID + 单调 eventTimestamp)
   ├─ RabbitTemplate (PERSISTENT + mandatory=true + CorrelationData)
   ├─ Confirm NACK / Returns / Exception ─▶ Redis Hash+ZSet 补偿池 (30s..480s 指数退避)
   └─ 定时重发 (compensate=true) ─▶ Confirm ACK 后清池；超 5 次入 mq:publishDeadPool 告警

[防线 2：Broker 持久化与死信拓扑]
EXCHANGE-BOOK-CHANGE (Durable Fanout)
   └─▶ QUEUE-ES-BOOK-UPDATE (Durable, DLX=EXCHANGE-BOOK-CHANGE-DLX, rk=book.es.update.dlq)
         └─(basicNack requeue=false)─▶ QUEUE-ES-BOOK-UPDATE-DLQ (Durable)

[防线 3：消费者不丢、不重、不乱序]
manual ACK (prefetch=10) ─▶ SET NX EX 60s(PROCESSING) + 版本号高水位校验
   ├─ DUPLICATE_DONE ────▶ basicAck 跳过
   ├─ STALE_VERSION ─────▶ 删 PROCESSING + basicAck 丢弃
   ├─ PROCEED ─▶ 查 MySQL ─▶ 写/删 ES ─▶ DONE(24h) + Lua 推进版本号 ─▶ basicAck
   └─ 异常 ─▶ 本地退避重试 3 次 ─▶ 仍失败则 Lua 条件删 PROCESSING + basicNack(false,false) ─▶ DLQ

[防线 4：DLQ 精准重放 + 游标对账]
ES 恢复 ─▶ /actuator/mqCompensate 或 replayEsBookDlqJobHandler
   └─ basicGet(DLQ) ─▶ basicPublish("", QUEUE-ES-BOOK-UPDATE) 点对点重投 ─▶ basicAck(DLQ)
```

---

## 二、核心源码逐行精讲（6 大工程设计与排雷细节）

### 1. 生产者三层防丢 + `compensate` 标记零首投 Redis 负载
- 源码：[AmqpMsgManager.java](../../src/main/java/io/github/xxyopen/novel/manager/mq/AmqpMsgManager.java#L55-L128)、[AmqpConfig.java](../../src/main/java/io/github/xxyopen/novel/core/config/AmqpConfig.java#L109-L157)、[BookChangeCorrelationData.java](../../src/main/java/io/github/xxyopen/novel/manager/mq/BookChangeCorrelationData.java)
- **三层机制协同**：
  1. `afterCommit()`：避免事务回滚发出幽灵消息，也避免消费者过快读取到事务提交前的 MVCC 旧快照；
  2. `MessageDeliveryMode.PERSISTENT` + `mandatory=true`：消息投递属性持久化，且当交换机无法路由到任何队列时强制触发 `ReturnsCallback` 而不是静默丢弃；
  3. **Confirm 与 Returns 的回调顺序排雷**：消息到达 Exchange 但找不到匹配队列时，RabbitMQ 会**先触发 `ReturnsCallback`，再触发 `ConfirmCallback(ack=true)`**，并且 Spring AMQP 会把退回信息挂在 `correlationData.getReturned()` 上。因此在 `ConfirmCallback`（[AmqpConfig.java#L121-L131](../../src/main/java/io/github/xxyopen/novel/core/config/AmqpConfig.java#L121-L131)）里**必须先判断 `correlationData.getReturned() != null`**，防止把路由失败误判成投递成功。
- **`isCompensate()` 性能优化**：正常首投时 `compensate = false`，Confirm 成功（`ack=true && returned==null`）直接 `return`，**不产生任何 Redis `HDEL`/`ZREM` 开销**；只有从补偿池捞出重发（`resendBookChangeMsg`）时才设 `compensate = true`，在 Confirm 成功后清理补偿池。

### 2. Redis 退避补偿池 vs MySQL 本地消息表选型
- 源码：[MqReliableCompensateManager.java](../../src/main/java/io/github/xxyopen/novel/manager/mq/MqReliableCompensateManager.java#L69-L254)、[MqPublishCompensateTask.java](../../src/main/java/io/github/xxyopen/novel/core/task/MqPublishCompensateTask.java)
- **结构设计**：
  - `mq:publishFailPool`（Redis Hash）：`field = messageId`，存序列化后的 `FailedPublishRecord`（原始消息、失败原因、重试次数、首次失败时间、下次重试时间）；
  - `mq:publishFailRetryZSet`（Redis ZSet）：`score = nextRetryTime`，按 `30s * 2^retryCount`（上限 `480s`）指数退避调度；
  - `prepareForRetry()`（[MqReliableCompensateManager.java#L171-L198](../../src/main/java/io/github/xxyopen/novel/manager/mq/MqReliableCompensateManager.java#L171-L198)）在发消息前先推进 `retryCount + 1` 并延后 `nextRetryTime`，避免多实例或相邻扫描周期重复捞取；达到 `maxRetry=5` 自动转入 `mq:publishDeadPool` 打印 `ERROR` 告警日志，等待人工或运维端点介入。
- **架构权衡**：
  - **为什么选 Redis 补偿池而不是立刻上 MySQL 本地消息表？** 本项目已有 `BookToEsTask`（XXL-JOB 游标全量对账兜底），ES 搜索允许秒级最终一致；引入本地消息表会给每次发章节的写事务额外增加 1 次 `INSERT` + 1 次 `UPDATE`，在高并发写入时放大主库负载。因此选用“异常时才写 Redis 补偿池（正常路径 0 写放大）+ XXL-JOB 全量对账”的轻量化高性价比方案；若是支付/订单等强一致不可丢账务场景，则必须切换为**同事务落库本地消息表**（彻底堵住 `COMMIT` 后瞬间 `kill -9` 的微秒级窗口）。

### 3. 独立 JSON 转换器、无环 Bean 装配与存量队列 `406` 避坑
- 源码：[AmqpConfig.java](../../src/main/java/io/github/xxyopen/novel/core/config/AmqpConfig.java#L40-L157)
- **避坑 1（隔离全局 Jackson 配置）**：项目 `application.yml` 全局开启了 `spring.jackson.generator.write-numbers-as-strings: true`（为防前端 JS 丢失 Long 精度），若复用容器默认 `ObjectMapper`，发进 MQ 的 `bookId` 和 `eventTimestamp` 会变成字符串。因此 `AmqpConfig.jackson2JsonMessageConverter()` 与 `MqReliableCompensateManager` 均创建**独立 `ObjectMapper`**。
- **避坑 2（`SmartInitializingSingleton` 打破循环依赖）**：`RabbitTemplate` 在构造函数/回调装配期间如果直接注入业务层 Bean 极易形成依赖环。本方案让 `MqReliableCompensateManager` 仅依赖 `StringRedisTemplate`，再用 `SmartInitializingSingleton` + `ObjectProvider<RabbitTemplate>` 在所有单例初始化完成后统一挂载 `ConfirmCallback` 与 `ReturnsCallback`，依赖关系严格单向无环。
- **避坑 3（RabbitMQ 存量队列 `406 PRECONDITION_FAILED`）**：RabbitMQ 对已存在队列的 `arguments`（如 `x-dead-letter-exchange`）不允许直接覆盖修改。开发阶段重启前需先在管理台删掉 Day 4 遗留的无 DLX 参数旧队列 `QUEUE-ES-BOOK-UPDATE`；真实线上不停机演进时，则通过 RabbitMQ **Policy（`rabbitmqctl set_policy`）动态下发 `dead-letter-exchange`**，或新建 `v2` 队列灰度切换消费后下线旧队列。

### 4. 为什么手写受控本地退避重试 + 手动 ACK，而不在 `manual` 模式下混用 Spring Retry？
- 源码：[RabbitQueueListener.java](../../src/main/java/io/github/xxyopen/novel/core/listener/RabbitQueueListener.java#L63-L156)、[application.yml](../../src/main/resources/application.yml#L112-L116)
- **经典大坑**：如果配置了 `acknowledge-mode: manual`，同时又开启 `spring.rabbitmq.listener.simple.retry.enabled=true`，当重试耗尽后，Spring Retry 默认的 `RejectAndDontRequeueRecoverer` 会抛出 `AmqpRejectAndDontRequeueException`；但在 `manual` 模式下监听容器**不会自动替你调用 `channel.basicNack`**，结果消息停留在 `Unacked` 状态卡死通道并占用 `prefetch` 配额！
- **本项目解法**：关闭容器级自动重试，在 `updateEsBook()` 内部执行受控本地重试（默认 3 次，线性退避 `1s`、`2s`），并保证**每一条代码分支都精确执行一次 `channel.basicAck` 或 `channel.basicNack(deliveryTag, false, false)`**，彻底消除 `Unacked` 幽灵积压与无限重投死循环。

### 5. 两态消费幂等 + 单调版本号防乱序 + Redis 故障降级
- 源码：[BookEsSyncIdempotencyManager.java](../../src/main/java/io/github/xxyopen/novel/manager/mq/BookEsSyncIdempotencyManager.java#L36-L148)、[AmqpMsgManager.java](../../src/main/java/io/github/xxyopen/novel/manager/mq/AmqpMsgManager.java#L125-L128)
- **为什么要区分 `PROCESSING`（60s）与 `DONE`（24h）两个状态？**
  - 若消费前直接写成 24h `DONE` 防重，当 ES 刚好宕机导致本次同步失败进入 DLQ 后，ES 恢复再重放该消息时会被自己的 `DONE` 拦截丢弃！
  - 因此 `tryAcquire()` 先用 `SET NX EX 60s` 抢占 `PROCESSING` 临时锁；成功同步 ES 后才覆写为 `DONE`（24h）；如果本地 3 次重试耗尽需要 `basicNack` 转 DLQ，必须执行 `RELEASE_PROCESSING_SCRIPT` Lua 脚本——**仅当值仍为 `PROCESSING` 时删除**（绝不误删并发线程已提交的 `DONE`），确保消息进入 DLQ 后仍可正常重放。
- **如何防止并发修改章节导致乱序覆盖 ES？**
  - 生产者通过 `AtomicLong.accumulateAndGet(System.currentTimeMillis(), (prev, now) -> now > prev ? now : prev + 1)` 生成**严格单调递增**的 `eventTimestamp`（解决同一毫秒内连续发章/改章时间戳碰撞问题）；
  - 消费者在 `tryAcquire()` 拒绝比 `mq:es:version:{bookId}` 更早的旧消息（直接 `basicAck` 丢弃），并在 `markSuccess()` 中用 `UPDATE_VERSION_SCRIPT` Lua 脚本**原子推进高水位版本号**。
- **Redis 宕机降级**：捕获 `DataAccessException` 自动降级返回 `PROCEED`，依靠 `esClient.index(id=bookId)` 的文档覆盖幂等性保底，不让 Redis 抖动阻断核心搜索同步。

### 6. DLQ 点对点精准重放 + 2 处关联 Bug 修复 + 16 项单测验证
- 源码：[BookEsDlqReplayManager.java](../../src/main/java/io/github/xxyopen/novel/manager/mq/BookEsDlqReplayManager.java#L38-L85)、[MqCompensateEndpoint.java](../../src/main/java/io/github/xxyopen/novel/core/endpoint/MqCompensateEndpoint.java)、[EsBookDto.java](../../src/main/java/io/github/xxyopen/novel/dto/es/EsBookDto.java#L125-L127)、[BookServiceImpl.java](../../src/main/java/io/github/xxyopen/novel/service/impl/BookServiceImpl.java#L411-L416)
- **为什么 DLQ 不挂 `@RabbitListener` 自动消费，而用手动/XXL-JOB 重放？**
  - 若 ES 处于持续宕机状态，给 DLQ 挂自动消费只会引发高速空转死循环，瞬间打爆日志和 CPU。让 DLQ 静默保留故障现场，待确认 ES 恢复后通过 `POST /actuator/mqCompensate?action=dlq`（受 `ENDPOINT_ADMIN` Basic Auth 保护）或 XXL-JOB `replayEsBookDlqJobHandler` 批量重放；重放时使用默认交换机点对点投递 `channel.basicPublish("", QUEUE_ES_UPDATE, ...)`，不经过 `FanoutExchange` 广播，避免误触发同交换机下的其他下游队列重复消费；若重放途中异常则 `basicNack(tag, false, true)` 放回 DLQ 绝不丢消息。
- **关联 Bug 修复**：
  1. [EsBookDto.java#L125-L127](../../src/main/java/io/github/xxyopen/novel/dto/es/EsBookDto.java#L125-L127)：为 `lastChapterUpdateTime` 补充判空，消灭新书未发章节同步 ES 时的 NPE 毒丸死循环；
  2. [BookServiceImpl.java#L411](../../src/main/java/io/github/xxyopen/novel/service/impl/BookServiceImpl.java#L411)：修正保存章节时误写 `newBookChapter.setUpdateTime(...)` 为 `newBookInfo.setUpdateTime(...)`，并在保存/删除/更新章节 3 处传入明确事件类型；
  3. 同步增强消费者对 `bookInfo == null` 的处理：MySQL 已物理删除书籍时自动调用 `esClient.delete(...)` 清理 ES 文档。
- **测试覆盖**：新增 [AmqpMsgManagerTest.java](../../src/test/java/io/github/xxyopen/novel/manager/mq/AmqpMsgManagerTest.java)（5 项）、[RabbitQueueListenerTest.java](../../src/test/java/io/github/xxyopen/novel/core/listener/RabbitQueueListenerTest.java)（9 项）、[BookEsDlqReplayManagerTest.java](../../src/test/java/io/github/xxyopen/novel/manager/mq/BookEsDlqReplayManagerTest.java)（2 项），`.\mvnw.cmd test` **39/39 全部通过**（本阶段累计，当前全仓库 81/81 通过）。

---

## 三、关键设计权衡与边界问题复盘

1. **Q：RabbitMQ 全链路（生产 → Broker → 消费）怎么保证消息不丢失、不重复消费、不乱序？**
   - **A**：① **不丢失**：生产端 `afterCommit()` 事务后投递 + `PERSISTENT` 持久化 + `mandatory=true` + `ConfirmCallback`/`ReturnsCallback` 失败进 Redis 退避补偿池；Broker 端交换机、业务队列与 DLQ 全部持久化；消费端关闭自动 ACK 改为 `manual` 手动 ACK，本地重试 3 次耗尽转入 DLQ，配合 XXL-JOB `BookToEsTask` 游标全量对账；② **不重复**：`BookChangeMsgDto` 携带 UUID `messageId`，消费端通过 Redis `SET NX EX` 两态（`PROCESSING`/`DONE`）拦截重复投递，同时 `esClient.index(id=bookId)` 自身也天然幂等；③ **不乱序**：发送端 `AtomicLong` 生成单调递增 `eventTimestamp`，消费端在更新前先比对、成功后用 Lua 原子推进高水位版本号，旧消息直接 ACK 丢弃。
2. **Q：`ConfirmCallback` 和 `ReturnsCallback` 触发时机与先后顺序是什么？只配 `publisher-returns: true` 为什么有时收不到回调？**
   - **A**：`ConfirmCallback` 确认消息是否成功到达 **Exchange**（成功 `ack=true`，未到如交换机不存在或宕机 `ack=false`）；`ReturnsCallback` 仅在消息到达 Exchange 后**无法路由到任何 Queue** 时触发。RabbitMQ 会**先回调 `ReturnsCallback` 再回调 `ConfirmCallback(ack=true)`**，所以 `ConfirmCallback` 里必须判断 `correlationData.getReturned() != null` 才不会把路由失败误判成成功。另外必须同时开启 `spring.rabbitmq.template.mandatory=true`，否则 Broker 默认直接丢弃不可路由消息而不会退回。
3. **Q：为什么开启 `acknowledge-mode: manual` 时不要直接套用 Spring Retry 默认 `RejectAndDontRequeueRecoverer`？**
   - **A**：因为 `manual` 模式下，Spring Retry 耗尽次数抛出 `AmqpRejectAndDontRequeueException` 后，监听容器认为 ACK 归业务代码管，不会代为发送 `basicNack`，导致消息滞留在 `Unacked` 状态，耗尽 `prefetch` 配额甚至重启后重复投递。本项目关闭容器级 retry，在监听器内完成受控退避重试并确保所有分支严格执行一次 `basicAck` 或 `basicNack(tag, false, false)` 路由至 DLQ。
4. **Q：如果消费前把 `messageId` 写进 Redis 24h 防重，中途 ES 挂了进 DLQ，恢复后重放是不是会被自己拦死？怎么解决？**
   - **A**：会！所以不能一上来就写死 `DONE`。本项目把幂等 Key 拆为 `PROCESSING`（60s 短 TTL）与 `DONE`（24h 长 TTL）两态：重试耗尽转 DLQ 前调用 Lua 脚本**仅当值为 `PROCESSING` 时删除**（绝不误删 `DONE`）。这样 ES 恢复重放 DLQ 时，该 `messageId` 可以重新抢占锁并完成同步。
5. **Q：你们线上给存量队列加 `x-dead-letter-exchange` 踩过什么坑？Redis 补偿池和 MySQL 本地消息表怎么选型？**
   - **A**：① RabbitMQ 不允许变更已存在队列的死信参数，否则启动报 `406 PRECONDITION_FAILED`：开发环境先删旧队列重建，生产环境优先用 RabbitMQ Policy 动态绑定 DLX 或建新队列灰度切流；② 本业务属于“允许秒级最终一致的搜索同步且已有 XXL-JOB 全量对账”，选用“失败才写 Redis 补偿池”避免给每次写章节事务多加一次 DB `INSERT/UPDATE` 放大主库压力；如果是交易/资金等强一致不可丢消息，则必须在同一本地 DB 事务中写 MySQL 本地消息表。
