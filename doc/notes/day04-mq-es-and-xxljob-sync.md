# Novel 项目复盘 04：MQ 异步解耦、ES 全文检索与 XXL-JOB 游标同步

> **主题定位**：MySQL → RabbitMQ → Elasticsearch 双写同步架构剖析  
> **涵盖范围**：`afterCommit` 事务同步、`FanoutExchange` 解耦、XXL-JOB 游标全量兜底、源码隐患诊断  
> **核心源码**：`core/config/AmqpConfig.java`、`manager/mq/AmqpMsgManager.java`、`core/listener/RabbitQueueListener.java`、`core/task/BookToEsTask.java`

---

## 一、MySQL → RabbitMQ → ES 增量 + 全量双写同步架构

源码文件：`core/config/AmqpConfig.java`、`core/constant/AmqpConsts.java`、`manager/mq/AmqpMsgManager.java`、`core/listener/RabbitQueueListener.java`、`service/impl/BookServiceImpl.java`、`service/impl/EsSearchServiceImpl.java`、`service/impl/DbSearchServiceImpl.java`、`dto/es/EsBookDto.java`、`core/task/BookToEsTask.java`、`mapper/BookInfoMapper.xml`

```mermaid
sequenceDiagram
    autonumber
    participant Author as 作家后台
    participant Service as BookServiceImpl (@Transactional)
    participant MySQL as MySQL (book_info/chapter)
    participant Sync as TransactionSynchronization
    participant MQ as RabbitMQ (FanoutExchange)
    participant Listener as RabbitQueueListener
    participant ES as Elasticsearch (book索引)
    participant Job as XXL-JOB (BookToEsTask)

    rect rgb(235, 245, 255)
        Note over Author,ES: 链路 1：实时增量同步（发新章 / 改章节 / 删章节）
        Author->>Service: saveBookChapter()
        Service->>MySQL: insert chapter/content & update book_info
        Service->>Sync: registerSynchronization(afterCommit)
        Service-->>MySQL: COMMIT 事务提交成功
        Sync->>MQ: afterCommit() -> 发送 bookId 到 EXCHANGE-BOOK-CHANGE
        MQ->>Listener: 推送至 QUEUE-ES-BOOK-UPDATE
        Listener->>MySQL: selectById(bookId) 查最新完整数据
        Listener->>ES: esClient.index(id=bookId, doc=EsBookDto)
    end

    rect rgb(245, 255, 240)
        Note over MySQL,Job: 链路 2：定时全量兜底同步（修复增量丢消息/不一致）
        Job->>MySQL: 游标分页 WHERE id > maxId AND word_count > 0 ORDER BY id ASC LIMIT 30
        MySQL-->>Job: 返回 30 条 BookInfo，推进 maxId
        Job->>ES: BulkRequest 批量写入（循环直至为空）
    end
```

纯文本兼容流程图：

```text
[链路 1：实时增量同步（新增/修改/删除章节）]
作家提交变更 ─▶ BookServiceImpl (@Transactional)
                 ├─ 1. 写 MySQL (book_chapter / book_content / book_info)
                 ├─ 2. AmqpMsgManager.sendBookChangeMsg(bookId)
                 │      └─ 注册 TransactionSynchronization.afterCommit()
                 └─ 3. COMMIT 事务提交成功
                        └─ 触发 afterCommit() ─▶ 发 bookId 到 EXCHANGE-BOOK-CHANGE
                                                └─ 路由到 QUEUE-ES-BOOK-UPDATE
                                                   └─ RabbitQueueListener 消费
                                                      ├─ 查 MySQL 最新 BookInfo
                                                      └─ esClient.index() 覆盖更新 ES 文档

[链路 2：XXL-JOB 定时全量兜底同步]
BookToEsTask.saveToEs() (JobHandler: saveToEsJobHandler)
 └─ 循环游标分页: WHERE id > maxId AND word_count > 0 ORDER BY id ASC LIMIT 30
     └─ 组装 EsBookDto ─▶ ES BulkRequest 批量写入 ─▶ 更新 maxId 直至为空
```

---

## 二、源码中的 4 个核心设计亮点

### 1. 为什么必须在 `afterCommit()` 里发 MQ？

源码位置：`AmqpMsgManager.java`（第 38-45 行）

```java
if (TransactionSynchronizationManager.isActualTransactionActive()) {
    TransactionSynchronizationManager.registerSynchronization(
        new TransactionSynchronization() {
            @Override
            public void afterCommit() {
                amqpTemplate.convertAndSend(exchange, routingKey, message);
            }
        });
    return;
}
```

- 如果直接在 `@Transactional` 方法体中调用 `convertAndSend`，会引发**两大线上事故**：
  1. **事务回滚发出假消息**：MQ 消息一发即不可撤回，若后续 SQL 或校验抛异常导致事务回滚，消费者依然会执行同步，造成数据库没有数据但 ES 里出现幽灵数据；
  2. **InnoDB MVCC 读到旧数据**：消费者消费速度极快时，可能在主事务尚未 `COMMIT` 前就收到 `bookId` 并去 MySQL 执行 `selectById(bookId)`；受默认可重复读（RR）/读已提交（RC）隔离级别限制，消费者只能读到更新前的旧快照并写进 ES，导致永久脏数据。
- **解决原理**：通过 `TransactionSynchronizationManager.isActualTransactionActive()` 感知当前活跃事务，注册 `afterCommit()` 回调，确保**数据库事务真正提交成功后**再投递 MQ。

### 2. 用 `FanoutExchange` 广播解耦未来扩展

源码位置：`AmqpConfig.java`（第 24-42 行）、`AmqpConsts.java`（第 19-29 行）

- 交换机 `EXCHANGE-BOOK-CHANGE` 采用 `FanoutExchange`（扇出模式），当前绑定了 `QUEUE-ES-BOOK-UPDATE`；`AmqpConsts` 中还预留了 `QUEUE_REDIS_UPDATE`。
- **设计价值**：遵循开闭原则，后续若新增“异步刷新 Redis 缓存”、“触发推荐系统画像更新”或“发送书架更新通知”，只需在消费端新建队列绑定到同一个交换机，**生产者（`BookServiceImpl` / `AmqpMsgManager`）零代码修改**。

### 3. `@ConditionalOnProperty` 无侵入切换搜索实现 + 权重高亮

源码位置：`DbSearchServiceImpl.java`（第 24 行）、`EsSearchServiceImpl.java`（第 38、66-69、125-131 行）、`BookInfoMapper.xml`（第 10-11 行）

- **环境开关无侵入切换**：通过 `@ConditionalOnProperty(prefix = "spring.elasticsearch", name = "enabled", havingValue = "true/false")` 让 `EsSearchServiceImpl` 与 `DbSearchServiceImpl` 互斥注册为 `SearchService` Bean，本地无 ES 环境自动降级为 DB 搜索，Controller 层无感。
- **为什么弃用 MySQL 搜索？** 看 `BookInfoMapper.xml`（第 10-11 行）：
  ```sql
  and (book_name like concat('%',#{condition.keyword},'%')
       or author_name like concat('%',#{condition.keyword},'%'))
  ```
  双百分号左模糊匹配加上 `OR` 条件，**彻底破坏 MySQL B+Tree 最左前缀索引**，退化为全表扫描；且 MySQL 既不支持中文分词，也无法按匹配度排序。
- **ES 怎么搜？** `EsSearchServiceImpl` 使用 `multiMatch` 对字段设置不同权重（`bookName^2` > `authorName^1.8` > `bookDesc^0.1`），结合 `book.http` 中配置的 `ik_smart` 中文分词倒排索引，并用 `<em style='color:red'>` 返回关键词高亮片段。

### 4. XXL-JOB 游标分页消灭深分页

源码位置：`BookToEsTask.java`（第 50-75 行）

- **痛点对比**：传统分页 `LIMIT 100000, 30` 需要让 MySQL 扫描并回表读取前 100,030 条记录，再丢弃前 10 万条，越往后越慢（$O(N)$）。
- **游标优化**：`BookToEsTask` 在内存中维护上一批最大主键 `maxId`，每次执行：
  ```sql
  WHERE id > maxId AND word_count > 0 ORDER BY id ASC LIMIT 30
  ```
  直接利用聚簇索引树二分定位到 `maxId` 位置顺序取 30 条，复杂度稳定；再通过 ES `BulkRequest` 批量写入，大幅降低网络往返（RTT）开销。

> **工程小结**：`afterCommit` 防回滚假消息与 MVCC 读旧快照；`FanoutExchange` 广播解耦多下游扩展；`@ConditionalOnProperty` 隔离 DB/ES 搜索，ES 用权重 `multiMatch` + `ik_smart` 替代破坏索引的 `LIKE '%xxx%'`；XXL-JOB 用 `id > maxId LIMIT 30` 游标分页 + `BulkRequest` 消灭深分页并兜底最终一致。

---

## 三、源码挖出的 5 个真实隐患（可靠性改造清单）

1. **MQ 全链路缺少防丢与死信兜底**
   - **生产者盲区**：未开启 `publisher-confirm-type` 和 `publisher-returns`，`afterCommit()` 发消息时若 RabbitMQ 闪断，事务已提交但消息静默丢失。
   - **消费者隐患**：`RabbitQueueListener.java`（第 37-47 行）采用默认自动 ACK，无手动 ACK、无重试上限、无死信队列（DLQ）；且消费时未判断 `bookInfo == null`（若书籍被物理删除，`bookInfo.getId()` 会直接空指针导致无限重投死循环）。
   - **改造方案**：开启 Confirm/Return 回调 + 手动 ACK + 限制本地重试次数转入 DLX/DLQ + 基于版本号/时间戳做消费幂等防乱序。

2. **ES 查询将过滤条件全塞进 `must`，白白算分且吃不到 Filter Cache**
   - `EsSearchServiceImpl.java`（第 118-169 行）把 `wordCount > 0`、`workDirection`、`categoryId`、`wordCountMin/Max`、`updateTimeMin` 这些非全文检索条件全放进了 `b.must(...)`。
   - **优化点**：仅将 `multiMatch(keyword)` 留在 `must` 中计算相关性 `_score`，其余精确匹配与范围过滤全部移入 **`b.filter(...)`**——跳过无效打分计算，并自动复用 ES 的 **Bitset Filter Cache**。

3. **3 处真实代码小 Bug**
   - **筛选条件遗漏**：对比 `BookInfoMapper.xml`，`EsSearchServiceImpl` 漏掉了 `isVip` 和 `bookStatus`（连载/完结）过滤条件。
   - **潜在 NPE**：`EsBookDto.java`（第 125-126 行）直接调用 `bookInfo.getLastChapterUpdateTime().toInstant(...)`，若作者新建了作品尚未发布第一章（该字段为 `null`），同步 ES 时会直接抛出 `NullPointerException`。
   - **笔误**：`BookServiceImpl.java`（第 392 行）保存章节时误写为 `newBookChapter.setUpdateTime(LocalDateTime.now())`（紧接着第 393 行是 `bookInfoMapper.updateById(newBookInfo)`，本意应是 `newBookInfo.setUpdateTime(...)`）。

4. **ES 排序无白名单校验 + 深分页上限风险**
   - `EsSearchServiceImpl.java`（第 58 行）直接把前端传入的 `condition.getSort()` 驼峰化后塞给 ES 排序，传入非法字段会导致 ES 报错；此外第 63-64 行直接使用 `from + size`，当翻页超过 10000 条时会触发 ES 默认 `index.max_result_window` 异常。

5. **本地缓存在事务提交前提前失效的并发脏读窗口**
   - `BookServiceImpl.java`（第 395 行）在 `@Transactional` 方法体尚未提交时就调用了 `bookInfoCacheManager.evictBookInfoCache(dto.getBookId())`（Day 3 已分析：Caffeine 不支持 `setTransactionAware`）。高并发下若读请求刚好落在这几毫秒窗口内，会把未提交前的旧数据重新回填进 Caffeine，造成长期脏读。

> **工程小结**：源码挖出 5 大改进点——缺 Confirm/手动 ACK/DLQ 兜底、非全文条件误放 `must` 浪费算分与缓存、`EsBookDto` 空时间 NPE 与漏筛选字段、ES 排序缺白名单与深分页上限、事务内提前清本地缓存的脏读窗口。

---

## 四、本地全链路实测步骤

1. **开启 `.env` 中的三个中间件开关**：
   ```dotenv
   ES_ENABLED=true
   AMQP_ENABLED=true
   XXL_JOB_ENABLED=true
   ```
2. **重启后端并核验启动状态**：
   - 控制台确认不再加载 `DbSearchServiceImpl`，而是成功初始化 `EsSearchServiceImpl`、`RabbitQueueListener` 与 `XxlJobSpringExecutor`。
   - 登录 RabbitMQ 管理台（`http://localhost:15672`），在 `Queues` 页签确认已自动创建 `QUEUE-ES-BOOK-UPDATE` 且绑定至 `EXCHANGE-BOOK-CHANGE`。
   - 登录 XXL-JOB 控制台（`http://localhost:8080/xxl-job-admin`），在「执行器管理」确认 `xxl-job-executor-novel` 已自动注册在线。
3. **触发一次全量兜底同步**：
   - 在 XXL-JOB「任务管理」新增任务，JobHandler 填 `saveToEsJobHandler`，点击「执行一次」。
   - 请求 `http://localhost:9200/book/_count` 核验 MySQL 中的有效书籍已全部写入 ES。
4. **触发一次实时增量同步**：
   - 通过前端/Swagger 搜索关键字，核验接口返回中书名/作者带有 `<em style='color:red'>` 高亮标签。
   - 在作家后台发布一个新章节，观察 RabbitMQ 消息监控跳动、控制台输出 `Indexed with version ...`，并查询 ES 验证该书 `lastChapterName` 已秒级更新。

---

## 五、关键设计权衡与边界问题复盘

### 1. `AmqpMsgManager` 的 `afterCommit()` 能否 100% 保证 MySQL 与 ES 强一致？`COMMIT` 后应用或 MQ 宕机发消息失败如何兜底？
- **结论**：**不能 100% 保证强一致**，只能达到最终一致性；它解决了“事务回滚发假消息”和“未提交前消费者读旧快照”的问题，但仍存在 **`COMMIT` 成功之后、`convertAndSend` 发出之前**进程突然宕机或 RabbitMQ 不可用的丢消息窗口。
- **工程兜底方案（三层防护）**：
  1. **发送确认 + 失败重试**：开启 RabbitMQ `publisher-confirm` 与 `publisher-returns`，确认消息到达 Exchange 并路由到 Queue，失败记录错误日志/重试；
  2. **本地消息表（强可靠业务场景）**：在同一本地事务中向 `mq_message_log` 表插入一条待发送记录，事务提交后异步发送并标记已投递，后台定时扫描超时尚未确认的记录重发；
  3. **定时全量/增量对账兜底**：借助项目已有的 **XXL-JOB `BookToEsTask`**（可进一步优化为按 `update_time` 增量扫描 + 月度全量对账），彻底修复极小概率漏掉的消息，确保数据最终一致。

### 2. 业务代码发 MQ + 定时兜底 vs Canal 监听 MySQL Binlog 同步 ES，如何对比与选型？

| 对比维度 | 业务代码发 MQ + 定时兜底（本项目） | Canal / Maxwell 监听 MySQL Binlog |
| :--- | :--- | :--- |
| **代码侵入性** | 较高，所有写入口都需记得调用 `sendBookChangeMsg` | **零侵入**，业务代码完全不感知 ES 同步 |
| **多表聚合复杂度** | 简单，消费者直接查库或拼装业务 DTO | 较复杂，单表 Binlog 变更需额外做异构数据宽表聚合 |
| **漏同步风险** | 绕过代码直接改库（如后台脚本/人工 SQL）会漏同步 | **极低**，所有 DML 都会落 Binlog，天然保序 |
| **运维复杂度** | 轻量，复用现有 Spring AMQP + RabbitMQ | 需额外维护 Canal Server / Zookeeper / Kafka 等组件 |

- **选型建议**：中小型团队或单体架构下，业务写入口收敛清晰（仅新增/修改/删除章节几处），采用「`afterCommit` 发 MQ + XXL-JOB 对账」**研发与运维性价比最高**；当未来演进为多服务/多入口写同一批核心表、或需要跨库做异构宽表同步时，再平滑演进为 **Canal 订阅 Binlog + MQ 削峰**。

### 3. 为什么 ES 的 `b.filter(...)` 比 `b.must(...)` 快？ES 倒排索引和 MySQL B+Tree 索引本质区别是什么？
- **为什么 `filter` 比 `must` 快？**
  1. **跳过相关性算分（BM25）**：`must` 属于 Query Context，不仅判断文档是否匹配，还要计算词频（TF）、逆文档频率（IDF）并汇总 `_score` 排序；`filter` 属于 Filter Context，只回答“是/否”匹配，计算开销大幅下降；
  2. **Bitset Filter Cache 缓存复用**：ES 会为高频使用的 `filter` 条件构建 **Bitset**（如 RoaringBitmap，每篇文档仅占 1 bit）并缓存在内存中，后续相同过滤条件直接按位求交集，速度极快。
- **倒排索引 vs B+Tree 索引（为什么 MySQL 扛不住 `%关键词%`）**：
  - **MySQL B+Tree**：以**完整字段值**按字典序排好序建立树形索引（`文档 → 完整字段序`）。匹配 `abc%` 可以利用有序树快速二分定位区间；但匹配 `%关键词%` 时开头字符未知，**破坏了最左前缀有序性**，只能退化为全表/全索引扫描。
  - **ES 倒排索引**：写入时先用 `ik_smart` 等分词器将文本拆成词项（Term），建立 **`词项（Term） → 文档 ID 列表（Posting List）`** 的映射，并对 Term Dictionary 建立 **FST（Finite State Transducer）前缀压缩索引** 驻留内存。搜索关键词时先分词，再通过 FST 秒级定位各 Term 的 Posting List 并快速求交集，天然支持任意位置词组匹配与相关性打分。
