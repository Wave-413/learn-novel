# Novel 项目复盘 07-08：点击量高并发写优化与实时热榜

> **主题定位**：高并发写热点治理与实时热榜实现  
> **涵盖范围**：Redis Hash 写合并、ZSet 实时热榜、Lua 原子换名快照刷盘、Redisson 冷启动防击穿与同口径 JMeter 压测对比  
> **核心源码**：[BookVisitCountManager.java](../../src/main/java/io/github/xxyopen/novel/manager/redis/BookVisitCountManager.java)、[BookVisitCountFlushTask.java](../../src/main/java/io/github/xxyopen/novel/core/task/BookVisitCountFlushTask.java)、[BookInfoMapper.xml](../../src/main/resources/mapper/BookInfoMapper.xml)、[BookServiceImpl.java](../../src/main/java/io/github/xxyopen/novel/service/impl/BookServiceImpl.java)

---

## 一、改造前后 JMeter 同口径压测对比战绩

**测试口径**：同一台宿主机 + 独立测试主机（MySQL 8 / Redis 7），`FLOW_LIMIT_ENABLED=false`，同一份 [novel-baseline.jmx](../benchmarks/novel-baseline.jmx)，`POST /api/front/book/visit`，**100 线程并发 × 持续 60s**，强制断言 `"code":"00000"`。

| 核心性能指标 | 改造前（直连 MySQL `UPDATE`） | 改造后（Redis Hash 写合并 + Lua） | 优化幅度 / 结论 |
| :--- | :---: | :---: | :--- |
| **总请求样本 (`#Samples`)** | `119,417` | **`1,307,123`** | **10.95 倍**（60s 零失败） |
| **吞吐量 (`Throughput / QPS`)** | `1,988.73 /s` | **`21,801.73 /s`** | **提升 10.96 倍（+996.3%）** |
| **平均耗时 (`Average RT`)** | `48.21 ms` | **`4.37 ms`** | **降低 90.9%** |
| **中位数耗时 (`Median`)** | `46.00 ms` | **`4.00 ms`** | **降低 91.3%** |
| **P95 延迟 (`95th pct`)** | `60.00 ms` | **`5.00 ms`** | **降低 91.7%** |
| **P99 延迟 (`99th pct`)** | `100.99 ms` | **`6.00 ms`** | **降低 94.1%** |
| **最大延迟 (`Max RT`)** | `364.00 ms` | **`27.00 ms`** | **长尾毛刺降低 92.6%** |
| **业务失败率 (`Error %`)** | `0.00%` | **`0.00%`** | 130.7 万次全绿通过 |
| **MySQL 行锁等待净增量 (`Innodb_row_lock_waits`)** | 净增 **`235,205` 次** *(累计等锁 910.4s)* | 净增 **`0` 次** *(压测前后均稳定在 `354,556`)* | **单行排他锁竞争彻底清零** |

> **工程小结**
> - 把 `addVisitCount` 从“每次点击直写 MySQL 单行 X 锁”改造成“Redis Hash 写合并 + 30 秒定时批量刷盘”后，同脚本 100 并发压测 **QPS 从 `1,988.7/s` 飙升至 `21,801.7/s`（10.96 倍），P99 从 `101.0 ms` 降至 `6.0 ms`（-94.1%），60 秒内 MySQL 行锁等待从净增 `23.5 万次` 直接归零**。

---

## 二、核心架构与 6 大工程设计细节

```mermaid
flowchart LR
    subgraph WritePath["1. 高并发写入路径（单次 Redis Lua RTT）"]
        A["POST /api/front/book/visit"] --> B["BookVisitCountManager.incrementVisitCount"]
        B -->|Lua 原子执行| C["HINCRBY bookVisitCountDelta bookId 1"]
        C -->|EXISTS 且 ZSCORE 命中| D["ZINCRBY bookVisitRankZSet 1 bookId"]
        B -.->|DataAccessException 降级| E["bookInfoMapper.addVisitCount(bookId)"]
    end

    subgraph FlushPath["2. 定时原子快照刷盘路径（30s / XXL-JOB / @PreDestroy）"]
        F["BookVisitCountFlushTask"] --> G["Lua: EXISTS 则 RENAME 为 ::flushing::uuid"]
        G -->|仅抢到重命名的节点继续| H["HGETALL 快照并按 bookId 升序排序"]
        H --> I["按 batchSize=100 批执行 CASE WHEN 批量 UPDATE"]
        I -->|成功| J["回查最新 visit_count -> 若榜已初始化则 ZADD -> DEL 快照"]
        I -->|DB 异常| K["剩余未落库增量逐条 HINCRBY 归还主 Hash -> DEL 快照"]
    end
```

### 1. 单次 Lua 脚本合并 `HINCRBY` + 榜内实时 `ZINCRBY`
- 源码：[BookVisitCountManager.java](../../src/main/java/io/github/xxyopen/novel/manager/redis/BookVisitCountManager.java#L49-L59)
- 写入时通过 `INCREMENT_VISIT_SCRIPT` 在 Redis 服务端单线程一次 RTT 完成两件事：
  1. `HINCRBY Cache::Novel::bookVisitCountDelta <bookId> 1` 累计待刷盘增量；
  2. 判断 `EXISTS` 与 `ZSCORE`：仅当实时榜 `ZSet` 已初始化且该书已在榜内时才顺手 `ZINCRBY`，既保证榜首实时跳动，又防止冷门书籍把榜单 ZSet 撑成大 Key。

### 2. Lua 原子 `RENAME` 快照刷盘（消除读删丢失 + 无锁多实例防重）
- 源码：[BookVisitCountManager.java](../../src/main/java/io/github/xxyopen/novel/manager/redis/BookVisitCountManager.java#L64-L72)
- 若采用 `HGETALL` + `DEL`，在 MySQL 更新期间的新点击会被 `DEL` 连带抹掉。
- 使用 `RENAME_IF_EXISTS_SCRIPT` 将主 Hash 原子换名为 `::flushing::<uuid>`：新流量立刻自动创建全新主 Hash（读写分离），且多实例部署下只有一个节点能抢到 `RENAME = 1`，天然实现无锁防重刷。

### 3. 主键升序排列 + 单条 `CASE WHEN` 批量落库（防 InnoDB 死锁）
- 源码：[BookVisitCountManager.java](../../src/main/java/io/github/xxyopen/novel/manager/redis/BookVisitCountManager.java#L294) & [BookInfoMapper.xml](../../src/main/resources/mapper/BookInfoMapper.xml#L45-L56)
- 按 `batchSize=100` 分批执行单条 `UPDATE book_info SET visit_count = visit_count + CASE id WHEN ... THEN ... END WHERE id IN (...)`，将百次网络 RTT 合并为 1 次；
- 刷盘前强制按 `bookId` **升序排序**，保证不同事务对多行 `book_info` 的行锁加锁顺序严格一致，从根源避免 InnoDB 交叉锁死锁。

### 4. DB 异常 `HINCRBY` 增量补偿归还（零丢数、不覆盖新流量）
- 源码：[BookVisitCountManager.java](../../src/main/java/io/github/xxyopen/novel/manager/redis/BookVisitCountManager.java#L140-L145)
- 任一批次更新 MySQL 抛异常时，绝不能把临时 Key `RENAME` 回主 Key（会覆盖期间新点击），而是将失败及未处理批次逐条通过 `opsForHash().increment(...)` 叠加归还回主 Hash，并在 `finally` 中删掉临时快照 Key。

### 5. 冷启动分布式锁 + `hasKey` 边界保护（防击穿 & 防局部写入破坏预热）
- 源码：[BookVisitCountManager.java](../../src/main/java/io/github/xxyopen/novel/manager/redis/BookVisitCountManager.java#L223-L275)
- `initVisitRankZSet()` 采用 **Redisson `tryLock(3s)` + Double-Check（`ZSet.size() > 0`）**，高并发冷启动下仅放行 1 个线程回源 MySQL Top 100，其余请求直接读已预热好的 ZSet；
- `syncBatchToRankZSet()` 先校验 `hasKey(BOOK_VISIT_RANK_ZSET_KEY)`，若实时榜尚未预热则跳过局部 `ZADD`，防止首次查榜看到残缺榜单。

### 6. 双模式调度 + 优雅停机 + 压测限流配置化
- 源码：[BookVisitCountFlushTask.java](../../src/main/java/io/github/xxyopen/novel/core/task/BookVisitCountFlushTask.java) & [WebConfig.java](../../src/main/java/io/github/xxyopen/novel/core/config/WebConfig.java#L34-L45)
- 同时支持 `@Scheduled`（默认 30s）与 `@XxlJob("flushBookVisitCountJobHandler")`，并在 `SmartLifecycle.stop()` 停机阶段优先于 DataSource/Redisson 执行最后一次兜底刷盘；
- 将 `FlowLimitInterceptor` 注册收口到 `novel.flow-limit.enabled`（`FLOW_LIMIT_ENABLED`），支持零改代码切换压测开关；
- 9 项 Mockito 单元测试全覆盖（[BookVisitCountManagerTest.java](../../src/test/java/io/github/xxyopen/novel/manager/redis/BookVisitCountManagerTest.java)），本阶段提交时 `mvn test` 13/13 全绿（当前全仓库累计 81/81 通过）。

---

## 三、关键设计权衡与边界问题复盘

1. **Q：点击量放 Redis 每 30 秒刷盘，Redis 断电丢数怎么办？如何权衡？**
   - **A**：点击量属非金融统计型弱一致性指标，不能为了保单条点击把 MySQL 行锁打死拖垮核心阅读。工程上用三层兜底把损失压到最低：① Redis 开启 `AOF everysec` + 主从哨兵，极端断电最多丢 1 秒增量；② `@PreDestroy` 在服务优雅下线前主动刷盘最后一批增量；③ 捕获 `DataAccessException` 自动降级直写 `bookInfoMapper.addVisitCount`，保证 Redis 故障时可用性不降级。
2. **Q：百万本书时 `bookVisitCountDelta` 会不会成 BigKey？多实例并发刷盘会互相覆盖吗？**
   - **A**：每次刷盘都会 `RENAME` 并销毁临时快照，Hash 只存最近 30 秒活跃被点击的书，通常几千至数万 field 不会无限膨胀；若流量继续放大，可按 `bookId % 16` 拆成 16 个分片 Hash 分批扫描。多实例下利用 Redis 单线程执行 Lua `EXISTS -> RENAME`，只有一个节点能返回 `1` 执行刷盘；DB 异常补偿用 `HINCRBY` 累加归还、更新热榜写入落库后的总点击量，不会覆盖新并发请求。
3. **Q：冷启动 1000 并发同时查实时榜怎么防击穿？`selectBatchIds` 返回乱序怎么解决？**
   - **A**：`initVisitRankZSet()` 使用 Redisson 分布式锁 `tryLock(3s)` + Double-Check（抢锁后二次检查 `ZSet.size() > 0`），把 1000 次回源 MySQL 压成 1 次，且 `finally` 校验 `isLocked() && isHeldByCurrentThread()` 安全解锁。由于 `WHERE id IN (...)` 返回顺序不保证与榜一致，回查后先转 `Map<Long, BookInfo>` 再严格按 Redis `ZREVRANGE` 的 ID 顺序组装返回。
