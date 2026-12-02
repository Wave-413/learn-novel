# Novel 项目复盘 09-10：Caffeine + Redis 二级缓存与分布式锁加固

> **主题定位**：二级缓存架构重构、集群一致性与分布式锁切面缺陷修复  
> **涵盖范围**：Caffeine L1 + Redis L2 二级缓存、Pub/Sub 集群失效广播、空占位防穿透、Redisson 互斥防击穿、`LockAspect` 加固与穿透压测对比  
> **核心源码**：[BookInfoCacheManager.java](../../src/main/java/io/github/xxyopen/novel/manager/cache/BookInfoCacheManager.java)、[BookInfoCacheEvictSubscriber.java](../../src/main/java/io/github/xxyopen/novel/manager/cache/BookInfoCacheEvictSubscriber.java)、[CacheConfig.java](../../src/main/java/io/github/xxyopen/novel/core/config/CacheConfig.java)、[LockAspect.java](../../src/main/java/io/github/xxyopen/novel/core/aspect/LockAspect.java)、[BookServiceImpl.java](../../src/main/java/io/github/xxyopen/novel/service/impl/BookServiceImpl.java)

---

## 一、非法 ID 缓存穿透 JMeter 同口径压测对比战绩

**测试口径**：同一台宿主机 + 独立测试主机（MySQL 8 / Redis 7），`FLOW_LIMIT_ENABLED=false`，同一份 [novel-baseline.jmx](../benchmarks/novel-baseline.jmx) 中 `02-getBookById-penetrate` 线程组（`GET /api/front/book/999999999`，**50 线程并发 × 持续 30s**）。  
*(注：改造前断言 `"code":"00000"` 因直接抛 500 NPE 导致 Error% = 100%；改造后返回规范业务码 `A2002`（小说ID不存在），断言匹配 `"code":"A2002"`。)*

| 核心性能指标 | 改造前（单机 Caffeine + 禁用 null + 未判空） | 改造后（二级缓存空占位 + Service 判空防御） | 优化幅度 / 结论 |
| :--- | :---: | :---: | :--- |
| **总请求样本 (`#Samples`)** | `188,849` | **`673,962`** | **3.57 倍**（30s 全拦截） |
| **吞吐量 (`Throughput / QPS`)** | `6,305.27 /s` | **`22,508.92 /s`** | **提升 3.57 倍（+257.0%）** |
| **平均耗时 (`Average RT`)** | `7.26 ms` | **`2.01 ms`** | **降低 72.3%** |
| **中位数耗时 (`Median`)** | `7.00 ms` | **`2.00 ms`** | **降低 71.4%** |
| **P95 延迟 (`95th pct`)** | `14.00 ms` | **`3.00 ms`** | **降低 78.6%** |
| **P99 延迟 (`99th pct`)** | `23.00 ms` | **`4.00 ms`** | **降低 82.6%** |
| **500 NPE 异常报错率** | **`100.00%`** *(全部 HTTP 500)* | **`0.00%`** *(规范返回 `A2002`)* | **500 崩溃彻底清零** |
| **MySQL 穿透回源次数** | `188,849` 次 *(100% 打穿 DB)* | **`1` 次** *(仅首请求回源)* | **99.999% 恶意流量在 L1 拦截** |

> **工程小结**
> - 针对原 `BookInfoCacheManager` 禁用 null 缓存且未判空导致的 100% 缓存穿透与 NPE 崩溃，重构为 **L1 Caffeine（正常 5m / 空占位 60s）+ L2 Redis JSON + Redisson Double-Check** 二级缓存；50 并发非法 ID 穿透压测下，**500 报错率从 `100%` 降至 `0%`，QPS 从 `6,305.3/s` 升至 `22,508.9/s`（3.57 倍），P99 从 `23.0 ms` 降至 `4.0 ms`（-82.6%）**。

---

## 二、二级缓存架构与 `LockAspect` 加固 5 大核心设计

```mermaid
flowchart TD
    Req["读请求 getBookInfo(bookId)"] --> L1{"查 L1 本地 Caffeine<br/>(正常 5min / 空占位 60s)"}
    L1 -->|命中正常对象| R1["直接返回 BookInfoRespDto"]
    L1 -->|命中 CacheEntry.EMPTY| R2["直接返回 null (0 Redis / 0 DB)"]
    L1 -->|未命中| L2{"查 L2 Redis JSON<br/>(18h + 0~300s 随机抖动)"}
    L2 -->|命中 JSON| FillL1["回填 L1 -> 返回对象"]
    L2 -->|命中 'NULL' 占位| FillL1Null["回填 L1 空占位(60s) -> 返回 null"]
    L2 -->|未命中| Lock["Redisson 互斥锁 Lock::bookInfoLoad::{id}<br/>tryLock(3s) + Double-Check 防击穿"]
    Lock --> DB["查 MySQL (判空 bookInfo / firstChapter)"]
    DB -->|存在| SaveBoth["写 L2 Redis + 写 L1 Caffeine -> 返回"]
    DB -->|不存在| SaveNull["写 L2 'NULL'(60s) + 写 L1 空占位(60s) -> 返回 null"]

    Write["写请求 save/update/deleteChapter (@Transactional)"] --> Commit["TransactionSynchronization.afterCommit()"]
    Commit --> DelL2["1. DEL L2 Redis Key"]
    DelL2 --> DelL1["2. 清理本机 L1 Caffeine"]
    DelL1 --> Pub["3. Redis Pub/Sub 广播 Topic:bookInfoCacheEvict"]
    Pub --> Sub["集群其他节点 MessageListener (过滤本机 INSTANCE_ID) -> 清理 L1"]
```

### 1. L1 Caffeine 差异化 TTL + 专用哨兵防穿透
- 源码：[BookInfoCacheManager.java](../../src/main/java/io/github/xxyopen/novel/manager/cache/BookInfoCacheManager.java#L65-L88)
- 通过自定义 `Expiry<Long, CacheEntry>` 实现同一份 Caffeine 实例上的差异化过期时间：正常对象存 **5 分钟**，不存在的书籍封装为哨兵 `CacheEntry.EMPTY` 只存 **60 秒**，既拦住穿透攻击又避免误伤新上架小说。

### 2. L2 JSON 序列化 + TTL 随机抖动防雪崩 + 降级兜底
- 源码：[BookInfoCacheManager.java](../../src/main/java/io/github/xxyopen/novel/manager/cache/BookInfoCacheManager.java#L243-L257)
- `BookInfoRespDto` 未实现 `Serializable`，L2 改用 `ObjectMapper` JSON 序列化存储，避免 JDK 序列化报错与二进制膨胀；
- L2 TTL 在 18 小时（空值 60 秒）基础上叠加 `ThreadLocalRandom` 随机抖动（`0~300s` / `0~15s`），防止大批量书籍同时到期引发雪崩；捕获 `DataAccessException | RedisException` 时自动回源 DB 并写入 L1 降级兜底。

### 3. 事务提交后淘汰 + `删 L2 → 清本机 L1 → Pub/Sub 广播`
- 源码：[BookInfoCacheManager.java](../../src/main/java/io/github/xxyopen/novel/manager/cache/BookInfoCacheManager.java#L179-L220) & [BookInfoCacheEvictSubscriber.java](../../src/main/java/io/github/xxyopen/novel/manager/cache/BookInfoCacheEvictSubscriber.java)
- 利用 `TransactionSynchronizationManager.afterCommit()` 确保 DB 新数据已提交对外可见后再删缓存，消灭事务内删缓存带来的脏回填窗口；
- 严格先删 L2 Redis，再清本机 L1，最后通过 Redis Pub/Sub 广播 `INSTANCE_ID:bookId`（订阅端对本机 `INSTANCE_ID` 自动去重，同时兼容纯 `bookId` 方便 `redis-cli PUBLISH` 调试）。

### 4. Redisson 互斥锁 Double-Check 防击穿 + Service 全路径判空
- 源码：[BookInfoCacheManager.java](../../src/main/java/io/github/xxyopen/novel/manager/cache/BookInfoCacheManager.java#L120-L157) & [BookServiceImpl.java](../../src/main/java/io/github/xxyopen/novel/service/impl/BookServiceImpl.java#L101-L150)
- L1/L2 均未命中时通过 `Lock::bookInfoLoad::{id}` 互斥回源并在抢锁后 Double-Check L1 与 L2；同时修补 `loadBookInfoFromDb` 对 `firstBookChapter == null` 的判空，以及 `BookServiceImpl` 8 处调用点的空值防御（返回业务码 `A2002`）。

### 5. `@Lock` 与 `LockAspect` 并发锁 4 处缺陷修复 + 全套单测
- 源码：[Lock.java](../../src/main/java/io/github/xxyopen/novel/core/annotation/Lock.java#L29) & [LockAspect.java](../../src/main/java/io/github/xxyopen/novel/core/aspect/LockAspect.java)
- 添加 `@Order(Ordered.HIGHEST_PRECEDENCE)` 确保锁永远包在 `@Transactional` 外层；`finally` 增加 `rLock.isLocked() && rLock.isHeldByCurrentThread()` 安全解锁判断；将默认 `failCode` 从 `ErrorCodeEnum.OK` 改为 `ErrorCodeEnum.USER_REQ_MANY`；复用静态 `SpelExpressionParser` 并修复无 `@Key` 参数拼接多余 `::` 问题。
- 新增 [BookInfoCacheManagerTest.java](../../src/test/java/io/github/xxyopen/novel/manager/cache/BookInfoCacheManagerTest.java)（6 项）与 [LockAspectTest.java](../../src/test/java/io/github/xxyopen/novel/core/aspect/LockAspectTest.java)（4 项），本阶段提交时 `mvn test` **23/23 通过**（当前全仓库累计 81/81 通过）。

---

## 三、关键设计权衡与边界问题复盘

1. **Q：为什么选“更新 DB（事务提交后） → 删缓存”，而不选“更新缓存”或“先删缓存再更新 DB”？**
   - **A**：① 不选“更新缓存”是因为本业务 `BookInfoRespDto` 需组装 `firstChapterId` 等多字段，频繁写操作会触发大量无效重算，且并发写易因线程交替覆盖产生永久脏数据；② 不选“先删缓存再更新 DB”是因为写事务未提交期间的并发读极易把旧值回填进缓存（即便延迟双删也只能靠经验猜延迟毫秒数）；③ 绑定 `afterCommit()` 后采用“删 L2 → 清 L1 → 广播删集群 L1”，只有读请求极小概率踩中提交前后的毫秒级窗口，且有 L1 短 TTL 兜底。
2. **Q：Redis Pub/Sub 是“发后即忘”不保证送达，某台节点丢了失效广播怎么办？**
   - **A**：Pub/Sub 负责**毫秒级尽力同步（Best-Effort）**，同时我们为 L1 Caffeine 专门设置了 **5 分钟短过期时间**（而不是原来的 18 小时）作为最终一致性兜底，哪怕极端网络闪断丢了一条广播，脏数据窗口最多不超过 5 分钟；对于小说详情这类弱实时性读多写少数据，这是性能与一致性的最优平衡点（若未来升级强一致场景可切换为 RocketMQ 广播消费或 Canal 监听 Binlog）。
3. **Q：Redisson 看门狗什么情况下生效？Redis 主从切换时分布式锁会丢吗？怎么权衡？**
   - **A**：① 只有调用**不指定 `leaseTime`** 的 `tryLock()` / `tryLock(waitTime, unit)` 时看门狗才生效，默认上锁 30s，每隔 10s（`30/3`）自动续期，防止长业务还没执行完锁提前过期；② Redis 主从异步复制下，若 Master 刚加锁未同步给 Slave 就宕机，Slave 升主后另一线程可能再次抢到同把锁。对于评论防重提交等常规场景，配合数据库唯一索引（`uk_bookId_userId`）兜底即可，无需引入高延迟的 Redlock。
