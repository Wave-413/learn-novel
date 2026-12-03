# Novel 项目复盘 15-16：书架/阅读进度闭环、慢 SQL 索引优化与虚拟线程诊断

> **主题定位**：全栈阅读进度一致性闭环、10 万行库 `EXPLAIN ANALYZE` 调优与 Java 21 虚拟线程压测诊断  
> **涵盖范围**：Redis 双 Hash 写合并 + Read-Your-Writes 融合读、批量 Upsert 刷盘、8 个联合/覆盖索引实测、JMeter 400 并发虚拟线程对比与 Arthas Pinning 根因定位  
> **核心源码**：[UserReadHistoryManager.java](../../src/main/java/io/github/xxyopen/novel/manager/redis/UserReadHistoryManager.java)、[UserReadHistoryFlushTask.java](../../src/main/java/io/github/xxyopen/novel/core/task/UserReadHistoryFlushTask.java)、[UserServiceImpl.java](../../src/main/java/io/github/xxyopen/novel/service/impl/UserServiceImpl.java)、[UserController.java](../../src/main/java/io/github/xxyopen/novel/controller/front/UserController.java)、[BookServiceImpl.java](../../src/main/java/io/github/xxyopen/novel/service/impl/BookServiceImpl.java)、[UserBookshelfMapper.xml](../../src/main/resources/mapper/UserBookshelfMapper.xml)、[UserReadHistoryMapper.xml](../../src/main/resources/mapper/UserReadHistoryMapper.xml)、[day15-16-index-optimization.sql](../sql/day15-16-index-optimization.sql)  
> **配套前端**：`novel-front-web` 下 `src/api/user.js`、`src/views/Book.vue`、`src/views/BookContent.vue`、`src/views/UserBookshelf.vue`、`src/views/UserReadHistory.vue`、`src/components/common/Top.vue`、`src/components/user/Menu.vue`、`src/router/index.js`

---

## 一、书架与阅读进度全链路闭环架构

### 1.1 整体数据流与读写分离设计

```mermaid
flowchart TD
    Reader["用户阅读章节<br/>GET /api/front/book/content/{chapterId}"] -->|"TokenParseInterceptor 解析 userId"| Content["BookServiceImpl.getBookContentAbout()"]
    Content -->|"userId != null"| Rec["UserReadHistoryManager.recordReadProgress()"]
    Rec -->|"Lua 原子脚本 + 时间戳防倒退"| RedisUser["Redis Hash: user:readHistory:{userId}<br/>Field=bookId, Value=chapterId:ts (TTL 7天)"]
    Rec -->|"同一 Lua 事务写入"| RedisDirty["Redis Hash: user:readHistory:dirty<br/>Field=userId:bookId, Value=chapterId:ts"]
    Rec -.->|"Redis 异常自动降级"| FallbackDB["同步 Upsert MySQL<br/>(失败吞异常，绝不阻塞正文返回)"]

    Flush["UserReadHistoryFlushTask<br/>(@Scheduled 30s / @XxlJob / @PreDestroy)"] -->|"Lua RENAME 原子切换快照"| Snap["flushing::{uuid}"]
    Snap -->|"按 (userId, bookId) 升序防死锁分批"| DBHist["UserReadHistoryMapper.batchUpsert()<br/>ON DUPLICATE KEY UPDATE (时间戳防倒退)"]
    Snap -->|"同步已入书架书籍进度"| DBShelf["UserBookshelfMapper.batchSyncPreContentId()"]
    DBHist -.->|"某批次 DB 异常"| Restore["RESTORE_DIRTY_SCRIPT<br/>仅在无更新时间戳覆盖时归还"]

    ReadAPI["GET /bookshelf 或 /read_history"] --> Merge["UserServiceImpl Read-Your-Writes 融合读<br/>MySQL 记录 + Redis 实时 Hash 取最新时间戳"]
    Merge --> Batch["IN 批量查 book_info & book_chapter (零 N+1)"]
```

### 1.2 核心工程权衡与全栈避坑记录

1. **为什么阅读记录不直接同步 `INSERT/UPDATE` MySQL？**
   - 阅读正文是全站最高频动作，直写 `user_read_history` 与 `user_bookshelf` 会给 InnoDB 带来大量随机写与唯一索引锁竞争。
   - 改为 **Redis 双 Hash 写合并**：同一用户短时间内连续翻看 20 章，在 `dirty` 缓冲 Hash 中只会合并保留最后 1 章进度；`UserReadHistoryFlushTask` 每 30 秒通过 `RENAME` 原子切换快照后按 `(userId, bookId)` 固定升序批量刷盘，彻底消除并发丢失、重复刷盘与 InnoDB 死锁风险。
2. **Read-Your-Writes（读己之所写）如何保证异步刷盘期间“刚读完立刻可见”？**
   - `listReadHistory`、`getReadHistory`、`listBookshelf` 与 `addToBookshelf` 均会读取 `user:readHistory:{userId}` 实时 Hash，并与 MySQL 返回记录按毫秒时间戳比对合并。用户翻完第 2 章、在 30 秒刷盘窗口尚未到来时刷新书架或阅读历史，立刻就能看到第 2 章。
3. **删除与并发乱序两大边缘一致性防护**：
   - **删后防复活**：`deleteReadHistory` 先删 MySQL，再调用 `removeProgress` 同步 `HDEL` 用户实时 Hash 与 `dirty` 全局缓冲，避免待刷盘快照把已删除历史重新写回 DB。
   - **防旧覆盖新**：无论是 Lua 写入/失败归还（`newTs >= oldTs`），还是 MySQL `batchUpsert` / `batchSyncPreContentId`（`VALUES(update_time) >= update_time`），全部内置单调时间戳比较，高并发乱序下绝不倒退阅读进度。
4. **真实全栈联调抓到的隐藏 Bug（`write-numbers-as-strings` 坑）**：
   - 项目 `application.yml` 全局配置了 `spring.jackson.generator.write-numbers-as-strings: true`（防前端 JS `Number` 精度丢失 64 位雪花 ID）。
   - 导致 `GET /api/front/user/bookshelf_status` 返回的 JSON 为 `{"data":"1"}` 而非 `{"data":1}`；前端 `Book.vue` 与 `BookContent.vue` 若写 `shelfResp.data === 1` 会恒为 `false`。端到端联调第一时间捕获并修正为 `Number(shelfResp.data) === 1`。

---

## 二、慢 SQL 诊断与联合/覆盖索引优化实测

### 2.1 索引改造与代码侧覆盖裁剪清单

- 数据库脚本：[day15-16-index-optimization.sql](../sql/day15-16-index-optimization.sql)（基于 `information_schema.statistics` 存储过程幂等创建 8 个核心联合/覆盖索引，已在真实 `novel` 库落地生效）。
- 代码侧配合消除多余回表：
  - `BookInfoCacheManager.getLastUpdateIdList`：增加 `.select("id")`（配合 `idx_cat_updateTime_wordCount` 覆盖索引）。
  - `BookServiceImpl.listChapters`：增加 `.select("id", "chapter_name", "is_vip")`（配合 `idx_bookId_chapterNum_cover` 覆盖索引）。
  - `BookServiceImpl.getPreChapterId` / `getNextChapterId`：增加 `.select("id")`，直接利用 `uk_bookId_chapterNum` 二级索引附带的主键 `id` 实现 `Using index` 零回表。

### 2.2 10 万行/表隔离基准库 `EXPLAIN` & `EXPLAIN ANALYZE` 实测对比

由于主库 `novel` 中 `book_info` 仅 110 行、`book_comment` 为 0 行（`book_chapter` 11,138 行），为测出真实大表优化效果，在同台 MySQL 8.4.10 实例创建临时隔离库 `novel_sql_bench`（每表写入 **100,000 行** 模拟数据，测完立即 `DROP DATABASE` 清理），实测 5 组核心 SQL 优化前后执行计划与耗时如下：

| 查询场景 | 优化前执行计划 (`EXPLAIN`) | 优化后执行计划 (`EXPLAIN`) | 优化前耗时 (`EXPLAIN ANALYZE`) | 优化后耗时 (`EXPLAIN ANALYZE`) | 提升倍数 |
| :--- | :--- | :--- | :---: | :---: | :---: |
| **Q1 多条件筛选**<br/>`searchBooks` | `idx_lastChapterUpdateTime`<br/>`rows=49454`, `filtered=0.03%`<br/>(反向扫描 7,003 行过滤) | `idx_dir_cat_status_updateTime`<br/>`rows=10188`, `filtered=33.33%`<br/>(精准定位组合条件后反向取 10 行) | **9.78 ms** | **0.91 ms** | **10.7x** |
| **Q2 同类推荐最新更新**<br/>`getLastUpdateIdList` | `SELECT *` 走 `idx_lastChapterUpdateTime`<br/>扫 11,156 行回表过滤 | `SELECT id` 走 `idx_cat_updateTime_wordCount`<br/>`Extra: Using where; Backward index scan; Using index` | **13.4 ms** | **0.201 ms** | **66.7x** |
| **Q3 会员“我的评论”分页**<br/>`listComments` | `type=ALL`, `key=null`, `rows=99660`<br/>`Extra: Using where; Using filesort` | `type=ref`, `key=idx_userId_updateTime`<br/>`rows=50`, `Extra: Backward index scan` | **18.6 ms** | **0.0303 ms** | **613x** |
| **Q4 小说章节目录**<br/>`listChapters` | `SELECT *` 走 `uk_bookId_chapterNum`<br/>`Extra: null`（500 次回表查全列） | `SELECT id, chapter_name, is_vip` 走<br/>`idx_bookId_chapterNum_cover` (`Using index`) | **0.349 ms** | **0.0801 ms** | **4.36x** |
| **Q5 作家作品列表**<br/>`listAuthorBooks` | `type=index` 扫 `idx_createTime`<br/>`Backward index scan`（随数据量退化） | `type=ref`, `key=idx_authorId_createTime`<br/>`rows=50`, `Backward index scan` | **0.424 ms** | **0.0451 ms** | **9.4x** |

### 2.3 核心索引原理沉淀

1. **为什么 Q3 从 18.6ms 暴降到 0.03ms？**  
   原表 `book_comment` 只有 `uk_bookId_userId (book_id, user_id)`，`listComments` 按 `WHERE user_id = ? ORDER BY update_time DESC` 查询违背**最左前缀原则**，被迫退化为 10 万行全表扫描 + `Using filesort`。建立 `idx_userId_updateTime (user_id, update_time)` 后，先通过 `user_id` 精确定位到对应记录，再利用索引天然按 `update_time` 排序的特性通过 **Backward index scan** 直接取前 10 条，同时消除了全表扫描与文件排序。
2. **为什么 Q1 中等值列必须在范围列之前？**  
   `idx_dir_cat_status_updateTime (work_direction, category_id, book_status, last_chapter_update_time)` 把 3 个高频等值筛选列放最左，最后接 `last_chapter_update_time`（兼顾 `>=` 范围与 `ORDER BY ... DESC`）。如果把范围列 `word_count > 0` 放在 `last_chapter_update_time` 前面，会导致排序列无法使用索引有序性，重新触发 `Using filesort`。
3. **冗余索引诊断**：原库所有表几乎都同时定义了 `PRIMARY KEY (id)` 和 `UNIQUE KEY pk_id (id)`，且 `book_chapter` 的 `idx_bookId (book_id)` 已被 `uk_bookId_chapterNum` 与 `idx_bookId_chapterNum_cover` 最左前缀完全覆盖，生产环境可择机删除冗余索引以降低写入维护成本。

---

## 三、Java 21 虚拟线程 vs 平台线程综合压测与 Arthas 底层诊断

### 3.1 压测口径与严格控制变量

- **压测脚本**：[novel-day15-virtual-threads.jmx](../benchmarks/novel-day15-virtual-threads.jmx)（400 并发线程 × 30s，Ramp-up 5s，请求未走缓存的真实数据库接口 `GET /api/front/book/chapter/list?bookId=1334318182169681920`，挂载 `"code":"00000"` 响应断言）
- **控制变量**：同机端口 `8899`，`FLOW_LIMIT_ENABLED=false`、`ES_ENABLED=false`、`-Xms512m -Xmx512m -Djdk.tracePinnedThreads=short`，仅切换 `VIRTUAL_THREADS_ENABLED`（`false` vs `true`），稳态第 14s 通过 `jcmd`、`jstat` 与 **Arthas 4.3.6**（`dashboard`、`thread -n 5`、`trace`）采样。

### 3.2 实测对比数据表（平台线程 vs Java 21 虚拟线程）

| 观测维度 | 平台线程 (`VIRTUAL_THREADS_ENABLED=false`) | Java 21 虚拟线程 (`VIRTUAL_THREADS_ENABLED=true`) | 对比与结论 |
| :--- | :---: | :---: | :--- |
| **总样本数 / 报错率** | 99,750 / `0.0%` | 28,380 / `0.0%` | 均零业务错误 |
| **吞吐量 (QPS)** | **3,305.94 / s** | **933.52 / s** | 虚拟线程在此 JDBC 场景反降 **-71.8%** |
| **平均 RT / P95 / P99** | `110.57 ms` / `426.0 ms` / `1,103.96 ms` | `390.38 ms` / `664.0 ms` / `1,021.0 ms` | 高并发下发现明显载体线程阻塞 |
| **JVM OS 线程总数 (`jcmd`)** | **340**（Tomcat `exec-*` 占 **200**） | **162**（Tomcat `exec-*` **0**，Carrier **27**） | **OS 平台线程数净降 52.4%** |
| **t=14s 堆占用 / Young GC** | `179.5M` (`jcmd`) / YGC `103` 次 (`0.393s`) | `410.5M` (`jcmd`) / YGC `42` 次 (`0.223s`) | 400 并发全部直接进入应用层持有对象导致堆升 |
| **Pinning 检测 (`tracePinnedThreads`)** | `0`（不适用） | **捕获 6 处 `reason:MONITOR` 钉住栈帧** | **定位虚拟线程性能倒挂元凶** |

### 3.3 Arthas 实时追踪与 Pinning 根因实证

1. **Arthas `trace` 锁定耗时分布**（平台线程稳态采样）：
   - `BookServiceImpl.listChapters()` 单次耗时 ~`26~33 ms`，其中 `BookChapterMapper.selectList()` 占比高达 **95.6% ~ 97.7%**（`22~29 ms`）。
2. **Arthas `thread -n 5` 锁定资源争抢点**：
   - `http-nio-8899-exec-26` 阻塞在 `HikariPool.getConnection -> ConcurrentBag.borrow -> SynchronousQueue.poll -> LockSupport.parkNanos`（400 并发请求争抢 HikariCP 默认 `maximum-pool-size=50` 连接池）。
3. **`-Djdk.tracePinnedThreads=short` 捕获的真实 `synchronized` Pinning 栈帧**：
   ```text
   VirtualThread[#158,tomcat-handler-0]/runnable@ForkJoinPool-1-worker-1 reason:MONITOR
       com.mysql.cj.protocol.ReadAheadInputStream.read(ReadAheadInputStream.java:180) <== monitors:1
       com.mysql.cj.jdbc.ClientPreparedStatement.executeInternal(ClientPreparedStatement.java:889) <== monitors:1
       com.mysql.cj.jdbc.ClientPreparedStatement.execute(ClientPreparedStatement.java:354) <== monitors:1
       org.springframework.web.filter.DelegatingFilterProxy.doFilter(DelegatingFilterProxy.java:268) <== monitors:1
   ```
   - **底层机理**：在 Java 21 中，虚拟线程（Virtual Thread）只有在执行普通阻塞（如 `LockSupport.park` / `ReentrantLock`）时才能从载体线程（`ForkJoinPool` Carrier Thread）上卸载（Unmount）。一旦虚拟线程在持有 `synchronized` Monitor 锁期间执行网络阻塞 I/O（MySQL Connector/J 8.3.0 在 `ClientPreparedStatement.executeInternal` 与 `ConnectionImpl.isValid` 中持有 `synchronized` 锁进行套接字读取 `ReadAheadInputStream.read`），JVM 无法卸载栈帧，只能把虚拟线程 **Pin（钉死）** 在载体平台线程上。
   - **雪崩放大**：平台线程模式下 Tomcat 最多放行 200 个 `exec` 线程去争抢 50 个连接；而虚拟线程模式下没有了 Tomcat 线程池闸门，400 个并发请求瞬间全数压入 `ForkJoinPool` 载体线程池（Carrier 数仅约等于 CPU 核数，被 Pin 后才缓慢补偿扩到 27 个）和 Hikari 连接池，外加 `Logbook`（TRACE 日志同步锁写控制台），最终造成 Carrier 线程饥饿、响应拉长与堆内存上升。
   - **工业界三大根治方案**：① 升级驱动至 **MySQL Connector/J 9.x+**（已将内部 `synchronized` 替换为 `ReentrantLock`）或升级至 **JDK 24（JEP 491）** 彻底解除 `synchronized` Pinning；② 在依赖未全部兼容前，对受限下游（如 DB 连接池）配合 `Semaphore` 做并发闸门；③ 压测与生产关闭同步控制台 `Logbook` 全量响应体打印。

---

## 四、关键设计权衡与边界问题复盘

1. **阅读进度做 Redis 写合并时，如何保证“刚读完立刻刷新页面就能看到最新章”以及“并发乱序/删除后复活”？**
   - **答**：写路径用 Redis 维护两份 Hash：`user:readHistory:{userId}`（供读己之所写实时查询）和全局 `dirty` Hash（供每 30 秒通过 Lua `RENAME` 原子切快照批量 Upsert）；所有写入和刷盘失败归还的 Lua 脚本以及 MySQL `ON DUPLICATE KEY UPDATE` 都携带毫秒级时间戳校验（`newTs >= oldTs`）防止乱序覆盖；删除历史时必须先删 MySQL 再 `HDEL` 清理两份 Redis Hash，防止待刷盘缓冲让数据复活。
2. **MySQL 联合索引怎么设计？等值列、范围列、排序列的顺序怎么摆？**
   - **答**：遵循最左前缀与“等值前置、排序居中/范围靠后”原则。例如 `searchBooks` 设计 `idx_dir_cat_status_updateTime (work_direction, category_id, book_status, last_chapter_update_time)`，先用 3 个等值列缩小扫描基数，再用 `last_chapter_update_time` 同时满足 `>=` 范围过滤和 `ORDER BY ... DESC` 反向索引扫描；若把其他范围条件（如 `word_count > 0`）放在排序列前面，会打断有序性导致 `Using filesort`。
3. **什么是回表和覆盖索引？你在项目里怎么落地的？**
   - **答**：二级索引叶子节点只存索引列和主键值，若 `SELECT *` 需取非索引列，就要按主键回聚簇索引查整行（回表）。我在代码侧将 `getLastUpdateIdList` 改为只 `SELECT id`、`listChapters` 改为只 `SELECT id, chapter_name, is_vip`，配合 `idx_cat_updateTime_wordCount` 与 `idx_bookId_chapterNum_cover` 联合索引，让 `EXPLAIN Extra` 出现 `Using index`（10 万行测试中分别提速 **66.7x** 与 **4.36x**）。
4. **Java 21 开启虚拟线程后，为什么你的实测反而出现 QPS 下降？你是怎么排查定位的？**
   - **答**：虚拟线程适合高并发阻塞 I/O，但不是无脑开开关就变快。我用 400 并发压测未走缓存的章节查询接口时，虽然 OS 线程数从 340 降到 162（-52.4%），但 QPS 从 `3,305/s` 降到 `933/s`。通过加上 `-Djdk.tracePinnedThreads=short` 与 Arthas 排查，实锤捕获到 MySQL Connector/J 8.3.0 在 `ClientPreparedStatement.executeInternal` 等方法内持有 `synchronized` 锁执行网络 `ReadAheadInputStream.read`，导致虚拟线程 **Pin 住载体线程（Carrier Thread）** 引发载体饥饿。解法是升级驱动到 9.x（用 `ReentrantLock` 替代 `synchronized`）或升级 JDK 24（JEP 491）。
5. **线上接口突然变慢，怎么用 Arthas 快速定位？**
   - **答**：三板斧：① `dashboard` 看全局线程状态、堆/非堆内存与 GC 频率；② `thread -n 5` / `thread -b` 找 CPU 最高或正在等待锁/连接池的阻塞栈（本次实测直接抓到线程卡在 `HikariPool.getConnection -> ConcurrentBag.borrow`）；③ `trace 包名.类名 方法名` 逐层剖析耗时分布（本次直接定位 `BookChapterMapper.selectList` 占 `listChapters` 总耗时的 95%~97%）。
