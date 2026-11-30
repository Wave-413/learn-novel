# Novel 项目复盘 06：基准压测基线（Baseline）与核心瓶颈诊断

> **主题定位**：性能压测基线（Baseline）建立与系统瓶颈排查  
> **涵盖范围**：JMeter Non-GUI 控制变量压测规范、5 组 Baseline 基准实测数据、4 大瓶颈与反常识现象分析  
> **数据来源**：本地 JMeter `statistics.json` 与 MySQL 状态快照，作为后续各模块优化同脚本对比基线。

---

## 一、压测环境与方法论（控制变量法 + Non-GUI 规范）

在分析压测数据时，关键不只是孤立的 QPS 数字，而是**“测试口径是否科学、限流/断言是否严谨、是否抓到了底层资源瓶颈”**。本次 Baseline 压测严格遵循以下 4 条规范：

1. **排开限流干扰（测后端与 DB 真实上限）**：
   - `FlowLimitInterceptor` 默认配置单 IP 50 QPS / 1000 次/分、全局 2000 QPS 匀速排队，本机压测会直接返回 `"code":"A0501"`。
   - Baseline 压测期间临时注释 `WebConfig` 中的 `flowLimitInterceptor` 注册（压测完毕已保持干净代码未提交），确保测出接口与 MySQL 的真实承载上限。
2. **强制业务响应断言（防假成功）**：
   - 所有压测请求均挂载 JMeter 响应断言，校验返回体必须包含 `"code":"00000"`，只要返回限流码或 500 异常立刻计入 `Error %`。
3. **Non-GUI 命令行出报告（防压测端虚高或 OOM）**：
   - 禁用「察看结果树」监听器，通过 `jmeter -n -t novel-baseline.jmx -l *.jtl -e -o report-*` 无界面执行压测并自动生成 HTML Dashboard 报告。
4. **控制变量与体积隔离**：
   - 保持 `Logbook` 与独立测试主机（MySQL 8 / Redis 7）、本地 Docker ES 配置口径一致，作为后续优化同脚本复测的唯一基准；
   - `.jtl` 原始明细（5 份共 540+ MB）与 `report-*/` 已写入 `.gitignore`，Git 仓库仅保留轻量的 [novel-baseline.jmx](../benchmarks/novel-baseline.jmx)。

> **工程小结**
> - 压测前先排除了 Sentinel 单 IP 50 QPS 限流干扰，并在 JMeter 中添加 `"code":"00000"` 业务断言（而非只看 HTTP 200），采用 Non-GUI 模式执行与输出报告，保证优化前后口径完全一致。

---

## 二、5 组 Baseline 基准压测实测数据总表

以下数据全部来自 `doc/benchmarks/report-*-before/statistics.json` 实测汇总：

| 压测场景 | 接口与配置 | 并发 / 时长 | 总样本数 (`#Samples`) | 吞吐量 (`QPS`) | 平均 RT (`ms`) | P95 (`ms`) | P99 (`ms`) | Error % |
| :--- | :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| **1. 点击量写热点** | `POST /api/front/book/visit` | 100 线程 × 60s | 119,417 | **1,988.73/s** | 48.21 | 60.0 | **100.99** | 0.00% |
| **2. 正常读详情** | `GET /api/front/book/{id}` (Caffeine) | 100 线程 × 60s | 1,727,167 | **28,810.61/s** *(前48s稳态 ~36,150/s)* | 3.29 | 333.0 | **369.0** | 0.40% *(6,867次)* |
| **3. 非法 ID 穿透** | `GET /api/front/book/999999999` | 50 线程 × 30s | 188,849 | 6,305.27/s | 7.26 | 14.0 | 23.0 | **100.00%** |
| **4. MySQL 搜书** | `GET /api/front/search/books` (`ES=false`) | 50 线程 × 60s | 612,021 | 10,207.84/s | 4.67 | 7.0 | 10.0 | 0.00% |
| **5. ES 原版搜书** | `GET /api/front/search/books` (`ES=true`) | 50 线程 × 60s | 418,626 | 6,982.45/s *(预热后稳态 ~8,235/s)* | 6.84 | 9.0 | 13.0 | 0.00% |

---

## 三、4 大核心瓶颈与反常识现象深度分析

### 1. 铁证 1：点击量写热点打爆 InnoDB 单行排他锁（对应亮点 1）

在压测场景 1（100 并发连续更新同一本书 `visit_count = visit_count + 1`）前后，在 MySQL 执行 `SHOW GLOBAL STATUS LIKE 'Innodb_row_lock%'` 抓取真实状态：

| MySQL 状态指标 | 压测前 | 压测后 | 60 秒净增量 / 结论 |
| :--- | :---: | :---: | :--- |
| `Innodb_row_lock_waits`（行锁等待次数） | `119,351` | `354,556` | **净增 `235,205` 次**（平均每请求产生近 2 次锁竞争排队） |
| `Innodb_row_lock_time`（累计等锁总时长） | `454,002 ms` | `1,364,408 ms` | **净增 `910,406 ms`（约 15.17 分钟）** |
| `Innodb_row_lock_time_avg`（平均等锁时长） | `3 ms` | `3 ms` | 单次等锁约 3ms，高并发排队放大整体 RT |
| `Innodb_row_lock_time_max`（最大等锁时长） | `169 ms` | `254 ms` | 尾延迟直接抬高至 250ms+ |

- **根因**：100 个线程同时更新 `book_info` 的同一条主键记录，全部在争抢这一行的 **InnoDB 排他行锁（X 锁）**，并伴随 Undo Log / Redo Log 刷盘，导致高并发写彻底串行化，吞吐量被压在 `1,988.7/s`、平均 RT 高达 `48.21 ms`、P99 达 `100.99 ms`。
- **改造方向**：改为 **Redis Hash 缓冲写合并 + ZSet 实时热榜 + Lua 原子取数定时批量刷盘 MySQL**，把磁盘随机行锁竞争转化为内存原子累加。

### 2. 铁证 2：非法 ID 100% 缓存穿透与 NPE 崩溃（对应亮点 2）

- **实测现象**：50 线程请求不存在的书籍 ID `999999999`，30 秒内共 `188,849` 次请求 **100% 失败（Error% = 100.00%）**。
- **根因**：`CacheConfig` 开启了 `.disableCachingNullValues()`，且 `BookInfoCacheManager.cachePutBookInfo()` 查库返回 `null` 后未判空直接调 `bookInfo.getId()` 抛出 `NullPointerException`。
- **隐患**：不仅客户端全量收到 HTTP 500，所有请求 100% 穿透 Caffeine 缓存直接击穿到 MySQL，成为典型的拒绝服务攻击面。
- **改造方向**：升级为 **Caffeine + Redis 二级缓存（Pub/Sub 广播失效）+ 空对象短 TTL 占位 / 判空防御 + 互斥防击穿**，彻底把非法 ID 拦截在缓存层并将 Error% 压到 `0%`。

### 3. 现象 3：为什么正常读 Caffeine 在前 48s 达 3.6 万 QPS，末段 12s 突然掉速并出现 0.40% 报错？

- **实测波形**：前 48 秒稳态吞吐量高达 **36,150.5/s**（平均 RT 仅 2ms），最后 12 秒掉到 `496.9/s`，集中出现 `6,867` 次错误（占比 `0.40%`），并将 P99 拉高到 `369 ms`、Max 拉高到 `2,337 ms`。
- **根因（同机压测的系统级瓶颈，而非代码逻辑报错）**：
  1. **Windows 临时端口耗尽（`TIME_WAIT` 风暴）**：60 秒内完成 172 万+ 次 HTTP 短连接交互，Windows 默认动态端口范围较小且 `TIME_WAIT` 回收慢，末段触发客户端连接建连失败 / 超时；
  2. **压测端与服务端同机抢 CPU**：JMeter 100 线程 + Spring Boot 服务端运行在同一台宿主机，3.6 万 QPS 下序列化与网络中断吃满多核，伴随 JVM GC 停顿放大长尾延迟。

### 4. 反常识现象 4：为什么本次测出来 MySQL `LIKE`（10,208 QPS）比 ES（6,982 QPS）更快？

这是非常典型的**反直觉实测现象**：
1. **数据体量极小导致 MySQL 全在内存里**：当前本地测试库 `book_info` 记录很少，整张表完全缓存在 MySQL InnoDB **Buffer Pool** 内存中，全表扫一次内存页极快；
2. **ES 的固定链路开销与配置因素**：`EsSearchServiceImpl` 每次请求都要走 HTTP/JSON 序列化跨容器访问 Docker ES，加上 `ik_smart` 分词、TF-IDF/BM25 相关性打分与 `<em style='color:red'>` 高亮片段提取（且预热首秒最大耗时达 387ms，预热后稳态已升至 `8,235/s`）；
3. **源码未用上 ES Filter Cache**：第 4 天已发现原代码把 `wordCount > 0`、`categoryId` 等精确/范围条件全塞进了 `b.must(...)`，白白参与相关性打分且吃不到 Bitset Filter Cache；
4. **选型结论**：MySQL `LIKE '%关键词%'` 无法走 B+Tree 索引（O(N) 扫描），一旦数据量级来到百万/千万行（全表超出 Buffer Pool 触发大量磁盘 IO），QPS 会断崖式跌到个位数；而 ES 基于倒排索引，在百万级数据 + 中文分词 + 相关性排序下具备绝对优势。

> **工程小结**
> - Baseline 实测锁定了两个核心痛点：`addVisitCount` 因单行 X 锁竞争在 100 并发下净增 **23.5 万次行锁等待**（QPS 仅 `1,988/s`，P99 `101 ms`）；非法 ID 读接口触发 **100% 穿透与 NPE 报错**。
> - 小表全入内存时 MySQL 短暂快于跨容器 ES，但在百万级文本分词检索与排序场景下 ES 倒排索引不可替代，且原 ES 查询可通过把筛选条件迁入 `filter` 进一步吃满缓存。

---

## 四、架构基线核心问题汇总

1. **请求拦截链路与顺序**：`XssFilter`（Query/Form XSS）→ `FlowLimitInterceptor(order=0)`（Fail-Fast 限流防刷）→ `FileInterceptor(order=1)` → `AuthInterceptor(order=2)`（策略模式强认证）→ `TokenParseInterceptor(order=3)`（付费章弱解析）→ `GlobalJsonDeserializer`（JSON XSS）。
2. **`AuthInterceptor` ThreadLocal 隐患**：普通用户请求作家端时，`AuthorAuthStrategy` 先调 `authSSO()` 写入 `UserHolder`，后续作家校验抛异常被捕获并 `return false`；Spring MVC 中 `preHandle` 返回 `false` 不会触发该拦截器的 `afterCompletion()`，导致 `UserHolder.clear()` 被跳过，线程池复用场景下有串号与内存泄漏风险。
3. **`BookInfoCacheManager` 3 个缓存缺陷**：① 仅用单机 Caffeine，集群节点不一致；② 禁用 null 缓存且查空未判空，引发 100% 穿透与 NPE；③ 同类内部自调用 `this.cachePutBookInfo()` 绕过 Spring AOP 代理。
4. **`AmqpMsgManager` 事务同步**：利用 `TransactionSynchronizationManager.afterCommit()` 在事务真正提交后再投递 MQ，避免“事务回滚发假消息”和“消费者提前读到 MVCC 旧快照”。
5. **`book_content` 水平分表**：大文本表单独拆表并按 `chapter_id % 10` 分成 10 张表，既保护 InnoDB 16KB 数据页与 Buffer Pool 命中率，又避免按 `book_id` 分片导致的爆款书数据倾斜与热点倾斜。
