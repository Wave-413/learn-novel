# Novel 项目复盘 05：ShardingSphere-JDBC 水平分表与系统整体架构

> **主题定位**：ShardingSphere-JDBC 透明代理原理、`book_content` 水平分表与整体架构设计  
> **涵盖范围**：分片路由体检、本地配置避坑、系统架构图、扩容与分布式 ID 设计权衡  
> **核心源码**：`core/config/ShardingSphereConfiguration.java`、`src/main/resources/shardingsphere-jdbc.yml`、`doc/sql/shardingsphere-jdbc.sql`

---

## 一、ShardingSphere-JDBC 源码与路由原理精读

源码文件：`core/config/ShardingSphereConfiguration.java`、`resources/shardingsphere-jdbc.yml`、`doc/sql/shardingsphere-jdbc.sql`、`manager/cache/BookContentCacheManager.java`、`service/impl/BookServiceImpl.java`

### 1. 业务代码零侵入切换分表的底层原理

源码位置：`ShardingSphereConfiguration.java`（第 20-39 行）

- 当 `spring.shardingsphere.enabled=true` 时，配置类通过 `@ConditionalOnProperty(prefix = "spring.shardingsphere", name = {"enabled"}, havingValue = "true")` 激活。
- `shardingSphereDataSource()` 使用 `YamlShardingSphereDataSourceFactory.createDataSource(...)` 读取 `classpath:shardingsphere-jdbc.yml`，向 Spring 容器注入一个自定义的 `DataSource` Bean。
- Spring Boot 默认的 `DataSourceAutoConfiguration` 标注了 `@ConditionalOnMissingBean(DataSource.class)`：一旦容器中已存在 `DataSource` Bean，默认的单库 `HikariDataSource` 自动退让。
- **结果**：上层的 MyBatis-Plus、`@Transactional` 以及所有 DAO/Service 业务代码一行都不用改，全部通过代理 `DataSource` 透明完成 SQL 解析、分片路由与结果归并。

### 2. 分表规则与全项目 SQL 路由体检

配置文件：`resources/shardingsphere-jdbc.yml`

- **运行模式**：`mode.type: Standalone`，元数据通过 JDBC 持久化到本地 H2（`./.h2/shardingsphere`）。
- **单表规则 (`!SINGLE`)**：配置 `tables: ["*.*"]`，除分片表之外的 20 多张常规表（如 `book_info`、`user_info`、`book_chapter` 等）全部自动透传到数据源 `ds_1`。
- **分片规则 (`!SHARDING`)**：仅对逻辑表 `book_content` 配置水平分表：
  - `actualDataNodes`: `ds_${1}.book_content${0..9}`（10 张物理分表）
  - `tableStrategy.standard`: 分片键 `shardingColumn: chapter_id`，采用 `INLINE` 行表达式算法 `book_content${chapter_id % 10}`
- **日志观测**：开启 `props.sql-show: true` 后，每次 SQL 执行都会打印 `Logic SQL`（逻辑 SQL）与 `Actual SQL`（实际路由的物理表 SQL）。

全项目 `bookContentMapper` 全部 4 处调用路由体检：

| 调用位置 | 操作类型 | 关键 SQL 条件 | 是否携带分片键 `chapter_id` | 路由结果 |
| :--- | :--- | :--- | :--- | :--- |
| `BookContentCacheManager.getBookContent`（L34） | 查询正文 | `eq("chapter_id", chapterId)` | 是 | 单分片精准路由 |
| `BookServiceImpl.saveBookChapter`（L382） | 新增章节内容 | `insert(bookContent)` 含 `chapterId` | 是 | 单分片精准路由 |
| `BookServiceImpl.deleteBookChapter`（L495） | 删除章节内容 | `eq("chapter_id", chapterId)` | 是 | 单分片精准路由 |
| `BookServiceImpl.updateBookChapter`（L574） | 更新章节内容 | `eq("chapter_id", chapterId)` | 是 | 单分片精准路由 |

**体检结论**：4 处调用 **100% 携带分片键 `chapter_id`**，全部命中**精准单分片路由**，不会出现扫描 10 张表的广播查询性能退化。

### 3. 为什么只分 `book_content`？为什么分片键选 `chapter_id` 而不是 `book_id`？

- **为什么只分 `book_content`，不分 `book_info`？**
  1. **数据量与行体积差距悬殊**：一本网文通常 1000~5000 章，10 万本书即达 **1~5 亿行大文本**（单行 `MEDIUMTEXT` 约 3~10KB），单表极易膨胀至百 GB 级；InnoDB 数据页默认 16KB，大文本表会引发页溢出、B+Tree 层级升高以及 Buffer Pool 缓冲池命中率雪崩。
  2. **`book_info` 适合单表多维检索**：`book_info` 仅数十万行，且门户存在按分类、字数、更新时间、VIP 等多条件组合筛选与排序，若盲目分表反而引入跨分片归并和深度分页成本。
- **为什么分片键选 `chapter_id` 而不是 `book_id`？**
  1. **消除数据倾斜与热点倾斜**：网文长度差异极大（爆款长篇上万章 vs 短篇几十章），且头部爆款书集中了全站大部分读流量。若按 `book_id % 10`，爆款书的所有章节数据与并发读写会全部砸在同一张分表上。
  2. **均匀打散 + 贴合点查场景**：按 `chapter_id % 10` 可将同一本书的章节均匀分散到 `book_content0..9` 10 张表中，而用户阅读正文的接口天然是按 `chapter_id` 精确点查单章，完美契合分片键。

> **工程小结**
> - ShardingSphere-JDBC 通过注入代理 `DataSource` 接管默认 `HikariDataSource`（`@ConditionalOnMissingBean`），实现业务代码零侵入分表。
> - 只对亿级大文本表 `book_content` 分表，避免撑爆 InnoDB 16KB 页与 Buffer Pool；分片键选 `chapter_id` 而非 `book_id`，既打散爆款书的数据与流量倾斜，又契合按章节 ID 点查的场景。

---

## 二、本地实操步骤 & 2 个避坑指南

### 坑 1：`shardingsphere-jdbc.yml` 硬编码且不支持 Spring `${}` 占位符

- **问题根因**：`resources/shardingsphere-jdbc.yml` 第 18-20 行默认配置为本地占位地址 `localhost:3306` / `your_mysql_password`。且 `YamlShardingSphereDataSourceFactory` 直接读取原始 YAML 字节流，**不会解析 Spring Boot 的 `${DB_PASSWORD}` 占位符**。
- **实操注意**：本地测试时可临时改为独立测试主机（`<DB_HOST>`）地址和真实密码，但**切记不要提交明文密码到 Git**（后续可在 `ShardingSphereConfiguration` 中先用 Spring `Environment.resolvePlaceholders(...)` 渲染占位符，再传给工厂创建 `DataSource`）。

### 坑 2：`doc/sql/shardingsphere-jdbc.sql` 游标存储过程慢且容易转义报错

- **问题根因**：原 SQL 脚本通过存储过程游标逐行拼接字符串 `INSERT`，不仅迁移极慢，正文里的 `\` 或特殊引号还极易导致 SQL 语法中断；同时该脚本虽然建了 `book_chapter0..9`，但 `shardingsphere-jdbc.yml` 实际只配置了 `book_content0..9` 分表。
- **推荐实操 4 步走**：
  1. **只建内容分表**：在 MySQL 中仅执行 `doc/sql/shardingsphere-jdbc.sql`（第 40-72 行）的 `createBookContentTable()` 存储过程，生成 `book_content0` ~ `book_content9`；
  2. **用集合式 SQL 极速迁移数据**（比游标快百倍且无转义风险）：
     ```sql
     INSERT INTO book_content0 SELECT * FROM book_content WHERE MOD(chapter_id, 10) = 0;
     INSERT INTO book_content1 SELECT * FROM book_content WHERE MOD(chapter_id, 10) = 1;
     -- 依此类推执行 MOD(chapter_id, 10) = 2 .. 9 到 book_content2 .. book_content9
     ```
  3. **开启分表开关**：将 `.env` 中的 `SHARDINGSPHERE_ENABLED=true`，重启后端应用；
  4. **验证真实 SQL 路由**：删除对应章节在 Redis 中的 `bookContentCache` 缓存以强制回源查库，调用阅读章节接口或作家发布新章，观察控制台打印的 **`Logic SQL`** 与 **`Actual SQL`**（看到类似 `ds_1 ::: SELECT ... FROM book_content7 WHERE chapter_id = ?` 即实测成功）。

---

## 三、Novel 系统整体架构图

> 本图完整覆盖系统核心骨架与 5 大工程优化模块（写合并计数、二级缓存、MQ 可靠投递、Spring AI SSE、分表与诊断）。

```mermaid
flowchart TB
    Client["Web 门户 / 作家后台 (Vue 3 + Element Plus + Axios)<br/>SSE 流式打字机 | 书架进度 | 实时热度榜"]

    subgraph Gateway["接入与安全防线 (Filter + Spring MVC Interceptor)"]
        F1["XssFilter + GlobalJsonDeserializer<br/>双层 XSS 转义 (Query/Form + JSON Body)"]
        F2["FlowLimitInterceptor (order=0)<br/>Sentinel 全局匀速排队 + 单 IP 热点防刷"]
        F3["AuthInterceptor (order=2) / TokenParseInterceptor (order=3)<br/>策略模式多端强鉴权 + 付费章弱解析 + ThreadLocal"]
    end

    subgraph App["核心业务与通用能力层 (Java 21 虚拟线程 + Spring Boot 3.3)"]
        API["Controller 层: Front / Author / AuthorAI (SSE 流式)"]
        SVC["Service 层: Book / User / Author / Search / AI 写作"]
        AOP["AOP 横切能力:<br/>@Lock (Redisson分布式锁) | @ValidateSortOrder (防SQL注入)"]
        MGR["Manager 层:<br/>多级缓存 | MQ 事务同步投递 | 模板方法消息发送器"]
    end

    subgraph Cache["缓存与高并发计数层"]
        L1["L1: Caffeine 本地缓存"]
        L2["L2: Redis 7 (分布式缓存 + Pub/Sub 集群失效广播<br/>+ Hash/ZSet 点击量写合并 & 实时热榜 + AI 额度限流)"]
    end

    subgraph Async["异步解耦与任务调度"]
        MQ["RabbitMQ (FanoutExchange + Confirm + 手动ACK + 死信队列DLQ)"]
        JOB["XXL-JOB (游标全量兜底同步 ES + 点击量批量刷盘)"]
    end

    subgraph Storage["持久化与检索层"]
        ES["Elasticsearch 8 (ik_smart 分词 + filter缓存 + 加权高亮)"]
        DB["MySQL 8 + ShardingSphere-JDBC<br/>普通表单库 + book_content0..9 水平分表 (chapter_id % 10)"]
        LLM["大模型 API (Spring AI OpenAI 兼容 / DeepSeek)"]
    end

    Client --> F1 --> F2 --> F3 --> API --> SVC --> MGR
    SVC -.-> AOP
    MGR --> L1
    MGR --> L2
    MGR -->|afterCommit 增量同步| MQ --> ES
    JOB -->|游标分页兜底| DB
    JOB -->|Bulk 写入| ES
    JOB -->|批量回写点击量| L2
    JOB --> DB
    SVC -->|全文检索| ES
    SVC -->|读写核心表/分表| DB
    API -->|SSE 流式调用| LLM
```

纯文本兼容架构图：

```text
[前端层] Vue 3 + Element Plus + Axios (SSE流式写作 / 书架进度 / 实时热榜)
   │
   ▼
[接入安全防线]
   ├─ 1. XssFilter + GlobalJsonDeserializer (双层 XSS 转义)
   ├─ 2. FlowLimitInterceptor (order=0, Sentinel 全局排队 + 单IP限流)
   └─ 3. AuthInterceptor / TokenParseInterceptor (策略模式鉴权 + ThreadLocal)
   │
   ▼
[核心业务层 (Java 21 虚拟线程 + Spring Boot 3.3)]
   ├─ Controller (Front / Author / AuthorAI SSE)
   ├─ Service ◀── AOP (@Lock Redisson分布式锁 / @ValidateSortOrder 白名单)
   └─ Manager (多级缓存 / MQ事务后投递 / 模板方法消息发送)
   │
   ├──▶ [缓存与高并发计数] L1 Caffeine + L2 Redis (Pub/Sub广播 + Hash/ZSet写合并 + AI限流)
   ├──▶ [异步与调度] RabbitMQ (Confirm + 手动ACK + DLQ) + XXL-JOB (游标同步 + 刷盘)
   └──▶ [存储与AI引擎]
          ├─ Elasticsearch 8 (ik_smart 倒排检索 + filter缓存 + 高亮)
          ├─ MySQL 8 + ShardingSphere-JDBC (单库表 + book_content0..9 按 chapter_id%10 分表)
          └─ Spring AI (OpenAI 兼容大模型 SSE 流式生成)
```

---

## 四、关键设计权衡与边界问题复盘

### 1. `book_content` 按 `chapter_id % 10` 分成 10 张表，若未来需要扩容成 20 张表，直接改 `% 20` 会出什么问题？工业界如何不停机平滑扩容？

- **直接改 `% 20` 的灾难**：除极少数能被 20 和 10 同余或特定匹配的数据外，**绝大部分历史数据的取模路由位置会瞬间错位（约 90% 老数据查询失效）**，导致线上大量报错“章节内容不存在”。
- **工业界不停机平滑扩容方案**：
  1. **2 的幂次成倍扩容 + 双写迁移（最常用）**：分表数尽量按 `8 → 16 → 32` 成倍扩张（成倍扩容时，原 `table_i` 的数据只会固定分裂到新 `table_i` 和 `table_{i+N}` 两张表，迁移逻辑极简单）：
     - **Step 1（双写）**：上线双写开关，新写入与更新同时落老表（按旧路由）和新表（按新路由），读流量仍走老表；
     - **Step 2（历史迁移 + 校验）**：跑离线/定时任务将老表存量数据按新规则回填进新表，并做数据一致性抽样/全量比对；
     - **Step 3（灰度切读）**：逐步将读流量切到新表（可先双读比对再全切）；
     - **Step 4（下线老表）**：观察稳定后关闭老表双写并归档清理老表。
  2. **Range + Hash 混合分片（避开历史搬迁）**：如按 `chapter_id` 区间划代（0~1 亿走老 10 张表，1 亿以上新数据走新的 20 张表），历史数据**零迁移**，只需关注最新区间路由表的写热点均衡。

### 2. 分表后每张表各自用 MySQL `AUTO_INCREMENT` 自增主键会有什么问题？雪花算法（Snowflake）怎么解决？时钟回拨怎么处理？

- **单表自增主键的缺陷**：
  1. 10 张表各自从 1 开始自增，导致**全局主键 `id` 重复冲突**，未来做数据汇总、跨表关联或接入 ES/缓存以 `id` 为 Key 时直接覆盖错乱；
  2. 无法满足“插入前先确定全局唯一路由 ID”的分布式需求。
- **本项目与分布式 ID 方案**：
  - 观察 `novel_struc.sql` 可见 `book_info` 与 `book_chapter` 已有如 `1431630596354977793` 的 19 位长整型 ID（典型雪花算法形态）。
  - **Snowflake 64-bit 结构**：`1 bit 符号位(0) + 41 bit 毫秒时间戳(可用约69年) + 10 bit 机器节点ID(最多1024节点) + 12 bit 毫秒内自增序列(单机每毫秒4096个ID)`。
  - **优势**：本地内存生成无网络 IO、全局唯一、**整体趋势递增**（保证 InnoDB 聚簇索引顺序追加写，避免 UUID 无序插入导致频繁页分裂）。
- **时钟回拨（服务器 NTP 对时导致时间倒退）分级应对策略**：
  1. **小幅回拨（如 `<= 5ms`）**：当前线程短暂休眠/自旋等待系统时钟追上 `lastTimestamp` 后再发号；
  2. **中等回拨（如 `5ms ~ 数秒`）**：利用预留的备用 `workerId` 池或扩展位切换新节点标识继续生成；
  3. **严重回拨**：直接抛出异常拒绝生成并发出运维告警（宁可短暂不可用也绝不发重复 ID），排查修复 NTP 时钟同步。

### 3. 在 `book_content` 分成 10 张表后，如果要求“按正文关键词搜索”或“不带 `chapter_id` 分页查最近 100 条章节内容”，直接查 MySQL 会发生什么？怎么解决？

- **直接查 MySQL 的后果**：
  1. **全分片广播**：SQL 缺少分片键 `chapter_id`，ShardingSphere 必须将 SQL 改写并并发下发到 **全部 10 张物理分表（`book_content0..9`）**；
  2. **内存归并排序与深度分页 OOM**：若查 `ORDER BY create_time DESC LIMIT 10000, 20`，中间件无法只取第 1 万条之后的数据，必须从**每张表各拉取 `10020` 条**（共 `100,200` 条含 `MEDIUMTEXT` 正文的大记录）到应用 JVM 内存中排序归并后再截取 20 条，**极易打满网卡带宽并引发应用内存 OOM**。
- **架构级解决方案**：
  1. **全文检索与复杂多维分页 → 走 Elasticsearch**：正文搜索属于非主键检索，通过 MQ 异步同步正文/摘要至 ES 倒排索引，彻底卸载 MySQL 压力；
  2. **业务反向查分片键（两段式查询 / 映射表）**：先查未分表（或按 `book_id` 索引）的 `book_chapter` 拿到 `chapter_id` 列表，再按 `chapter_id IN (...)` 精准路由查 `book_content`；
  3. **跨分片事务权衡**：单机 ShardingSphere 本地事务在多数据源/跨分片异常回滚时无法保证强 ACID，高并发互联网业务优先通过 **最终一致性（本地消息表 + MQ 补偿）** 替代重量级的 Seata AT/XA 分布式事务。

> **工程小结**
> - 水平分表扩容严禁直接改 `% N`；用 **2 的幂次成倍扩容 + 双写迁移校验切读**，或 **Range 区间分段**做到不停机平滑扩容。
> - 无分片键查询会触发 **全表广播 + 内存归并（深分页易 OOM）**；解决方案是 **查询走 ES 异构索引** 或 **先查关联表拿到分片键再精准点查**。
