# Novel 项目复盘 03：多级缓存、分布式锁与设计模式源码剖析

> **主题定位**：Caffeine + Redis 缓存体系、AOP/SpEL/Redisson 分布式锁、模板方法模式剖析  
> **涵盖范围**：缓存管理与事务感知、锁切面缺陷诊断、设计模式落地清单与关键边界问题  
> **核心源码**：`core/config/CacheConfig.java`、`core/constant/CacheConsts.java`、`core/aspect/LockAspect.java`、`manager/message/`

---

## 一、多级缓存体系深度精读

源码文件：`NovelApplication.java`、`core/config/CacheConfig.java`、`core/constant/CacheConsts.java`、`manager/cache/*`

### 1. 缓存框架是如何串起来的？

1. 启动类 `NovelApplication.java`（第 24 行）标注 `@EnableCaching`，开启 Spring Cache AOP 代理，拦截 `@Cacheable` / `@CachePut` / `@CacheEvict`。
2. `CacheConfig.java` 向 Spring 容器注册了**两套独立的 `CacheManager`**：
   - **`caffeineCacheManager`**（`@Primary` 默认缓存管理器）：遍历 `CacheConsts.CacheEnum`，将所有 `isLocal()`（`type <= 1`）的枚举项创建为带 `maximumSize` 与 `expireAfterWrite(ttl)` 的 `CaffeineCache`，注入 `SimpleCacheManager`。
   - **`redisCacheManager`**：遍历 `CacheConsts.CacheEnum`，将所有 `isRemote()`（`type >= 1`）的枚举项配置独立 `entryTtl` 与统一前缀 `Cache::Novel::`，构建 `RedisCacheManager`。

### 2. Caffeine vs Redis 选型维度与本项目划分

| 维度 | Caffeine（JVM 堆内本地缓存） | Redis（独立远程分布式缓存） |
| :--- | :--- | :--- |
| **访问耗时** | 纳秒~微秒级（纯内存寻址，无网络 IO 与序列化） | 亚毫秒~毫秒级（走 TCP 网络 + 序列化/反序列化） |
| **内存容量** | 受限于单机 JVM 堆大小，过大易引发 Full GC 甚至 OOM | 独立机器部署，可横向扩容至几十 GB |
| **集群一致性** | 单机隔离，多实例部署时各节点内存不同步 | 全集群共享同一份数据，清理一次全局生效 |
| **本项目适用（`CacheEnum`）** | `type = 0`：`homeBookCache`（24h, max=1）、`bookCategoryListCache`（永不过期, max=2）、`bookNewestRankCache`（30m, max=1）、`bookUpdateRankCache`（60s, max=1）、`bookInfoCache`（18h, max=500）、`bookChapterCache`（6h, max=5000）、`lastUpdateBookIdListCache`（1h, max=10） | `type = 2`：`bookContentCache`（12h, 章节大文本防 OOM）、`userInfoCache`（24h, 统一鉴权）、`authorInfoCache`（48h, 封禁态强一致）、`bookVisitRankCache`（6h）、`homeFriendLinkCache`（永不过期） |

### 3. 一个容易忽略的好设计：`setTransactionAware(true)`

`CacheConfig.java`（第 86 行）配置了：

```java
redisCacheManager.setTransactionAware(true);
```

- **不开启的后果**：假设方法加了 `@Transactional`，逻辑为 `① 更新 MySQL → ② 写/删 Redis → ③ 后续代码抛异常回滚`。数据库回滚成旧值，但第 ② 步已把新值写入 Redis，**Redis 会永久残留一条从未生效的脏数据**。
- **开启后的底层机制**：Spring 会将 `RedisCache` 包装为 `TransactionAwareCacheDecorator`。当检测到当前线程存在活跃事务时，`put` / `evict` / `clear` 不会立即发往 Redis，而是通过 `TransactionSynchronizationManager.registerSynchronization(...)` 注册 **`afterCommit()` 回调**——只有事务真正提交成功才写/删 Redis；若回滚则回调不触发。
- **隐藏盲区**：`SimpleCacheManager`（Caffeine）**不支持** `setTransactionAware`。在 `BookServiceImpl.saveChapter`（第 395 行）等事务方法中调用 `bookInfoCacheManager.evictBookInfoCache(...)` 清理 Caffeine 会立即生效；若事务随后回滚，不会写脏数据但会引发一次无效缓存回源。

### 4. 源码挖出的 5 个真实缓存隐患（二级缓存改造靶点）

1. **假“二级缓存”与多实例集群脏读**
   - `CacheConsts.CacheEnum` 虽然预留了 `type = 1`（本地 + 远程），但 13 个枚举项中**没有任何一个使用 `1`**。
   - `bookInfoCache`（TTL 18h）和 `bookChapterCache`（TTL 6h）仅存在单机 Caffeine 中。多实例部署时，作家在机器 A 更新章节触发 `evictBookInfoCache()`，机器 B 的本地缓存毫不知情，最长**脏读 18 小时**。
   - **改造方案**：升级为 **L1 Caffeine + L2 Redis**，写操作时「更新 DB → 删 Redis → Redis Pub/Sub 广播清理各节点 L1 Caffeine」，同时缩短 L1 TTL 作为广播丢失兜底。
2. **缓存穿透 + 空指针双重风险**
   - `CacheConfig.java`（第 64 行）开启了 `.disableCachingNullValues()`。恶意请求高频刷不存在的 `userId` 时，`UserInfoCacheManager.getUser` 返回 `null` 不会被 Redis 缓存，100% 穿透打 DB。
   - `BookInfoCacheManager.cachePutBookInfo`（第 49-68 行）与 `BookContentCacheManager.getBookContent`（第 34-35 行）查询不存在的 ID 时**未判空**，直接 `bookInfo.getId()` / `bookContent.getContent()` 抛出 `NullPointerException`（此外刚建书无章节时 `firstBookChapter.getId()` 也会 NPE）。
   - **改造方案**：查询结果判空，不存在的 ID 返回专门空占位对象并写入短 TTL（如 60s）缓存，或在入口叠加 Redisson `RBloomFilter` 布隆过滤器。
3. **Spring AOP 同类自调用失效**
   - `BookInfoCacheManager.java`（第 36-47 行）中，`@Cacheable` 注解的 `getBookInfo(id)` 内部直接 `return cachePutBookInfo(id)`。
   - 同类 `this.cachePutBookInfo(id)` 调用会绕过 Spring CGLIB 代理对象，导致 `@CachePut` 实际并未触发（只是外层 `@Cacheable` 顺带写了缓存）。若在 `@Transactional` 或 `@Lock` 上同类自调用，事务和锁会彻底失效。
4. **Redis 默认 JDK 序列化缺陷**
   - `RedisCacheConfiguration.defaultCacheConfig()` 默认使用 `JdkSerializationRedisSerializer`：Redis 中存储不可读的二进制字节、占用体积比 JSON 大 2~5 倍，且强耦合 Java 类全限定名与 `serialVersionUID`，改包名或字段会导致历史缓存反序列化报错。
5. **缓存击穿缺少互斥保护**
   - `CacheConfig.java` 使用 `RedisCacheWriter.nonLockingRedisCacheWriter(...)`，且所有 `@Cacheable` 未配置 `sync = true`。热点书籍缓存过期瞬间若涌入大量并发请求，会同时穿透回源查询 MySQL。

> **工程小结**：本地 Caffeine 存小而高频、Redis 存大文本与鉴权强共享；`setTransactionAware(true)` 保事务提交后操作 Redis；原代码存在单机缓存集群脏读、禁 null 穿透+未判空 NPE、同类自调用失效、JDK 序列化与击穿无互斥 5 大隐患。

---

## 二、AOP + SpEL + Redisson 分布式锁深度精读

源码文件：`core/annotation/Lock.java`、`core/annotation/Key.java`、`core/aspect/LockAspect.java`、`service/impl/BookServiceImpl.java`

### 1. 一次加锁调用的完整 6 步链路

全项目当前唯一调用点在 `BookServiceImpl.java`（第 233-236 行）发表评论防重提交：

```java
@Lock(prefix = "userComment")
@Override
public RestResp<Void> saveComment(@Key(expr = "#{userId + '::' + bookId}") UserCommentReqDto dto)
```

```text
调用 proxy.saveComment(dto)
 ├─ 1. 切点拦截：LockAspect @Around 捕获 @Lock 注解与参数 dto
 ├─ 2. 拼装细粒度 Key：SpEL 解析 #{userId + '::' + bookId} → Lock::userComment::{userId}::{bookId}
 ├─ 3. 获取锁对象：redissonClient.getLock(lockKey)（非公平可重入锁 RedissonLock）
 ├─ 4. 尝试抢锁：
 │     ├─ isWait=false（默认）→ rLock.tryLock()，抢不到立即抛 BusinessException(failCode)
 │     └─ isWait=true          → rLock.tryLock(waitTime, SECONDS)，基于 Redis Pub/Sub 等待
 ├─ 5. 执行业务：joinPoint.proceed() 校验书籍与历史评论后入库
 └─ 6. finally 释放：rLock.unlock()
```

- **细粒度锁设计价值**：锁 Key 精确到「用户 ID + 书籍 ID」，用户 A 评论《斗破》不会阻塞用户 B 评论同一本书，也不会阻塞用户 A 评论其他书。

### 2. Redisson 底层结构与 Watchdog 看门狗机制

1. **Redis 底层数据结构（`Hash` + Lua 脚本）**：
   - `KEY`：`Lock::userComment::1001::8888`
   - `FIELD`：`UUID:threadId`（标识客户端节点与线程，实现锁归属与可重入）
   - `VALUE`：重入次数（初始 `1`，同线程重入 `+1`，解锁 `-1`，归零才 `DEL`）
   - 加锁、重入、设置过期时间全部由 **Lua 脚本**在 Redis 单线程中原子执行。
2. **Watchdog（看门狗）自动续期**：
   - **触发条件**：仅当**未显式传 `leaseTime`**（或传 `-1`，`tryLock()` / `tryLock(waitTime, unit)` 内部默认 `-1`）时启动。
   - **续期原理**：默认过期时间 `lockWatchdogTimeout = 30s`。抢锁成功后，Redisson 通过 Netty 时间轮 `HashedWheelTimer` 启动定时任务，每 **`30 / 3 = 10s`** 检查一次：若当前线程仍持有锁，则执行 Lua 脚本将 TTL 重置回 30s。
   - **防死锁**：若业务节点突然断电或 `kill -9`，JVM 中的定时续期任务随进程销毁，最多 30s 后 Redis 自动过期释放锁，不会永久死锁。

### 3. 源码挖出的 4 个真实分布式锁隐患（锁加固修复清单）

1. **【严重逻辑 Bug】并发抢锁失败竟然返回“一切 ok”！**
   - `Lock.java`（第 29 行）定义 `ErrorCodeEnum failCode() default ErrorCodeEnum.OK;`（`ErrorCodeEnum.OK` 为 `"00000": "一切 ok"`）。
   - `BookServiceImpl.saveComment` 未覆盖 `failCode`；`LockAspect.java`（第 58 行）抢锁失败抛出 `new BusinessException(lock.failCode())`，被全局异常处理器捕获后返回给前端 `{"code":"00000","message":"一切 ok"}`。
   - **修复方案**：将 `@Lock.failCode` 默认值改为限流/繁忙或重复操作错误码，并在 `saveComment` 显式指定错误码。
2. **`finally` 中 `unlock()` 未校验锁归属**
   - `LockAspect.java`（第 55 行）直接调用 `rLock.unlock()`。若极端网络抖动或扩展 `leaseTime` 后锁超时自动释放，业务结束时直接 `unlock()` 会抛出 `IllegalMonitorStateException`，把正常业务返回值覆盖成 500 异常。
   - **修复方案**：改为 `if (rLock.isLocked() && rLock.isHeldByCurrentThread()) { rLock.unlock(); }`。
3. **无 `@Key` 参数也会拼 `::` 且重复实例化 `SpelExpressionParser`**
   - `LockAspect.java`（第 67-73 行）遍历所有参数时先无条件 `builder.append("::")`，再判断是否标注 `@Key`，导致无 `@Key` 参数也会留下多余 `::`。
   - 第 81 行每次解析都 `new SpelExpressionParser()`，应提取为 `private static final ExpressionParser PARSER = new SpelExpressionParser()` 复用（并可按 `expr` 缓存解析结果）。
4. **`@Lock` 与 `@Transactional` 共存时的切面顺序坑**
   - 若同一方法同时加 `@Lock` 与 `@Transactional`，默认未指定 `@Order` 时可能出现「事务在外、锁在内」的致命并发 Bug：

```text
错误顺序（事务包住锁）：
线程 A: 开启事务 ──▶ 抢锁 ──▶ 写库(未commit) ──▶ 释放锁 ──▶ (此时才准备 commit!)
线程 B:                                        └──▶ 抢锁成功 ──▶ 读到 A 提交前的旧数据 → 重复插入/超卖!

正确顺序（锁包住事务，给 LockAspect 加更高优先级 @Order）：
抢锁 ──▶ 开启事务 ──▶ 写库 ──▶ 提交事务 ──▶ 释放锁
```

> **工程小结**：`@Lock` + SpEL 实现按用户和书籍维度的细粒度锁，无 `leaseTime` 时触发 Watchdog 每 10s 续期 30s；原代码存在抢锁失败返回 `OK`、`unlock()` 缺归属校验、多余 `::` 与重复 `new` 解析器以及未显式控 `@Order` 隐患。

---

## 三、模板方法模式深度精读（`manager/message/`）

源码文件：`MessageSender.java`、`AbstractMessageSender.java`、`AbstractMailSender.java`、`AbstractSysNoticeSender.java`、`RegisterMailSender.java`、`SeckillSystemNoticeSender.java`

### 1. 4 层类结构（解耦「发送渠道」×「业务场景」两个正交维度）

```mermaid
classDiagram
    class MessageSender {
        <<interface>>
        +sendMessage(Long toUserId, Object... args)
    }
    class AbstractMessageSender {
        <<abstract>>
        +final sendMessage(Long toUserId, Object... args)
        #abstract getTitleTemplate()
        #abstract getContentTemplate()
        #abstract sendMessage(Long, String, String)
        #resolveTitle(String, Object...)
        #resolveContent(String, Object...)
    }
    class AbstractMailSender {
        <<abstract>>
        #sendMessage(Long, String, String) 发送HTML邮件
    }
    class AbstractSysNoticeSender {
        <<abstract>>
        #sendMessage(Long, String, String) 写站内通知
    }
    class RegisterMailSender {
        #getTitleTemplate()
        #getContentTemplate()
        #resolveContent() 钩子补全站点信息
    }
    class SeckillSystemNoticeSender {
        #getTitleTemplate()
        #getContentTemplate()
    }
    MessageSender <|.. AbstractMessageSender
    AbstractMessageSender <|-- AbstractMailSender
    AbstractMessageSender <|-- AbstractSysNoticeSender
    AbstractMailSender <|-- RegisterMailSender
    AbstractSysNoticeSender <|-- SeckillSystemNoticeSender
```

纯文本兼容结构图：

```text
MessageSender（顶层统一发送接口）
└─ AbstractMessageSender（抽象模板层：final sendMessage 锁死 5 步骨架 + resolveTitle/Content 钩子）
   ├─ AbstractMailSender（渠道抽象层：实现 JavaMailSender 发送 HTML 邮件）
   │  └─ RegisterMailSender（业务层：注册模板 + 重写 resolveContent 补全官网链接与邮箱）
   └─ AbstractSysNoticeSender（渠道抽象层：站内通知记录）
      └─ SeckillSystemNoticeSender（业务层：秒杀活动通知模板）
```

### 2. 核心语法设计与边界小 Bug

1. **三大角色职责**：
   - **模板方法（`public final void sendMessage`）**：用 `final` 锁死 5 步流程（取标题模板 → 取内容模板 → 解析标题 → 解析内容 → 发送），防止子类破坏执行顺序。
   - **抽象方法（`protected abstract`）**：渠道层负责「怎么发」，业务层负责「发什么」。
   - **钩子方法（`protected` 默认实现）**：`RegisterMailSender` 重写 `resolveContent` 钩子，将 `websiteLink`、`websiteEmail` 拼到参数数组末尾后调用 `super.resolveContent(...)`，复用占位符替换逻辑。
2. **顺手抓到的边界 Bug**：
   - `AbstractMessageSender.java`（第 82-86 行）遍历 `args` 时直接执行 `int start = formattedContent.indexOf("{}")` 并 `formattedContent.replace(start, ...)`。如果调用方传入的 `args` 数量多于模板中的 `{}` 个数，`indexOf` 返回 `-1`，会直接抛出 **`StringIndexOutOfBoundsException`**。加一行 `if (start == -1) { break; }` 即可防御。

> **工程小结**：用 `final` 模板方法锁死流程骨架、双层抽象拆开“渠道”与“业务”、钩子方法支持子类动态扩展参数；`indexOf("{}") == -1` 需防御越界。

---

## 四、项目核心设计模式清单

| 设计模式 | 项目落地位置 | 核心工程价值 |
| :--- | :--- | :--- |
| **策略模式** | `AuthInterceptor` + `Map<String, AuthStrategy>` | 配合 Spring Map 自动注入，按 URI 前缀 O(1) 路由多端鉴权，消灭 `if-else` |
| **模板方法模式** | `AbstractMessageSender` → 渠道抽象 → 业务发送器 | `final` 锁死消息组装与发送骨架，钩子方法支持子类动态扩展参数 |
| **装饰器模式** | `XssHttpServletRequestWrapper` 包装 `HttpServletRequest` | 在不修改原生 Servlet 对象的前提下增强 `getParameterValues` 实现 XSS 清洗 |
| **代理模式（AOP）** | `LockAspect`、`SortOrderValidationAspect`、Spring Cache | 将分布式锁、SQL 注入白名单校验、缓存管理与核心业务解耦 |
| **建造者模式** | Lombok `@Builder` 构建各类 `RespDto` / `UserInfoDto` | 解决字段多时的构造器膨胀，提升对象组装可读性 |

---

## 五、关键设计权衡与边界问题复盘

### 1. 要把 `BookInfoCacheManager` 改造成真正的 Caffeine + Redis 二级缓存，写操作怎么保证一致性？Pub/Sub 广播丢消息怎么兜底？
- **更新顺序**：采用经典的 **Cache-Aside + 广播失效**：`① 先更新 MySQL（在事务内） → ② 事务提交后删除 Redis 缓存 → ③ 通过 Redis Pub/Sub 发布失效消息通知所有实例删除本地 Caffeine`。
- **为何不先删缓存再更新 DB？** 高并发下线程 A 刚删缓存还没写完 DB，线程 B 读缓存未命中去查 DB 旧值并回填缓存，会造成长期脏读；“先更新 DB 再删缓存”出现并发脏数据的窗口极短。
- **Pub/Sub 丢消息兜底**：Redis Pub/Sub 是“发后即忘”的，不持久化。兜底方案是给本地 Caffeine 设置**较短的 TTL（如 5~10 分钟）**控制最终一致上限；对强一致要求场景（如作家封禁），不放本地缓存，只读 Redis。

### 2. Redisson Watchdog 什么时候不会生效？Redis 主从切换导致锁丢失怎么处理？
- **不生效条件**：调用 `tryLock(waitTime, leaseTime, unit)` 或 `lock(leaseTime, unit)` **显式传入了大于 0 的 `leaseTime`** 时，Redisson 认为你明确指定了锁租期，不会启动看门狗。
- **主从异步复制锁丢失问题**：客户端 A 在 Master 拿到锁，Master 异步复制到 Slave 前突然宕机，Slave 升为新 Master 后没有这把锁，客户端 B 也能加锁成功，导致互斥失效。
- **权衡方案**：互联网高并发业务通常**接受该极小概率窗口**，靠数据库唯一索引（如 `uk_bookId_userId`）或状态机做最终幂等兜底；若强金融级场景不可接受，可采用 Redlock（争议与成本高）或改用 CP 型中间件（ZooKeeper / etcd），牺牲部分可用性与吞吐换取强一致。

### 3. 同类内部 `this.methodB()` 调用为什么会让 `@CachePut`、`@Transactional`、`@Lock` 失效？除了拆成两个 Bean，还有哪两种办法？
- **失效根因**：Spring AOP 默认基于动态代理（CGLIB 子类代理或 JDK 接口代理）。外部注入的是代理对象，调用会经过拦截器链增强；但进入目标方法后使用 `this.` 调用同类另一方法，绕过了代理对象，直接执行原始目标方法。
- **除了拆分成独立 Service/Manager Bean 外的两种解法**：
  1. **注入自身代理（或 `ApplicationContext.getBean` 获取代理）**：如通过构造器/Setter 注入或 `@Lazy` 注入自身 Bean，用代理引用调用 `self.methodB()`；
  2. **使用 `AopContext.currentProxy()`**：在启动类加 `@EnableAspectJAutoProxy(exposeProxy = true)`，方法内通过 `((BookInfoCacheManager) AopContext.currentProxy()).cachePutBookInfo(id)` 显式走当前线程绑定的代理对象调用。
