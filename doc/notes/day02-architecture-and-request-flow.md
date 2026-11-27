# Novel 项目复盘 02：核心表设计与 HTTP 请求全链路源码剖析

> **主题定位**：核心表结构与索引诊断、HTTP 请求洋葱全链路（Filter → Interceptor → AOP → 序列化/异常）  
> **涵盖范围**：数据库垂直拆分与索引体检、Servlet Filter 链、Spring MVC 拦截器链、典型源码缺陷剖析  
> **核心源码**：`doc/sql/`、`NovelApplication.java`、`core/filter/`、`core/interceptor/`、`core/aspect/`

---

## 一、核心数据库设计与索引剖析

源码文件：`doc/sql/novel.sql/novel_struc.sql`

### 1. 两个高分设计亮点

- **冷热与大字段垂直拆分（`book_info` / `book_chapter` / `book_content`）**
  - `book_info` 存书籍基础信息，`book_chapter` 存章节目录（字数、章节号），`book_content` 单独存放 `MEDIUMTEXT` 正文。
  - **为什么拆？** InnoDB 数据页默认 **16KB**。如果把几 KB 甚至几十 KB 的正文塞进章节目录表，一页存不下几行数据，会导致目录查询时 B+Tree 变高（更多磁盘 IO），同时大文本会迅速挤爆 InnoDB Buffer Pool 缓冲池。垂直拆分后，也为后续仅对 `book_content` 做 ShardingSphere 水平分表铺平了道路。
- **反范式冗余消除多表 JOIN**
  - `book_info` 直接冗余了 `category_name`、`author_name`、`last_chapter_name` 等展示字段。门户列表和首页检索无需关联分类表、作家表、章节表，单表即可出结果。
- **唯一索引兜底防重**
  - `user_bookshelf`、`user_read_history` 建了联合唯一索引 `uk_userId_bookId`；
  - `book_comment` 建了联合唯一索引 `uk_bookId_userId`（同一用户对同一本书防重复刷主评）。

### 2. 源码挖出的 3 个真实表设计隐患（Day 15 慢 SQL 优化素材）

1. **全库存在冗余唯一索引 `UNIQUE KEY pk_id (id)`**
   - 几乎每张表已有 `PRIMARY KEY (id)`，又额外建了一个 `UNIQUE KEY pk_id (id)`。每多一棵辅助索引 B+Tree，就会白白增加写入维护成本和磁盘占用。
2. **`book_chapter` 存在最左前缀冗余索引**
   - 表中已有 `UNIQUE KEY uk_bookId_chapterNum (book_id, chapter_num)`，却又多建了单列 `KEY idx_bookId (book_id)`。按最左前缀原则，`uk_bookId_chapterNum` 已完全覆盖按 `book_id` 的查询，单列 `idx_bookId` 属于冗余索引。
3. **`book_info` 缺失高频排序与筛选索引**
   - 业务上高频按 `category_id` 查最新更新（`last_chapter_update_time`）、按 `visit_count` / `word_count` 排行，但目前只有 `idx_createTime` 和 `idx_lastChapterUpdateTime`，缺少 `(category_id, last_chapter_update_time)` 等联合索引，数据量上来后极易触发全表扫描 + `Using filesort`。

> **工程小结**：垂直拆大字段（保 16KB 页密度与 Buffer Pool）、适度反范式去 JOIN、按最左前缀清理冗余 `idx_bookId` 与重复 `pk_id` 索引。

---

## 二、HTTP 请求全链路总览（洋葱模型）

### 1. 竖向流程图

```mermaid
flowchart TB
    Req["HTTP Request (Tomcat 虚拟线程)"] --> F1["Filter 1: SecurityFilterChain<br/>仅匹配 /actuator/**, 业务 /api/** 直接放行"]
    F1 --> F2["Filter 2: CorsFilter<br/>处理跨域响应头与 OPTIONS 预检"]
    F2 --> F3["Filter 3: LogbookFilter<br/>HTTP 请求/响应日志 + 敏感字段脱敏"]
    F3 --> F4["Filter 4: XssFilter<br/>装饰器包装 getParameterValues 清洗 Query/Form"]
    F4 --> DS["DispatcherServlet (Spring MVC 核心分发)"]
    DS --> I0["Interceptor order=0: FlowLimitInterceptor<br/>Sentinel 全局匀速排队 2000 QPS + 单 IP 防刷"]
    I0 --> I1["Interceptor order=1: FileInterceptor<br/>仅 /image/** 直接写流并 return false"]
    I1 --> I2["Interceptor order=2: AuthInterceptor<br/>强认证: 策略模式 + JWT + UserHolder"]
    I2 --> I3["Interceptor order=3: TokenParseInterceptor<br/>弱认证: 仅 /front/book/content/* 可选解析"]
    I3 --> Arg["参数解析与校验<br/>GlobalJsonDeserializer(JSON XSS) + @Valid"]
    Arg --> Biz["Controller → Service → Manager → DAO<br/>(@Lock 分布式锁 / SortOrderValidationAspect)"]
    Biz -->|抛异常| Ex["CommonExceptionHandler (@RestControllerAdvice)"]
    Biz -->|正常返回| Ser["Jackson 序列化<br/>(Long 转 String 防 JS 精度丢失)"]
    Ex --> AC["afterCompletion 逆序清理 (UserHolder.clear)"]
    Ser --> AC
    AC --> Resp["退出 Filter 链 (Logbook 打印响应) → 返回客户端"]
```

### 2. 纯文本缩进流转图（兼容无 Mermaid 阅读器）

```text
HTTP Request（Tomcat 虚拟线程）
└─ [Servlet Filter 链]
   ├─ 1. SecurityFilterChain：仅拦截 /actuator/**，/api/** 跳过
   ├─ 2. CorsFilter：写入 CORS 头并放行 OPTIONS 预检
   ├─ 3. LogbookFilter：记录请求报文并脱敏 Authorization/password
   └─ 4. XssFilter：用 XssHttpServletRequestWrapper 清洗 Query/Form 参数
      └─ [DispatcherServlet]
         ├─ 5. Interceptor order=0：FlowLimitInterceptor（Sentinel 全局+IP 限流）
         ├─ 6. Interceptor order=1：FileInterceptor（/image/** 写图片流并截断）
         ├─ 7. Interceptor order=2：AuthInterceptor（强认证：策略路由 + UserHolder）
         ├─ 8. Interceptor order=3：TokenParseInterceptor（弱认证：小说正文可选解析）
         ├─ 9. 参数绑定：GlobalJsonDeserializer（JSON 体 XSS）+ @Valid 校验
         ├─ 10. 业务执行：Controller → Service(@Lock) → Manager → DAO(@ValidateSortOrder)
         ├─ 11. 出口处理：RestResp 序列化（Long→String）或 CommonExceptionHandler 兜底
         └─ 12. 逆序收尾：postHandle → afterCompletion(UserHolder.clear) → Logbook 输出响应
```

---

## 三、逐层源码精读

### 第一阶段：Servlet Filter 链（`DispatcherServlet` 之前）

Filter 由 Servlet 容器（Tomcat）托管，所有请求最先经过此处。

#### 1. `SecurityFilterChain`
- **源码**：`NovelApplication.java`（第 56-63 行）
- **核心逻辑**：通过 `.securityMatcher(EndpointRequest.toAnyEndpoint())` 将 Spring Security 生效范围严格限定在 Actuator 监控端点（`/actuator/**`），要求 `ENDPOINT_ADMIN` 角色和 HTTP Basic 认证。
- **常见疑问**：为什么引了 `spring-boot-starter-security`，普通业务接口却没被全拦成 401？就因为这行 `securityMatcher` 把普通 `/api/**` 放行了。

#### 2. `CorsFilter`
- **源码**：`core/config/CorsConfig.java`（第 24-42 行）
- **核心逻辑**：读取 `novel.cors.allow-origins` 白名单，开启 `allowCredentials(true)`，拦截 `/**`。
- **为何放 Filter 而不是 `WebMvcConfigurer`？** 浏览器跨域会先发不带 `Authorization` 头的 `OPTIONS` 预检请求。放在 Filter 层能在 `AuthInterceptor` 之前响应预检，避免被 401 拦死。
- **规范细节**：`allowCredentials(true)` 时，`AllowedOrigin` 不能写 `*`，必须显式配置域名。

#### 3. `LogbookFilter`
- **源码**：`core/config/LogbookConfig.java`（第 18-35 行）+ `application.yml`（第 213-223 行）
- **核心逻辑**：自动记录 HTTP 请求与响应日志；配置中排除了 `OPTIONS`、`/actuator/**`、Swagger、二进制流与 `multipart/form-data`（防大文件刷爆日志），并在 `obfuscate` 中自动脱敏 `Authorization` 头与 `password` 参数。

#### 4. `XssFilter` + `XssHttpServletRequestWrapper`
- **源码**：`core/filter/XssFilter.java`（第 28-74 行）、`core/wrapper/XssHttpServletRequestWrapper.java`（第 14-43 行）
- **核心逻辑**：**装饰器模式**。先通过 `handleExcludeUrl` 正则放行白名单路径（如 `/system/notice/*`），其余请求用 `XssHttpServletRequestWrapper` 包装后向下传递。
- **关键盲区**：包装类只重写了 `getParameterValues()`（把 `<`、`>` 替换为 `&lt;`、`&gt;`），**只对 Query 参数和 Form 表单生效**，对 POST `@RequestBody` 的 JSON 请求体（走输入流）完全无效，JSON 体由后面的 `GlobalJsonDeserializer` 补齐。
- **源码细节观察**：
  - `values == null` 时返回了 `new String[0]` 而非 `null`，与标准 Servlet 习惯略有差异；
  - `handleExcludeUrl` 每次请求都执行 `Pattern.compile("^" + pattern)`，高并发下应改为启动时预编译缓存。

> **工程小结**：Filter 管容器级横切逻辑（Security 限定端点、CORS 挡预检、Logbook 脱敏、装饰器清 Query XSS）；`XssFilter` 拦不住 JSON Body。

---

### 第二阶段：Spring MVC Interceptor 链

源码：`core/config/WebConfig.java`（第 34-68 行）

进入 `DispatcherServlet.doDispatch()` 并匹配到 `HandlerMethod` 后，按 `order` 从小到大依次执行 `preHandle()`：

#### 1. `order(0)` `FlowLimitInterceptor`（限流防刷）
- **源码**：`core/interceptor/FlowLimitInterceptor.java`（第 46-96 行）
- **为何排第 0 位？** 恶意刷接口必须在鉴权、查 Redis/DB 之前挡住，保护下游资源。
- **3 条 Sentinel 规则**（均作用于资源 `novelResource`）：
  - **全局限流**：QPS 上限 **2000**，行为为 `CONTROL_BEHAVIOR_RATE_LIMITER`（匀速排队/漏桶效应，平滑突发流量）；
  - **单 IP 秒级防刷**：热点参数 `idx=0`（真实 IP），**50 次/秒**，超限直接拒绝；
  - **单 IP 分钟级防刷**：热点参数 `idx=0`，**1000 次/60 秒**，超限直接拒绝。
- **关键坑点**：`SphU.entry(NOVEL_RESOURCE, EntryType.IN, 1, ip)` 进入后，`finally` 里的 `entry.exit(1, ip)` **必须传入完全一致的 `ip` 参数**，否则热点统计计数会错乱。触发 `BlockException` 时直接写入 `USER_REQ_MANY` JSON 并 `return false`。

#### 2. `order(1)` `FileInterceptor`（静态图片输出）
- **源码**：`core/interceptor/FileInterceptor.java`（第 21-42 行）
- **核心逻辑**：仅拦截 `/image/**`，读取 `fileUploadPath + requestUri` 写入 `response.getOutputStream()`，设置 10 天 `expires` 缓存头，随后 **`return false` 直接结束请求**（不进 Controller）。
- **安全讨论点**：直接拼接 `requestUri`，生产加固时建议校验 `canonicalPath.startsWith(baseDir)` 防止路径穿越。

#### 3. `order(2)` `AuthInterceptor`（强认证核心）
- **源码**：`core/interceptor/AuthInterceptor.java`（第 27-88 行）、`core/auth/*`、`core/util/JwtUtils.java`
- **拦截范围**：`/api/front/user/**`、`/api/front/resource/image`、`/api/author/**`、`/api/admin/**`（放行前台登录/注册与后台登录）。
- **策略模式动态路由**：
  - Spring 自动将所有 `AuthStrategy` Bean 注入 `Map<String, AuthStrategy>`：
    - `frontAuthStrategy` → `FrontAuthStrategy`
    - `authorAuthStrategy` → `AuthorAuthStrategy`
    - `adminAuthStrategy` → `AdminAuthStrategy`（当前为 TODO 空实现）
  - 截取 URI `/api/{systemName}/...` 拼出 `{systemName}AuthStrategy`，直接从 Map 取策略执行，彻底消灭 `if-else`。
- **认证内部流程**：
  1. `AuthStrategy.authSSO()`（接口 `default` 方法下沉复用）：校验 Token 非空 → `JwtUtils.parseToken` 用 HMAC-SHA 验签并核对 Header 中的 `systemKeyHeader == "front"`（**实现多端 Token 隔离**）→ 查 `UserInfoCacheManager` 确认用户存在 → `UserHolder.setUserId(userId)` 写入 `ThreadLocal`。
  2. `AuthorAuthStrategy` 额外逻辑：对 `/api/author/register` 和 `/api/author/status` 免作家身份校验（允许普通用户查询状态与注册作家）；其余接口查 `AuthorInfoCacheManager` 校验作家存在且 `status == 0`（未被封禁），通过后写入 `UserHolder.setAuthorId(authorId)`。
- **JWT 注意事项**：`JwtUtils.generateToken` 目前未调用 `.setExpiration(...)`，即原代码签发的 Token **无过期时间**，这是后续进行 Token 续期与踢下线加固时的典型改进点。

#### 4. `order(3)` `TokenParseInterceptor`（弱认证）
- **源码**：`core/interceptor/TokenParseInterceptor.java`（第 21-49 行）
- **核心逻辑**：仅拦截 `/api/front/book/content/*`（章节阅读）。
- **为什么拆成弱认证？** 免费章节必须允许游客直接读，但 VIP 章节需要识别用户 ID 校验是否购买。因此有 Token 就解析放进 `UserHolder`，无 Token 直接放行，最后在 `afterCompletion` 清理 `UserHolder`。

> **工程小结**：限流放第 0 位护下游；`AuthInterceptor` 用 Spring Map 注入实现策略模式、`default` 方法复用 SSO、`systemKeyHeader` 隔离多端；强弱认证拆分兼顾游客与付费鉴权。

---

### 第三阶段：参数反序列化、校验与 AOP 切面

1. **JSON XSS 第二道防线（`GlobalJsonDeserializer`）**
   - 源码：`core/json/deserializer/GlobalJsonDeserializer.java`（第 16-31 行）
   - `@JsonComponent` 注册全局 `StringDeserializer`，在反序列化 `@RequestBody` 时对所有字符串字段执行 `<`、`>` 转义，补齐 `XssFilter` 的 JSON 盲区。
2. **JSR-303 参数校验（`@Valid`）**
   - 不满足 DTO 注解校验时抛出 `MethodArgumentNotValidException`（继承自 `BindException`），直接跳转全局异常处理器，不进入方法体。
3. **四层执行与两个核心 AOP 切面**
   - 链路：`Controller` → `Service` → `Manager` → `DAO/Mapper`
   - **切面 1 `@Lock`（`LockAspect`）**：基于 AOP + SpEL 解析 `@Key` + Redisson 分布式锁，防止重复提交与并发写冲突。
   - **切面 2 `@ValidateSortOrder`（`SortOrderValidationAspect` + `SortWhitelistUtil`）**：
     - 切点：`execution(* io.github.xxyopen.*.dao.mapper.*Mapper.*(..))`；
     - 场景：`BookInfoMapper.searchBooks` 在 XML 中使用 `order by ${condition.sort} desc`（MyBatis 中 `#{}` 会加单引号导致排序失效，必须用 `${}`，从而引入 SQL 注入风险）；
     - 防护：切面在执行 Mapper 前拦截带 `@ValidateSortOrder` 的参数，用白名单强制清洗：列名仅允许 `last_chapter_update_time`、`word_count`、`visit_count`（非法一律降级为 `id`），排序方向仅允许 `asc`、`desc`（非法降级为 `asc`）。

> **工程小结**：`ORDER BY` 无法用 `#{}` 预编译，必须用 `${}` + AOP 白名单切面从 DAO 入口彻底封死 SQL 注入。

---

### 第四阶段：响应序列化、全局异常与收尾清理

1. **正常返回与 Long 精度防丢失**
   - `application.yml` 第 14 行配置 `write-numbers-as-strings: true`，Jackson 自动把 19 位雪花 ID（如 `1431630596354977793`）序列化为 JSON 字符串，避免前端 JS `Number`（安全整数上限约 16 位）出现精度截断。
   - `WebConfig.java` 第 15 行专门提醒**不要加 `@EnableWebMvc`**，否则会关闭 `WebMvcAutoConfiguration` 自动配置，导致上述 Jackson 全局配置失效。
2. **全局异常处理（`CommonExceptionHandler`）**
   - 源码：`core/common/exception/CommonExceptionHandler.java`（第 20-59 行）
   - `@RestControllerAdvice` 按类捕获：`NoResourceFoundException`（404）→ `BindException`（参数错误）→ `BusinessException`（业务错误码）→ `Exception`（系统兜底错误）。
   - **经典考点**：`@RestControllerAdvice` 只能拦截 **`DispatcherServlet` 内部**抛出的异常；如果 **Filter 层**抛出未捕获异常，会绕过它直接掉进 Tomcat 默认错误页。
3. **洋葱逆序收尾**
   - `postHandle`（无异常时逆序执行）→ `afterCompletion`（`preHandle` 返回 `true` 时必逆序执行，`UserHolder.clear()` 清理 `ThreadLocal`）→ `LogbookFilter` 打印完整响应 → 释放 Tomcat 虚拟线程。

> **工程小结**：不加 `@EnableWebMvc` 才能保住 Jackson `Long` 转 `String` 配置；`@RestControllerAdvice` 管不到 Filter 层异常。

---

## 四、两个真实请求完整串联

### 案例 A：带 XSS 和 SQL 注入试探的搜索请求
`GET /api/front/search/books?keyword=<script>a</script>&sort=visit_count;DROP TABLE book_info`

1. `SecurityFilterChain` 不匹配 actuator → 放行；
2. `CorsFilter` 加跨域头 → `LogbookFilter` 记日志；
3. `XssFilter` 清洗 Query 参数：`keyword` 变为 `&lt;script&gt;a&lt;/script&gt;`；
4. `FlowLimitInterceptor` 检查全局与 IP 频次 → 放行；
5. 跳过 `FileInterceptor` / `AuthInterceptor` / `TokenParseInterceptor`；
6. 进入 `SearchController` → `DbSearchServiceImpl` → `BookInfoMapper.searchBooks`；
7. **`SortOrderValidationAspect` 拦截**，发现 `sort` 不在白名单，强制改写为 `"id"`；
8. 安全执行 `order by id desc` → `Long` 字段转字符串返回。

### 案例 B：作家发布新书（JSON + JWT）
`POST /api/author/book`（Header 带 `Authorization: <JWT>`，Body 为 JSON）

1. 过 Filter 链（`XssFilter` 对 JSON 无效）→ `FlowLimitInterceptor` 限流放行；
2. `AuthInterceptor` 解析 URI 得 `"author"` → 路由至 `AuthorAuthStrategy` → `JwtUtils` 验签与隔离校验 → 写入 `UserHolder` 的 `userId` 和 `authorId`；
3. Jackson 反序列化 JSON Body 时，**`GlobalJsonDeserializer`** 对书名、简介做 `<`/`>` 转义；
4. `@Valid` 校验 DTO → `AuthorController` → `BookServiceImpl` 直接通过 `UserHolder.getAuthorId()` 拿作家 ID（不信任前端传参，防越权）；
5. 返回 JSON → `AuthInterceptor.afterCompletion()` 调 `UserHolder.clear()`。

---

## 五、源码级隐藏 Bug & 隐患清单

1. **`AuthInterceptor` 异常分支 `ThreadLocal` 泄漏隐患**
   - **位置**：`AuthInterceptor.java`（第 54-64 行）与 `AuthorAuthStrategy.java`（第 47-61 行）
   - **触发路径**：普通用户调用 `/api/author/book` → `authSSO` 先执行了 `UserHolder.setUserId(userId)` → 随后作家身份校验失败抛出 `BusinessException` → `AuthInterceptor.preHandle` 捕获异常并返回 **`false`**。
   - **后果**：Spring MVC 源码规定，**只有 `preHandle` 返回 `true` 的拦截器才会回调 `afterCompletion`**！因此 `UserHolder.clear()` 根本不会执行。在传统线程池复用场景下会造成**用户串号 + 内存泄漏**。（虽然当前开启了 Java 21 虚拟线程掩盖了线程复用串号，但代码本身属于明确缺陷，应在 `catch` 块显式补上 `UserHolder.clear()`）。
2. **`JwtUtils` 签发 Token 无过期时间**：无 `exp` 声明，无法自动失效，需配合过期时间 + Redis 黑名单或双 Token 机制加固。
3. **`XssFilter` 每次请求重复编译正则**：`Pattern.compile("^" + pattern)` 应提取为静态或构造期预编译列表。
4. **`GlobalJsonDeserializer` 潜在空指针**：`jsonParser.getValueAsString()` 若遇到异常 null 场景直接 `.replace(...)` 存在 NPE 风险，应做判空保护。
5. **`FileInterceptor` 路径拼接未规范化**：直接 `fileUploadPath + requestUri` 缺少 `../` 规范路径前缀校验。

---

## 六、关键设计权衡与边界问题复盘

### 1. Filter 和 Interceptor 有什么区别？为什么 `XssFilter` / `CorsFilter` 放 Filter，而限流/鉴权放 Interceptor？
- **规范与时机**：Filter 属于 Servlet 规范，在 `DispatcherServlet` 之前执行，能拦所有静态资源和预检请求，拿不到 Spring `HandlerMethod`；Interceptor 属于 Spring MVC，在 `DispatcherServlet` 内部，可直接注入 Spring Bean、拿到目标控制器信息，且异常可被 `@RestControllerAdvice` 捕获。
- **分工理由**：CORS 要在 `OPTIONS` 预检阶段就拦截响应（避免撞上鉴权拦截器）；XSS 包装请求需要替换底层 `HttpServletRequest` 对象传给后续流程，因此放 Filter；而限流、鉴权需要注入业务 `CacheManager` / `ObjectMapper` Bean、且需要统一的 JSON 业务异常体系，因此放 Interceptor。

### 2. `ThreadLocalMap` 的 Key 已经是弱引用了，为什么还会内存泄漏？Java 21 虚拟线程下不调 `remove()` 还有风险吗？
- **泄漏原理**：`Entry` 继承 `WeakReference<ThreadLocal<?>>`，Key 是弱引用，当外部 `ThreadLocal` 强引用置空后，GC 会回收 Key，导致 `Entry` 的 Key 变为 `null`；但 **Value 依然被当前 `Thread` → `ThreadLocalMap` → `Entry` 强引用**！只要线程活着不退出，Value 就永远无法回收。
- **虚拟线程下的风险**：Java 21 虚拟线程通常是“一请求一新建、用完即销毁”（不再池化复用），线程销毁时 `threadLocals` 会随之释放，确实大幅降低了跨请求串号风险；但只要**业务中出现耗时阻塞、或部分异步线程池依然沿用平台线程池复用**，不调 `remove()` 依然有 OOM 和串号隐患，因此 `finally` / `catch` / `afterCompletion` 显式 `remove()` 仍是铁律。

### 3. 如果新增「漫画后台 `/api/comic/**`」需要独立鉴权，当前设计要改几个类？URI 截取有什么边界漏洞？
- **扩展改动**：遵循开闭原则，只需新增 1 个 `ComicAuthStrategy`（实现 `AuthStrategy` 并加 `@Component("comicAuthStrategy")`），以及在 `WebConfig` 的 `AuthInterceptor` 中补充 `.addPathPatterns("/api/comic/**")`，`AuthInterceptor` 代码一行不用改。
- **边界漏洞**：`AuthInterceptor` 第 49-51 行假设 URI 去掉 `/api/` 后一定还有 `/`（`subUri.indexOf("/")`），如果某天配置了只有两段的路径如 `/api/comic`（后面没有子路径），`indexOf("/")` 返回 `-1`，会直接抛出 `StringIndexOutOfBoundsException` 导致 500 报错；更稳妥的做法是判 `-1` 保护或解析固定路径段。
