# Novel 项目复盘 13-14：Spring AI SSE 流式写作与 Vue 3 全栈闭环

> **主题定位**：Spring AI 流式工程化升级与前后端 SSE 联调闭环  
> **涵盖范围**：`ChatClient.stream()` + `SseEmitter`、干净 `WebClient.Builder` 隔离、Logbook/异步拦截器排雷、Redis Lua 滑动窗口限流与日额度、防越权前文上下文、Vue 3 `fetch` 流式打字机与真实 API 联调  
> **核心源码**：[AiConfig.java](../../src/main/java/io/github/xxyopen/novel/core/config/AiConfig.java)、[AiProperties.java](../../src/main/java/io/github/xxyopen/novel/core/config/AiProperties.java)、[LogbookConfig.java](../../src/main/java/io/github/xxyopen/novel/core/config/LogbookConfig.java)、[AuthInterceptor.java](../../src/main/java/io/github/xxyopen/novel/core/interceptor/AuthInterceptor.java)、[FlowLimitInterceptor.java](../../src/main/java/io/github/xxyopen/novel/core/interceptor/FlowLimitInterceptor.java)、[AiQuotaManager.java](../../src/main/java/io/github/xxyopen/novel/manager/redis/AiQuotaManager.java)、[AuthorAiServiceImpl.java](../../src/main/java/io/github/xxyopen/novel/service/impl/AuthorAiServiceImpl.java)、[AuthorAiController.java](../../src/main/java/io/github/xxyopen/novel/controller/author/AuthorAiController.java)、[BookVisitCountManager.java](../../src/main/java/io/github/xxyopen/novel/manager/redis/BookVisitCountManager.java)  
> **配套前端**：`novel-front-web` 下 `src/api/author.js`、`src/composables/useAuthorAiStream.js`、`src/views/author/ChapterAdd.vue`、`src/views/author/ChapterUpdate.vue`、`src/views/BookRank.vue`、`src/components/home/BookVisitRank.vue`

---

## 一、Spring AI SSE 流式写作全链路架构

```mermaid
flowchart TD
    UI["Vue 3 作家写作页<br/>fetch + ReadableStream + AbortController"] -->|"POST /api/author/ai/{action}/stream<br/>Authorization + JSON"| Sent["FlowLimitInterceptor<br/>(DispatcherType.ASYNC 放行)"]
    Sent --> Auth["AuthInterceptor (AsyncHandlerInterceptor)<br/>AuthorAuthStrategy 校验 + afterConcurrentHandlingStarted 清 ThreadLocal"]
    Auth --> Valid["AuthorAiServiceImpl 前置校验<br/>1.文本长度<=4000 2.续写bookId/chapterId归属(IDOR防越权) 3.HTML清洗前文<=1500字"]

    Valid -->|校验失败| JsonErr["CommonExceptionHandler 返回 application/json RestResp<br/>(Controller 不硬锁 produces=text/event-stream)"]
    Valid -->|校验通过| Lua{"AiQuotaManager.acquire()<br/>Redis Lua 原子脚本 (Fail-Closed)"}

    Lua -->|"-1 窗口频控超限 (10次/60s)"| E429["业务异常 A3101 -> JSON 错误提示"]
    Lua -->|"-2 日额度耗尽 (50次/日)"| EQuota["业务异常 A3102 -> JSON 错误提示"]
    Lua -->|"1 放行扣减"| Emit["创建 SseEmitter (120s, Cache-Control:no-cache, X-Accel-Buffering:no)<br/>下发 event:meta (剩余额度 + hasContext)"]

    Emit -->|"独立干净 WebClient.Builder + JdkClientHttpConnector"| LLM["Spring AI ChatClient.stream().content() -> OpenAI 兼容网关"]
    LLM -->|"chunk 到达"| Delta["SSE_OBJECT_MAPPER 单行 JSON -> event:delta"]
    LLM -->|"流正常结束"| Done["event:done (ttftMs, durationMs, totalChars) -> complete()"]
    LLM -->|"首字前异常"| Refund["Lua 安全 DECR 退还 1 次日额度 -> event:error(refunded=true)"]
    LLM -->|"首字后异常"| NoRefund["不退额度 -> event:error(refunded=false)"]
    UI -->|"点击停止生成 / 切页卸载<br/>abortController.abort()"| Cancel["SseEmitter.onCompletion/onError -> Disposable.dispose()<br/>立即中止上游大模型响应停止计费"]
```

纯文本兼容流程图：

```text
[请求前置防线]
Vue 3 fetch(POST JSON, AbortController) ─▶ FlowLimit(跳过ASYNC) ─▶ Auth(AsyncHandlerInterceptor 异步开始即清ThreadLocal)
   ├─ 输入长度校验 + 续写 bookId/chapterId 作家归属校验(防IDOR) + 前文 HTML 清洗拼装(<=1500字)
   └─ Redis Lua 原子校验: ZSet 滑动窗口(10次/60s) + 当日额度(50次/日) [Fail-Closed]
         ├─ 拦截 ─▶ CommonExceptionHandler 返回标准 JSON RestResp (未污染 SSE)
         └─ 放行 ─▶ SseEmitter(no-cache, X-Accel-Buffering:no) ─▶ 下发 event:meta

[流式吐字与生命周期闭环]
ChatClient.stream().content() [独立 WebClient.Builder + JdkClientHttpConnector，隔离 write-numbers-as-strings]
   ├─ 收到首字记录 ttftMs ─▶ SSE_OBJECT_MAPPER 单行 JSON 发 event:delta ─▶ 前端 TextDecoder({stream:true}) 按 \r?\n\r?\n 解包打字机渲染
   ├─ 正常完成 ─▶ event:done(ttftMs, totalChars, quotaRemaining) ─▶ emitter.complete()
   ├─ 首字前异常 ─▶ Lua 退还 1 次日额度 ─▶ event:error(refunded:true)
   └─ 用户点击"停止生成" ─▶ abortController.abort() ─▶ 客户端断开触发 Disposable.dispose() 立即中止上游扣费
```

---

## 二、核心源码逐行精讲（6 大工程设计与排雷细节）

### 1. Spring AI 1.0.0 流式调用的“隐形炸弹”：`WebClient.Builder` 与 `write-numbers-as-strings`
- 源码：[AiConfig.java](../../src/main/java/io/github/xxyopen/novel/core/config/AiConfig.java#L20-L54)、[application.yml](../../src/main/resources/application.yml#L9-L15)
- **踩坑根因**：项目为防止前端 JavaScript 丢失 `Long` 主键精度，全局开启了 `spring.jackson.generator.write-numbers-as-strings: true`。原项目 [AiConfig.java](../../src/main/java/io/github/xxyopen/novel/core/config/AiConfig.java#L34-L42) 只配置了同步 `RestClient.Builder` 供 `.call()` 使用；但通过 `javap` 检查 `OpenAiChatAutoConfiguration`（Spring AI 1.0.0）可知，**`.stream()` 流式接口底层切换为响应式 `WebClient.Builder`**！若不单独提供干净的 `WebClient.Builder` Bean，Spring Boot 自动装配的 `WebClient` 会复用全局 Jackson 编码器，把发往大模型的 `"temperature": 0.7` 序列化成 `"temperature": "0.7"`，直接触发 HTTP 400 参数非法错误。
- **解法**：在 `AiConfig` 中显式声明干净的 `WebClient.Builder` Bean，底层使用 Java 21 原生 `java.net.http.HttpClient` + `JdkClientHttpConnector`（无需额外引入 `reactor-netty-http` 依赖），彻底与全局 Web Jackson 隔离。

### 2. 三处容器级 SSE 拦截排雷：Logbook 缓冲、Async 二次派发与 ThreadLocal 泄漏
- 源码：[LogbookConfig.java](../../src/main/java/io/github/xxyopen/novel/core/config/LogbookConfig.java#L19-L40)、[AuthInterceptor.java](../../src/main/java/io/github/xxyopen/novel/core/interceptor/AuthInterceptor.java#L28-L100)、[FlowLimitInterceptor.java](../../src/main/java/io/github/xxyopen/novel/core/interceptor/FlowLimitInterceptor.java#L71-L78)
- **排雷 1（Logbook 吞流）**：项目接入了 `zalando/logbook` 记录完整 HTTP 请求与响应体。对于 `SseEmitter` 流式响应，Logbook 缓冲响应体会破坏分块实时推送效果，因此在 `LogbookConfig` 中排除 `/api/author/ai/**` 与 `text/event-stream`。
- **排雷 2（`DispatcherType.ASYNC` 二次派发）**：Servlet 3.0+ 异步响应（`SseEmitter`）结束时，容器会发起一次 `ASYNC` 类型的二次 `DispatcherServlet` 派发。若拦截器不识别 `DispatcherType.ASYNC`，会导致单次 AI 请求在结束时被 `FlowLimitInterceptor` 重复计入 Sentinel 限流，并在 `AuthInterceptor` 再次鉴权（若期间 token 临界过期还会报错）。两处拦截器都在 `preHandle` 入口显式放行 `DispatcherType.ASYNC`。
- **排雷 3（`ThreadLocal` 泄漏时机）**：`SseEmitter` 返回后，初始 Servlet 工作线程立即释放回 Tomcat 线程池，此时 **`afterCompletion` 尚未触发**！必须让 `AuthInterceptor` 实现 `AsyncHandlerInterceptor`，并在 **`afterConcurrentHandlingStarted`** 中立刻调用 `UserHolder.clear()`，彻底杜绝异步场景下 `ThreadLocal` 内存泄漏与用户串号；同时在同步线程入口提前提取 `userId`/`authorId` 传给异步回调，避免 Reactor 线程读不到 `UserHolder`。

### 3. SSE 事件协议与双层“换行/引号”排雷
- 源码：[AuthorAiServiceImpl.java](../../src/main/java/io/github/xxyopen/novel/service/impl/AuthorAiServiceImpl.java#L194-L320)、[AuthorAiController.java](../../src/main/java/io/github/xxyopen/novel/controller/author/AuthorAiController.java#L49-L80)
- **为什么用 `SSE_OBJECT_MAPPER` 把每个 chunk 包装为 `{"content":"..."}` 单行 JSON？**
  - 小说正文天然包含大量 `\n\n` 分段换行符；若直接发送裸文本，SSE 协议本身以 `\n\n` 作为事件分隔符，原始换行会被截断甚至解析成多个碎片事件！
  - 同时，调用 `SseEmitter.event().name("delta").data(json)` 时**不传入 `MediaType.APPLICATION_JSON` 参数**，防止 Spring `StringHttpMessageConverter` 与 Jackson 叠加造成双重引号转义（`"\"黑影\""`）。
- **为什么 Controller 方法不硬锁 `produces = MediaType.TEXT_EVENT_STREAM_VALUE`？**
  - 本方案在返回 `SseEmitter` **之前**同步完成参数校验、防越权校验和 Redis 额度扣减；若不通过，会抛出 `BusinessException` 交由 `CommonExceptionHandler` 返回 `RestResp<Void>`（JSON）。如果方法签名写死 `produces = "text/event-stream"`，Spring MVC 无法把 `RestResp` 序列化成 `text/event-stream`，就会抛出 `HttpMessageNotWritableException` 掩盖真实的业务错误码！不写死 `produces` 后：`SseEmitter` 成功时自动响应 `Content-Type: text/event-stream`，前置失败时自动响应 `application/json`，前端同一套 `fetch` 逻辑即可优雅分流处理。

### 4. Redis Lua 原子滑动窗口限流 + 日额度管控 + 首字前退额
- 源码：[AiQuotaManager.java](../../src/main/java/io/github/xxyopen/novel/manager/redis/AiQuotaManager.java#L42-L194)、[AiQuotaManagerTest.java](../../src/test/java/io/github/xxyopen/novel/manager/redis/AiQuotaManagerTest.java)
- **结构设计**：
  - `novel:ai:rateLimit:{userId}`（Redis ZSet）：`score = 毫秒时间戳`，`member = nowMs + ":" + UUID`（防高并发同毫秒覆盖），`ZREMRANGEBYSCORE` 清理过期窗口后校验 `ZCARD < rateLimit`；
  - `novel:ai:dailyQuota:{yyyyMMdd}:{userId}`（Redis String 计数器）：按 `Asia/Shanghai` 自然日计算至次日零点 TTL + 60s，同一段 Lua 脚本内先校验两道限制均通过后再 `ZADD` + `INCR`，**保证并发请求不会透支日额度，也不会误被限流拦截后白扣额度**；
  - **单元测试抓出的隐蔽 Bug**：最初使用 `DateTimeFormatter.BASIC_ISO_DATE` 直接格式化 `ZonedDateTime` 会生成 `"20261203+0800"`（带偏移量），`AiQuotaManagerTest` 第一时间暴露后修正为 `DateTimeFormatter.ofPattern("yyyyMMdd")`。
- **异常策略（Fail-Closed + 公平退额）**：
  - **Fail-Closed**：`AiQuotaManager.acquire()` 遇到 Redis 宕机或超时直接拒绝请求（`C0100`），保护昂贵的第三方大模型 API Key 账单；
  - **首字前退还**：若模型网关超时或报 502 且**首字尚未输出**（`!firstTokenReceived.get()`），调用 `REFUND_DAILY_QUOTA_SCRIPT`（Lua 判 `> 0` 后 `DECR`）退还 1 次日额度；若已经吐出首字或用户主动停止，则不退还。

### 5. 防 IDOR 越权与前文上下文拼装 + 客户端断流即时停费
- 源码：[AuthorAiServiceImpl.java](../../src/main/java/io/github/xxyopen/novel/service/impl/AuthorAiServiceImpl.java#L240-L430)
- **防 IDOR 越权**：续写支持可选传入 `bookId` / `chapterId` 自动读取前两章正文作为上下文，在查询前先强校验 `bookInfo.getAuthorId().equals(authorId)`，并校验 `chapterId` 与 `bookId` 归属一致性，杜绝恶意用户伪造他人 `bookId`/`chapterId` 偷窥未发布或 VIP 付费章节。
- **上下文清洗与窗口截断**：清洗 `<p>`、`<br/>` 等 HTML 标签并按 `novel.ai.context-max-chars=1500` 截断（超长时优先保留最靠近续写结尾的近章内容）；同步修复了原项目缩写接口 `100/ratio` 整除失真与潜在除零问题。
- **断流即时中止上游请求**：将 `Flux.subscribe(...)` 返回的 `Disposable` 存入 `AtomicReference`，在 `emitter.onCompletion` / `onTimeout` / `onError` 中第一时间调用 `disposable.dispose()`，前端点击“停止生成”或关闭页面后后端立即取消向大模型网关的 HTTP 流读取，避免空跑浪费 Token。

### 6. Vue 3 `fetch` + `ReadableStream` 拆帧解包 & 实时点击榜联调
- 源码（`novel-front-web`）：`src/api/author.js`、`src/composables/useAuthorAiStream.js`、`src/views/author/ChapterAdd.vue`、`src/views/author/ChapterUpdate.vue`、`src/views/BookRank.vue`、`src/components/home/BookVisitRank.vue`
- **为什么不用原生 `EventSource` 而用 `fetch` + `ReadableStream`？**
  - 原生 `EventSource` 仅支持 `GET` 请求且**不支持自定义 `Authorization` 请求头**，无法传输动辄上千字的章节正文与鉴权 JWT；
  - 本方案使用 `fetch` 发起 `POST` JSON 请求，通过 `AbortController` 实现一键中断与组件卸载自动清理；使用 `new TextDecoder('utf-8')` + `decoder.decode(value, { stream: true })` 解决 UTF-8 中文多字节字符跨越 TCP 分包被截断成乱码的问题，并用 `buffer` 缓冲按 `\r?\n\r?\n` 精确切分完整 SSE 事件块；
  - 当响应头为 `application/json` 且返回 `code === 'A0230'` 时，执行与 `src/utils/request.js` Axios 拦截器完全一致的清理 token 并跳转 `/login` 逻辑。
- **实时点击榜联调增强**：后端 [BookRankRespDto.java](../../src/main/java/io/github/xxyopen/novel/dto/resp/BookRankRespDto.java#L71-L75) 新增 `visitCount`，[BookVisitCountManager.java](../../src/main/java/io/github/xxyopen/novel/manager/redis/BookVisitCountManager.java#L174-L234) 改用 `reverseRangeWithScores` 直接透传 ZSet 最新点击分值，前端排行榜与首页榜单实时展示。

---

## 三、技术选型对比与实测数据

### 1. SSE vs WebSocket vs 长轮询选型对比

| 对比维度 | SSE (`SseEmitter` + `fetch` 流) | WebSocket | HTTP 长轮询 |
| :--- | :--- | :--- | :--- |
| **通信方向** | 服务端 → 客户端单向推送（完全契合 AI 逐字吐字） | 全双工双向通信 | 半双工请求-响应循环 |
| **协议与基础设施** | 纯 HTTP/1.1 或 HTTP/2，零额外握手，网关/Nginx 透传简单 | 独立 `ws://` 协议升级，需要额外心跳保活与有状态连接管理 | 频繁重建 HTTP 连接，延迟与头部开销大 |
| **中断控制** | 前端 `AbortController.abort()` 断连 → 后端 `Disposable.dispose()` | 需自定义控制帧协议通知中止 | 难以及时感知并中止计算 |
| **适用场景结论** | **AI 流式生成、进度通知首选方案** | IM 聊天、多人协同编辑、高频双向互动 | 极低频状态轮询兜底 |

### 2. 测试与真实 API 联调实测数据

- **全量单元测试**：`.\mvnw.cmd test` **53 / 53 全部通过**（含新增 [AiQuotaManagerTest.java](../../src/test/java/io/github/xxyopen/novel/manager/redis/AiQuotaManagerTest.java) 6 项、[AuthorAiServiceImplTest.java](../../src/test/java/io/github/xxyopen/novel/service/impl/AuthorAiServiceImplTest.java) 8 项，及更新后的 [BookVisitCountManagerTest.java](../../src/test/java/io/github/xxyopen/novel/manager/redis/BookVisitCountManagerTest.java) 9 项；当前全仓库累计 81/81 通过）。
- **前端构建**：`novel-front-web` 执行 `npm run build` **0 报错通过**。
- **真实大模型 API 端到端联调**（DashScope OpenAI 兼容网关 `deepseek-v4.1-flash-1017` + 真实 MySQL + 真实 Redis）：
  - `GET /api/author/ai/quota`：联调前 `dailyUsed=0, dailyRemaining=50` → 联调后 `dailyUsed=1, dailyRemaining=49`；
  - `POST /api/author/ai/continue/stream`（携带 `bookId=900003`）：`HTTP 200 (text/event-stream)`，收到 `event:meta`（`hasContext=true`）、**64 个 `event:delta` 分块**（共 **148 字**）、`event:done`；
  - **实测首字响应耗时（TTFT）**：服务端 **`1,797 ms`**（客户端首字感知 **`1,972 ms`**），整段生成总耗时 **`2,819 ms`**（相较原同步 `.call()` 需等待全量生成完才返回且极易触发超时，首字可见延迟降低且支持实时打断）。

---

## 四、关键设计权衡与边界问题复盘

1. **Q：为什么 AI 流式输出选择 SSE 而不是 WebSocket 或继续用同步接口调大超时？**
   - **A**：大模型推理本质是“一次 Prompt 提交 + 服务端持续单向吐出 Token”，SSE 基于标准 HTTP，无需升级协议、网关/Nginx 仅需关闭缓冲即可透传，且天然契合单向流模型；同步接口即便调大超时，用户也要干等数秒到数十秒且存在网关 504 风险，改用 SSE 后 TTFT 降至约 **1.8s** 且可实时感知生成进度并随时中断。
2. **Q：你们项目里全局开了 Jackson 数字转字符串（防 JS Long 精度丢失），接入 Spring AI 流式时踩了什么坑？**
   - **A**：Spring AI `ChatClient.call()` 用 `RestClient.Builder`，而 `.stream()` 底层用的是 `WebClient.Builder`。如果不单独声明一个不继承全局 `ObjectMapper` 的 `WebClient.Builder` Bean（使用 `JdkClientHttpConnector`），发给大模型网关的 `"temperature": 0.7` 会变成 `"temperature": "0.7"` 被 API 网关报 400 拒绝。
3. **Q：用 `SseEmitter` 异步推送时，拦截器和日志组件需要注意什么坑？**
   - **A**：① 日志组件（如 Logbook）默认缓冲响应体，会吞掉分块流式输出，必须对流式路径/`text/event-stream` 放行；② `SseEmitter` 返回后 Tomcat 工作线程即释放，不会立刻走 `afterCompletion`，必须在 `AsyncHandlerInterceptor.afterConcurrentHandlingStarted()` 中清理 `UserHolder` 的 `ThreadLocal` 防泄漏与串号，并在 `preHandle` 放行 `DispatcherType.ASYNC` 避免异步收尾二次派发重复扣 Sentinel 限流和重复鉴权；③ Controller 返回 `SseEmitter` 的方法不要硬锁 `produces = text/event-stream`，否则前置校验抛出业务异常时 `CommonExceptionHandler` 无法正常返回 JSON `RestResp`。
4. **Q：如何防止用户恶意刷爆大模型 API Key？如果前端点击“停止生成”或上游刚发请求就报错，额度怎么算？**
   - **A**：使用 Redis 单段 Lua 脚本原子执行「ZSet 滑动窗口限流（10 次/60s）+ 自然日额度扣减（50 次/日）」，Redis 异常采取 Fail-Closed 直接拒掉请求保住账单；客户端点击停止生成时，前端 `AbortController.abort()` 断开 TCP 连接，服务端 `SseEmitter.onCompletion/onError` 立即调用 `Disposable.dispose()` 取消上游 `Flux` 订阅停止继续拉取 Token；若上游在**首字输出前**发生异常，则触发另一段 Lua 脚本安全退还 1 次日额度，首字已输出后出错或主动中止不退还。
5. **Q：前端为什么不用浏览器原生的 `EventSource`，而选择 `fetch` + `ReadableStream`？有哪些流式解析细节？**
   - **A**：原生 `EventSource` 只支持 `GET` 且不能自定义 `Authorization` 请求头，既无法携带 JWT 也装不下长文本 Prompt。改用 `fetch` 发起 `POST` JSON 请求后，通过 `response.body.getReader()` 读取二进制流，必须用 `new TextDecoder('utf-8')` 开启 `{ stream: true }` 防止中文 UTF-8 多字节字符跨包截断乱码，并用缓冲区按 `\r?\n\r?\n` 切分完整 SSE 事件块；同时先检查 `Content-Type` 是否为 `application/json`，对 `A0230` 登录过期状态码执行与 Axios 拦截器一致的清理 token 并跳转 `/login` 逻辑。
