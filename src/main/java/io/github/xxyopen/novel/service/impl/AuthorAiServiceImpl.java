package io.github.xxyopen.novel.service.impl;

import com.baomidou.mybatisplus.core.conditions.query.QueryWrapper;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.xxyopen.novel.core.common.constant.ErrorCodeEnum;
import io.github.xxyopen.novel.core.common.exception.BusinessException;
import io.github.xxyopen.novel.core.common.resp.RestResp;
import io.github.xxyopen.novel.core.config.AiProperties;
import io.github.xxyopen.novel.core.constant.DatabaseConsts;
import io.github.xxyopen.novel.dao.entity.BookChapter;
import io.github.xxyopen.novel.dao.mapper.BookChapterMapper;
import io.github.xxyopen.novel.dto.req.AiCondenseReqDto;
import io.github.xxyopen.novel.dto.req.AiContinueReqDto;
import io.github.xxyopen.novel.dto.req.AiExpandReqDto;
import io.github.xxyopen.novel.dto.req.AiPolishReqDto;
import io.github.xxyopen.novel.dto.resp.AiQuotaRespDto;
import io.github.xxyopen.novel.dto.resp.BookInfoRespDto;
import io.github.xxyopen.novel.manager.cache.BookContentCacheManager;
import io.github.xxyopen.novel.manager.cache.BookInfoCacheManager;
import io.github.xxyopen.novel.manager.redis.AiQuotaManager;
import io.github.xxyopen.novel.service.AuthorAiService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.ai.chat.client.ChatClient;
import org.springframework.http.HttpHeaders;
import org.springframework.http.server.ServerHttpResponse;
import org.springframework.stereotype.Service;
import org.springframework.util.CollectionUtils;
import org.springframework.util.StringUtils;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter;
import reactor.core.Disposable;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.regex.Pattern;

/**
 * 作家后台 AI 助手服务实现类：
 * 1. 前置校验输入合法性、续写作品归属权（防 IDOR 越权）与前文摘要拼接
 * 2. 统一接入 Redis 滑动窗口限流与每日调用额度管控
 * 3. 基于 ChatClient.stream() + SseEmitter 实现流式输出、客户端断连取消与首字前异常退额度补偿
 *
 * @author xiongxiaoyang
 * @date 2026/12/03
 */
@Service
@RequiredArgsConstructor
@Slf4j
public class AuthorAiServiceImpl implements AuthorAiService {

    private static final String SYSTEM_PROMPT = """
        你是一位资深中文网络小说创作助手。
        请严格遵循以下输出规范：
        1. 直接输出最终小说正文，不要包含开场白、解释说明、总结或 Markdown 代码块围栏。
        2. 保持原有人物性格、称呼、时间线与叙事视角，避免突兀设定冲突。
        3. 语言自然流畅，富有画面感与网文节奏感。""";

    private static final Pattern HTML_LINE_BREAK_PATTERN = Pattern.compile("(?i)<br\\s*/?>|</p>");
    private static final Pattern HTML_TAG_PATTERN = Pattern.compile("<[^>]+>");
    private static final Pattern MULTI_NEWLINE_PATTERN = Pattern.compile("\\n{3,}");

    /**
     * 独立的干净 ObjectMapper，避免全局 write-numbers-as-strings 影响 SSE 事件中的数值字段
     */
    private static final ObjectMapper SSE_OBJECT_MAPPER = new ObjectMapper();

    private final ChatClient chatClient;

    private final AiQuotaManager aiQuotaManager;

    private final AiProperties aiProperties;

    private final BookInfoCacheManager bookInfoCacheManager;

    private final BookChapterMapper bookChapterMapper;

    private final BookContentCacheManager bookContentCacheManager;

    @Override
    public RestResp<AiQuotaRespDto> getQuotaStatus(Long userId) {
        return RestResp.ok(aiQuotaManager.getQuotaStatus(userId));
    }

    @Override
    public SseEmitter streamExpand(Long userId, AiExpandReqDto dto) {
        validateText(dto.getText());
        String userPrompt = buildExpandPrompt(dto.getText(), dto.getRatio());
        return streamToEmitter(userId, userPrompt, false);
    }

    @Override
    public SseEmitter streamCondense(Long userId, AiCondenseReqDto dto) {
        validateText(dto.getText());
        String userPrompt = buildCondensePrompt(dto.getText(), dto.getRatio());
        return streamToEmitter(userId, userPrompt, false);
    }

    @Override
    public SseEmitter streamContinue(Long userId, Long authorId, AiContinueReqDto dto) {
        validateText(dto.getText());
        String contextSummary = resolveContextSummary(authorId, dto);
        String userPrompt = buildContinuePrompt(dto.getText(), dto.getLength(), contextSummary);
        return streamToEmitter(userId, userPrompt, StringUtils.hasText(contextSummary));
    }

    @Override
    public SseEmitter streamPolish(Long userId, AiPolishReqDto dto) {
        validateText(dto.getText());
        String userPrompt = buildPolishPrompt(dto.getText());
        return streamToEmitter(userId, userPrompt, false);
    }

    @Override
    public RestResp<String> expandText(Long userId, String text, Double ratio) {
        validateText(text);
        if (ratio == null || ratio <= 100 || ratio > 500) {
            throw new BusinessException(ErrorCodeEnum.USER_REQUEST_PARAM_ERROR);
        }
        return callSyncWithQuota(userId, buildExpandPrompt(text, ratio));
    }

    @Override
    public RestResp<String> condenseText(Long userId, String text, Integer ratio) {
        validateText(text);
        if (ratio == null || ratio < 1 || ratio > 99) {
            throw new BusinessException(ErrorCodeEnum.USER_REQUEST_PARAM_ERROR);
        }
        return callSyncWithQuota(userId, buildCondensePrompt(text, ratio));
    }

    @Override
    public RestResp<String> continueText(Long userId, Long authorId, String text, Integer length,
        Long bookId, Long chapterId) {
        validateText(text);
        if (length == null || length < 1 || length > 3000) {
            throw new BusinessException(ErrorCodeEnum.USER_REQUEST_PARAM_ERROR);
        }
        AiContinueReqDto dto = new AiContinueReqDto();
        dto.setText(text);
        dto.setLength(length);
        dto.setBookId(bookId);
        dto.setChapterId(chapterId);
        dto.setUseContext(bookId != null || chapterId != null);
        String contextSummary = resolveContextSummary(authorId, dto);
        return callSyncWithQuota(userId, buildContinuePrompt(text, length, contextSummary));
    }

    @Override
    public RestResp<String> polishText(Long userId, String text) {
        validateText(text);
        return callSyncWithQuota(userId, buildPolishPrompt(text));
    }

    private RestResp<String> callSyncWithQuota(Long userId, String userPrompt) {
        AiQuotaManager.AcquireResult quotaResult = aiQuotaManager.acquire(userId);
        try {
            String content = chatClient.prompt()
                .system(SYSTEM_PROMPT)
                .user(userPrompt)
                .call()
                .content();
            return RestResp.ok(content);
        } catch (Exception ex) {
            aiQuotaManager.refundDailyQuota(userId, quotaResult.dateKey());
            log.error("同步调用 AI 服务异常，已退还日额度，userId={}", userId, ex);
            throw new BusinessException(ErrorCodeEnum.AI_SERVICE_ERROR);
        }
    }

    private SseEmitter streamToEmitter(Long userId, String userPrompt, boolean hasContext) {
        // 先完成原子限流与日额度扣减，未通过直接抛出 BusinessException 走 JSON 错误响应
        AiQuotaManager.AcquireResult quotaResult = aiQuotaManager.acquire(userId);

        long startNanos = System.nanoTime();
        long timeoutMs = aiProperties.getSseTimeoutMs() > 0 ? aiProperties.getSseTimeoutMs() : 120000L;
        SseEmitter emitter = new SseEmitter(timeoutMs) {
            @Override
            protected void extendResponse(ServerHttpResponse outputMessage) {
                super.extendResponse(outputMessage);
                HttpHeaders headers = outputMessage.getHeaders();
                headers.setCacheControl("no-cache");
                headers.set("X-Accel-Buffering", "no");
            }
        };

        AtomicBoolean terminated = new AtomicBoolean(false);
        AtomicBoolean firstTokenReceived = new AtomicBoolean(false);
        AtomicLong ttftMs = new AtomicLong(-1L);
        AtomicInteger totalChars = new AtomicInteger(0);
        AtomicReference<Disposable> subscriptionRef = new AtomicReference<>();

        Runnable disposeUpstream = () -> {
            Disposable disposable = subscriptionRef.getAndSet(null);
            if (disposable != null && !disposable.isDisposed()) {
                disposable.dispose();
            }
        };

        emitter.onCompletion(() -> {
            terminated.set(true);
            disposeUpstream.run();
        });
        emitter.onTimeout(() -> {
            if (terminated.compareAndSet(false, true)) {
                disposeUpstream.run();
                if (!firstTokenReceived.get()) {
                    aiQuotaManager.refundDailyQuota(userId, quotaResult.dateKey());
                }
                log.warn("SSE 流式生成超时，userId={}, timeoutMs={}", userId, timeoutMs);
                emitter.complete();
            }
        });
        emitter.onError(ex -> {
            terminated.set(true);
            disposeUpstream.run();
            log.debug("SSE 连接关闭或发生传输异常，userId={}: {}", userId, ex.getMessage());
        });

        // 先下发额度与上下文元数据
        Map<String, Object> metaPayload = new LinkedHashMap<>();
        metaPayload.put("quotaUsed", quotaResult.dailyUsed());
        metaPayload.put("quotaLimit", quotaResult.dailyLimit());
        metaPayload.put("quotaRemaining", quotaResult.dailyRemaining());
        metaPayload.put("hasContext", hasContext);
        if (!sendSseEvent(emitter, "meta", metaPayload, terminated)) {
            disposeUpstream.run();
            if (!firstTokenReceived.get()) {
                aiQuotaManager.refundDailyQuota(userId, quotaResult.dateKey());
            }
            return emitter;
        }

        Disposable disposable = chatClient.prompt()
            .system(SYSTEM_PROMPT)
            .user(userPrompt)
            .stream()
            .content()
            .subscribe(
                chunk -> {
                    if (terminated.get() || !StringUtils.hasLength(chunk)) {
                        return;
                    }
                    if (firstTokenReceived.compareAndSet(false, true)) {
                        ttftMs.set((System.nanoTime() - startNanos) / 1_000_000L);
                    }
                    totalChars.addAndGet(chunk.length());
                    if (!sendSseEvent(emitter, "delta", Map.of("content", chunk), terminated)) {
                        disposeUpstream.run();
                    }
                },
                error -> {
                    if (!terminated.compareAndSet(false, true)) {
                        return;
                    }
                    boolean refunded = false;
                    if (!firstTokenReceived.get()) {
                        aiQuotaManager.refundDailyQuota(userId, quotaResult.dateKey());
                        refunded = true;
                    }
                    log.error("AI 流式生成失败，userId={}, refunded={}", userId, refunded, error);
                    Map<String, Object> errorPayload = new LinkedHashMap<>();
                    errorPayload.put("code", ErrorCodeEnum.AI_SERVICE_ERROR.getCode());
                    errorPayload.put("message", ErrorCodeEnum.AI_SERVICE_ERROR.getMessage());
                    errorPayload.put("refunded", refunded);
                    sendSseEventRaw(emitter, "error", errorPayload);
                    emitter.complete();
                },
                () -> {
                    if (!terminated.compareAndSet(false, true)) {
                        return;
                    }
                    long durationMs = (System.nanoTime() - startNanos) / 1_000_000L;
                    Map<String, Object> donePayload = new LinkedHashMap<>();
                    donePayload.put("totalChars", totalChars.get());
                    donePayload.put("ttftMs", ttftMs.get());
                    donePayload.put("durationMs", durationMs);
                    donePayload.put("quotaRemaining", quotaResult.dailyRemaining());
                    sendSseEventRaw(emitter, "done", donePayload);
                    emitter.complete();
                }
            );

        subscriptionRef.set(disposable);
        // 若订阅尚未赋值前客户端已断连，立即释放上游流
        if (terminated.get()) {
            disposeUpstream.run();
        }
        return emitter;
    }

    private boolean sendSseEvent(SseEmitter emitter, String eventName, Object payload,
        AtomicBoolean terminated) {
        if (terminated.get()) {
            return false;
        }
        try {
            sendSseEventRaw(emitter, eventName, payload);
            return true;
        } catch (IllegalStateException ex) {
            if (terminated.compareAndSet(false, true)) {
                log.debug("客户端主动断开 SSE 连接，event={}: {}", eventName, ex.getMessage());
                emitter.complete();
            }
            return false;
        }
    }

    private void sendSseEventRaw(SseEmitter emitter, String eventName, Object payload) {
        try {
            String json = SSE_OBJECT_MAPPER.writeValueAsString(payload);
            emitter.send(SseEmitter.event().name(eventName).data(json));
        } catch (IOException ex) {
            throw new IllegalStateException("发送 SSE 事件失败: " + ex.getMessage(), ex);
        }
    }

    private void validateText(String text) {
        if (!StringUtils.hasText(text)) {
            throw new BusinessException(ErrorCodeEnum.USER_REQUEST_PARAM_ERROR);
        }
        int maxLen = aiProperties.getMaxInputLength() > 0 ? aiProperties.getMaxInputLength() : 4000;
        if (text.length() > maxLen) {
            throw new BusinessException(ErrorCodeEnum.USER_REQUEST_PARAM_ERROR);
        }
    }

    /**
     * 校验作品归属权（防 IDOR 越权读取他人未公开/VIP 章节）并拉取前文摘要
     */
    private String resolveContextSummary(Long authorId, AiContinueReqDto dto) {
        if (Boolean.FALSE.equals(dto.getUseContext())) {
            return "";
        }
        Long bookId = dto.getBookId();
        Long chapterId = dto.getChapterId();
        if (bookId == null && chapterId == null) {
            return "";
        }

        BookChapter currentChapter = null;
        if (chapterId != null) {
            currentChapter = bookChapterMapper.selectById(chapterId);
            if (currentChapter == null) {
                throw new BusinessException(ErrorCodeEnum.USER_REQUEST_PARAM_ERROR);
            }
            if (bookId != null && !Objects.equals(bookId, currentChapter.getBookId())) {
                throw new BusinessException(ErrorCodeEnum.USER_REQUEST_PARAM_ERROR);
            }
            bookId = currentChapter.getBookId();
        }

        BookInfoRespDto bookInfo = bookInfoCacheManager.getBookInfo(bookId);
        if (bookInfo == null) {
            throw new BusinessException(ErrorCodeEnum.BOOK_NOT_FOUND);
        }
        if (authorId == null || !Objects.equals(bookInfo.getAuthorId(), authorId)) {
            throw new BusinessException(ErrorCodeEnum.USER_UN_AUTH);
        }

        QueryWrapper<BookChapter> queryWrapper = new QueryWrapper<>();
        queryWrapper.eq(DatabaseConsts.BookChapterTable.COLUMN_BOOK_ID, bookId);
        if (currentChapter != null && currentChapter.getChapterNum() != null) {
            queryWrapper.lt(DatabaseConsts.BookChapterTable.COLUMN_CHAPTER_NUM,
                currentChapter.getChapterNum());
        }
        queryWrapper.orderByDesc(DatabaseConsts.BookChapterTable.COLUMN_CHAPTER_NUM)
            .last(DatabaseConsts.SqlEnum.LIMIT_2.getSql());
        List<BookChapter> previousChapters = bookChapterMapper.selectList(queryWrapper);

        StringBuilder contextBuilder = new StringBuilder();
        contextBuilder.append("作品名：《").append(bookInfo.getBookName()).append("》");
        if (StringUtils.hasText(bookInfo.getCategoryName())) {
            contextBuilder.append(" | 分类：").append(bookInfo.getCategoryName());
        }
        contextBuilder.append("\n");
        if (StringUtils.hasText(bookInfo.getBookDesc())) {
            String cleanDesc = cleanHtmlText(bookInfo.getBookDesc());
            if (cleanDesc.length() > 300) {
                cleanDesc = cleanDesc.substring(0, 300) + "...";
            }
            contextBuilder.append("作品简介：").append(cleanDesc).append("\n");
        }

        if (!CollectionUtils.isEmpty(previousChapters)) {
            List<BookChapter> chronologicalChapters = new ArrayList<>(previousChapters);
            Collections.reverse(chronologicalChapters);
            for (BookChapter chapter : chronologicalChapters) {
                String chapterContent = loadChapterContentSafely(chapter.getId());
                if (StringUtils.hasText(chapterContent)) {
                    contextBuilder.append("【前文：").append(chapter.getChapterName()).append("】\n");
                    contextBuilder.append(chapterContent).append("\n");
                }
            }
        }

        int maxContextChars = aiProperties.getContextMaxChars() > 0
            ? aiProperties.getContextMaxChars() : 1500;
        String fullContext = contextBuilder.toString().trim();
        if (fullContext.length() <= maxContextChars) {
            return fullContext;
        }
        // 超长时截断前文较早片段，优先保留离续写位置最近的末尾上下文
        return "...\n" + fullContext.substring(fullContext.length() - maxContextChars);
    }

    private String loadChapterContentSafely(Long chapterId) {
        if (chapterId == null) {
            return "";
        }
        try {
            String rawContent = bookContentCacheManager.getBookContent(chapterId);
            return cleanHtmlText(rawContent);
        } catch (Exception ex) {
            log.warn("读取前文章节正文失败，跳过该章上下文，chapterId={}", chapterId, ex);
            return "";
        }
    }

    private String cleanHtmlText(String raw) {
        if (!StringUtils.hasText(raw)) {
            return "";
        }
        String text = HTML_LINE_BREAK_PATTERN.matcher(raw).replaceAll("\n");
        text = HTML_TAG_PATTERN.matcher(text).replaceAll("");
        text = text.replace("&nbsp;", " ")
            .replace("&lt;", "<")
            .replace("&gt;", ">")
            .replace("&amp;", "&");
        return MULTI_NEWLINE_PATTERN.matcher(text).replaceAll("\n\n").trim();
    }

    private String buildExpandPrompt(String text, Double ratio) {
        String formattedRatio = ratio % 1 == 0
            ? String.valueOf(ratio.intValue())
            : String.format("%.1f", ratio);
        return """
            请对以下小说片段进行细节扩写，目标篇幅约为原长度的 %s%%（重点丰富环境描写、动作细节与人物心理）：
            <待扩写文本>
            %s
            </待扩写文本>""".formatted(formattedRatio, text);
    }

    private String buildCondensePrompt(String text, Integer ratio) {
        return """
            请对以下小说片段进行精简缩写，目标篇幅约为原长度的 %d%%（保留核心情节冲突与关键人物动作）：
            <待缩写文本>
            %s
            </待缩写文本>""".formatted(ratio, text);
    }

    private String buildContinuePrompt(String text, Integer length, String contextSummary) {
        if (StringUtils.hasText(contextSummary)) {
            return """
                请结合以下作品背景与前文脉络，紧接末尾继续创作约 %d 字的后续剧情（不要重复已有片段）：
                <作品背景与前文摘要>
                %s
                </作品背景与前文摘要>
                <当前待续写内容>
                %s
                </当前待续写内容>""".formatted(length, contextSummary, text);
        }
        return """
            请紧接以下小说片段继续创作约 %d 字的后续剧情（不要重复已有片段）：
            <当前待续写内容>
            %s
            </当前待续写内容>""".formatted(length, text);
    }

    private String buildPolishPrompt(String text) {
        return """
            请润色优化以下小说片段，提升文采、节奏感与画面表现力，同时保持原意与人物语气不变：
            <待润色文本>
            %s
            </待润色文本>""".formatted(text);
    }

}
