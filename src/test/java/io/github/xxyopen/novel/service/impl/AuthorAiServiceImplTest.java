package io.github.xxyopen.novel.service.impl;

import io.github.xxyopen.novel.core.common.constant.ErrorCodeEnum;
import io.github.xxyopen.novel.core.common.exception.BusinessException;
import io.github.xxyopen.novel.core.common.resp.RestResp;
import io.github.xxyopen.novel.core.config.AiProperties;
import io.github.xxyopen.novel.dao.entity.BookChapter;
import io.github.xxyopen.novel.dao.mapper.BookChapterMapper;
import io.github.xxyopen.novel.dto.req.AiCondenseReqDto;
import io.github.xxyopen.novel.dto.req.AiContinueReqDto;
import io.github.xxyopen.novel.dto.req.AiExpandReqDto;
import io.github.xxyopen.novel.dto.resp.BookInfoRespDto;
import io.github.xxyopen.novel.manager.cache.BookContentCacheManager;
import io.github.xxyopen.novel.manager.cache.BookInfoCacheManager;
import io.github.xxyopen.novel.manager.redis.AiQuotaManager;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.ai.chat.client.ChatClient;
import org.springframework.test.util.ReflectionTestUtils;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Sinks;

import java.util.List;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.lenient;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

/**
 * {@link AuthorAiServiceImpl} 单元测试
 *
 * @author xiongxiaoyang
 * @date 2026/12/03
 */
@ExtendWith(MockitoExtension.class)
class AuthorAiServiceImplTest {

    @Mock
    private ChatClient chatClient;

    @Mock
    private ChatClient.ChatClientRequestSpec requestSpec;

    @Mock
    private ChatClient.StreamResponseSpec streamResponseSpec;

    @Mock
    private ChatClient.CallResponseSpec callResponseSpec;

    @Mock
    private AiQuotaManager aiQuotaManager;

    @Mock
    private BookInfoCacheManager bookInfoCacheManager;

    @Mock
    private BookChapterMapper bookChapterMapper;

    @Mock
    private BookContentCacheManager bookContentCacheManager;

    private AiProperties aiProperties;

    private AuthorAiServiceImpl authorAiService;

    @BeforeEach
    void setUp() {
        aiProperties = new AiProperties();
        aiProperties.setMaxInputLength(100);
        aiProperties.setContextMaxChars(200);
        aiProperties.setSseTimeoutMs(5000L);
        authorAiService = new AuthorAiServiceImpl(
            chatClient,
            aiQuotaManager,
            aiProperties,
            bookInfoCacheManager,
            bookChapterMapper,
            bookContentCacheManager
        );

        lenient().when(chatClient.prompt()).thenReturn(requestSpec);
        lenient().when(requestSpec.system(anyString())).thenReturn(requestSpec);
        lenient().when(requestSpec.user(anyString())).thenReturn(requestSpec);
        lenient().when(requestSpec.stream()).thenReturn(streamResponseSpec);
        lenient().when(requestSpec.call()).thenReturn(callResponseSpec);
    }

    @Test
    void streamCondenseShouldUsePercentagePromptAndEmitMetaDeltaDone() {
        when(aiQuotaManager.acquire(1L))
            .thenReturn(new AiQuotaManager.AcquireResult("20261203", 50, 1, 49));
        when(streamResponseSpec.content()).thenReturn(Flux.just("精简", "内容"));

        AiCondenseReqDto dto = new AiCondenseReqDto();
        dto.setText("这是一段需要缩写的小说原文。");
        dto.setRatio(40);

        SseEmitter emitter = authorAiService.streamCondense(1L, dto);

        ArgumentCaptor<String> promptCaptor = ArgumentCaptor.forClass(String.class);
        verify(requestSpec).user(promptCaptor.capture());
        assertThat(promptCaptor.getValue()).contains("40%");
        verify(aiQuotaManager, never()).refundDailyQuota(any(), any());

        String earlyPayload = extractEarlySendsAsString(emitter);
        assertThat(earlyPayload)
            .contains("meta")
            .contains("\"quotaRemaining\":49")
            .contains("delta")
            .contains("精简")
            .contains("内容")
            .contains("done")
            .contains("\"totalChars\":4");
    }

    @Test
    void streamExpandShouldRejectTooLongInputWithoutConsumingQuota() {
        AiExpandReqDto dto = new AiExpandReqDto();
        dto.setText("a".repeat(101));
        dto.setRatio(150.0);

        assertThatThrownBy(() -> authorAiService.streamExpand(1L, dto))
            .isInstanceOf(BusinessException.class)
            .extracting("errorCodeEnum")
            .isEqualTo(ErrorCodeEnum.USER_REQUEST_PARAM_ERROR);

        verifyNoInteractions(aiQuotaManager, chatClient);
    }

    @Test
    void streamContinueShouldRejectIdorWhenAuthorDoesNotOwnBook() {
        BookChapter current = new BookChapter();
        current.setId(200L);
        current.setBookId(100L);
        current.setChapterNum(3);
        when(bookChapterMapper.selectById(200L)).thenReturn(current);

        BookInfoRespDto otherAuthorsBook = BookInfoRespDto.builder()
            .id(100L)
            .authorId(999L)
            .bookName("他人作品")
            .build();
        when(bookInfoCacheManager.getBookInfo(100L)).thenReturn(otherAuthorsBook);

        AiContinueReqDto dto = new AiContinueReqDto();
        dto.setText("林风握紧了长剑。");
        dto.setLength(200);
        dto.setChapterId(200L);

        assertThatThrownBy(() -> authorAiService.streamContinue(1L, 888L, dto))
            .isInstanceOf(BusinessException.class)
            .extracting("errorCodeEnum")
            .isEqualTo(ErrorCodeEnum.USER_UN_AUTH);

        verifyNoInteractions(aiQuotaManager, chatClient);
    }

    @Test
    void streamContinueShouldAssembleCleanedContextWithinLimit() {
        BookChapter current = new BookChapter();
        current.setId(30L);
        current.setBookId(10L);
        current.setChapterNum(3);
        when(bookChapterMapper.selectById(30L)).thenReturn(current);

        BookInfoRespDto bookInfo = BookInfoRespDto.builder()
            .id(10L)
            .authorId(888L)
            .bookName("剑起沧澜")
            .categoryName("玄幻奇幻")
            .bookDesc("<p>少年仗剑行。</p>")
            .build();
        when(bookInfoCacheManager.getBookInfo(10L)).thenReturn(bookInfo);

        BookChapter ch2 = new BookChapter();
        ch2.setId(20L);
        ch2.setChapterNum(2);
        ch2.setChapterName("第二章 破晓");
        BookChapter ch1 = new BookChapter();
        ch1.setId(10L);
        ch1.setChapterNum(1);
        ch1.setChapterName("第一章 初入江湖");
        when(bookChapterMapper.selectList(any())).thenReturn(List.of(ch2, ch1));
        when(bookContentCacheManager.getBookContent(10L)).thenReturn("<p>第一章正文内容。</p>");
        when(bookContentCacheManager.getBookContent(20L)).thenReturn("夜色深沉。<br/>风起青萍。");

        when(aiQuotaManager.acquire(1L))
            .thenReturn(new AiQuotaManager.AcquireResult("20261203", 50, 2, 48));
        when(streamResponseSpec.content()).thenReturn(Flux.just("后续剧情"));

        AiContinueReqDto dto = new AiContinueReqDto();
        dto.setText("他推开了石门。");
        dto.setLength(300);
        dto.setBookId(10L);
        dto.setChapterId(30L);

        SseEmitter emitter = authorAiService.streamContinue(1L, 888L, dto);

        ArgumentCaptor<String> promptCaptor = ArgumentCaptor.forClass(String.class);
        verify(requestSpec).user(promptCaptor.capture());
        String prompt = promptCaptor.getValue();
        assertThat(prompt)
            .contains("剑起沧澜")
            .contains("第二章 破晓")
            .contains("风起青萍")
            .doesNotContain("<p>")
            .doesNotContain("<br/>");
        assertThat(extractEarlySendsAsString(emitter)).contains("\"hasContext\":true");
    }

    @Test
    void streamShouldRefundQuotaWhenErrorOccursBeforeFirstToken() {
        when(aiQuotaManager.acquire(1L))
            .thenReturn(new AiQuotaManager.AcquireResult("20261203", 50, 4, 46));
        when(streamResponseSpec.content())
            .thenReturn(Flux.error(new RuntimeException("Upstream 502")));

        AiExpandReqDto dto = new AiExpandReqDto();
        dto.setText("短句");
        dto.setRatio(150.0);

        SseEmitter emitter = authorAiService.streamExpand(1L, dto);

        verify(aiQuotaManager).refundDailyQuota(1L, "20261203");
        assertThat(extractEarlySendsAsString(emitter))
            .contains("error")
            .contains("\"refunded\":true");
    }

    @Test
    void streamShouldNotRefundQuotaWhenErrorOccursAfterFirstToken() {
        when(aiQuotaManager.acquire(1L))
            .thenReturn(new AiQuotaManager.AcquireResult("20261203", 50, 5, 45));
        when(streamResponseSpec.content())
            .thenReturn(Flux.concat(Flux.just("首字输出"), Flux.error(new RuntimeException("Mid-stream error"))));

        AiExpandReqDto dto = new AiExpandReqDto();
        dto.setText("短句");
        dto.setRatio(150.0);

        SseEmitter emitter = authorAiService.streamExpand(1L, dto);

        verify(aiQuotaManager, never()).refundDailyQuota(any(), any());
        assertThat(extractEarlySendsAsString(emitter))
            .contains("首字输出")
            .contains("error")
            .contains("\"refunded\":false");
    }

    @Test
    void streamShouldDisposeUpstreamWhenClientAbortsOrCompletes() {
        when(aiQuotaManager.acquire(1L))
            .thenReturn(new AiQuotaManager.AcquireResult("20261203", 50, 6, 44));
        Sinks.Many<String> sink = Sinks.many().unicast().onBackpressureBuffer();
        when(streamResponseSpec.content()).thenReturn(sink.asFlux());

        AiExpandReqDto dto = new AiExpandReqDto();
        dto.setText("短句");
        dto.setRatio(150.0);

        SseEmitter emitter = authorAiService.streamExpand(1L, dto);
        assertThat(sink.currentSubscriberCount()).isEqualTo(1);

        // 模拟客户端断开后触发 completion 回调
        Runnable completionCallback = (Runnable) ReflectionTestUtils.getField(emitter, "completionCallback");
        assertThat(completionCallback).isNotNull();
        completionCallback.run();

        assertThat(sink.currentSubscriberCount()).isZero();
    }

    @Test
    void syncPolishShouldConsumeQuotaAndReturnContent() {
        when(aiQuotaManager.acquire(1L))
            .thenReturn(new AiQuotaManager.AcquireResult("20261203", 50, 7, 43));
        when(callResponseSpec.content()).thenReturn("润色后的段落");

        RestResp<String> resp = authorAiService.polishText(1L, "原始段落");
        assertThat(resp.isOk()).isTrue();
        assertThat(resp.getData()).isEqualTo("润色后的段落");
    }

    @SuppressWarnings("unchecked")
    private String extractEarlySendsAsString(SseEmitter emitter) {
        Set<Object> sends = (Set<Object>) ReflectionTestUtils.getField(emitter, "earlySendAttempts");
        if (sends == null) {
            return "";
        }
        StringBuilder sb = new StringBuilder();
        for (Object item : sends) {
            Object data = ReflectionTestUtils.getField(item, "data");
            sb.append(data);
        }
        return sb.toString();
    }

}
