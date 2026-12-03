package io.github.xxyopen.novel.service.impl;

import io.github.xxyopen.novel.core.auth.UserHolder;
import io.github.xxyopen.novel.core.common.resp.RestResp;
import io.github.xxyopen.novel.dao.mapper.BookChapterMapper;
import io.github.xxyopen.novel.dao.mapper.BookCommentMapper;
import io.github.xxyopen.novel.dao.mapper.BookContentMapper;
import io.github.xxyopen.novel.dao.mapper.BookInfoMapper;
import io.github.xxyopen.novel.dao.mapper.UserConsumeLogMapper;
import io.github.xxyopen.novel.dto.resp.BookChapterRespDto;
import io.github.xxyopen.novel.dto.resp.BookContentAboutRespDto;
import io.github.xxyopen.novel.dto.resp.BookInfoRespDto;
import io.github.xxyopen.novel.manager.cache.AuthorInfoCacheManager;
import io.github.xxyopen.novel.manager.cache.BookCategoryCacheManager;
import io.github.xxyopen.novel.manager.cache.BookChapterCacheManager;
import io.github.xxyopen.novel.manager.cache.BookContentCacheManager;
import io.github.xxyopen.novel.manager.cache.BookInfoCacheManager;
import io.github.xxyopen.novel.manager.cache.BookRankCacheManager;
import io.github.xxyopen.novel.manager.dao.UserDaoManager;
import io.github.xxyopen.novel.manager.mq.AmqpMsgManager;
import io.github.xxyopen.novel.manager.redis.BookVisitCountManager;
import io.github.xxyopen.novel.manager.redis.UserReadHistoryManager;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

/**
 * {@link BookServiceImpl} 阅读自动记录进度单元测试
 *
 * @author xiongxiaoyang
 * @date 2026/12/03
 */
@ExtendWith(MockitoExtension.class)
class BookServiceImplTest {

    @Mock private BookCategoryCacheManager bookCategoryCacheManager;
    @Mock private BookRankCacheManager bookRankCacheManager;
    @Mock private BookInfoCacheManager bookInfoCacheManager;
    @Mock private BookChapterCacheManager bookChapterCacheManager;
    @Mock private BookContentCacheManager bookContentCacheManager;
    @Mock private AuthorInfoCacheManager authorInfoCacheManager;
    @Mock private BookInfoMapper bookInfoMapper;
    @Mock private BookChapterMapper bookChapterMapper;
    @Mock private BookContentMapper bookContentMapper;
    @Mock private BookCommentMapper bookCommentMapper;
    @Mock private UserDaoManager userDaoManager;
    @Mock private AmqpMsgManager amqpMsgManager;
    @Mock private UserConsumeLogMapper userConsumeLogMapper;
    @Mock private BookVisitCountManager bookVisitCountManager;
    @Mock private UserReadHistoryManager userReadHistoryManager;

    @InjectMocks
    private BookServiceImpl bookService;

    @AfterEach
    void tearDown() {
        UserHolder.clear();
    }

    @Test
    void getBookContentAboutShouldAutoRecordProgressWhenLoggedIn() {
        UserHolder.setUserId(101L);
        when(bookChapterCacheManager.getChapter(5001L)).thenReturn(
            BookChapterRespDto.builder().id(5001L).bookId(1001L).chapterName("第一章").isVip(0).build());
        when(bookContentCacheManager.getBookContent(5001L)).thenReturn("正文内容");
        when(bookInfoCacheManager.getBookInfo(1001L)).thenReturn(
            BookInfoRespDto.builder().id(1001L).bookName("测试书").build());

        RestResp<BookContentAboutRespDto> resp = bookService.getBookContentAbout(5001L);

        assertThat(resp.getData().getBookContent()).isEqualTo("正文内容");
        verify(userReadHistoryManager).recordReadProgress(101L, 1001L, 5001L);
    }

    @Test
    void getBookContentAboutShouldSkipRecordProgressWhenAnonymous() {
        UserHolder.clear();
        when(bookChapterCacheManager.getChapter(5001L)).thenReturn(
            BookChapterRespDto.builder().id(5001L).bookId(1001L).chapterName("第一章").isVip(0).build());
        when(bookContentCacheManager.getBookContent(5001L)).thenReturn("正文内容");
        when(bookInfoCacheManager.getBookInfo(1001L)).thenReturn(
            BookInfoRespDto.builder().id(1001L).bookName("测试书").build());

        RestResp<BookContentAboutRespDto> resp = bookService.getBookContentAbout(5001L);

        assertThat(resp.getData().getBookContent()).isEqualTo("正文内容");
        verifyNoInteractions(userReadHistoryManager);
    }

}
