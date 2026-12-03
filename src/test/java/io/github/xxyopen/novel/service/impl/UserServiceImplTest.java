package io.github.xxyopen.novel.service.impl;

import com.baomidou.mybatisplus.core.metadata.IPage;
import com.baomidou.mybatisplus.extension.plugins.pagination.Page;
import io.github.xxyopen.novel.core.common.constant.CommonConsts;
import io.github.xxyopen.novel.core.common.constant.ErrorCodeEnum;
import io.github.xxyopen.novel.core.common.exception.BusinessException;
import io.github.xxyopen.novel.core.common.req.PageReqDto;
import io.github.xxyopen.novel.core.common.resp.PageRespDto;
import io.github.xxyopen.novel.core.common.resp.RestResp;
import io.github.xxyopen.novel.core.util.JwtUtils;
import io.github.xxyopen.novel.dao.entity.BookChapter;
import io.github.xxyopen.novel.dao.entity.BookInfo;
import io.github.xxyopen.novel.dao.entity.UserBookshelf;
import io.github.xxyopen.novel.dao.entity.UserReadHistory;
import io.github.xxyopen.novel.dao.mapper.BookChapterMapper;
import io.github.xxyopen.novel.dao.mapper.BookInfoMapper;
import io.github.xxyopen.novel.dao.mapper.UserBookshelfMapper;
import io.github.xxyopen.novel.dao.mapper.UserFeedbackMapper;
import io.github.xxyopen.novel.dao.mapper.UserInfoMapper;
import io.github.xxyopen.novel.dao.mapper.UserReadHistoryMapper;
import io.github.xxyopen.novel.dto.UserReadProgressDto;
import io.github.xxyopen.novel.dto.req.BookshelfAddReqDto;
import io.github.xxyopen.novel.dto.req.ReadHistorySaveReqDto;
import io.github.xxyopen.novel.dto.resp.BookInfoRespDto;
import io.github.xxyopen.novel.dto.resp.UserBookshelfRespDto;
import io.github.xxyopen.novel.dto.resp.UserReadHistoryRespDto;
import io.github.xxyopen.novel.manager.cache.BookInfoCacheManager;
import io.github.xxyopen.novel.manager.redis.UserReadHistoryManager;
import io.github.xxyopen.novel.manager.redis.VerifyCodeManager;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

import java.time.LocalDateTime;
import java.time.ZoneId;
import java.util.Collections;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyCollection;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

/**
 * {@link UserServiceImpl} 书架与阅读进度闭环单元测试
 *
 * @author xiongxiaoyang
 * @date 2026/12/03
 */
@ExtendWith(MockitoExtension.class)
class UserServiceImplTest {

    @Mock
    private UserInfoMapper userInfoMapper;
    @Mock
    private VerifyCodeManager verifyCodeManager;
    @Mock
    private UserFeedbackMapper userFeedbackMapper;
    @Mock
    private UserBookshelfMapper userBookshelfMapper;
    @Mock
    private UserReadHistoryMapper userReadHistoryMapper;
    @Mock
    private UserReadHistoryManager userReadHistoryManager;
    @Mock
    private BookInfoMapper bookInfoMapper;
    @Mock
    private BookChapterMapper bookChapterMapper;
    @Mock
    private BookInfoCacheManager bookInfoCacheManager;
    @Mock
    private JwtUtils jwtUtils;

    @InjectMocks
    private UserServiceImpl userService;

    @Test
    void getBookshelfStatusShouldHandleInvalidAndValidBookIdsSafely() {
        assertThat(userService.getBookshelfStatus(1L, "invalid").getData()).isEqualTo(CommonConsts.NO);
        assertThat(userService.getBookshelfStatus(1L, "").getData()).isEqualTo(CommonConsts.NO);
        assertThat(userService.getBookshelfStatus(1L, "-5").getData()).isEqualTo(CommonConsts.NO);
        verifyNoInteractions(userBookshelfMapper);

        when(userBookshelfMapper.selectCount(any())).thenReturn(1L);
        assertThat(userService.getBookshelfStatus(1L, "1001").getData()).isEqualTo(CommonConsts.YES);
    }

    @Test
    void addToBookshelfShouldUseRealtimeProgressThenFallbackToFirstChapter() {
        BookshelfAddReqDto dto = new BookshelfAddReqDto();
        dto.setBookId(1001L);

        when(bookInfoCacheManager.getBookInfo(1001L)).thenReturn(
            BookInfoRespDto.builder().id(1001L).firstChapterId(5001L).build());
        when(userReadHistoryManager.getRealtimeProgress(10L, 1001L))
            .thenReturn(new UserReadProgressDto(10L, 1001L, 5009L, System.currentTimeMillis()));

        RestResp<Void> resp = userService.addToBookshelf(10L, dto);
        assertThat(resp.getCode()).isEqualTo(ErrorCodeEnum.OK.getCode());

        ArgumentCaptor<UserBookshelf> captor = ArgumentCaptor.forClass(UserBookshelf.class);
        verify(userBookshelfMapper).upsertBookshelf(captor.capture());
        assertThat(captor.getValue().getPreContentId()).isEqualTo(5009L);
    }

    @Test
    void addToBookshelfShouldRejectNonExistentBookOrMismatchedChapter() {
        BookshelfAddReqDto dto = new BookshelfAddReqDto();
        dto.setBookId(9999L);
        when(bookInfoCacheManager.getBookInfo(9999L)).thenReturn(null);

        assertThatThrownBy(() -> userService.addToBookshelf(10L, dto))
            .isInstanceOf(BusinessException.class)
            .extracting("errorCodeEnum")
            .isEqualTo(ErrorCodeEnum.BOOK_NOT_FOUND);

        BookshelfAddReqDto mismatchDto = new BookshelfAddReqDto();
        mismatchDto.setBookId(1001L);
        mismatchDto.setPreContentId(8888L);
        when(bookInfoCacheManager.getBookInfo(1001L)).thenReturn(
            BookInfoRespDto.builder().id(1001L).firstChapterId(5001L).build());
        BookChapter otherBookChapter = new BookChapter();
        otherBookChapter.setId(8888L);
        otherBookChapter.setBookId(2002L);
        when(bookChapterMapper.selectById(8888L)).thenReturn(otherBookChapter);

        assertThatThrownBy(() -> userService.addToBookshelf(10L, mismatchDto))
            .isInstanceOf(BusinessException.class)
            .extracting("errorCodeEnum")
            .isEqualTo(ErrorCodeEnum.USER_REQUEST_PARAM_ERROR);
    }

    @Test
    @SuppressWarnings("unchecked")
    void listBookshelfShouldMergeRealtimeProgressAndBatchLoadWithoutNPlusOne() {
        LocalDateTime dbTime = LocalDateTime.of(2026, 12, 3, 10, 0, 0);
        long newerRedisMillis = dbTime.plusMinutes(5).atZone(ZoneId.systemDefault())
            .toInstant().toEpochMilli();

        UserBookshelf shelfItem = new UserBookshelf();
        shelfItem.setUserId(10L);
        shelfItem.setBookId(1001L);
        shelfItem.setPreContentId(5001L);
        shelfItem.setUpdateTime(dbTime);

        Page<UserBookshelf> mockPage = new Page<>(1, 10, 1);
        mockPage.setRecords(List.of(shelfItem));
        when(userBookshelfMapper.selectPage(any(IPage.class), any())).thenReturn(mockPage);
        when(userReadHistoryManager.getRealtimeProgressMap(10L)).thenReturn(
            Map.of(1001L, new UserReadProgressDto(10L, 1001L, 5010L, newerRedisMillis)));

        BookInfo book = new BookInfo();
        book.setId(1001L);
        book.setBookName("凡人修仙传");
        book.setAuthorName("忘语");
        book.setLastChapterId(5099L);
        book.setLastChapterName("第99章 大结局");
        when(bookInfoMapper.selectBatchIds(anyCollection())).thenReturn(List.of(book));

        BookChapter chapter = new BookChapter();
        chapter.setId(5010L);
        chapter.setChapterName("第10章 灵根觉醒");
        when(bookChapterMapper.selectList(any())).thenReturn(List.of(chapter));

        PageReqDto req = new PageReqDto();
        RestResp<PageRespDto<UserBookshelfRespDto>> resp = userService.listBookshelf(10L, req);

        assertThat(resp.getData().getTotal()).isEqualTo(1L);
        UserBookshelfRespDto item = resp.getData().getList().get(0);
        assertThat(item.getBookName()).isEqualTo("凡人修仙传");
        // 验证 Read-Your-Writes：使用 Redis 中更新的 5010 章节
        assertThat(item.getPreContentId()).isEqualTo(5010L);
        assertThat(item.getPreChapterName()).isEqualTo("第10章 灵根觉醒");
    }

    @Test
    void listReadHistoryShouldMergeUnflushedRedisAndDbOrderedByRecentTime() {
        LocalDateTime t1 = LocalDateTime.of(2026, 12, 3, 9, 0, 0);
        long t1Millis = t1.atZone(ZoneId.systemDefault()).toInstant().toEpochMilli();
        long t2Millis = t1.plusHours(1).atZone(ZoneId.systemDefault()).toInstant().toEpochMilli();

        UserReadHistory dbOld = new UserReadHistory();
        dbOld.setUserId(10L);
        dbOld.setBookId(1001L);
        dbOld.setPreContentId(5001L);
        dbOld.setUpdateTime(t1);
        when(userReadHistoryMapper.selectList(any())).thenReturn(List.of(dbOld));

        // Redis 中既有 1001 的更新进度，也有未落盘的新书 1002
        when(userReadHistoryManager.getRealtimeProgressMap(10L)).thenReturn(Map.of(
            1001L, new UserReadProgressDto(10L, 1001L, 5002L, t1Millis + 1000L),
            1002L, new UserReadProgressDto(10L, 1002L, 6001L, t2Millis)
        ));

        BookInfo b1 = new BookInfo();
        b1.setId(1001L);
        b1.setBookName("书一");
        BookInfo b2 = new BookInfo();
        b2.setId(1002L);
        b2.setBookName("书二");
        when(bookInfoMapper.selectBatchIds(anyCollection())).thenReturn(List.of(b1, b2));

        BookChapter c1 = new BookChapter();
        c1.setId(5002L);
        c1.setChapterName("第二章");
        BookChapter c2 = new BookChapter();
        c2.setId(6001L);
        c2.setChapterName("第一章");
        when(bookChapterMapper.selectList(any())).thenReturn(List.of(c1, c2));

        PageReqDto req = new PageReqDto();
        req.setPageNum(1);
        req.setPageSize(10);
        RestResp<PageRespDto<UserReadHistoryRespDto>> resp = userService.listReadHistory(10L, req);

        assertThat(resp.getData().getTotal()).isEqualTo(2L);
        List<? extends UserReadHistoryRespDto> list = resp.getData().getList();
        // 最近阅读的 1002 排在第一位
        assertThat(list.get(0).getBookId()).isEqualTo(1002L);
        assertThat(list.get(0).getPreChapterName()).isEqualTo("第一章");
        // 1001 融合为最新的 5002 章节
        assertThat(list.get(1).getBookId()).isEqualTo(1001L);
        assertThat(list.get(1).getPreContentId()).isEqualTo(5002L);
        assertThat(list.get(1).getPreChapterName()).isEqualTo("第二章");
    }

    @Test
    void getReadHistoryAndSaveAndDeleteShouldWork() {
        when(userReadHistoryManager.getRealtimeProgress(10L, 1001L)).thenReturn(null);
        when(userReadHistoryMapper.selectOne(any())).thenReturn(null);
        assertThat(userService.getReadHistory(10L, 1001L).getData()).isNull();

        ReadHistorySaveReqDto saveDto = new ReadHistorySaveReqDto();
        saveDto.setBookId(1001L);
        saveDto.setPreContentId(5005L);
        when(bookInfoCacheManager.getBookInfo(1001L))
            .thenReturn(BookInfoRespDto.builder().id(1001L).bookName("凡人修仙传").build());
        BookChapter ch = new BookChapter();
        ch.setId(5005L);
        ch.setBookId(1001L);
        when(bookChapterMapper.selectById(5005L)).thenReturn(ch);

        userService.saveReadHistory(10L, saveDto);
        verify(userReadHistoryManager).recordReadProgress(10L, 1001L, 5005L);

        userService.deleteReadHistory(10L, 1001L);
        verify(userReadHistoryMapper).delete(any());
        verify(userReadHistoryManager).removeProgress(10L, 1001L);
    }

    @Test
    void removeFromBookshelfShouldDeleteByUserAndBook() {
        when(userBookshelfMapper.delete(any())).thenReturn(1);
        RestResp<Void> resp = userService.removeFromBookshelf(10L, 1001L);
        assertThat(resp.getCode()).isEqualTo(ErrorCodeEnum.OK.getCode());
        verify(userBookshelfMapper).delete(any());
    }

}
