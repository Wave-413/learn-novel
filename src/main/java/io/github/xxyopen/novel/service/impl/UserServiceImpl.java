package io.github.xxyopen.novel.service.impl;

import com.baomidou.mybatisplus.core.conditions.query.QueryWrapper;
import com.baomidou.mybatisplus.core.metadata.IPage;
import com.baomidou.mybatisplus.extension.plugins.pagination.Page;
import io.github.xxyopen.novel.core.common.constant.CommonConsts;
import io.github.xxyopen.novel.core.common.constant.ErrorCodeEnum;
import io.github.xxyopen.novel.core.common.exception.BusinessException;
import io.github.xxyopen.novel.core.common.req.PageReqDto;
import io.github.xxyopen.novel.core.common.resp.PageRespDto;
import io.github.xxyopen.novel.core.common.resp.RestResp;
import io.github.xxyopen.novel.core.constant.DatabaseConsts;
import io.github.xxyopen.novel.core.constant.SystemConfigConsts;
import io.github.xxyopen.novel.core.util.JwtUtils;
import io.github.xxyopen.novel.dao.entity.BookChapter;
import io.github.xxyopen.novel.dao.entity.BookInfo;
import io.github.xxyopen.novel.dao.entity.UserBookshelf;
import io.github.xxyopen.novel.dao.entity.UserFeedback;
import io.github.xxyopen.novel.dao.entity.UserInfo;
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
import io.github.xxyopen.novel.dto.req.UserInfoUptReqDto;
import io.github.xxyopen.novel.dto.req.UserLoginReqDto;
import io.github.xxyopen.novel.dto.req.UserRegisterReqDto;
import io.github.xxyopen.novel.dto.resp.BookInfoRespDto;
import io.github.xxyopen.novel.dto.resp.UserBookshelfRespDto;
import io.github.xxyopen.novel.dto.resp.UserInfoRespDto;
import io.github.xxyopen.novel.dto.resp.UserLoginRespDto;
import io.github.xxyopen.novel.dto.resp.UserReadHistoryRespDto;
import io.github.xxyopen.novel.dto.resp.UserRegisterRespDto;
import io.github.xxyopen.novel.manager.cache.BookInfoCacheManager;
import io.github.xxyopen.novel.manager.redis.UserReadHistoryManager;
import io.github.xxyopen.novel.manager.redis.VerifyCodeManager;
import io.github.xxyopen.novel.service.UserService;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.function.Function;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import lombok.RequiredArgsConstructor;
import org.springframework.security.crypto.bcrypt.BCryptPasswordEncoder;
import org.springframework.security.crypto.password.PasswordEncoder;
import org.springframework.stereotype.Service;
import org.springframework.util.CollectionUtils;
import org.springframework.util.DigestUtils;
import org.springframework.util.StringUtils;

/**
 * 会员模块 服务实现类
 *
 * @author xiongxiaoyang
 * @date 2022/5/17
 */
@Service
@RequiredArgsConstructor
public class UserServiceImpl implements UserService {

    private final UserInfoMapper userInfoMapper;

    private final VerifyCodeManager verifyCodeManager;

    private final UserFeedbackMapper userFeedbackMapper;

    private final UserBookshelfMapper userBookshelfMapper;

    private final UserReadHistoryMapper userReadHistoryMapper;

    private final UserReadHistoryManager userReadHistoryManager;

    private final BookInfoMapper bookInfoMapper;

    private final BookChapterMapper bookChapterMapper;

    private final BookInfoCacheManager bookInfoCacheManager;

    private final JwtUtils jwtUtils;

    private final PasswordEncoder passwordEncoder = new BCryptPasswordEncoder();

    /**
     * 32 位十六进制字符串，即旧版无盐 MD5 密码摘要的格式
     */
    private static final Pattern MD5_HEX_PATTERN = Pattern.compile("^[0-9a-f]{32}$");

    private static boolean isBCryptHash(String storedPassword) {
        return !MD5_HEX_PATTERN.matcher(storedPassword).matches();
    }

    @Override
    public RestResp<UserRegisterRespDto> register(UserRegisterReqDto dto) {
        // 校验图形验证码是否正确
        if (!verifyCodeManager.imgVerifyCodeOk(dto.getSessionId(), dto.getVelCode())) {
            // 图形验证码校验失败
            throw new BusinessException(ErrorCodeEnum.USER_VERIFY_CODE_ERROR);
        }

        // 校验手机号是否已注册
        QueryWrapper<UserInfo> queryWrapper = new QueryWrapper<>();
        queryWrapper.eq(DatabaseConsts.UserInfoTable.COLUMN_USERNAME, dto.getUsername())
            .last(DatabaseConsts.SqlEnum.LIMIT_1.getSql());
        if (userInfoMapper.selectCount(queryWrapper) > 0) {
            // 手机号已注册
            throw new BusinessException(ErrorCodeEnum.USER_NAME_EXIST);
        }

        // 注册成功，保存用户信息
        UserInfo userInfo = new UserInfo();
        userInfo.setPassword(passwordEncoder.encode(dto.getPassword()));
        userInfo.setUsername(dto.getUsername());
        userInfo.setNickName(dto.getUsername());
        userInfo.setCreateTime(LocalDateTime.now());
        userInfo.setUpdateTime(LocalDateTime.now());
        // salt 列为历史遗留字段，已不参与密码哈希计算（BCrypt 自带随机盐），
        // 这里仅为满足数据库 NOT NULL 约束而写入占位值
        userInfo.setSalt("0");
        userInfoMapper.insert(userInfo);

        // 删除验证码
        verifyCodeManager.removeImgVerifyCode(dto.getSessionId());

        // 生成JWT 并返回
        return RestResp.ok(
            UserRegisterRespDto.builder()
                .token(jwtUtils.generateToken(userInfo.getId(), SystemConfigConsts.NOVEL_FRONT_KEY))
                .uid(userInfo.getId())
                .build()
        );

    }

    @Override
    public RestResp<UserLoginRespDto> login(UserLoginReqDto dto) {
        // 查询用户信息
        QueryWrapper<UserInfo> queryWrapper = new QueryWrapper<>();
        queryWrapper.eq(DatabaseConsts.UserInfoTable.COLUMN_USERNAME, dto.getUsername())
            .last(DatabaseConsts.SqlEnum.LIMIT_1.getSql());
        UserInfo userInfo = userInfoMapper.selectOne(queryWrapper);
        if (Objects.isNull(userInfo)) {
            // 用户不存在
            throw new BusinessException(ErrorCodeEnum.USER_ACCOUNT_NOT_EXIST);
        }

        // 判断密码是否正确
        // 兼容历史遗留的无盐 MD5 密码：优先按 BCrypt 校验，若存储的是旧格式哈希
        // （非 BCrypt，即长度固定的 32 位十六进制 MD5 摘要）则按旧逻辑校验一次，
        // 校验通过后立即将密码升级为 BCrypt 哈希，后续登录即不再走旧逻辑。
        String storedPassword = userInfo.getPassword();
        boolean passwordOk;
        if (isBCryptHash(storedPassword)) {
            passwordOk = passwordEncoder.matches(dto.getPassword(), storedPassword);
        } else {
            passwordOk = Objects.equals(storedPassword,
                DigestUtils.md5DigestAsHex(dto.getPassword().getBytes(StandardCharsets.UTF_8)));
            if (passwordOk) {
                // 登录成功，顺带把旧的无盐 MD5 哈希升级为 BCrypt
                UserInfo upgrade = new UserInfo();
                upgrade.setId(userInfo.getId());
                upgrade.setPassword(passwordEncoder.encode(dto.getPassword()));
                upgrade.setUpdateTime(LocalDateTime.now());
                userInfoMapper.updateById(upgrade);
            }
        }
        if (!passwordOk) {
            // 密码错误
            throw new BusinessException(ErrorCodeEnum.USER_PASSWORD_ERROR);
        }

        // 登录成功，生成JWT并返回
        return RestResp.ok(UserLoginRespDto.builder()
            .token(jwtUtils.generateToken(userInfo.getId(), SystemConfigConsts.NOVEL_FRONT_KEY))
            .uid(userInfo.getId())
            .nickName(userInfo.getNickName()).build());
    }

    @Override
    public RestResp<Void> saveFeedback(Long userId, String content) {
        UserFeedback userFeedback = new UserFeedback();
        userFeedback.setUserId(userId);
        userFeedback.setContent(content);
        userFeedback.setCreateTime(LocalDateTime.now());
        userFeedback.setUpdateTime(LocalDateTime.now());
        userFeedbackMapper.insert(userFeedback);
        return RestResp.ok();
    }

    @Override
    public RestResp<Void> updateUserInfo(UserInfoUptReqDto dto) {
        UserInfo userInfo = new UserInfo();
        userInfo.setId(dto.getUserId());
        userInfo.setNickName(dto.getNickName());
        userInfo.setUserPhoto(dto.getUserPhoto());
        userInfo.setUserSex(dto.getUserSex());
        userInfoMapper.updateById(userInfo);
        return RestResp.ok();
    }

    @Override
    public RestResp<Void> deleteFeedback(Long userId, Long id) {
        QueryWrapper<UserFeedback> queryWrapper = new QueryWrapper<>();
        queryWrapper.eq(DatabaseConsts.CommonColumnEnum.ID.getName(), id)
            .eq(DatabaseConsts.UserFeedBackTable.COLUMN_USER_ID, userId);
        userFeedbackMapper.delete(queryWrapper);
        return RestResp.ok();
    }

    @Override
    public RestResp<Integer> getBookshelfStatus(Long userId, String bookId) {
        if (!StringUtils.hasText(bookId)) {
            return RestResp.ok(CommonConsts.NO);
        }
        long parsedBookId;
        try {
            parsedBookId = Long.parseLong(bookId.trim());
        } catch (NumberFormatException ex) {
            return RestResp.ok(CommonConsts.NO);
        }
        if (parsedBookId <= 0) {
            return RestResp.ok(CommonConsts.NO);
        }
        QueryWrapper<UserBookshelf> queryWrapper = new QueryWrapper<>();
        queryWrapper.eq(DatabaseConsts.UserBookshelfTable.COLUMN_USER_ID, userId)
            .eq(DatabaseConsts.UserBookshelfTable.COLUMN_BOOK_ID, parsedBookId);
        return RestResp.ok(
            userBookshelfMapper.selectCount(queryWrapper) > 0
                ? CommonConsts.YES
                : CommonConsts.NO
        );
    }

    @Override
    public RestResp<UserInfoRespDto> getUserInfo(Long userId) {
        UserInfo userInfo = userInfoMapper.selectById(userId);
        return RestResp.ok(UserInfoRespDto.builder()
            .nickName(userInfo.getNickName())
            .userSex(userInfo.getUserSex())
            .userPhoto(userInfo.getUserPhoto())
            .build());
    }

    @Override
    public RestResp<Void> addToBookshelf(Long userId, BookshelfAddReqDto dto) {
        BookInfoRespDto bookInfo = bookInfoCacheManager.getBookInfo(dto.getBookId());
        if (Objects.isNull(bookInfo)) {
            throw new BusinessException(ErrorCodeEnum.BOOK_NOT_FOUND);
        }

        Long preContentId = dto.getPreContentId();
        if (Objects.nonNull(preContentId)) {
            validateChapterBelongsToBook(dto.getBookId(), preContentId);
        } else {
            // 未显式传章节ID时，优先关联用户实时/历史阅读进度，最后兜底书籍首章
            UserReadProgressDto realtime = userReadHistoryManager.getRealtimeProgress(
                userId, dto.getBookId());
            if (Objects.nonNull(realtime)) {
                preContentId = realtime.getPreContentId();
            } else {
                UserReadHistory dbHistory = findDbReadHistory(userId, dto.getBookId());
                preContentId = Objects.nonNull(dbHistory)
                    ? dbHistory.getPreContentId()
                    : bookInfo.getFirstChapterId();
            }
        }

        LocalDateTime now = LocalDateTime.now();
        UserBookshelf bookshelf = new UserBookshelf();
        bookshelf.setUserId(userId);
        bookshelf.setBookId(dto.getBookId());
        bookshelf.setPreContentId(preContentId);
        bookshelf.setCreateTime(now);
        bookshelf.setUpdateTime(now);
        userBookshelfMapper.upsertBookshelf(bookshelf);
        return RestResp.ok();
    }

    @Override
    public RestResp<Void> removeFromBookshelf(Long userId, Long bookId) {
        QueryWrapper<UserBookshelf> queryWrapper = new QueryWrapper<>();
        queryWrapper.eq(DatabaseConsts.UserBookshelfTable.COLUMN_USER_ID, userId)
            .eq(DatabaseConsts.UserBookshelfTable.COLUMN_BOOK_ID, bookId);
        userBookshelfMapper.delete(queryWrapper);
        return RestResp.ok();
    }

    @Override
    public RestResp<PageRespDto<UserBookshelfRespDto>> listBookshelf(Long userId,
        PageReqDto pageReqDto) {
        long pageNum = Math.max(1, pageReqDto.getPageNum());
        long pageSize = pageReqDto.getPageSize() > 0
            ? Math.min(pageReqDto.getPageSize(), 100) : 10;

        IPage<UserBookshelf> page = new Page<>(pageNum, pageSize);
        QueryWrapper<UserBookshelf> queryWrapper = new QueryWrapper<>();
        queryWrapper.eq(DatabaseConsts.UserBookshelfTable.COLUMN_USER_ID, userId)
            .orderByDesc(DatabaseConsts.CommonColumnEnum.UPDATE_TIME.getName());
        IPage<UserBookshelf> bookshelfPage = userBookshelfMapper.selectPage(page, queryWrapper);
        List<UserBookshelf> records = bookshelfPage.getRecords();
        if (CollectionUtils.isEmpty(records)) {
            return RestResp.ok(PageRespDto.of(pageNum, pageSize, bookshelfPage.getTotal(),
                Collections.emptyList()));
        }

        // Read-Your-Writes：融合 Redis 中尚未刷盘的最新阅读章节
        Map<Long, UserReadProgressDto> realtimeMap = userReadHistoryManager
            .getRealtimeProgressMap(userId);
        List<Long> bookIds = new ArrayList<>(records.size());
        Set<Long> chapterIds = new LinkedHashSet<>();
        Map<Long, Long> effectiveChapterMap = new HashMap<>(records.size());
        Map<Long, LocalDateTime> effectiveTimeMap = new HashMap<>(records.size());

        for (UserBookshelf record : records) {
            Long bookId = record.getBookId();
            bookIds.add(bookId);
            Long chapterId = record.getPreContentId();
            LocalDateTime updateTime = record.getUpdateTime();

            UserReadProgressDto realtime = realtimeMap.get(bookId);
            if (Objects.nonNull(realtime)) {
                long dbMillis = toEpochMilli(updateTime);
                if (realtime.getUpdateTimeMillis() >= dbMillis) {
                    chapterId = realtime.getPreContentId();
                    updateTime = toLocalDateTime(realtime.getUpdateTimeMillis());
                }
            }
            effectiveChapterMap.put(bookId, chapterId);
            effectiveTimeMap.put(bookId, updateTime);
            if (Objects.nonNull(chapterId) && chapterId > 0) {
                chapterIds.add(chapterId);
            }
        }

        Map<Long, BookInfo> bookInfoMap = batchLoadBookInfoMap(bookIds);
        Map<Long, BookChapter> chapterMap = batchLoadChapterTitleMap(chapterIds);

        List<UserBookshelfRespDto> respList = records.stream().map(record -> {
            Long bookId = record.getBookId();
            BookInfo book = bookInfoMap.get(bookId);
            Long preContentId = effectiveChapterMap.get(bookId);
            BookChapter preChapter = preContentId != null ? chapterMap.get(preContentId) : null;
            return UserBookshelfRespDto.builder()
                .bookId(bookId)
                .bookName(book != null ? book.getBookName() : null)
                .picUrl(book != null ? book.getPicUrl() : null)
                .authorName(book != null ? book.getAuthorName() : null)
                .categoryName(book != null ? book.getCategoryName() : null)
                .bookStatus(book != null ? book.getBookStatus() : null)
                .lastChapterId(book != null ? book.getLastChapterId() : null)
                .lastChapterName(book != null ? book.getLastChapterName() : null)
                .lastChapterUpdateTime(book != null ? book.getLastChapterUpdateTime() : null)
                .preContentId(preContentId)
                .preChapterName(preChapter != null ? preChapter.getChapterName() : null)
                .updateTime(effectiveTimeMap.get(bookId))
                .build();
        }).toList();

        return RestResp.ok(PageRespDto.of(pageNum, pageSize, bookshelfPage.getTotal(), respList));
    }

    @Override
    public RestResp<Void> saveReadHistory(Long userId, ReadHistorySaveReqDto dto) {
        BookInfoRespDto bookInfo = bookInfoCacheManager.getBookInfo(dto.getBookId());
        if (Objects.isNull(bookInfo)) {
            throw new BusinessException(ErrorCodeEnum.BOOK_NOT_FOUND);
        }
        validateChapterBelongsToBook(dto.getBookId(), dto.getPreContentId());
        userReadHistoryManager.recordReadProgress(userId, dto.getBookId(), dto.getPreContentId());
        return RestResp.ok();
    }

    @Override
    public RestResp<UserReadHistoryRespDto> getReadHistory(Long userId, Long bookId) {
        Long preContentId = null;
        LocalDateTime readTime = null;

        UserReadProgressDto realtime = userReadHistoryManager.getRealtimeProgress(userId, bookId);
        if (Objects.nonNull(realtime)) {
            preContentId = realtime.getPreContentId();
            readTime = toLocalDateTime(realtime.getUpdateTimeMillis());
        } else {
            UserReadHistory dbHistory = findDbReadHistory(userId, bookId);
            if (Objects.isNull(dbHistory)) {
                return RestResp.ok(null);
            }
            preContentId = dbHistory.getPreContentId();
            readTime = dbHistory.getUpdateTime();
        }

        BookInfoRespDto bookInfo = bookInfoCacheManager.getBookInfo(bookId);
        BookChapter preChapter = findChapterTitleById(preContentId);
        return RestResp.ok(UserReadHistoryRespDto.builder()
            .bookId(bookId)
            .bookName(bookInfo != null ? bookInfo.getBookName() : null)
            .picUrl(bookInfo != null ? bookInfo.getPicUrl() : null)
            .authorName(bookInfo != null ? bookInfo.getAuthorName() : null)
            .categoryName(bookInfo != null ? bookInfo.getCategoryName() : null)
            .lastChapterId(bookInfo != null ? bookInfo.getLastChapterId() : null)
            .lastChapterName(bookInfo != null ? bookInfo.getLastChapterName() : null)
            .preContentId(preContentId)
            .preChapterName(preChapter != null ? preChapter.getChapterName() : null)
            .readTime(readTime)
            .build());
    }

    @Override
    public RestResp<PageRespDto<UserReadHistoryRespDto>> listReadHistory(Long userId,
        PageReqDto pageReqDto) {
        long pageNum = Math.max(1, pageReqDto.getPageNum());
        long pageSize = pageReqDto.getPageSize() > 0
            ? Math.min(pageReqDto.getPageSize(), 100) : 10;

        QueryWrapper<UserReadHistory> queryWrapper = new QueryWrapper<>();
        queryWrapper.select(
                DatabaseConsts.UserReadHistoryTable.COLUMN_BOOK_ID,
                DatabaseConsts.UserReadHistoryTable.COLUMN_PRE_CONTENT_ID,
                DatabaseConsts.CommonColumnEnum.UPDATE_TIME.getName())
            .eq(DatabaseConsts.UserReadHistoryTable.COLUMN_USER_ID, userId)
            .orderByDesc(DatabaseConsts.CommonColumnEnum.UPDATE_TIME.getName());
        List<UserReadHistory> dbHistories = userReadHistoryMapper.selectList(queryWrapper);

        Map<Long, UserReadProgressDto> mergedMap = new HashMap<>();
        if (!CollectionUtils.isEmpty(dbHistories)) {
            for (UserReadHistory history : dbHistories) {
                mergedMap.put(history.getBookId(), new UserReadProgressDto(
                    userId,
                    history.getBookId(),
                    history.getPreContentId(),
                    toEpochMilli(history.getUpdateTime())
                ));
            }
        }

        // Read-Your-Writes：融合 Redis 中尚未刷盘的新增/更新阅读记录
        Map<Long, UserReadProgressDto> realtimeMap = userReadHistoryManager
            .getRealtimeProgressMap(userId);
        for (Map.Entry<Long, UserReadProgressDto> entry : realtimeMap.entrySet()) {
            UserReadProgressDto incoming = entry.getValue();
            UserReadProgressDto existing = mergedMap.get(entry.getKey());
            if (existing == null || incoming.getUpdateTimeMillis() >= existing.getUpdateTimeMillis()) {
                mergedMap.put(entry.getKey(), incoming);
            }
        }

        if (mergedMap.isEmpty()) {
            return RestResp.ok(PageRespDto.of(pageNum, pageSize, 0L, Collections.emptyList()));
        }

        List<UserReadProgressDto> sorted = new ArrayList<>(mergedMap.values());
        sorted.sort(Comparator.comparingLong(UserReadProgressDto::getUpdateTimeMillis).reversed()
            .thenComparing(Comparator.comparingLong(UserReadProgressDto::getBookId).reversed()));

        long total = sorted.size();
        int fromIndex = (int) Math.min((pageNum - 1) * pageSize, total);
        int toIndex = (int) Math.min(fromIndex + pageSize, total);
        List<UserReadProgressDto> pageItems = sorted.subList(fromIndex, toIndex);
        if (pageItems.isEmpty()) {
            return RestResp.ok(PageRespDto.of(pageNum, pageSize, total, Collections.emptyList()));
        }

        List<Long> bookIds = pageItems.stream().map(UserReadProgressDto::getBookId).toList();
        Set<Long> chapterIds = pageItems.stream()
            .map(UserReadProgressDto::getPreContentId)
            .filter(id -> Objects.nonNull(id) && id > 0)
            .collect(Collectors.toCollection(LinkedHashSet::new));

        Map<Long, BookInfo> bookInfoMap = batchLoadBookInfoMap(bookIds);
        Map<Long, BookChapter> chapterMap = batchLoadChapterTitleMap(chapterIds);

        List<UserReadHistoryRespDto> respList = pageItems.stream().map(item -> {
            BookInfo book = bookInfoMap.get(item.getBookId());
            BookChapter preChapter = item.getPreContentId() != null
                ? chapterMap.get(item.getPreContentId()) : null;
            return UserReadHistoryRespDto.builder()
                .bookId(item.getBookId())
                .bookName(book != null ? book.getBookName() : null)
                .picUrl(book != null ? book.getPicUrl() : null)
                .authorName(book != null ? book.getAuthorName() : null)
                .categoryName(book != null ? book.getCategoryName() : null)
                .lastChapterId(book != null ? book.getLastChapterId() : null)
                .lastChapterName(book != null ? book.getLastChapterName() : null)
                .preContentId(item.getPreContentId())
                .preChapterName(preChapter != null ? preChapter.getChapterName() : null)
                .readTime(toLocalDateTime(item.getUpdateTimeMillis()))
                .build();
        }).toList();

        return RestResp.ok(PageRespDto.of(pageNum, pageSize, total, respList));
    }

    @Override
    public RestResp<Void> deleteReadHistory(Long userId, Long bookId) {
        QueryWrapper<UserReadHistory> queryWrapper = new QueryWrapper<>();
        queryWrapper.eq(DatabaseConsts.UserReadHistoryTable.COLUMN_USER_ID, userId)
            .eq(DatabaseConsts.UserReadHistoryTable.COLUMN_BOOK_ID, bookId);
        userReadHistoryMapper.delete(queryWrapper);
        userReadHistoryManager.removeProgress(userId, bookId);
        return RestResp.ok();
    }

    private void validateChapterBelongsToBook(Long bookId, Long chapterId) {
        BookChapter bookChapter = bookChapterMapper.selectById(chapterId);
        if (Objects.isNull(bookChapter)) {
            throw new BusinessException(ErrorCodeEnum.BOOK_CHAPTER_NOT_FOUND);
        }
        if (!Objects.equals(bookChapter.getBookId(), bookId)) {
            throw new BusinessException(ErrorCodeEnum.USER_REQUEST_PARAM_ERROR);
        }
    }

    private UserReadHistory findDbReadHistory(Long userId, Long bookId) {
        QueryWrapper<UserReadHistory> queryWrapper = new QueryWrapper<>();
        queryWrapper.eq(DatabaseConsts.UserReadHistoryTable.COLUMN_USER_ID, userId)
            .eq(DatabaseConsts.UserReadHistoryTable.COLUMN_BOOK_ID, bookId)
            .last(DatabaseConsts.SqlEnum.LIMIT_1.getSql());
        return userReadHistoryMapper.selectOne(queryWrapper);
    }

    private BookChapter findChapterTitleById(Long chapterId) {
        if (Objects.isNull(chapterId) || chapterId <= 0) {
            return null;
        }
        QueryWrapper<BookChapter> queryWrapper = new QueryWrapper<>();
        queryWrapper.select(
                DatabaseConsts.CommonColumnEnum.ID.getName(),
                DatabaseConsts.BookChapterTable.COLUMN_CHAPTER_NAME)
            .eq(DatabaseConsts.CommonColumnEnum.ID.getName(), chapterId)
            .last(DatabaseConsts.SqlEnum.LIMIT_1.getSql());
        return bookChapterMapper.selectOne(queryWrapper);
    }

    private Map<Long, BookInfo> batchLoadBookInfoMap(Collection<Long> bookIds) {
        if (CollectionUtils.isEmpty(bookIds)) {
            return Collections.emptyMap();
        }
        List<BookInfo> bookInfos = bookInfoMapper.selectBatchIds(bookIds);
        if (CollectionUtils.isEmpty(bookInfos)) {
            return Collections.emptyMap();
        }
        return bookInfos.stream()
            .collect(Collectors.toMap(BookInfo::getId, Function.identity(), (a, b) -> a));
    }

    private Map<Long, BookChapter> batchLoadChapterTitleMap(Collection<Long> chapterIds) {
        if (CollectionUtils.isEmpty(chapterIds)) {
            return Collections.emptyMap();
        }
        QueryWrapper<BookChapter> queryWrapper = new QueryWrapper<>();
        queryWrapper.select(
                DatabaseConsts.CommonColumnEnum.ID.getName(),
                DatabaseConsts.BookChapterTable.COLUMN_CHAPTER_NAME)
            .in(DatabaseConsts.CommonColumnEnum.ID.getName(), chapterIds);
        List<BookChapter> chapters = bookChapterMapper.selectList(queryWrapper);
        if (CollectionUtils.isEmpty(chapters)) {
            return Collections.emptyMap();
        }
        return chapters.stream()
            .collect(Collectors.toMap(BookChapter::getId, Function.identity(), (a, b) -> a));
    }

    private long toEpochMilli(LocalDateTime time) {
        if (Objects.isNull(time)) {
            return 0L;
        }
        return time.atZone(ZoneId.systemDefault()).toInstant().toEpochMilli();
    }

    private LocalDateTime toLocalDateTime(long epochMillis) {
        if (epochMillis <= 0) {
            return null;
        }
        return LocalDateTime.ofInstant(Instant.ofEpochMilli(epochMillis), ZoneId.systemDefault());
    }

}
