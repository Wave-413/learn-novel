package io.github.xxyopen.novel.core.aspect;

import io.github.xxyopen.novel.core.annotation.Key;
import io.github.xxyopen.novel.core.annotation.Lock;
import io.github.xxyopen.novel.core.common.constant.ErrorCodeEnum;
import io.github.xxyopen.novel.core.common.exception.BusinessException;
import io.github.xxyopen.novel.dto.req.UserCommentReqDto;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.redisson.api.RLock;
import org.redisson.api.RedissonClient;
import org.springframework.aop.aspectj.annotation.AspectJProxyFactory;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * {@link LockAspect} 分布式锁切面单元测试
 *
 * @author xiongxiaoyang
 * @date 2026/12/02
 */
@ExtendWith(MockitoExtension.class)
class LockAspectTest {

    @Mock
    private RedissonClient redissonClient;

    @Mock
    private RLock rLock;

    private DummyService proxyService;

    private DummyService rawService;

    @BeforeEach
    void setUp() {
        rawService = new DummyService();
        AspectJProxyFactory factory = new AspectJProxyFactory(rawService);
        factory.addAspect(new LockAspect(redissonClient));
        proxyService = factory.getProxy();
    }

    /**
     * 1. Key 拼接应仅包含 @Key 参数，无 @Key 参数不拼接多余分隔符；执行完安全解锁
     */
    @Test
    void lockShouldBuildCleanSpelKeyAndUnlockSafely() {
        UserCommentReqDto dto = new UserCommentReqDto();
        dto.setUserId(10L);
        dto.setBookId(20L);
        when(redissonClient.getLock("Lock::userComment::10::20")).thenReturn(rLock);
        when(rLock.tryLock()).thenReturn(true);
        when(rLock.isLocked()).thenReturn(true);
        when(rLock.isHeldByCurrentThread()).thenReturn(true);

        String result = proxyService.commentWithMixedParams(dto, "extraArg");

        assertThat(result).isEqualTo("ok");
        verify(redissonClient).getLock("Lock::userComment::10::20");
        verify(rLock).unlock();
    }

    /**
     * 2. 若锁已不再由当前线程持有（如极端超时），finally 不应误调 unlock()
     */
    @Test
    void lockShouldNotUnlockWhenNotHeldByCurrentThread() {
        UserCommentReqDto dto = new UserCommentReqDto();
        dto.setUserId(10L);
        dto.setBookId(20L);
        when(redissonClient.getLock("Lock::userComment::10::20")).thenReturn(rLock);
        when(rLock.tryLock()).thenReturn(true);
        when(rLock.isLocked()).thenReturn(true);
        when(rLock.isHeldByCurrentThread()).thenReturn(false);

        proxyService.commentDefaultFailCode(dto);

        verify(rLock, never()).unlock();
    }

    /**
     * 3. 抢锁失败时应抛出非 OK 错误码的 BusinessException，且不执行目标方法
     */
    @Test
    void lockShouldThrowDefaultFailCodeWhenAcquireFails() {
        UserCommentReqDto dto = new UserCommentReqDto();
        dto.setUserId(10L);
        dto.setBookId(20L);
        when(redissonClient.getLock("Lock::userComment::10::20")).thenReturn(rLock);
        when(rLock.tryLock()).thenReturn(false);

        assertThatThrownBy(() -> proxyService.commentDefaultFailCode(dto))
            .isInstanceOf(BusinessException.class)
            .satisfies(ex -> assertThat(((BusinessException) ex).getErrorCodeEnum())
                .isEqualTo(ErrorCodeEnum.USER_REQ_MANY));
        assertThat(rawService.invokedCount).isZero();
    }

    /**
     * 4. 多线程并发抢锁模拟：仅 1 个线程成功执行，竞争失败线程抛出指定业务错误码
     */
    @Test
    void lockShouldRejectConcurrentDuplicateCall() throws Exception {
        UserCommentReqDto dto = new UserCommentReqDto();
        dto.setUserId(88L);
        dto.setBookId(99L);

        AtomicBoolean held = new AtomicBoolean(false);
        when(redissonClient.getLock(anyString())).thenReturn(rLock);
        when(rLock.tryLock()).thenAnswer(inv -> held.compareAndSet(false, true));
        when(rLock.isLocked()).thenAnswer(inv -> held.get());
        when(rLock.isHeldByCurrentThread()).thenReturn(true);

        CountDownLatch readyLatch = new CountDownLatch(2);
        CountDownLatch startLatch = new CountDownLatch(1);
        CountDownLatch inMethodLatch = new CountDownLatch(1);

        try (ExecutorService pool = Executors.newFixedThreadPool(2)) {
            Future<String> f1 = pool.submit(() -> {
                readyLatch.countDown();
                startLatch.await();
                return proxyService.commentSlow(dto, inMethodLatch);
            });
            Future<String> f2 = pool.submit(() -> {
                readyLatch.countDown();
                startLatch.await();
                inMethodLatch.await();
                return proxyService.commentSlow(dto, new CountDownLatch(0));
            });

            readyLatch.await();
            startLatch.countDown();

            String r1 = f1.get();
            assertThat(r1).isEqualTo("done");
            assertThatThrownBy(f2::get)
                .hasCauseInstanceOf(BusinessException.class);
        }
    }

    static class DummyService {

        int invokedCount = 0;

        @Lock(prefix = "userComment")
        public String commentDefaultFailCode(@Key(expr = "#{userId + '::' + bookId}") UserCommentReqDto dto) {
            invokedCount++;
            return "ok";
        }

        @Lock(prefix = "userComment", failCode = ErrorCodeEnum.USER_COMMENTED)
        public String commentWithMixedParams(
            @Key(expr = "#{userId + '::' + bookId}") UserCommentReqDto dto,
            String ignoredParam) {
            invokedCount++;
            return "ok";
        }

        @Lock(prefix = "userComment", failCode = ErrorCodeEnum.USER_COMMENTED)
        public String commentSlow(
            @Key(expr = "#{userId + '::' + bookId}") UserCommentReqDto dto,
            CountDownLatch entered) throws InterruptedException {
            entered.countDown();
            Thread.sleep(150L);
            return "done";
        }

    }

}
