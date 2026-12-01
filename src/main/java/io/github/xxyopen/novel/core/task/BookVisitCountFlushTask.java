package io.github.xxyopen.novel.core.task;

import com.xxl.job.core.biz.model.ReturnT;
import com.xxl.job.core.handler.annotation.XxlJob;
import io.github.xxyopen.novel.manager.redis.BookVisitCountManager;
import jakarta.annotation.PreDestroy;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

/**
 * 小说点击量定时刷盘与优雅停机兜底任务
 *
 * @author xiongxiaoyang
 * @date 2026/12/01
 */
@Component
@RequiredArgsConstructor
@Slf4j
public class BookVisitCountFlushTask {

    private final BookVisitCountManager bookVisitCountManager;

    /**
     * 定时将 Redis 缓冲的点击量批量刷盘至 MySQL
     */
    @Scheduled(
        fixedDelayString = "${novel.visit-count.flush-interval-ms:30000}",
        initialDelay = 30000
    )
    public void scheduledFlush() {
        try {
            int flushedCount = bookVisitCountManager.flushVisitCountToDb();
            if (flushedCount > 0) {
                log.info("定时刷盘小说点击量完成，本次更新书籍数={}", flushedCount);
            }
        } catch (Exception ex) {
            log.error("定时刷盘小说点击量执行异常", ex);
        }
    }

    /**
     * 兼容 XXL-JOB 分布式调度中心触发点击量刷盘
     */
    @XxlJob("flushBookVisitCountJobHandler")
    public ReturnT<String> xxlJobFlush() {
        try {
            int flushedCount = bookVisitCountManager.flushVisitCountToDb();
            log.info("XXL-JOB 刷盘小说点击量完成，本次更新书籍数={}", flushedCount);
            return ReturnT.SUCCESS;
        } catch (Exception ex) {
            log.error("XXL-JOB 刷盘小说点击量执行失败", ex);
            return ReturnT.FAIL;
        }
    }

    /**
     * 应用优雅停机前执行一次兜底刷盘，减少内存/缓存增量丢失窗口
     */
    @PreDestroy
    public void onShutdown() {
        try {
            int flushedCount = bookVisitCountManager.flushVisitCountToDb();
            log.info("应用停机前兜底刷盘小说点击量完成，本次更新书籍数={}", flushedCount);
        } catch (Exception ex) {
            log.error("应用停机前兜底刷盘小说点击量失败", ex);
        }
    }

}
