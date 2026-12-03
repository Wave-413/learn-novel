package io.github.xxyopen.novel.core.task;

import com.xxl.job.core.biz.model.ReturnT;
import com.xxl.job.core.handler.annotation.XxlJob;
import io.github.xxyopen.novel.manager.redis.UserReadHistoryManager;
import jakarta.annotation.PreDestroy;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

/**
 * 用户阅读进度定时刷盘与优雅停机兜底任务
 *
 * @author xiongxiaoyang
 * @date 2026/12/03
 */
@Component
@RequiredArgsConstructor
@Slf4j
public class UserReadHistoryFlushTask {

    private final UserReadHistoryManager userReadHistoryManager;

    /**
     * 定时将 Redis 缓冲的阅读进度批量刷盘至 MySQL
     */
    @Scheduled(
        fixedDelayString = "${novel.read-history.flush-interval-ms:30000}",
        initialDelay = 30000
    )
    public void scheduledFlush() {
        try {
            int flushedCount = userReadHistoryManager.flushReadHistoryToDb();
            if (flushedCount > 0) {
                log.info("定时刷盘用户阅读进度完成，本次落盘记录数={}", flushedCount);
            }
        } catch (Exception ex) {
            log.error("定时刷盘用户阅读进度执行异常", ex);
        }
    }

    /**
     * 兼容 XXL-JOB 分布式调度中心触发阅读进度刷盘
     */
    @XxlJob("flushUserReadHistoryJobHandler")
    public ReturnT<String> xxlJobFlush() {
        try {
            int flushedCount = userReadHistoryManager.flushReadHistoryToDb();
            log.info("XXL-JOB 刷盘用户阅读进度完成，本次落盘记录数={}", flushedCount);
            return ReturnT.SUCCESS;
        } catch (Exception ex) {
            log.error("XXL-JOB 刷盘用户阅读进度执行失败", ex);
            return ReturnT.FAIL;
        }
    }

    /**
     * 应用停机前兜底刷盘，避免内存/Redis 脏缓冲丢失
     */
    @PreDestroy
    public void onShutdown() {
        try {
            int flushedCount = userReadHistoryManager.flushReadHistoryToDb();
            log.info("应用停机前兜底刷盘用户阅读进度完成，本次落盘记录数={}", flushedCount);
        } catch (Exception ex) {
            log.error("应用停机前兜底刷盘用户阅读进度失败", ex);
        }
    }

}
