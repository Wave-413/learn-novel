package io.github.xxyopen.novel.core.task;

import com.xxl.job.core.biz.model.ReturnT;
import com.xxl.job.core.handler.annotation.XxlJob;
import io.github.xxyopen.novel.manager.redis.UserReadHistoryManager;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.context.SmartLifecycle;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.util.concurrent.atomic.AtomicBoolean;

/**
 * 用户阅读进度定时刷盘与优雅停机兜底任务
 *
 * @author xiongxiaoyang
 * @date 2026/12/03
 */
@Component
@RequiredArgsConstructor
@Slf4j
public class UserReadHistoryFlushTask implements SmartLifecycle {

    /**
     * 停机阶段优先级：低于 Tomcat(Integer.MAX_VALUE - 2048) 与 MQ 监听容器(Integer.MAX_VALUE)，
     * 确保流量入口停止后再执行兜底刷盘，且早于 destroyBeans() 销毁 Redisson/HikariDataSource。
     */
    private static final int SHUTDOWN_PHASE = 0;

    private final UserReadHistoryManager userReadHistoryManager;

    private final AtomicBoolean running = new AtomicBoolean(false);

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

    @Override
    public void start() {
        running.set(true);
    }

    /**
     * 应用优雅停机前兜底刷盘，避免内存/Redis 脏缓冲丢失
     */
    @Override
    public void stop() {
        if (!running.compareAndSet(true, false)) {
            return;
        }
        flushOnShutdown();
    }

    @Override
    public boolean isRunning() {
        return running.get();
    }

    @Override
    public int getPhase() {
        return SHUTDOWN_PHASE;
    }

    private void flushOnShutdown() {
        try {
            int flushedCount = userReadHistoryManager.flushReadHistoryToDb();
            log.info("应用停机前兜底刷盘用户阅读进度完成，本次落盘记录数={}", flushedCount);
        } catch (Exception ex) {
            log.error("应用停机前兜底刷盘用户阅读进度失败", ex);
        }
    }

}
