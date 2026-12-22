package io.github.xxyopen.novel.core.task;

import io.github.xxyopen.novel.manager.redis.BookVisitCountManager;
import io.github.xxyopen.novel.manager.redis.UserReadHistoryManager;
import org.junit.jupiter.api.Test;
import org.springframework.context.annotation.AnnotationConfigApplicationContext;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

/**
 * 定时刷盘任务优雅停机 {@link org.springframework.context.SmartLifecycle} 生命周期单元测试
 *
 * @author xiongxiaoyang
 * @date 2026/12/03
 */
class FlushTaskShutdownLifecycleTest {

    private static final int TOMCAT_WEB_SERVER_STOP_PHASE = Integer.MAX_VALUE - 2048;

    @Test
    void shouldFlushBeforeRedissonAndDataSourceDestroyOnContextClose() {
        AnnotationConfigApplicationContext context =
            new AnnotationConfigApplicationContext(ShutdownOrderingConfig.class);

        BookVisitCountFlushTask visitTask = context.getBean(BookVisitCountFlushTask.class);
        UserReadHistoryFlushTask historyTask = context.getBean(UserReadHistoryFlushTask.class);
        @SuppressWarnings("unchecked")
        List<String> events = (List<String>) context.getBean("events");

        assertThat(visitTask.isRunning()).isTrue();
        assertThat(historyTask.isRunning()).isTrue();

        context.close();

        assertThat(visitTask.isRunning()).isFalse();
        assertThat(historyTask.isRunning()).isFalse();
        assertThat(events).containsExactlyInAnyOrder(
            "flushVisitCount",
            "flushReadHistory",
            "redisson.shutdown",
            "dataSource.close"
        );

        int visitFlushIdx = events.indexOf("flushVisitCount");
        int historyFlushIdx = events.indexOf("flushReadHistory");
        int redissonIdx = events.indexOf("redisson.shutdown");
        int dataSourceIdx = events.indexOf("dataSource.close");

        assertThat(visitFlushIdx).isGreaterThanOrEqualTo(0);
        assertThat(historyFlushIdx).isGreaterThanOrEqualTo(0);
        assertThat(visitFlushIdx).isLessThan(redissonIdx);
        assertThat(visitFlushIdx).isLessThan(dataSourceIdx);
        assertThat(historyFlushIdx).isLessThan(redissonIdx);
        assertThat(historyFlushIdx).isLessThan(dataSourceIdx);
    }

    @Test
    void shouldExposeShutdownPhaseLowerThanTomcatWebServer() {
        BookVisitCountFlushTask visitTask =
            new BookVisitCountFlushTask(mock(BookVisitCountManager.class));
        UserReadHistoryFlushTask historyTask =
            new UserReadHistoryFlushTask(mock(UserReadHistoryManager.class));

        assertThat(visitTask.getPhase()).isLessThan(TOMCAT_WEB_SERVER_STOP_PHASE);
        assertThat(historyTask.getPhase()).isLessThan(TOMCAT_WEB_SERVER_STOP_PHASE);
    }

    @Test
    void shouldFlushOnlyOnceOnRepeatedStopAndSwallowException() {
        BookVisitCountManager visitManager = mock(BookVisitCountManager.class);
        UserReadHistoryManager historyManager = mock(UserReadHistoryManager.class);
        when(visitManager.flushVisitCountToDb()).thenThrow(new RuntimeException("redis unavailable"));
        when(historyManager.flushReadHistoryToDb()).thenThrow(new RuntimeException("redis unavailable"));

        BookVisitCountFlushTask visitTask = new BookVisitCountFlushTask(visitManager);
        UserReadHistoryFlushTask historyTask = new UserReadHistoryFlushTask(historyManager);

        // 未启动时直接 stop 不应误刷盘
        visitTask.stop();
        historyTask.stop();
        verifyNoInteractions(visitManager, historyManager);

        visitTask.start();
        historyTask.start();
        assertThat(visitTask.isRunning()).isTrue();
        assertThat(historyTask.isRunning()).isTrue();

        visitTask.stop();
        visitTask.stop();
        historyTask.stop();
        historyTask.stop();

        assertThat(visitTask.isRunning()).isFalse();
        assertThat(historyTask.isRunning()).isFalse();
        verify(visitManager, times(1)).flushVisitCountToDb();
        verify(historyManager, times(1)).flushReadHistoryToDb();
    }

    @Configuration
    static class ShutdownOrderingConfig {

        @Bean
        List<String> events() {
            return new CopyOnWriteArrayList<>();
        }

        @Bean
        BookVisitCountManager bookVisitCountManager(List<String> events) {
            BookVisitCountManager manager = mock(BookVisitCountManager.class);
            when(manager.flushVisitCountToDb()).thenAnswer(inv -> {
                events.add("flushVisitCount");
                return 3;
            });
            return manager;
        }

        @Bean
        UserReadHistoryManager userReadHistoryManager(List<String> events) {
            UserReadHistoryManager manager = mock(UserReadHistoryManager.class);
            when(manager.flushReadHistoryToDb()).thenAnswer(inv -> {
                events.add("flushReadHistory");
                return 2;
            });
            return manager;
        }

        @Bean
        BookVisitCountFlushTask bookVisitCountFlushTask(BookVisitCountManager manager) {
            return new BookVisitCountFlushTask(manager);
        }

        @Bean
        UserReadHistoryFlushTask userReadHistoryFlushTask(UserReadHistoryManager manager) {
            return new UserReadHistoryFlushTask(manager);
        }

        @Bean(destroyMethod = "shutdown")
        FakeRedissonResource fakeRedissonResource(List<String> events) {
            return new FakeRedissonResource(events);
        }

        @Bean(destroyMethod = "close")
        FakeDataSourceResource fakeDataSourceResource(List<String> events) {
            return new FakeDataSourceResource(events);
        }
    }

    static class FakeRedissonResource {

        private final List<String> events;

        FakeRedissonResource(List<String> events) {
            this.events = events;
        }

        void shutdown() {
            events.add("redisson.shutdown");
        }
    }

    static class FakeDataSourceResource {

        private final List<String> events;

        FakeDataSourceResource(List<String> events) {
            this.events = events;
        }

        void close() {
            events.add("dataSource.close");
        }
    }

}
