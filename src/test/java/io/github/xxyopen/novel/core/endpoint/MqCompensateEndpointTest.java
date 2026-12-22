package io.github.xxyopen.novel.core.endpoint;

import io.github.xxyopen.novel.core.task.MqPublishCompensateTask;
import io.github.xxyopen.novel.manager.mq.BookEsDlqReplayManager;
import io.github.xxyopen.novel.manager.mq.BookEsDlqReplayManager.DlqReplayResult;
import io.github.xxyopen.novel.manager.mq.MqReliableCompensateManager;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.boot.actuate.endpoint.EndpointId;
import org.springframework.boot.actuate.endpoint.annotation.Endpoint;

import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * {@link MqCompensateEndpoint} 端点命名规范与操作单元测试
 *
 * @author xiongxiaoyang
 * @date 2026/12/03
 */
@ExtendWith(MockitoExtension.class)
class MqCompensateEndpointTest {

    @Mock
    private MqReliableCompensateManager compensateManager;

    @Mock
    private BookEsDlqReplayManager bookEsDlqReplayManager;

    @Mock
    private MqPublishCompensateTask mqPublishCompensateTask;

    @InjectMocks
    private MqCompensateEndpoint endpoint;

    @Test
    void shouldUseValidEndpointIdWithoutWarningCharacters() {
        Endpoint annotation = MqCompensateEndpoint.class.getAnnotation(Endpoint.class);
        assertThat(annotation).isNotNull();

        String endpointId = annotation.id();
        assertThat(endpointId)
            .isEqualTo("mqCompensate")
            .doesNotMatch(".*[.-]+.*");
        assertThat(EndpointId.of(endpointId).toString()).isEqualTo("mqCompensate");
    }

    @Test
    void shouldReportStatusAndTriggerReplay() {
        when(compensateManager.getStats()).thenReturn(Map.of(
            "pendingPublishRetryCount", 1L,
            "deadPublishCount", 0L
        ));
        when(bookEsDlqReplayManager.getDlqMessageCount()).thenReturn(2L);
        DlqReplayResult replayResult = new DlqReplayResult(2, 0, 0L);
        when(bookEsDlqReplayManager.replayDlqMessages(50)).thenReturn(replayResult);
        when(mqPublishCompensateTask.retryDueMessages(50)).thenReturn(1);

        Map<String, Object> status = endpoint.status();
        assertThat(status)
            .containsEntry("pendingPublishRetryCount", 1L)
            .containsEntry("deadPublishCount", 0L)
            .containsEntry("esDlqMessageCount", 2L);

        Map<String, Object> result = endpoint.replay("all", 50);
        assertThat(result)
            .containsEntry("action", "all")
            .containsEntry("dlqReplay", replayResult)
            .containsEntry("publishRetriedCount", 1)
            .containsKey("currentStats");
        verify(bookEsDlqReplayManager).replayDlqMessages(50);
        verify(mqPublishCompensateTask).retryDueMessages(50);
    }

}
