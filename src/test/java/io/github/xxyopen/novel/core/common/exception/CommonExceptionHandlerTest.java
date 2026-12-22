package io.github.xxyopen.novel.core.common.exception;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.xxyopen.novel.core.common.constant.ErrorCodeEnum;
import jakarta.validation.Valid;
import jakarta.validation.constraints.NotBlank;
import lombok.Data;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.http.HttpHeaders;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.mock.web.MockHttpServletRequest;
import org.springframework.mock.web.MockHttpServletResponse;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.MvcResult;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter;

import java.nio.charset.StandardCharsets;

import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.content;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.header;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

/**
 * {@link CommonExceptionHandler} 内容协商与纯 SSE 异常兜底单元测试
 *
 * @author xiongxiaoyang
 * @date 2026/12/03
 */
class CommonExceptionHandlerTest {

    private MockMvc mockMvc;

    private CommonExceptionHandler exceptionHandler;

    @BeforeEach
    void setUp() {
        exceptionHandler = new CommonExceptionHandler(new ObjectMapper());
        mockMvc = MockMvcBuilders.standaloneSetup(new TestController())
            .setControllerAdvice(exceptionHandler)
            .build();
    }

    @Test
    void shouldReturnSseErrorFrameWhenAcceptIsOnlyEventStreamForBusinessException() throws Exception {
        MvcResult result = mockMvc.perform(post("/test/sse-business")
                .accept(MediaType.TEXT_EVENT_STREAM))
            .andExpect(status().isOk())
            .andExpect(content().contentType("text/event-stream;charset=UTF-8"))
            .andExpect(header().string(HttpHeaders.CACHE_CONTROL, "no-cache"))
            .andExpect(header().string("X-Accel-Buffering", "no"))
            .andReturn();

        assertThat(result.getResponse().getContentAsString(StandardCharsets.UTF_8))
            .isEqualTo("event:error\ndata:{\"code\":\"A0400\",\"message\":\"用户请求参数错误\"}\n\n");
    }

    @Test
    void shouldReturnSseErrorFrameWhenAcceptIsOnlyEventStreamForBindException() throws Exception {
        MvcResult result = mockMvc.perform(post("/test/sse-valid")
                .contentType(MediaType.APPLICATION_JSON)
                .content("{\"text\":\"\"}")
                .accept(MediaType.TEXT_EVENT_STREAM))
            .andExpect(status().isOk())
            .andExpect(content().contentType("text/event-stream;charset=UTF-8"))
            .andExpect(header().string(HttpHeaders.CACHE_CONTROL, "no-cache"))
            .andExpect(header().string("X-Accel-Buffering", "no"))
            .andReturn();

        assertThat(result.getResponse().getContentAsString(StandardCharsets.UTF_8))
            .isEqualTo("event:error\ndata:{\"code\":\"A0400\",\"message\":\"用户请求参数错误\"}\n\n");
    }

    @Test
    void shouldReturnSseErrorFrameWhenAcceptIsOnlyEventStreamForSystemException() throws Exception {
        MvcResult result = mockMvc.perform(get("/test/runtime-error")
                .accept(MediaType.TEXT_EVENT_STREAM))
            .andExpect(status().isOk())
            .andExpect(content().contentType("text/event-stream;charset=UTF-8"))
            .andReturn();

        assertThat(result.getResponse().getContentAsString(StandardCharsets.UTF_8))
            .isEqualTo("event:error\ndata:{\"code\":\"B0001\",\"message\":\"系统执行出错\"}\n\n");
    }

    @Test
    void shouldReturnJsonWhenAcceptIncludesJsonAlongWithEventStream() throws Exception {
        mockMvc.perform(post("/test/sse-business")
                .header(HttpHeaders.ACCEPT, "text/event-stream, application/json"))
            .andExpect(status().isOk())
            .andExpect(content().contentTypeCompatibleWith(MediaType.APPLICATION_JSON))
            .andExpect(jsonPath("$.code").value("A0400"))
            .andExpect(jsonPath("$.message").value("用户请求参数错误"));
    }

    @Test
    void shouldReturnSseErrorFrameWhenJsonHasZeroQualityFactor() throws Exception {
        MvcResult result = mockMvc.perform(post("/test/sse-business")
                .header(HttpHeaders.ACCEPT, "text/event-stream, application/json;q=0"))
            .andExpect(status().isOk())
            .andExpect(content().contentType("text/event-stream;charset=UTF-8"))
            .andReturn();

        assertThat(result.getResponse().getContentAsString(StandardCharsets.UTF_8))
            .isEqualTo("event:error\ndata:{\"code\":\"A0400\",\"message\":\"用户请求参数错误\"}\n\n");
    }

    @Test
    void shouldReturnJsonForStandardAndMalformedAcceptHeaders() throws Exception {
        mockMvc.perform(post("/test/sse-business")
                .accept(MediaType.APPLICATION_JSON))
            .andExpect(status().isOk())
            .andExpect(content().contentTypeCompatibleWith(MediaType.APPLICATION_JSON))
            .andExpect(jsonPath("$.code").value("A0400"));

        mockMvc.perform(post("/test/sse-business")
                .accept(MediaType.ALL))
            .andExpect(status().isOk())
            .andExpect(content().contentTypeCompatibleWith(MediaType.APPLICATION_JSON))
            .andExpect(jsonPath("$.code").value("A0400"));

        mockMvc.perform(post("/test/sse-business"))
            .andExpect(status().isOk())
            .andExpect(content().contentTypeCompatibleWith(MediaType.APPLICATION_JSON))
            .andExpect(jsonPath("$.code").value("A0400"));

        mockMvc.perform(post("/test/sse-business")
                .header(HttpHeaders.ACCEPT, "invalid/media/type"))
            .andExpect(status().isOk())
            .andExpect(content().contentTypeCompatibleWith(MediaType.APPLICATION_JSON))
            .andExpect(jsonPath("$.code").value("A0400"));
    }

    @Test
    void shouldReturnNullWhenResponseAlreadyCommitted() {
        MockHttpServletRequest request = new MockHttpServletRequest();
        request.addHeader(HttpHeaders.ACCEPT, MediaType.TEXT_EVENT_STREAM_VALUE);
        MockHttpServletResponse response = new MockHttpServletResponse();
        response.setCommitted(true);

        ResponseEntity<?> entity = exceptionHandler.handlerBusinessException(
            new BusinessException(ErrorCodeEnum.USER_REQUEST_PARAM_ERROR), request, response);

        assertThat(entity).isNull();
    }

    @RestController
    static class TestController {

        @PostMapping("/test/sse-business")
        public SseEmitter sseBusiness() {
            throw new BusinessException(ErrorCodeEnum.USER_REQUEST_PARAM_ERROR);
        }

        @PostMapping("/test/sse-valid")
        public SseEmitter sseValid(@Valid @RequestBody TestReqDto dto) {
            return new SseEmitter();
        }

        @GetMapping("/test/runtime-error")
        public String runtimeError() {
            throw new IllegalStateException("unexpected failure");
        }
    }

    @Data
    static class TestReqDto {

        @NotBlank(message = "text不能为空")
        private String text;
    }

}
