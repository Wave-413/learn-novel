package io.github.xxyopen.novel.core.common.exception;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.xxyopen.novel.core.common.constant.ErrorCodeEnum;
import io.github.xxyopen.novel.core.common.resp.RestResp;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.http.InvalidMediaTypeException;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.util.StringUtils;
import org.springframework.validation.BindException;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.ResponseStatus;
import org.springframework.web.bind.annotation.RestControllerAdvice;
import org.springframework.web.servlet.resource.NoResourceFoundException;

import java.nio.charset.StandardCharsets;
import java.util.Enumeration;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * 通用的异常处理器
 *
 * @author xiongxiaoyang
 * @date 2022/5/11
 */
@Slf4j
@RestControllerAdvice
@RequiredArgsConstructor
public class CommonExceptionHandler {

    private static final MediaType TEXT_EVENT_STREAM_UTF8 = new MediaType(
        MediaType.TEXT_EVENT_STREAM, StandardCharsets.UTF_8);

    private final ObjectMapper objectMapper;

    /**
     * 处理404异常
     */
    @ExceptionHandler(NoResourceFoundException.class)
    @ResponseStatus(HttpStatus.NOT_FOUND)
    public String handlerNotFound() {
        return "404";
    }

    /**
     * 处理数据校验异常
     */
    @ExceptionHandler(BindException.class)
    public ResponseEntity<?> handlerBindException(BindException e, HttpServletRequest request,
        HttpServletResponse response) {
        log.error(e.getMessage(), e);
        return buildErrorResponse(request, response, ErrorCodeEnum.USER_REQUEST_PARAM_ERROR);
    }

    /**
     * 处理业务异常
     */
    @ExceptionHandler(BusinessException.class)
    public ResponseEntity<?> handlerBusinessException(BusinessException e,
        HttpServletRequest request, HttpServletResponse response) {
        log.error(e.getMessage(), e);
        return buildErrorResponse(request, response, e.getErrorCodeEnum());
    }

    /**
     * 处理系统异常
     */
    @ExceptionHandler(Exception.class)
    public ResponseEntity<?> handlerException(Exception e, HttpServletRequest request,
        HttpServletResponse response) {
        log.error(e.getMessage(), e);
        return buildErrorResponse(request, response, ErrorCodeEnum.SYSTEM_ERROR);
    }

    private ResponseEntity<?> buildErrorResponse(HttpServletRequest request,
        HttpServletResponse response, ErrorCodeEnum errorCodeEnum) {
        ErrorCodeEnum resolvedCode =
            errorCodeEnum != null ? errorCodeEnum : ErrorCodeEnum.SYSTEM_ERROR;
        if (response != null && response.isCommitted()) {
            log.debug("响应已提交，跳过全局异常响应写出，code={}", resolvedCode.getCode());
            return null;
        }
        if (isSseOnlyRequest(request)) {
            Map<String, Object> payload = new LinkedHashMap<>(2);
            payload.put("code", resolvedCode.getCode());
            payload.put("message", resolvedCode.getMessage());
            String json;
            try {
                json = objectMapper.writeValueAsString(payload);
            } catch (JsonProcessingException ex) {
                log.warn("序列化 SSE 异常响应失败，使用降级 JSON，code={}", resolvedCode.getCode(), ex);
                json = "{\"code\":\"" + ErrorCodeEnum.SYSTEM_ERROR.getCode()
                    + "\",\"message\":\"" + ErrorCodeEnum.SYSTEM_ERROR.getMessage() + "\"}";
            }
            return ResponseEntity.ok()
                .contentType(TEXT_EVENT_STREAM_UTF8)
                .header(HttpHeaders.CACHE_CONTROL, "no-cache")
                .header("X-Accel-Buffering", "no")
                .body("event:error\ndata:" + json + "\n\n");
        }
        RestResp<Void> body = resolvedCode == ErrorCodeEnum.SYSTEM_ERROR
            ? RestResp.error()
            : RestResp.fail(resolvedCode);
        return ResponseEntity.ok()
            .contentType(MediaType.APPLICATION_JSON)
            .body(body);
    }

    /**
     * 判断客户端是否仅接受 SSE（未声明接受 application/json 或通配符），避免内容协商冲突导致 500
     */
    private boolean isSseOnlyRequest(HttpServletRequest request) {
        if (request == null) {
            return false;
        }
        Enumeration<String> acceptHeaders = request.getHeaders(HttpHeaders.ACCEPT);
        if (acceptHeaders == null || !acceptHeaders.hasMoreElements()) {
            return false;
        }
        boolean acceptsSse = false;
        while (acceptHeaders.hasMoreElements()) {
            String header = acceptHeaders.nextElement();
            if (!StringUtils.hasText(header)) {
                continue;
            }
            List<MediaType> mediaTypes;
            try {
                mediaTypes = MediaType.parseMediaTypes(header);
            } catch (InvalidMediaTypeException ex) {
                return false;
            }
            for (MediaType mediaType : mediaTypes) {
                if (mediaType.getQualityValue() <= 0.0) {
                    continue;
                }
                if (mediaType.includes(MediaType.APPLICATION_JSON)) {
                    return false;
                }
                if (mediaType.isCompatibleWith(MediaType.TEXT_EVENT_STREAM)) {
                    acceptsSse = true;
                }
            }
        }
        return acceptsSse;
    }

}
