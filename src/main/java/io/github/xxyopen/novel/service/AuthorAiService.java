package io.github.xxyopen.novel.service;

import io.github.xxyopen.novel.core.common.resp.RestResp;
import io.github.xxyopen.novel.dto.req.AiCondenseReqDto;
import io.github.xxyopen.novel.dto.req.AiContinueReqDto;
import io.github.xxyopen.novel.dto.req.AiExpandReqDto;
import io.github.xxyopen.novel.dto.req.AiPolishReqDto;
import io.github.xxyopen.novel.dto.resp.AiQuotaRespDto;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter;

/**
 * 作家后台 AI 助手服务接口
 *
 * @author xiongxiaoyang
 * @date 2026/12/03
 */
public interface AuthorAiService {

    /**
     * 查询当前用户今日 AI 额度与限流状态
     *
     * @param userId 当前登录用户ID
     * @return 配额信息
     */
    RestResp<AiQuotaRespDto> getQuotaStatus(Long userId);

    /**
     * SSE 流式扩写
     */
    SseEmitter streamExpand(Long userId, AiExpandReqDto dto);

    /**
     * SSE 流式缩写
     */
    SseEmitter streamCondense(Long userId, AiCondenseReqDto dto);

    /**
     * SSE 流式续写（支持按 bookId / chapterId 自动拉取前文上下文并校验作品归属）
     */
    SseEmitter streamContinue(Long userId, Long authorId, AiContinueReqDto dto);

    /**
     * SSE 流式润色
     */
    SseEmitter streamPolish(Long userId, AiPolishReqDto dto);

    /**
     * 同步扩写（兼容保留）
     */
    RestResp<String> expandText(Long userId, String text, Double ratio);

    /**
     * 同步缩写（兼容保留）
     */
    RestResp<String> condenseText(Long userId, String text, Integer ratio);

    /**
     * 同步续写（兼容保留）
     */
    RestResp<String> continueText(Long userId, Long authorId, String text, Integer length,
        Long bookId, Long chapterId);

    /**
     * 同步润色（兼容保留）
     */
    RestResp<String> polishText(Long userId, String text);

}
