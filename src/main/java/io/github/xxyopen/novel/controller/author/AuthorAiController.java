package io.github.xxyopen.novel.controller.author;

import io.github.xxyopen.novel.core.auth.UserHolder;
import io.github.xxyopen.novel.core.common.resp.RestResp;
import io.github.xxyopen.novel.core.constant.ApiRouterConsts;
import io.github.xxyopen.novel.core.constant.SystemConfigConsts;
import io.github.xxyopen.novel.dto.req.AiCondenseReqDto;
import io.github.xxyopen.novel.dto.req.AiContinueReqDto;
import io.github.xxyopen.novel.dto.req.AiExpandReqDto;
import io.github.xxyopen.novel.dto.req.AiPolishReqDto;
import io.github.xxyopen.novel.dto.resp.AiQuotaRespDto;
import io.github.xxyopen.novel.service.AuthorAiService;
import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.security.SecurityRequirement;
import io.swagger.v3.oas.annotations.tags.Tag;
import jakarta.validation.Valid;
import lombok.RequiredArgsConstructor;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter;

/**
 * 作家后台-AI模块API控制器
 *
 * @author xiongxiaoyang
 * @date 2025/2/19
 */
@Tag(name = "AiController", description = "作家后台-AI模块")
@SecurityRequirement(name = SystemConfigConsts.HTTP_AUTH_HEADER_NAME)
@RestController
@RequestMapping(ApiRouterConsts.API_AUTHOR_AI_URL_PREFIX)
@RequiredArgsConstructor
public class AuthorAiController {

    private final AuthorAiService authorAiService;

    /**
     * 查询当前用户 AI 调用额度与限流状态
     */
    @Operation(summary = "查询 AI 调用额度接口")
    @GetMapping("/quota")
    public RestResp<AiQuotaRespDto> getQuotaStatus() {
        return authorAiService.getQuotaStatus(UserHolder.getUserId());
    }

    /**
     * AI扩写（SSE 流式）
     */
    @Operation(summary = "AI扩写流式接口")
    @PostMapping("/expand/stream")
    public SseEmitter expandTextStream(@Valid @RequestBody AiExpandReqDto dto) {
        return authorAiService.streamExpand(UserHolder.getUserId(), dto);
    }

    /**
     * AI缩写（SSE 流式）
     */
    @Operation(summary = "AI缩写流式接口")
    @PostMapping("/condense/stream")
    public SseEmitter condenseTextStream(@Valid @RequestBody AiCondenseReqDto dto) {
        return authorAiService.streamCondense(UserHolder.getUserId(), dto);
    }

    /**
     * AI续写（SSE 流式，支持结合前文上下文）
     */
    @Operation(summary = "AI续写流式接口")
    @PostMapping("/continue/stream")
    public SseEmitter continueTextStream(@Valid @RequestBody AiContinueReqDto dto) {
        return authorAiService.streamContinue(
            UserHolder.getUserId(), UserHolder.getAuthorId(), dto);
    }

    /**
     * AI润色（SSE 流式）
     */
    @Operation(summary = "AI润色流式接口")
    @PostMapping("/polish/stream")
    public SseEmitter polishTextStream(@Valid @RequestBody AiPolishReqDto dto) {
        return authorAiService.streamPolish(UserHolder.getUserId(), dto);
    }

    /**
     * AI扩写（同步兼容接口）
     */
    @Operation(summary = "AI扩写接口")
    @PostMapping("/expand")
    public RestResp<String> expandText(@RequestParam("text") String text,
        @RequestParam("ratio") Double ratio) {
        return authorAiService.expandText(UserHolder.getUserId(), text, ratio);
    }

    /**
     * AI缩写（同步兼容接口）
     */
    @Operation(summary = "AI缩写接口")
    @PostMapping("/condense")
    public RestResp<String> condenseText(@RequestParam("text") String text,
        @RequestParam("ratio") Integer ratio) {
        return authorAiService.condenseText(UserHolder.getUserId(), text, ratio);
    }

    /**
     * AI续写（同步兼容接口）
     */
    @Operation(summary = "AI续写接口")
    @PostMapping("/continue")
    public RestResp<String> continueText(@RequestParam("text") String text,
        @RequestParam("length") Integer length,
        @RequestParam(value = "bookId", required = false) Long bookId,
        @RequestParam(value = "chapterId", required = false) Long chapterId) {
        return authorAiService.continueText(
            UserHolder.getUserId(), UserHolder.getAuthorId(), text, length, bookId, chapterId);
    }

    /**
     * AI润色（同步兼容接口）
     */
    @Operation(summary = "AI润色接口")
    @PostMapping("/polish")
    public RestResp<String> polishText(@RequestParam("text") String text) {
        return authorAiService.polishText(UserHolder.getUserId(), text);
    }

}
