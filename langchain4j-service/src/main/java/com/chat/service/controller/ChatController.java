package com.chat.service.controller;

import com.chat.common.api.Result;
import com.chat.common.exception.BusinessException;
import com.chat.dao.redis.ConversationLockTimeoutException;
import com.chat.service.service.ChatService;
import com.chat.service.trace.TraceContext;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.http.MediaType;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter;

import java.io.IOException;

/**
 * 对话 HTTP 入口。
 *
 * <p>非流式接口返回统一 {@link Result} 包装（HTTP 200，业务错误看 code）；
 * 流式接口使用 SSE（{@code text/event-stream}），事件约定：
 * <ul>
 *   <li>{@code event: message}：模型增量文本，data 为本次增量</li>
 *   <li>{@code event: done}：完整助手回复，随后关闭连接</li>
 *   <li>{@code event: error}：友好错误文案，随后关闭连接</li>
 * </ul>
 */
@RestController
@RequestMapping("/api/chat")
public class ChatController {

    private static final Logger log = LoggerFactory.getLogger(ChatController.class);

    /** SSE 连接最长存活时间，必须大于模型流式响应耗时 */
    private static final long SSE_TIMEOUT_MS = 180_000L;

    private final ChatService chatService;

    public ChatController(ChatService chatService) {
        this.chatService = chatService;
    }

    /**
     * 声明式非流式对话：{@code GET /api/chat?conversationId=default&message=hello}
     * <p>业务异常（BusinessException / ConversationLockTimeoutException / 参数错误）
     * 不在这里 catch，交给 GlobalExceptionHandler 统一转成 Result.fail。
     */
    @GetMapping
    public Result<String> chat(@RequestParam(defaultValue = "default") String conversationId,
                               @RequestParam String message) {
        return Result.ok(chatService.chat(conversationId, message));
    }

    /**
     * 程序化非流式对话：{@code GET /api/chat/programmatic?conversationId=default&message=hello}
     */
    @GetMapping("/programmatic")
    public Result<String> chatProgrammatic(@RequestParam(defaultValue = "default") String conversationId,
                                           @RequestParam String message) {
        return Result.ok(chatService.chatProgrammatic(conversationId, message));
    }

    /**
     * 声明式流式对话：{@code GET /api/chat/stream?conversationId=default&message=hello}
     * <p>立即返回 SseEmitter，ChatService 在模型回调线程中异步推送事件。
     */
    @GetMapping(value = "/stream", produces = MediaType.TEXT_EVENT_STREAM_VALUE)
    public SseEmitter chatStream(@RequestParam(defaultValue = "default") String conversationId,
                                 @RequestParam String message) {
        return stream(conversationId, message, ChatService::chatStream);
    }

    /**
     * 程序化流式对话：{@code GET /api/chat/stream/programmatic?conversationId=default&message=hello}
     */
    @GetMapping(value = "/stream/programmatic", produces = MediaType.TEXT_EVENT_STREAM_VALUE)
    public SseEmitter chatStreamProgrammatic(@RequestParam(defaultValue = "default") String conversationId,
                                             @RequestParam String message) {
        return stream(conversationId, message, ChatService::chatStreamProgrammatic);
    }

    /**
     * 两个流式接口共用的 SSE 适配逻辑：把 ChatService.StreamListener 回调转成 SSE 事件。
     *
     * @param starter 方法引用，决定走声明式还是程序化 ChatService 入口
     */
    private SseEmitter stream(String conversationId, String message, StreamStarter starter) {
        SseEmitter emitter = new SseEmitter(SSE_TIMEOUT_MS);
        // 超时/传输错误回调可能运行在容器线程，先取出请求线程的 traceId，在回调里恢复后再打日志
        String traceId = TraceContext.currentTraceId();
        emitter.onTimeout(() -> TraceContext.runWithTraceId(traceId,
                () -> log.warn("SSE timeout for conversation {}", conversationId)));
        emitter.onError(error -> TraceContext.runWithTraceId(traceId,
                () -> log.warn("SSE transport error for conversation {}: {}",
                        conversationId, error.getMessage())));

        try {
            starter.start(chatService, conversationId, message, new ChatService.StreamListener() {
                @Override
                public void onPartial(String partialText) {
                    // 每个增量片段发一个 message 事件
                    send(emitter, "message", partialText);
                }

                @Override
                public void onComplete(String fullText) {
                    // 发送完整回复的 done 事件后关闭连接；发送失败说明客户端已断开，无需再 complete
                    if (send(emitter, "done", fullText)) {
                        emitter.complete();
                    }
                }

                @Override
                public void onError(Throwable error) {
                    // 不把底层异常细节暴露给客户端，只发友好错误文案
                    if (send(emitter, "error", "对话生成失败，请稍后重试")) {
                        emitter.complete();
                    }
                }
            });
        } catch (RuntimeException e) {
            // chatService 同步抛异常（如 message 为空、获取会话锁超时）：
            // 此时还没发送过任何 SSE 事件，直接回一个 error 事件再关闭连接。
            log.warn("Failed to start chat stream for conversation {}", conversationId, e);
            String errorMessage = toStreamErrorMessage(e);
            if (!send(emitter, "error", errorMessage)) {
                // 连 error 事件都发不出去（客户端已断开），交给容器收尾
                emitter.completeWithError(e);
            } else {
                emitter.complete();
            }
        }
        return emitter;
    }

    /**
     * 把启动阶段的异常转换成可展示给客户端的错误文案：
     * 业务/参数/锁超时异常直接使用其 message，其余统一兜底，避免泄露内部细节。
     */
    private String toStreamErrorMessage(RuntimeException e) {
        if (e instanceof BusinessException
                || e instanceof ConversationLockTimeoutException
                || e instanceof IllegalArgumentException) {
            return e.getMessage();
        }
        return "对话生成失败，请稍后重试";
    }

    /**
     * 发送一个 SSE 事件。
     * <p>客户端断开或 emitter 已结束时 send 会抛 IOException / IllegalStateException，
     * 这里捕获并返回 false：绝不能把异常抛回 ChatService，否则会影响助手消息落库和锁释放。
     */
    private boolean send(SseEmitter emitter, String event, String data) {
        try {
            emitter.send(SseEmitter.event()
                    .name(event)
                    .data(data == null ? "" : data));
            return true;
        } catch (IOException | IllegalStateException e) {
            log.warn("SSE send failed (event={}): {}", event, e.getMessage());
            return false;
        }
    }

    /**
     * 流式启动函数式接口：用于把两个流式接口复用到同一个 {@link #stream} 方法。
     */
    @FunctionalInterface
    private interface StreamStarter {
        void start(ChatService service, String conversationId, String message, ChatService.StreamListener listener);
    }
}
