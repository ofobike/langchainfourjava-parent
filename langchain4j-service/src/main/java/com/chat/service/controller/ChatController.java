package com.chat.service.controller;

import com.chat.common.api.Result;
import com.chat.service.service.ChatService;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.http.MediaType;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter;

import java.io.IOException;

@RestController
@RequestMapping("/api/chat")
public class ChatController {

    private static final Logger log = LoggerFactory.getLogger(ChatController.class);
    private static final long SSE_TIMEOUT_MS = 180_000L;

    private final ChatService chatService;

    public ChatController(ChatService chatService) {
        this.chatService = chatService;
    }

    /** 声明式入口：@AiService 自动装配 */
    @GetMapping
    public Result<String> chat(@RequestParam(defaultValue = "default") String conversationId,
                               @RequestParam String message) {
        return Result.ok(chatService.chat(conversationId, message));
    }

    /** 程序化入口：ProgrammaticAiConfig 手工 builder 装配，行为与声明式完全对照 */
    @GetMapping("/programmatic")
    public Result<String> chatProgrammatic(@RequestParam(defaultValue = "default") String conversationId,
                                           @RequestParam String message) {
        return Result.ok(chatService.chatProgrammatic(conversationId, message));
    }

    /** 声明式流式入口：SSE，每段文本一个 message 事件，结束一个 done 事件 */
    @GetMapping(value = "/stream", produces = MediaType.TEXT_EVENT_STREAM_VALUE)
    public SseEmitter chatStream(@RequestParam(defaultValue = "default") String conversationId,
                                 @RequestParam String message) {
        return stream(chatService, conversationId, message, ChatService::chatStream);
    }

    /** 程序化流式入口 */
    @GetMapping(value = "/stream/programmatic", produces = MediaType.TEXT_EVENT_STREAM_VALUE)
    public SseEmitter chatStreamProgrammatic(@RequestParam(defaultValue = "default") String conversationId,
                                             @RequestParam String message) {
        return stream(chatService, conversationId, message, ChatService::chatStreamProgrammatic);
    }

    private SseEmitter stream(ChatService service, String conversationId, String message,
                              StreamStarter starter) {
        SseEmitter emitter = new SseEmitter(SSE_TIMEOUT_MS);
        emitter.onError(error -> log.warn("SSE transport error for conversation {}: {}", conversationId, error.getMessage()));
        emitter.onTimeout(() -> log.warn("SSE timeout for conversation {}", conversationId));
        try {
            starter.start(service, conversationId, message, new ChatService.StreamListener() {
                @Override
                public void onPartial(String partialText) {
                    send(emitter, "message", partialText);
                }

                @Override
                public void onComplete(String fullText) {
                    if (send(emitter, "done", fullText)) {
                        emitter.complete();
                    }
                }

                @Override
                public void onError(Throwable error) {
                    if (send(emitter, "error", "对话生成失败，请稍后重试")) {
                        emitter.complete();
                    }
                }
            });
        } catch (RuntimeException e) {
            log.warn("Failed to start chat stream for conversation {}", conversationId, e);
            emitter.completeWithError(e);
        }
        return emitter;
    }

    private boolean send(SseEmitter emitter, String event, String data) {
        try {
            emitter.send(SseEmitter.event().name(event).data(data));
            return true;
        } catch (IOException | IllegalStateException e) {
            // 客户端断开或 emitter 已结束
            log.warn("SSE send failed (event={}): {}", event, e.getMessage());
            return false;
        }
    }

    @FunctionalInterface
    private interface StreamStarter {
        void start(ChatService service, String conversationId, String message, ChatService.StreamListener listener);
    }
}
