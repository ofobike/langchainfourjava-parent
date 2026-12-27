package com.chat.service.service;

import com.chat.common.exception.BusinessException;
import com.chat.dao.entity.ChatMessageEntity;
import com.chat.dao.mapper.ChatMessageMapper;
import com.chat.dao.redis.RedisConversationLock;
import com.chat.service.ai.ChatAssistant;
import com.chat.service.trace.TraceContext;
import dev.langchain4j.service.TokenStream;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.stereotype.Service;

import java.time.LocalDateTime;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * 对话业务入口。
 *
 * <p>依赖说明：
 * <ul>
 *   <li>declarativeAssistant：{@code @AiService} 由 Spring Starter 自动装配的代理，bean 名 chatAssistant</li>
 *   <li>programmaticAssistant：ProgrammaticAiConfig 手工 AiServices.builder(...).build() 的代理，
 *       bean 名 programmaticChatAssistant，行为与声明式完全一致，用于对照</li>
 *   <li>会话记忆：ChatAssistant 内部通过 ChatMemoryProvider -> RedisChatMemoryStore 读写，
 *       以 conversationId 作为 @MemoryId；本类不直接操作 Redis 记忆</li>
 *   <li>会话锁：RedisConversationLock 保证同一 conversationId 的请求串行，避免并发覆盖记忆</li>
 *   <li>消息落库：ChatMessageMapper 写入 MySQL chat_message 表</li>
 * </ul>
 */
@Service
public class ChatService {

    private static final Logger log = LoggerFactory.getLogger(ChatService.class);

    private final ChatAssistant declarativeAssistant;
    private final ChatAssistant programmaticAssistant;
    private final ChatMessageMapper chatMessageMapper;
    private final RedisConversationLock conversationLock;

    public ChatService(@Qualifier("chatAssistant") ChatAssistant declarativeAssistant,
                       @Qualifier("programmaticChatAssistant") ChatAssistant programmaticAssistant,
                       ChatMessageMapper chatMessageMapper,
                       RedisConversationLock conversationLock) {
        this.declarativeAssistant = declarativeAssistant;
        this.programmaticAssistant = programmaticAssistant;
        this.chatMessageMapper = chatMessageMapper;
        this.conversationLock = conversationLock;
    }

    /**
     * 声明式非流式对话：使用 @AiService 自动装配的 chatAssistant bean。
     */
    public String chat(String conversationId, String message) {
        return chatWith(declarativeAssistant, conversationId, message);
    }

    /**
     * 程序化非流式对话：使用 ProgrammaticAiConfig 手工 builder 装配的 bean。
     */
    public String chatProgrammatic(String conversationId, String message) {
        return chatWith(programmaticAssistant, conversationId, message);
    }

    /**
     * 声明式流式对话（SSE 回调由 Controller 提供）。
     */
    public void chatStream(String conversationId, String message, StreamListener listener) {
        streamWith(declarativeAssistant, conversationId, message, listener);
    }

    /**
     * 程序化流式对话（SSE 回调由 Controller 提供）。
     */
    public void chatStreamProgrammatic(String conversationId, String message, StreamListener listener) {
        streamWith(programmaticAssistant, conversationId, message, listener);
    }

    /**
     * 非流式对话公共逻辑：锁 -> 记录 user -> 调模型(含记忆) -> 记录 assistant -> 返回。
     */
    private String chatWith(ChatAssistant assistant, String conversationId, String message) {
        requireMessage(message);

        // 同一会话串行执行：会话记忆是“读-改-写”过程（Redis 读取 -> 追加 -> 写回），
        // 不加锁两个并发请求会互相覆盖。不同 conversationId 之间互不阻塞。
        // 锁等待超过 chat.memory.lock.wait-time 会抛 ConversationLockTimeoutException，
        // 由 GlobalExceptionHandler 统一转成 code=409。
        return conversationLock.execute(conversationId, () -> {
            // 先落库用户消息：即便后面模型调用失败，也能保留用户发过什么
            save(conversationId, "user", message);

            // AiServices 代理内部自动以 conversationId 为 memoryId：
            // 读取 Redis 历史 -> 追加本次 user 消息 -> 调 ChatModel -> 写回 assistant 回复
            String reply = assistant.chat(conversationId, message);

            // 模型回复成功后落库助手消息
            save(conversationId, "assistant", reply);
            return reply;
        });
    }

    /**
     * 流式对话公共逻辑：会话锁跨异步回调持有，桥接 LangChain4j TokenStream 与 StreamListener。
     */
    private void streamWith(ChatAssistant assistant, String conversationId, String message, StreamListener listener) {
        requireMessage(message);
        if (listener == null) {
            throw new IllegalArgumentException("listener must not be null");
        }

        // 流式回调在模型客户端线程异步执行，不能用 execute() 的 try-with-resources，
        // 必须手动 acquire()，并保证所有终态（完成/失败/启动异常）都释放锁。
        RedisConversationLock.LockHandle lock = conversationLock.acquire(conversationId);

        // 幂等释放：onCompleteResponse / onError / 外层 catch 都可能触发，只允许真正释放一次
        AtomicBoolean released = new AtomicBoolean(false);
        Runnable release = () -> {
            if (released.compareAndSet(false, true)) {
                lock.close();
            }
        };

        try {
            save(conversationId, "user", message);

            // 请求线程上的 traceId（TraceIdFilter 写入 MDC）；模型回调在 HTTP 客户端异步线程执行，
            // 用 runWithTraceId 恢复 MDC，保证回调内的落库/异常日志仍带同一个 traceId
            String traceId = TraceContext.currentTraceId();

            // chatStream() 只是拿到 TokenStream，调用 start() 才真正发起模型请求
            TokenStream tokenStream = assistant.chatStream(conversationId, message);
            tokenStream
                    .onPartialResponse(partial -> TraceContext.runWithTraceId(traceId, () -> {
                        // 增量回调：透传给上层（SSE）。
                        // 捕获 RuntimeException（客户端断开时发送会抛异常）只记日志、绝不外抛，
                        // 否则会中断模型流：onCompleteResponse 不触发，assistant 消息丢失且锁无法释放。
                        try {
                            listener.onPartial(partial);
                        } catch (RuntimeException e) {
                            log.warn("Failed to deliver partial response for conversation {}", conversationId, e);
                        }
                    }))
                    .onCompleteResponse(response -> TraceContext.runWithTraceId(traceId, () -> {
                        // 正常终态：先落库完整回复，再通知上层，最后无论成败都释放锁
                        try {
                            String fullText = response.aiMessage().text();
                            save(conversationId, "assistant", fullText);
                            try {
                                listener.onComplete(fullText);
                            } catch (RuntimeException e) {
                                // 上层发送失败（如客户端已断开）不影响已落库的助手消息
                                log.warn("Failed to deliver completion for conversation {}", conversationId, e);
                            }
                        } catch (RuntimeException e) {
                            // 落库失败等：通知上层错误，让 SSE 连接正常收尾
                            log.error("Failed to persist assistant message for conversation {}", conversationId, e);
                            notifyError(listener, e);
                        } finally {
                            release.run();
                        }
                    }))
                    .onError(error -> TraceContext.runWithTraceId(traceId, () -> {
                        // 模型流异常终态：记录日志 -> 通知上层 -> 释放锁
                        log.warn("Streaming chat failed for conversation {}: {}", conversationId, error.getMessage());
                        try {
                            notifyError(listener, error);
                        } finally {
                            release.run();
                        }
                    }))
                    .start();
        } catch (RuntimeException e) {
            // acquire 之后、start() 返回之前的同步异常（保存失败 / 启动失败）也要释放锁
            release.run();
            throw e;
        }
    }

    /**
     * 安全通知错误回调：listener.onError 抛异常时只记日志，不能影响 finally 里的解锁。
     */
    private void notifyError(StreamListener listener, Throwable error) {
        try {
            listener.onError(error);
        } catch (RuntimeException e) {
            log.warn("Failed to deliver error to stream listener", e);
        }
    }

    /**
     * 将一条消息写入 MySQL chat_message 表。
     */
    private void save(String conversationId, String role, String content) {
        ChatMessageEntity entity = new ChatMessageEntity();
        entity.setConversationId(conversationId);
        entity.setRole(role);
        entity.setContent(content);
        entity.setCreatedAt(LocalDateTime.now());
        chatMessageMapper.insert(entity);
    }

    private static void requireMessage(String message) {
        if (message == null || message.isBlank()) {
            throw new BusinessException(400, "message 不能为空");
        }
    }

    /**
     * 流式回调出口，由 Controller 实现并转换成 SSE 事件。
     *
     * <p>约定：回调运行在模型客户端线程；onPartial 可能被调用多次（每次增量文本），
     * 终态只会回调 onComplete 或 onError 之一。实现里抛出的 RuntimeException 会被
     * ChatService 捕获并记录日志，不会破坏助手消息落库和锁释放。
     */
    public interface StreamListener {

        /** 每次收到模型增量文本时调用（不是累积全文）。 */
        void onPartial(String partialText);

        /** 流正常结束：fullText 为完整助手回复（已落库）。 */
        void onComplete(String fullText);

        /** 流出错：error 为底层异常。 */
        void onError(Throwable error);
    }
}
