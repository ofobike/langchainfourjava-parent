package com.chat.service.service;

import com.chat.dao.entity.ChatMessageEntity;
import com.chat.dao.mapper.ChatMessageMapper;
import com.chat.dao.redis.RedisConversationLock;
import com.chat.service.ai.ChatAssistant;
import dev.langchain4j.service.TokenStream;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.stereotype.Service;

import java.time.LocalDateTime;
import java.util.concurrent.atomic.AtomicBoolean;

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

    /** 声明式：Spring Starter 自动装配的 @AiService 代理 */
    public String chat(String conversationId, String message) {
        return chatWith(declarativeAssistant, conversationId, message);
    }

    /** 程序化：ProgrammaticAiConfig 手工 AiServices.builder(...).build() 的代理 */
    public String chatProgrammatic(String conversationId, String message) {
        return chatWith(programmaticAssistant, conversationId, message);
    }

    /** 声明式流式对话 */
    public void chatStream(String conversationId, String message, StreamListener listener) {
        streamWith(declarativeAssistant, conversationId, message, listener);
    }

    /** 程序化流式对话 */
    public void chatStreamProgrammatic(String conversationId, String message, StreamListener listener) {
        streamWith(programmaticAssistant, conversationId, message, listener);
    }

    private String chatWith(ChatAssistant assistant, String conversationId, String message) {
        // 同一会话串行执行，保证记忆读改写与落库顺序一致
        return conversationLock.execute(conversationId, () -> {
            save(conversationId, "user", message);
            String reply = assistant.chat(conversationId, message);
            save(conversationId, "assistant", reply);
            return reply;
        });
    }

    private void streamWith(ChatAssistant assistant, String conversationId, String message, StreamListener listener) {
        // 流式回调异步执行，锁必须持有到 onComplete/onError 才能释放
        RedisConversationLock.LockHandle lock = conversationLock.acquire(conversationId);
        AtomicBoolean released = new AtomicBoolean(false);
        Runnable release = () -> {
            if (released.compareAndSet(false, true)) {
                lock.close();
            }
        };
        try {
            save(conversationId, "user", message);
            TokenStream tokenStream = assistant.chatStream(conversationId, message);
            tokenStream
                    .onPartialResponse(partial -> {
                        try {
                            listener.onPartial(partial);
                        } catch (RuntimeException e) {
                            // 客户端断开等发送异常不应中断模型流，否则 assistant 消息无法写回
                            log.warn("Failed to deliver partial response for conversation {}", conversationId, e);
                        }
                    })
                    .onCompleteResponse(response -> {
                        try {
                            String fullText = response.aiMessage().text();
                            save(conversationId, "assistant", fullText);
                            try {
                                listener.onComplete(fullText);
                            } catch (RuntimeException e) {
                                log.warn("Failed to deliver completion for conversation {}", conversationId, e);
                            }
                        } catch (RuntimeException e) {
                            log.error("Failed to persist assistant message for conversation {}", conversationId, e);
                            notifyError(listener, e);
                        } finally {
                            release.run();
                        }
                    })
                    .onError(error -> {
                        log.warn("Streaming chat failed for conversation {}: {}", conversationId, error.getMessage());
                        try {
                            notifyError(listener, error);
                        } finally {
                            release.run();
                        }
                    })
                    .start();
        } catch (RuntimeException e) {
            release.run();
            throw e;
        }
    }

    private void notifyError(StreamListener listener, Throwable error) {
        try {
            listener.onError(error);
        } catch (RuntimeException e) {
            log.warn("Failed to deliver error to stream listener", e);
        }
    }

    private void save(String conversationId, String role, String content) {
        ChatMessageEntity entity = new ChatMessageEntity();
        entity.setConversationId(conversationId);
        entity.setRole(role);
        entity.setContent(content);
        entity.setCreatedAt(LocalDateTime.now());
        chatMessageMapper.insert(entity);
    }

    public interface StreamListener {
        void onPartial(String partialText);

        void onComplete(String fullText);

        void onError(Throwable error);
    }
}
