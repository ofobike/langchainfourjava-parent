package com.chat.dao.redis;

import dev.langchain4j.data.message.ChatMessage;
import dev.langchain4j.data.message.ChatMessageDeserializer;
import dev.langchain4j.data.message.ChatMessageSerializer;
import dev.langchain4j.store.memory.chat.ChatMemoryStore;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;

/**
 * Redis 持久化的会话活跃窗口。key 带版本前缀，value 为 LangChain4j 官方 JSON 格式，
 * 只做单 key 操作，兼容 Redis Cluster；写入刷新滑动 TTL。
 */
@Component
public class RedisChatMemoryStore implements ChatMemoryStore {

    private static final Logger log = LoggerFactory.getLogger(RedisChatMemoryStore.class);
    private static final int MAX_ID_LENGTH = 128;

    private final StringRedisTemplate redisTemplate;
    private final String keyPrefix;
    private final Duration ttl;
    private final int maxStoredMessages;

    public RedisChatMemoryStore(StringRedisTemplate redisTemplate,
                                @Value("${chat.memory.redis.key-prefix:chat:memory:v1:}") String keyPrefix,
                                @Value("${chat.memory.redis.ttl:24h}") Duration ttl,
                                @Value("${chat.memory.redis.max-stored-messages:100}") int maxStoredMessages) {
        if (keyPrefix == null || keyPrefix.isBlank()) {
            throw new IllegalArgumentException("chat.memory.redis.key-prefix must not be blank");
        }
        if (ttl == null || ttl.isZero() || ttl.isNegative()) {
            throw new IllegalArgumentException("chat.memory.redis.ttl must be positive");
        }
        if (maxStoredMessages <= 0) {
            throw new IllegalArgumentException("chat.memory.redis.max-stored-messages must be positive");
        }
        this.redisTemplate = redisTemplate;
        this.keyPrefix = keyPrefix;
        this.ttl = ttl;
        this.maxStoredMessages = maxStoredMessages;
    }

    @Override
    public List<ChatMessage> getMessages(Object memoryId) {
        String key = key(memoryId);
        String json = redisTemplate.opsForValue().get(key);
        if (json == null || json.isBlank()) {
            return new ArrayList<>();
        }
        // 读也算活跃，滑动续期
        redisTemplate.expire(key, ttl);
        try {
            return new ArrayList<>(ChatMessageDeserializer.messagesFromJson(json));
        } catch (RuntimeException e) {
            // 损坏或旧版本数据不能反复毒化会话：记录并清理
            log.warn("Failed to deserialize chat memory at key {}, deleting it", key, e);
            redisTemplate.delete(key);
            return new ArrayList<>();
        }
    }

    @Override
    public void updateMessages(Object memoryId, List<ChatMessage> messages) {
        String key = key(memoryId);
        if (messages == null || messages.isEmpty()) {
            redisTemplate.delete(key);
            return;
        }
        if (messages.size() > maxStoredMessages) {
            throw new IllegalArgumentException("chat memory size " + messages.size()
                    + " exceeds max-stored-messages " + maxStoredMessages);
        }
        String json = ChatMessageSerializer.messagesToJson(messages);
        redisTemplate.opsForValue().set(key, json, ttl);
    }

    @Override
    public void deleteMessages(Object memoryId) {
        redisTemplate.delete(key(memoryId));
    }

    private String key(Object memoryId) {
        if (memoryId == null) {
            throw new IllegalArgumentException("conversationId must not be null");
        }
        String id = String.valueOf(memoryId);
        if (id.isBlank() || id.length() > MAX_ID_LENGTH
                || id.chars().anyMatch(c -> c < 0x20 || c == 0x7f)) {
            throw new IllegalArgumentException("Invalid conversationId");
        }
        return keyPrefix + id;
    }
}
