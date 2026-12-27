package com.chat.dao.redis;

/**
 * 会话类 Redis key 的统一校验与前缀拼接：限制 128 字符并拒绝控制字符，避免脏 id 进入 key。
 */
final class RedisConversationKeys {

    private static final int MAX_ID_LENGTH = 128;

    private RedisConversationKeys() {
    }

    static String build(String prefix, Object conversationId) {
        if (conversationId == null) {
            throw new IllegalArgumentException("conversationId must not be null");
        }
        String id = String.valueOf(conversationId);
        if (id.isBlank() || id.length() > MAX_ID_LENGTH
                || id.chars().anyMatch(c -> c < 0x20 || c == 0x7f)) {
            throw new IllegalArgumentException("Invalid conversationId");
        }
        return prefix + id;
    }
}
