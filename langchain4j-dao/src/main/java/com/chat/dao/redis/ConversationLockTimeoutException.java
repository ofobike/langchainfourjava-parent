package com.chat.dao.redis;

public class ConversationLockTimeoutException extends RuntimeException {

    public ConversationLockTimeoutException(String message) {
        super(message);
    }
}
