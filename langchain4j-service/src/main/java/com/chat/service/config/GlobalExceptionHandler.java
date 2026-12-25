package com.chat.service.config;

import com.chat.common.api.Result;
import com.chat.common.exception.BusinessException;
import com.chat.dao.redis.ConversationLockTimeoutException;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RestControllerAdvice;

@RestControllerAdvice
public class GlobalExceptionHandler {

    @ExceptionHandler(BusinessException.class)
    public Result<Void> handleBusinessException(BusinessException e) {
        return Result.fail(e.getCode(), e.getMessage());
    }

    @ExceptionHandler(ConversationLockTimeoutException.class)
    public Result<Void> handleConversationLockTimeout(ConversationLockTimeoutException e) {
        return Result.fail(409, e.getMessage());
    }
}
