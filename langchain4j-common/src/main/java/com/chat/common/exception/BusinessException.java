package com.chat.common.exception;

/**
 * 业务异常：由 GlobalExceptionHandler 转成 {@code Result.fail(code, message)}。
 * 参数错误使用 400，资源冲突使用 409，服务端错误使用 500。
 */
public class BusinessException extends RuntimeException {

    public static final int DEFAULT_CODE = 400;

    private final int code;

    public BusinessException(String message) {
        this(DEFAULT_CODE, message);
    }

    public BusinessException(int code, String message) {
        super(message);
        this.code = code;
    }

    public BusinessException(int code, String message, Throwable cause) {
        super(message, cause);
        this.code = code;
    }

    public int getCode() {
        return code;
    }
}
