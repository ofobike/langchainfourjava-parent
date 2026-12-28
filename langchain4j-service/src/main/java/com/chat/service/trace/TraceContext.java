package com.chat.service.trace;

import org.slf4j.MDC;

import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.regex.Pattern;

/**
 * traceId 上下文工具类。
 *
 * <p>约定：
 * <ul>
 *   <li>MDC key：{@code traceId}（logback-spring.xml 的 pattern 用 {@code %X{traceId:-}} 输出）</li>
 *   <li>HTTP 请求/响应头：{@code X-Trace-Id}（入口由 TraceIdFilter 设置，响应头回传给客户端便于排查）</li>
 *   <li>格式：32 位十六进制 UUID；如果客户端/上游传入了合法 X-Trace-Id（8~64 位字母数字/下划线/横线）则复用，
 *       实现跨服务链路串联</li>
 * </ul>
 */
public final class TraceContext {

    /** logback pattern 与 MDC 使用的 key */
    public static final String MDC_KEY = "traceId";

    /** HTTP 请求/响应头名称 */
    public static final String HEADER = "X-Trace-Id";

    /** 只接受固定字符集和长度，避免日志注入/超长 header 污染日志 */
    private static final Pattern VALID_TRACE_ID = Pattern.compile("[A-Za-z0-9_-]{8,64}");

    private TraceContext() {
    }

    public static String generateTraceId() {
        return UUID.randomUUID().toString().replace("-", "");
    }

    /**
     * 合法就沿用传入的 traceId，否则生成新值。
     */
    public static String normalizeOrGenerate(String candidate) {
        if (candidate != null && VALID_TRACE_ID.matcher(candidate).matches()) {
            return candidate;
        }
        return generateTraceId();
    }

    /**
     * 当前线程 MDC 中的 traceId，没有则返回 null。
     */
    public static String currentTraceId() {
        return MDC.get(MDC_KEY);
    }

    /**
     * 在指定 traceId 的 MDC 上下文中执行任务，执行完恢复调用线程原有 MDC。
     *
     * <p>用于 SSE / LangChain4j TokenStream 回调等异步线程：
     * 这些回调不在请求线程上执行，若不手动恢复 MDC，日志中的 traceId 会变成 "-"。
     */
    public static void runWithTraceId(String traceId, Runnable task) {
        if (traceId == null || traceId.isBlank()) {
            task.run();
            return;
        }
        String previous = MDC.get(MDC_KEY);
        MDC.put(MDC_KEY, traceId);
        try {
            task.run();
        } finally {
            if (previous == null) {
                MDC.remove(MDC_KEY);
            } else {
                MDC.put(MDC_KEY, previous);
            }
        }
    }

    /**
     * 带 traceId 执行有返回值的任务（如并发 embedding 批次），执行完恢复线程原有 MDC，
     * 异常/Error 也会正确清理 MDC，保证批次线程日志仍带同一个 traceId。
     */
    public static <T> T callWithTraceId(String traceId, Callable<T> task) throws Exception {
        if (traceId == null || traceId.isBlank()) {
            return task.call();
        }
        String previous = MDC.get(MDC_KEY);
        MDC.put(MDC_KEY, traceId);
        try {
            return task.call();
        } finally {
            if (previous == null) {
                MDC.remove(MDC_KEY);
            } else {
                MDC.put(MDC_KEY, previous);
            }
        }
    }
}
