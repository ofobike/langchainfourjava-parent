package com.chat.service.trace;

import jakarta.servlet.FilterChain;
import jakarta.servlet.ServletException;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.slf4j.MDC;
import org.springframework.core.Ordered;
import org.springframework.core.annotation.Order;
import org.springframework.stereotype.Component;
import org.springframework.web.filter.OncePerRequestFilter;

import java.io.IOException;

/**
 * 请求链路 traceId 过滤器（所有 HTTP 请求都会经过）。
 *
 * <p>流程：
 * <ol>
 *   <li>从请求头 {@code X-Trace-Id} 取上游传入的 traceId；没有或格式不合法则生成新的 32 位 UUID</li>
 *   <li>写入 MDC（key = traceId），logback 每行日志都会输出 {@code [traceId=...]}</li>
 *   <li>写入响应头 {@code X-Trace-Id}，方便 Postman/前端/调用方拿同一 traceId 查日志</li>
 *   <li>请求处理结束后打印一条访问日志（含方法、路径、状态码、耗时），并在 finally 清理 MDC，
 *       避免 Tomcat 线程复用把上一个请求的 traceId 带到下一个请求</li>
 * </ol>
 *
 * <p>异步场景（SSE 流式回调、TokenStream 回调）不在请求线程执行，
 * 由 ChatService / ChatController 在回调入口用 {@link TraceContext#runWithTraceId} 恢复 traceId。
 */
@Component
@Order(Ordered.HIGHEST_PRECEDENCE)
public class TraceIdFilter extends OncePerRequestFilter {

    private static final Logger log = LoggerFactory.getLogger(TraceIdFilter.class);

    @Override
    protected void doFilterInternal(HttpServletRequest request, HttpServletResponse response,
                                    FilterChain filterChain) throws ServletException, IOException {
        String traceId = TraceContext.normalizeOrGenerate(request.getHeader(TraceContext.HEADER));
        MDC.put(TraceContext.MDC_KEY, traceId);
        // 响应头让客户端可以直接拿到本次请求的 traceId
        response.setHeader(TraceContext.HEADER, traceId);

        long startNanos = System.nanoTime();
        try {
            filterChain.doFilter(request, response);
        } finally {
            long costMs = (System.nanoTime() - startNanos) / 1_000_000;
            log.info("HTTP {} {} -> status={} ({} ms)",
                    request.getMethod(), request.getRequestURI(), response.getStatus(), costMs);
            // 清理 MDC，防止线程复用导致 traceId 串请求
            MDC.remove(TraceContext.MDC_KEY);
        }
    }
}
