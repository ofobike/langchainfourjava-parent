package com.chat.service.ai;

import com.chat.service.trace.TraceContext;
import dev.langchain4j.data.message.AiMessage;
import dev.langchain4j.data.message.ChatMessageSerializer;
import dev.langchain4j.model.ModelProvider;
import dev.langchain4j.model.chat.listener.ChatModelErrorContext;
import dev.langchain4j.model.chat.listener.ChatModelListener;
import dev.langchain4j.model.chat.listener.ChatModelRequestContext;
import dev.langchain4j.model.chat.listener.ChatModelResponseContext;
import dev.langchain4j.model.chat.request.ChatRequest;
import dev.langchain4j.model.chat.response.ChatResponse;
import dev.langchain4j.model.output.TokenUsage;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.stereotype.Component;

import java.util.Map;

/**
 * 大模型调用日志监听器（ChatModelListener 方案）。
 *
 * <p>为什么只加这个类就能生效：
 * langchain4j-open-ai-spring-boot-starter 的 AutoConfig 在创建 {@code OpenAiChatModel} 和
 * {@code OpenAiStreamingChatModel} 时，会注入 Spring 容器里所有的 {@link ChatModelListener} bean
 * （{@code ObjectProvider<ChatModelListener> listeners} -> {@code .listeners(...)}）。
 * 因此本类被 {@code @Component} 扫描后，会自动挂到声明式 {@code @AiService} 和
 * {@code ProgrammaticAiConfig} 手工装配的两个 ChatAssistant 上（它们共用同一组 ChatModel bean）。
 *
 * <p>日志内容：
 * <ul>
 *   <li>{@link #onRequest}：完整提示词（SystemMessage + Redis 会话历史 + 本次 UserMessage 的 JSON，
 *       由 {@link ChatMessageSerializer#messagesToJson} 序列化）以及模型参数
 *       （model / temperature / topP / maxOutputTokens / stopSequences）</li>
 *   <li>{@link #onResponse}：模型回复文本、thinking、finishReason、token 用量（input/output/total）、
 *       实际响应模型名；流式场景在结束时回调一次聚合后的完整 ChatResponse</li>
 *   <li>{@link #onError}：失败原因 + 本次请求参数/提示词摘要（方便定位是哪个 prompt 出错）</li>
 * </ul>
 *
 * <p>traceId 传递：
 * <ul>
 *   <li>{@link #onRequest} 在请求线程执行（非流式与流式都是），MDC 中已有 TraceIdFilter 写入的 traceId。</li>
 *   <li>流式 {@link #onResponse}/{@link #onError} 在模型 HTTP 客户端线程（LangChain4j-OpenAI-*）执行，
 *       且早于 ChatService 对 TokenStream 回调的 traceId 包装。所以 onRequest 时把 traceId 存进
 *       {@code context.attributes()}（同一个 Map 会传给本次调用的 onResponse/onError），
 *       回调时再用 {@link TraceContext#runWithTraceId} 恢复 MDC，日志才能带上同一个 traceId。</li>
 * </ul>
 *
 * <p>配置开关：{@code chat.llm-logging.enabled}（默认 true）；{@code chat.llm-logging.max-payload-length}
 * 控制单条日志中 prompt/response 文本的最大长度，超过截断，避免日志体积过大。
 * 生产环境建议关闭或配合脱敏/采样使用。
 *
 * <p>注意：监听器抛出的异常会被 LangChain4j 的 ChatModelListenerUtils 捕获并忽略，不会影响模型调用，
 * 但本类仍自行捕获序列化异常并降级，避免日志代码影响业务。
 */
@Component
@ConditionalOnProperty(prefix = "chat.llm-logging", name = "enabled",
        havingValue = "true", matchIfMissing = true)
public class LlmLoggingListener implements ChatModelListener {

    private static final Logger log = LoggerFactory.getLogger(LlmLoggingListener.class);

    /** 在 ChatModelListenerContext.attributes() 中保存请求线程 traceId 的 key */
    private static final String ATTR_TRACE_ID = "traceId";

    /** 单条日志里 prompt / response 文本的最大字符数，超出截断 */
    private final int maxPayloadLength;

    public LlmLoggingListener(
            @Value("${chat.llm-logging.max-payload-length:2000}") int maxPayloadLength) {
        if (maxPayloadLength <= 0) {
            throw new IllegalArgumentException("chat.llm-logging.max-payload-length must be positive");
        }
        this.maxPayloadLength = maxPayloadLength;
    }

    /**
     * 模型调用前触发：记录 traceId + 完整提示词 + 模型参数。
     */
    @Override
    public void onRequest(ChatModelRequestContext context) {
        // 1. 请求线程上 MDC 已有 traceId（TraceIdFilter 写入），先存到本次调用的 attributes 里，
        //    供异步线程上的 onResponse / onError 恢复 MDC 使用
        String traceId = TraceContext.currentTraceId();
        if (traceId != null && context.attributes() != null) {
            context.attributes().put(ATTR_TRACE_ID, traceId);
        }

        // 2. 输出请求日志（确保日志行带 traceId）
        TraceContext.runWithTraceId(traceId, () -> logRequest(context));
    }

    /**
     * 模型调用成功返回时触发：非流式在请求线程，流式在模型 HTTP 客户端线程（聚合完成后回调一次）。
     */
    @Override
    public void onResponse(ChatModelResponseContext context) {
        String traceId = attributeTraceId(context.attributes());
        // 流式回调线程没有请求 MDC，这里用 onRequest 保存的 traceId 恢复，日志才带同一个 traceId
        TraceContext.runWithTraceId(traceId, () -> logResponse(context));
    }

    /**
     * 模型调用失败（网络、鉴权、限流、解析异常等）时触发。
     */
    @Override
    public void onError(ChatModelErrorContext context) {
        String traceId = attributeTraceId(context.attributes());
        TraceContext.runWithTraceId(traceId, () -> logError(context));
    }

    private void logRequest(ChatModelRequestContext context) {
        ChatRequest request = context.chatRequest();
        ModelProvider provider = context.modelProvider();

        String messages = serializeMessages(request);
        // 日志形如：
        // LLM request: provider=OPEN_AI, model=deepseek-v4.1-flash-1017, temperature=0.2, topP=null,
        //   maxOutputTokens=null, stopSequences=null, messages=[{"role":"system",...},{"role":"user",...}]
        log.info("LLM request: provider={}, model={}, temperature={}, topP={}, maxOutputTokens={}, "
                        + "stopSequences={}, messages={}",
                provider,
                request == null ? null : request.modelName(),
                request == null ? null : request.temperature(),
                request == null ? null : request.topP(),
                request == null ? null : request.maxOutputTokens(),
                request == null ? null : request.stopSequences(),
                messages);
    }

    private void logResponse(ChatModelResponseContext context) {
        ChatResponse response = context.chatResponse();
        ChatRequest request = context.chatRequest();

        AiMessage aiMessage = response == null ? null : response.aiMessage();
        String text = aiMessage == null ? null : aiMessage.text();
        String thinking = aiMessage == null ? null : aiMessage.thinking();
        TokenUsage usage = response == null ? null : response.tokenUsage();

        // 日志形如：
        // LLM response: provider=OPEN_AI, model=deepseek-v4.1-flash-1017, responseModel=deepseek-v4.1-flash-1017,
        //   finishReason=STOP, tokens(input=12, output=2, total=14), text=收到, thinking=null
        log.info("LLM response: provider={}, model={}, responseModel={}, finishReason={}, "
                        + "tokens(input={}, output={}, total={}), text={}, thinking={}",
                context.modelProvider(),
                request == null ? null : request.modelName(),
                response == null ? null : response.modelName(),
                response == null ? null : response.finishReason(),
                usage == null ? null : usage.inputTokenCount(),
                usage == null ? null : usage.outputTokenCount(),
                usage == null ? null : usage.totalTokenCount(),
                truncate(sanitize(text)),
                thinking == null ? null : truncate(sanitize(thinking)));
    }

    private void logError(ChatModelErrorContext context) {
        Throwable error = context.error();
        ChatRequest request = context.chatRequest();

        // 日志形如：
        // LLM call failed: provider=OPEN_AI, model=deepseek-v4.1-flash-1017,
        //   error=HttpException: 429 Too Many Requests, messages=[...]
        // 最后一个参数传 Throwable，SLF4J 会打印异常栈
        log.warn("LLM call failed: provider={}, model={}, error={}: {}, messages={}",
                context.modelProvider(),
                request == null ? null : request.modelName(),
                error == null ? null : error.getClass().getSimpleName(),
                error == null ? null : truncate(sanitize(error.getMessage())),
                serializeMessages(request),
                error);
    }

    /**
     * 把本次 ChatRequest 的消息列表序列化成 JSON 字符串（SystemMessage + 历史 + 当前 UserMessage）。
     * 序列化失败时降级为 toString，绝不能因为写日志影响正常模型调用。
     */
    private String serializeMessages(ChatRequest request) {
        if (request == null || request.messages() == null || request.messages().isEmpty()) {
            return "[]";
        }
        try {
            return truncate(sanitize(ChatMessageSerializer.messagesToJson(request.messages())));
        } catch (RuntimeException e) {
            log.warn("Failed to serialize chat messages for logging, fallback to toString", e);
            return truncate(sanitize(request.messages().toString()));
        }
    }

    private static String attributeTraceId(Map<Object, Object> attributes) {
        if (attributes == null) {
            return null;
        }
        Object value = attributes.get(ATTR_TRACE_ID);
        return value == null ? null : String.valueOf(value);
    }

    /**
     * 日志保持单行：把真实换行/回车转义成可见字符，避免一条 LLM 日志被拆成多行后只有第一行带 traceId。
     * 注意不转义反斜杠（ChatMessageSerializer 输出的 JSON 里已经有 \\n 转义）。
     */
    private static String sanitize(String text) {
        if (text == null) {
            return "null";
        }
        return text.replace("\r", "\\r").replace("\n", "\\n");
    }

    /**
     * 超长截断（prompt 历史、长回复都可能很长），保留总长度提示便于判断是否被截断。
     */
    private String truncate(String text) {
        if (text == null) {
            return "null";
        }
        if (text.length() <= maxPayloadLength) {
            return text;
        }
        return text.substring(0, maxPayloadLength)
                + "...(truncated, total=" + text.length() + " chars)";
    }
}
