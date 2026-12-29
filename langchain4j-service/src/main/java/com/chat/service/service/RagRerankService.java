package com.chat.service.service;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicLong;

/**
 * RAG 重排服务：调用 bge-reranker-v2-m3（或同协议的 cross-encoder 重排服务）。
 *
 * <p>Embedding 检索负责“召回”，本服务负责“精排”：
 * <ol>
 *   <li>输入用户原始问题 + 向量召回的候选片段；</li>
 *   <li>HTTP 调用重排服务，得到每个候选片段的 rerank 分数；</li>
 *   <li>按 rerank 分数降序排序，过滤低于阈值的片段，只保留最终 topK；</li>
 *   <li>重排服务超时/报错/返回异常时，记录 WARN 日志并回退到向量排序结果，不影响问答主流程。</li>
 * </ol>
 *
 * <p><b>重排服务接口约定</b>（当前对接 EdgeFN：{@code https://api.edgefn.net/v1/rerank}）：
 * <pre>
 * POST {chat.rag.rerank.endpoint}
 * Authorization: Bearer {chat.rag.rerank.api-key}
 * Content-Type: application/json
 * {
 *   "model": "bge-reranker-v2-m3",
 *   "query": "用户原始问题",
 *   "documents": ["候选片段1", "候选片段2"]
 * }
 *
 * 返回（任选一种格式，本类都兼容）：
 * 1. {"results": [{"index": 0, "relevance_score": 0.91}, ...]}
 * 2. {"scores": [0.91, 0.35]}
 * 3. [{"index": 0, "score": 0.91}, ...]
 * </pre>
 * 分数建议在 0~1 之间；如果服务返回原始 logit（出现小于 0 或大于 1 的分数），
 * 本类会按 sigmoid 归一化后再使用。
 *
 * <p>为什么重排只用用户原始问题：
 * 查询改写后的 retrievalQuery 只用于向量召回；重排和最终回答都使用用户原始问题，
 * 避免改写偏差影响“片段是否能回答原问题”的判断。
 *
 * <p>配置项（application.yml）：
 * <ul>
 *   <li>{@code chat.rag.rerank.enabled}：是否启用重排；关闭时直接使用向量检索结果；</li>
 *   <li>{@code chat.rag.rerank.endpoint}：重排服务 HTTP 地址；为空时跳过重排；</li>
 *   <li>{@code chat.rag.rerank.api-key}：重排服务 API Key（通过环境变量 EDGEFN_API_KEY 注入，禁止写死到仓库）；</li>
 *   <li>{@code chat.rag.rerank.model}：传给重排服务的模型名；</li>
 *   <li>{@code chat.rag.rerank.candidate-top-k}：向量召回候选数量（1~20）；</li>
 *   <li>{@code chat.rag.rerank.min-score}：重排分数阈值（0~1，需用评测集校准）；</li>
 *   <li>{@code chat.rag.rerank.timeout}：单次重排请求超时，超时后回退向量结果；</li>
 *   <li>{@code chat.rag.rerank.max-attempts}：单次重排最大尝试次数（含首次，默认 2；5xx/网络异常会重试）；</li>
 *   <li>{@code chat.rag.rerank.retry-backoff}：重试退避基数（默认 500ms，第 n 次重试等待 n * base）；</li>
 *   <li>{@code chat.rag.rerank.rate-limit-cooldown}：触发 429 限流后的冷却时间（默认 20s，冷却期内直接回退向量结果）。</li>
 * </ul>
 */
@Service
public class RagRerankService {

    private static final Logger log = LoggerFactory.getLogger(RagRerankService.class);

    private final boolean enabled;
    private final String endpoint;
    private final String apiKey;
    private final String model;
    private final int candidateTopK;
    private final double minRerankScore;
    private final Duration timeout;
    private final int maxAttempts;
    private final Duration retryBackoff;
    private final Duration rateLimitCooldown;
    private final ObjectMapper objectMapper;
    private final HttpClient httpClient;
    /** 429 限流冷却截止时间（System.nanoTime 单调时钟）；0 表示当前不在冷却期。 */
    private final AtomicLong rateLimitedUntilNanos = new AtomicLong(0L);

    public RagRerankService(
            @Value("${chat.rag.rerank.enabled:false}") boolean enabled,
            @Value("${chat.rag.rerank.endpoint:}") String endpoint,
            @Value("${chat.rag.rerank.api-key:}") String apiKey,
            @Value("${chat.rag.rerank.model:bge-reranker-v2-m3}") String model,
            @Value("${chat.rag.rerank.candidate-top-k:20}") int candidateTopK,
            @Value("${chat.rag.rerank.min-score:0.0}") double minRerankScore,
            @Value("${chat.rag.rerank.timeout:3s}") Duration timeout,
            @Value("${chat.rag.rerank.max-attempts:2}") int maxAttempts,
            @Value("${chat.rag.rerank.retry-backoff:500ms}") Duration retryBackoff,
            @Value("${chat.rag.rerank.rate-limit-cooldown:20s}") Duration rateLimitCooldown,
            ObjectMapper objectMapper) {
        if (candidateTopK < 1 || candidateTopK > 20) {
            throw new IllegalArgumentException("chat.rag.rerank.candidate-top-k 必须在 1 到 20 之间");
        }
        if (Double.isNaN(minRerankScore) || minRerankScore < 0.0 || minRerankScore > 1.0) {
            throw new IllegalArgumentException("chat.rag.rerank.min-score 必须在 0 到 1 之间");
        }
        if (timeout == null || timeout.isZero() || timeout.isNegative()) {
            throw new IllegalArgumentException("chat.rag.rerank.timeout 必须大于 0");
        }
        if (maxAttempts < 1 || maxAttempts > 5) {
            throw new IllegalArgumentException("chat.rag.rerank.max-attempts 必须在 1 到 5 之间");
        }
        if (retryBackoff == null || retryBackoff.isNegative()) {
            throw new IllegalArgumentException("chat.rag.rerank.retry-backoff 不能为负数");
        }
        if (rateLimitCooldown == null || rateLimitCooldown.isNegative()) {
            throw new IllegalArgumentException("chat.rag.rerank.rate-limit-cooldown 不能为负数");
        }
        this.enabled = enabled;
        this.endpoint = endpoint == null ? "" : endpoint.trim();
        this.apiKey = apiKey == null ? "" : apiKey.trim();
        this.model = model == null ? "" : model.trim();
        this.candidateTopK = candidateTopK;
        this.minRerankScore = minRerankScore;
        this.timeout = timeout;
        this.maxAttempts = maxAttempts;
        this.retryBackoff = retryBackoff;
        this.rateLimitCooldown = rateLimitCooldown;
        this.objectMapper = objectMapper;
        this.httpClient = HttpClient.newBuilder()
                .connectTimeout(timeout)
                .build();
        log.info("RAG 重排配置初始化: enabled={}, model={}, candidateTopK={}, minRerankScore={}, timeoutMs={}, maxAttempts={}, retryBackoffMs={}, rateLimitCooldownMs={}, endpointConfigured={}, apiKeyConfigured={}",
                enabled, this.model, candidateTopK, minRerankScore, timeout.toMillis(),
                maxAttempts, retryBackoff.toMillis(), rateLimitCooldown.toMillis(),
                !this.endpoint.isEmpty(), !this.apiKey.isEmpty());
        if (enabled && !this.endpoint.isEmpty() && this.apiKey.isEmpty()) {
            log.warn("RAG 重排已启用但未配置 api-key，请求可能被重排服务拒绝并回退向量结果；请设置环境变量 EDGEFN_API_KEY");
        }
    }

    /** 配置是否打开重排开关。 */
    public boolean isEnabled() {
        return enabled;
    }

    /**
     * 是否真正可以发起重排：开关打开且配置了非空 endpoint。
     * Graph 检索节点用它决定是否扩大向量召回数量（召回候选后再精排）。
     */
    public boolean isActive() {
        return enabled && !endpoint.isEmpty();
    }

    /** 向量召回候选数量。 */
    public int candidateTopK() {
        return candidateTopK;
    }

    /**
     * 对候选片段执行重排。
     *
     * @param query     用户原始问题（不是查询改写后的 retrievalQuery）
     * @param candidates 向量检索召回的候选片段，按向量分数降序
     * @param finalTopK 重排后最终保留数量
     * @return 重排结果：hits、是否实际重排、是否失败回退
     */
    public RerankResult rerank(String query, List<RagService.SearchHit> candidates, int finalTopK) {
        int safeTopK = Math.max(1, finalTopK);
        if (candidates == null || candidates.isEmpty()) {
            log.info("RAG 重排跳过: 向量候选为空, finalTopK={}", safeTopK);
            return new RerankResult(List.of(), false, false);
        }
        if (!isActive()) {
            log.info("RAG 重排跳过: 重排未启用或未配置 endpoint, enabled={}, endpointConfigured={}, candidateCount={}, 使用向量排序结果",
                    enabled, !endpoint.isEmpty(), candidates.size());
            return new RerankResult(limit(candidates, safeTopK), false, false);
        }

        // 429 限流后进入冷却期：冷却期内直接回退向量排序，避免每个请求都继续打重排服务、持续消耗 QPM 配额
        long cooldownRemainingMs = rateLimitCooldownRemainingMs();
        if (cooldownRemainingMs > 0) {
            log.warn("RAG 重排跳过: 重排服务限流冷却中, remainingCooldownMs={}, candidateCount={}, finalTopK={}, 使用向量排序结果",
                    cooldownRemainingMs, candidates.size(), safeTopK);
            return fallback(candidates, safeTopK);
        }

        long startNanos = System.nanoTime();
        log.info("RAG 重排开始: model={}, candidateCount={}, finalTopK={}, minRerankScore={}, queryChars={}, apiKeyConfigured={}, maxAttempts={}",
                model, candidates.size(), safeTopK, minRerankScore,
                query == null ? 0 : query.length(), !apiKey.isEmpty(), maxAttempts);
        try {
            List<String> passages = new ArrayList<>(candidates.size());
            for (RagService.SearchHit hit : candidates) {
                passages.add(hit.text() == null ? "" : hit.text());
            }

            // 请求体按 EdgeFN rerank 接口约定：model + query + documents
            Map<String, Object> requestBody = new LinkedHashMap<>();
            requestBody.put("model", model);
            requestBody.put("query", query == null ? "" : query);
            requestBody.put("documents", passages);
            String requestJson = objectMapper.writeValueAsString(requestBody);

            // 打印重排前的完整请求参数（model + query + documents），不打印 Authorization key
            log.info("RAG 重排请求参数: endpoint={}, requestBody={}", endpoint, requestJson);

            HttpRequest.Builder requestBuilder = HttpRequest.newBuilder(URI.create(endpoint))
                    .timeout(timeout)
                    .header("Content-Type", "application/json")
                    .header("Accept", "application/json")
                    .POST(HttpRequest.BodyPublishers.ofString(requestJson, StandardCharsets.UTF_8));
            // EdgeFN 使用 Authorization: Bearer <API_KEY>；key 从环境变量注入，日志不打印 key 本身
            if (!apiKey.isEmpty()) {
                requestBuilder.header("Authorization", "Bearer " + apiKey);
            }
            HttpRequest request = requestBuilder.build();
            // 5xx/网络异常按 retry-backoff 退避重试；429 不在这里重试，直接由下面统一进入冷却期
            HttpResponse<String> response = sendWithRetry(request, candidates.size(), safeTopK);
            long costMs = (System.nanoTime() - startNanos) / 1_000_000;

            // 打印重排后的原始响应参数（EdgeFN 通常返回 results[{index, relevance_score}]）
            log.info("RAG 重排响应参数: status={}, costMs={}, responseBody={}",
                    response.statusCode(), costMs, response.body());

            if (response.statusCode() == 429) {
                long cooldownMs = resolveRateLimitCooldownMs(response);
                if (cooldownMs > 0) {
                    // 用 Monotonic 时钟记录冷却截止时间；后续请求在冷却期内直接跳过重排
                    rateLimitedUntilNanos.set(System.nanoTime() + cooldownMs * 1_000_000L);
                }
                log.warn("RAG 重排触发限流: status=429, candidateCount={}, costMs={}, cooldownMs={}, responseBody={}, 回退向量排序结果；后续请求在冷却期内跳过重排",
                        candidates.size(), costMs, cooldownMs, response.body());
                return fallback(candidates, safeTopK);
            }

            if (response.statusCode() < 200 || response.statusCode() >= 300) {
                log.warn("RAG 重排请求失败: status={}, candidateCount={}, costMs={}, responseBody={}, 回退向量排序结果",
                        response.statusCode(), candidates.size(), costMs, response.body());
                return fallback(candidates, safeTopK);
            }

            List<Double> scores = parseScores(response.body(), candidates.size());
            scores = normalizeScoresIfNeeded(scores);

            // 把分数和候选片段一一对应，按重排分数降序排序；
            // originalIndex 记录候选在向量召回结果中的原始位置，方便日志对照重排前后顺序
            List<ScoredHit> scoredHits = new ArrayList<>(candidates.size());
            for (int i = 0; i < candidates.size(); i++) {
                scoredHits.add(new ScoredHit(i, candidates.get(i), scores.get(i)));
            }
            scoredHits.sort(Comparator.comparingDouble(ScoredHit::rerankScore).reversed());

            // 打印重排后的完整排序结果（每个候选单独一条日志，保证 traceId 和字段都清晰）
            for (ScoredHit scored : scoredHits) {
                RagService.SearchHit hit = scored.hit();
                log.info("RAG 重排排序结果: candidateCount={}, finalTopK={}, minRerankScore={}, 原始序号={}, docKey={}, version={}, chunkIndex={}, 向量分={}, 重排分={}, 文本={}",
                        candidates.size(), safeTopK, minRerankScore,
                        scored.originalIndex(), hit.docKey(), hit.version(), hit.chunkIndex(),
                        String.format("%.4f", hit.score()), String.format("%.4f", scored.rerankScore()),
                        preview(hit.text(), 120));
            }

            List<ScoredHit> selected = new ArrayList<>(safeTopK);
            for (ScoredHit scored : scoredHits) {
                if (scored.rerankScore() < minRerankScore) {
                    continue;
                }
                selected.add(scored);
                if (selected.size() >= safeTopK) {
                    break;
                }
            }

            List<RagService.SearchHit> rerankedHits = new ArrayList<>(selected.size());
            for (ScoredHit scored : selected) {
                RagService.SearchHit hit = scored.hit();
                // 保留原始向量 score，同时写入 rerankScore，接口和日志都能看到两套分数
                rerankedHits.add(hit.withRerankScore(scored.rerankScore()));
                log.info("RAG 重排最终片段: keptCount={}, finalTopK={}, 原始序号={}, docKey={}, version={}, chunkIndex={}, 向量分={}, 重排分={}, 文本={}",
                        selected.size(), safeTopK, scored.originalIndex(),
                        hit.docKey(), hit.version(), hit.chunkIndex(),
                        String.format("%.4f", hit.score()), String.format("%.4f", scored.rerankScore()),
                        preview(hit.text(), 120));
            }

            double topScore = scoredHits.isEmpty() ? 0.0 : scoredHits.get(0).rerankScore();
            log.info("RAG 重排完成: candidateCount={}, keptCount={}, topRerankScore={}, minRerankScore={}, costMs={}",
                    candidates.size(), rerankedHits.size(), topScore, minRerankScore, costMs);
            return new RerankResult(List.copyOf(rerankedHits), true, false);
        } catch (Exception e) {
            long costMs = (System.nanoTime() - startNanos) / 1_000_000;
            log.warn("RAG 重排失败，回退向量排序结果: model={}, candidateCount={}, finalTopK={}, costMs={}, 异常类型={}, 异常信息={}",
                    model, candidates.size(), safeTopK, costMs,
                    e.getClass().getSimpleName(), e.getMessage());
            return fallback(candidates, safeTopK);
        }
    }

    /**
     * 解析重排服务响应。兼容三种格式：
     * <ul>
     *   <li>{"scores":[0.9, 0.2]}</li>
     *   <li>{"results":[{"index":0,"relevance_score":0.9}, ...]}</li>
     *   <li>[{"index":0,"score":0.9}, ...]</li>
     * </ul>
     * 返回的分数顺序必须和传入 candidates 的顺序一致，便于一一对应。
     */
    private List<Double> parseScores(String responseBody, int expectedSize) throws Exception {
        if (responseBody == null || responseBody.isBlank()) {
            throw new IllegalStateException("重排服务返回空响应");
        }
        JsonNode root = objectMapper.readTree(responseBody);
        List<Double> scores = new ArrayList<>(expectedSize);

        if (root.isArray()) {
            // 数组可能是 [0.9, 0.2] 或 [{"index":0,"score":0.9}, ...]
            if (!root.isEmpty() && root.get(0).isNumber()) {
                for (JsonNode item : root) {
                    scores.add(item.asDouble());
                }
            } else {
                scores = parseScoreObjects(root, expectedSize);
            }
        } else if (root.isObject()) {
            if (root.has("scores") && root.get("scores").isArray()) {
                for (JsonNode item : root.get("scores")) {
                    scores.add(item.asDouble());
                }
            } else if (root.has("results") && root.get("results").isArray()) {
                scores = parseScoreObjects(root.get("results"), expectedSize);
            } else if (root.has("data") && root.get("data").isArray()) {
                scores = parseScoreObjects(root.get("data"), expectedSize);
            } else {
                throw new IllegalStateException("重排服务响应缺少 scores/results/data 字段");
            }
        } else {
            throw new IllegalStateException("重排服务响应格式无法识别");
        }

        if (scores.size() != expectedSize) {
            throw new IllegalStateException("重排分数数量不匹配: expected=" + expectedSize + ", actual=" + scores.size());
        }
        for (Double score : scores) {
            if (score == null || !Double.isFinite(score)) {
                throw new IllegalStateException("重排分数包含非法值");
            }
        }
        return scores;
    }

    /** 解析 [{"index":0,"score":0.9}] 或 [{"index":0,"relevance_score":0.9}]，按 index 还原顺序。 */
    private List<Double> parseScoreObjects(JsonNode array, int expectedSize) {
        Double[] ordered = new Double[expectedSize];
        int sequentialIndex = 0;
        for (JsonNode item : array) {
            if (!item.isObject()) {
                throw new IllegalStateException("重排结果元素不是对象");
            }
            int index = item.has("index") ? item.get("index").asInt() : sequentialIndex;
            JsonNode scoreNode = item.has("relevance_score") ? item.get("relevance_score") : item.get("score");
            if (scoreNode == null || !scoreNode.isNumber()) {
                throw new IllegalStateException("重排结果缺少 score/relevance_score");
            }
            if (index < 0 || index >= expectedSize) {
                throw new IllegalStateException("重排结果 index 越界: " + index);
            }
            ordered[index] = scoreNode.asDouble();
            sequentialIndex++;
        }
        List<Double> result = new ArrayList<>(expectedSize);
        for (Double score : ordered) {
            if (score == null) {
                throw new IllegalStateException("重排结果缺少部分 index 的分数");
            }
            result.add(score);
        }
        return result;
    }

    /**
     * 如果服务返回原始 logit（存在 <0 或 >1 的分数），按 sigmoid 归一化到 0~1；
     * 如果已经在 0~1 范围内（例如 FlagEmbedding normalize=True），保持原值。
     */
    private List<Double> normalizeScoresIfNeeded(List<Double> scores) {
        boolean needsSigmoid = scores.stream().anyMatch(score -> score < 0.0 || score > 1.0);
        if (!needsSigmoid) {
            return scores;
        }
        List<Double> normalized = new ArrayList<>(scores.size());
        for (Double score : scores) {
            normalized.add(1.0 / (1.0 + Math.exp(-score)));
        }
        log.info("RAG 重排分数检测到非 0~1 范围，已按 sigmoid 归一化: count={}", scores.size());
        return normalized;
    }

    /**
     * 发送重排 HTTP 请求：5xx 和网络 IO 异常按 {@code retry-backoff} 退避重试；
     * 4xx（包括 429）立即返回响应，由上层决定是否进入限流冷却或回退。
     */
    private HttpResponse<String> sendWithRetry(HttpRequest request, int candidateCount, int safeTopK) throws Exception {
        for (int attempt = 1; attempt <= maxAttempts; attempt++) {
            HttpResponse<String> response;
            try {
                response = httpClient.send(request, HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw e;
            } catch (Exception e) {
                if (attempt >= maxAttempts) {
                    throw e;
                }
                log.warn("RAG 重排网络异常，准备重试: attempt={}/{}, candidateCount={}, finalTopK={}, 异常类型={}, 异常信息={}",
                        attempt, maxAttempts, candidateCount, safeTopK,
                        e.getClass().getSimpleName(), e.getMessage());
                sleepBackoff(attempt);
                continue;
            }
            int status = response.statusCode();
            if (status >= 500 && attempt < maxAttempts) {
                log.warn("RAG 重排服务端异常，准备重试: status={}, attempt={}/{}, candidateCount={}, finalTopK={}, responseBody={}",
                        status, attempt, maxAttempts, candidateCount, safeTopK, response.body());
                sleepBackoff(attempt);
                continue;
            }
            return response;
        }
        throw new IllegalStateException("重排请求达到最大尝试次数仍未返回结果");
    }

    /**
     * 解析 429 冷却时间：优先使用服务端 Retry-After（秒），并与本地配置的冷却时间取较大值；
     * 两者都为 0 时不进入冷却期（仅本次请求回退）。
     */
    private long resolveRateLimitCooldownMs(HttpResponse<String> response) {
        long configuredMs = rateLimitCooldown.toMillis();
        long headerMs = 0L;
        java.util.Optional<String> retryAfter = response.headers().firstValue("Retry-After");
        if (retryAfter.isPresent()) {
            try {
                long seconds = Long.parseLong(retryAfter.get().trim());
                if (seconds > 0) {
                    headerMs = seconds * 1000L;
                }
            } catch (NumberFormatException ignored) {
                // Retry-After 也可能是 HTTP-date；当前只支持秒数，解析失败时使用本地配置
            }
        }
        return Math.max(configuredMs, headerMs);
    }

    private long rateLimitCooldownRemainingMs() {
        long untilNanos = rateLimitedUntilNanos.get();
        long nowNanos = System.nanoTime();
        if (untilNanos == 0L || untilNanos <= nowNanos) {
            return 0L;
        }
        return (untilNanos - nowNanos) / 1_000_000L;
    }

    private void sleepBackoff(int attempt) {
        long delayMs = retryBackoff.toMillis() * Math.max(1, attempt);
        if (delayMs <= 0) {
            return;
        }
        try {
            Thread.sleep(delayMs);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("重排重试等待被中断", e);
        }
    }

    private RerankResult fallback(List<RagService.SearchHit> candidates, int topK) {
        return new RerankResult(limit(candidates, topK), false, true);
    }

    private List<RagService.SearchHit> limit(List<RagService.SearchHit> hits, int topK) {
        int end = Math.min(hits.size(), topK);
        return List.copyOf(hits.subList(0, end));
    }

    /** 候选片段 + 重排分数 + 原始候选序号，仅内部排序和日志使用。 */
    private record ScoredHit(int originalIndex, RagService.SearchHit hit, double rerankScore) {
    }

    /** 日志中展示片段文本预览：折叠换行，避免一条日志被片段内容打断。 */
    private String preview(String text, int maxChars) {
        if (text == null) {
            return "";
        }
        String singleLine = text.replace('\n', ' ').replace('\r', ' ').trim();
        if (singleLine.length() <= maxChars) {
            return singleLine;
        }
        return singleLine.substring(0, maxChars) + "...";
    }

    /**
     * 重排结果：
     *
     * @param hits     最终返回的片段（成功重排时带 rerankScore；回退/跳过时保持向量排序）
     * @param reranked 是否真正调用了重排模型并成功返回
     * @param fallback 是否因为重排服务异常/超时而回退向量结果
     */
    public record RerankResult(List<RagService.SearchHit> hits, boolean reranked, boolean fallback) {
    }
}
