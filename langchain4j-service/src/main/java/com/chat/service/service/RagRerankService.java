package com.chat.service.service;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Service;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.time.ZonedDateTime;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeParseException;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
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
 *   <li>{@code chat.rag.rerank.fallback-min-score}：重排失败/限流冷却回退时按向量召回分过滤的最低分（0~1，0 表示不过滤）；</li>
 *   <li>{@code chat.rag.rerank.relative-cutoff-ratio}：相对分截断比例（0~1，0 表示关闭）；重排后低于 top1 分 * 该比例的片段直接丢弃；</li>
 *   <li>429 限流冷却通过 Redis 共享（key={@value COOLDOWN_KEY}，TTL=冷却时长），多实例共享同一冷却窗口；Redis 异常降级本地冷却；</li>
 *   <li>{@code chat.rag.rerank.timeout}：单次重排请求超时，超时后回退向量结果；</li>
 *   <li>{@code chat.rag.rerank.max-attempts}：单次重排最大尝试次数（含首次，默认 2；5xx/网络异常会重试）；</li>
 *   <li>{@code chat.rag.rerank.retry-backoff}：重试退避基数（默认 500ms，第 n 次重试等待 n * base，带 ±20% 抖动）；</li>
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
    /** 重排回退（失败/限流冷却）时按向量召回分过滤的最低分；0 表示不过滤，沿用检索阶段 minScore */
    private final double fallbackMinScore;
    /** 重排后相对分截断比例（0~1）：低于 top1 重排分 * 该比例的片段直接丢弃；0 表示关闭 */
    private final double relativeCutoffRatio;
    private final Duration timeout;
    private final int maxAttempts;
    private final Duration retryBackoff;
    private final Duration rateLimitCooldown;
    private final ObjectMapper objectMapper;
    private final HttpClient httpClient;
    /** Redis 共享 429 冷却状态（多实例共享同一个冷却窗口）；允许为 null，为空时仅本实例冷却 */
    private final StringRedisTemplate stringRedisTemplate;
    /** Redis 冷却 key：value 固定 "1"，TTL 即冷却剩余时间，过期自动清除 */
    private static final String COOLDOWN_KEY = "langchain4j:rag:rerank:cooldown";
    /** 429 限流冷却截止时间（System.nanoTime 单调时钟）；0 表示当前不在冷却期。 */
    private final AtomicLong rateLimitedUntilNanos = new AtomicLong(0L);
    /** Redis 冷却访问异常告警节流：30 秒最多一条 WARN，避免 Redis 故障时刷屏 */
    private final AtomicLong lastRedisWarnNanos = new AtomicLong(0L);

    public RagRerankService(
            @Value("${chat.rag.rerank.enabled:false}") boolean enabled,
            @Value("${chat.rag.rerank.endpoint:}") String endpoint,
            @Value("${chat.rag.rerank.api-key:}") String apiKey,
            @Value("${chat.rag.rerank.model:bge-reranker-v2-m3}") String model,
            @Value("${chat.rag.rerank.candidate-top-k:20}") int candidateTopK,
            @Value("${chat.rag.rerank.min-score:0.0}") double minRerankScore,
            @Value("${chat.rag.rerank.fallback-min-score:0.0}") double fallbackMinScore,
            @Value("${chat.rag.rerank.relative-cutoff-ratio:0.0}") double relativeCutoffRatio,
            @Value("${chat.rag.rerank.timeout:3s}") Duration timeout,
            @Value("${chat.rag.rerank.max-attempts:2}") int maxAttempts,
            @Value("${chat.rag.rerank.retry-backoff:500ms}") Duration retryBackoff,
            @Value("${chat.rag.rerank.rate-limit-cooldown:20s}") Duration rateLimitCooldown,
            StringRedisTemplate stringRedisTemplate,
            ObjectMapper objectMapper) {
        if (candidateTopK < 1 || candidateTopK > 20) {
            throw new IllegalArgumentException("chat.rag.rerank.candidate-top-k 必须在 1 到 20 之间");
        }
        if (Double.isNaN(minRerankScore) || minRerankScore < 0.0 || minRerankScore > 1.0) {
            throw new IllegalArgumentException("chat.rag.rerank.min-score 必须在 0 到 1 之间");
        }
        if (Double.isNaN(fallbackMinScore) || fallbackMinScore < 0.0 || fallbackMinScore > 1.0) {
            throw new IllegalArgumentException("chat.rag.rerank.fallback-min-score 必须在 0 到 1 之间");
        }
        if (Double.isNaN(relativeCutoffRatio) || relativeCutoffRatio < 0.0 || relativeCutoffRatio > 1.0) {
            throw new IllegalArgumentException("chat.rag.rerank.relative-cutoff-ratio 必须在 0 到 1 之间");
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
        this.fallbackMinScore = fallbackMinScore;
        this.relativeCutoffRatio = relativeCutoffRatio;
        this.timeout = timeout;
        this.maxAttempts = maxAttempts;
        this.retryBackoff = retryBackoff;
        this.rateLimitCooldown = rateLimitCooldown;
        this.stringRedisTemplate = stringRedisTemplate;
        this.objectMapper = objectMapper;
        this.httpClient = HttpClient.newBuilder()
                .connectTimeout(timeout)
                .build();
        log.info("RAG 重排配置初始化: enabled={}, model={}, candidateTopK={}, minRerankScore={}, fallbackMinScore={}, relativeCutoffRatio={}, timeoutMs={}, maxAttempts={}, retryBackoffMs={}, rateLimitCooldownMs={}, redisCooldownShared={}, endpointConfigured={}, apiKeyConfigured={}",
                enabled, this.model, candidateTopK, minRerankScore, fallbackMinScore, relativeCutoffRatio, timeout.toMillis(),
                maxAttempts, retryBackoff.toMillis(), rateLimitCooldown.toMillis(),
                stringRedisTemplate != null,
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
     * 配置指纹：供答案缓存 key 判断重排相关配置是否变化，配置变化后缓存自然失效。
     */
    public String configFingerprint() {
        return "rerank:" + (enabled ? "1" : "0")
                + ":model=" + model
                + ":topK=" + candidateTopK
                + ":min=" + minRerankScore
                + ":fallbackMin=" + fallbackMinScore
                + ":cutoff=" + relativeCutoffRatio;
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
            // 重排候选文本带来源元数据前缀：cross-encoder 原来只看正文，跨文档同主题问题
            // （如通用技术问题被其他文档的相似片段抢排名）无法判断片段归属；docKey/version/chunkIndex/headingPath
            // 能帮助重排模型区分文档与章节，同时正文保持完整，不截断候选内容。
            List<String> passages = new ArrayList<>(candidates.size());
            int totalPassageChars = 0;
            int maxPassageChars = 0;
            for (RagService.SearchHit hit : candidates) {
                String passage = buildRerankPassage(hit);
                passages.add(passage);
                totalPassageChars += passage.length();
                maxPassageChars = Math.max(maxPassageChars, passage.length());
                if (log.isDebugEnabled()) {
                    log.debug("RAG 重排候选文本构造: docKey={}, version={}, chunkIndex={}, headingPath={}, passageChars={}",
                            hit.docKey(), hit.version(), hit.chunkIndex(), hit.headingPath(), passage.length());
                }
            }

            // 请求体按 EdgeFN rerank 接口约定：model + query + documents
            Map<String, Object> requestBody = new LinkedHashMap<>();
            requestBody.put("model", model);
            requestBody.put("query", query == null ? "" : query);
            requestBody.put("documents", passages);
            String requestJson = objectMapper.writeValueAsString(requestBody);

            // 完整请求体（含 query 和全部候选正文）只打 DEBUG，避免默认日志泄露知识库内容与日志膨胀；
            // INFO 只打摘要（候选数、query 长度、请求 JSON 字符数、候选文本长度范围），便于排查请求规模与耗时。
            log.info("RAG 重排请求摘要: endpoint={}, model={}, candidateCount={}, queryChars={}, requestChars={}, totalPassageChars={}, maxPassageChars={}",
                    endpoint, model, candidates.size(), query == null ? 0 : query.length(),
                    requestJson.length(), totalPassageChars, maxPassageChars);
            if (log.isDebugEnabled()) {
                log.debug("RAG 重排请求参数: endpoint={}, requestBody={}", endpoint, requestJson);
            }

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

            // 原始响应体只打 DEBUG（候选多时可能较长）；INFO 记录状态码、耗时和响应字符数，
            // 不打印候选正文，保留足够的排查信息。
            log.info("RAG 重排响应摘要: status={}, costMs={}, responseChars={}",
                    response.statusCode(), costMs, response.body() == null ? 0 : response.body().length());
            if (log.isDebugEnabled()) {
                log.debug("RAG 重排响应参数: status={}, costMs={}, responseBody={}",
                        response.statusCode(), costMs, response.body());
            }

            if (response.statusCode() == 429) {
                long cooldownMs = resolveRateLimitCooldownMs(response);
                if (cooldownMs > 0) {
                    // 本地单调时钟 + Redis 共享 key 双写：本实例立即生效，其他实例通过 Redis TTL 共享冷却窗口
                    startRateLimitCooldown(cooldownMs);
                }
                log.warn("RAG 重排触发限流: status=429, candidateCount={}, costMs={}, cooldownMs={}, responseBody={}, 回退向量排序结果；冷却期内所有实例共享跳过重排",
                        candidates.size(), costMs, cooldownMs, preview(response.body(), 300));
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

            // 逐条排序明细（含片段文本预览）只打 DEBUG，避免默认 INFO 日志泄露知识库内容 + 日志膨胀；
            // INFO 只保留完成摘要（候选数、保留数、阈值以下数量、Top 来源标识）。
            for (ScoredHit scored : scoredHits) {
                RagService.SearchHit hit = scored.hit();
                if (log.isDebugEnabled()) {
                    log.debug("RAG 重排排序结果: candidateCount={}, finalTopK={}, minRerankScore={}, 原始序号={}, docKey={}, version={}, chunkIndex={}, 向量分={}, 重排分={}, 文本={}",
                            candidates.size(), safeTopK, minRerankScore,
                            scored.originalIndex(), hit.docKey(), hit.version(), hit.chunkIndex(),
                            String.format("%.4f", hit.score()), String.format("%.4f", scored.rerankScore()),
                            preview(hit.text(), 120));
                }
            }

            double topScore = scoredHits.isEmpty() ? 0.0 : scoredHits.get(0).rerankScore();
            // 相对分截断：低于 top1 重排分 * relative-cutoff-ratio 的片段直接丢弃，避免近零分片段进入上下文；
            // 0 表示关闭（只使用绝对阈值 minRerankScore）
            double relativeCutoff = relativeCutoffRatio > 0.0 ? topScore * relativeCutoffRatio : 0.0;
            List<ScoredHit> selected = new ArrayList<>(safeTopK);
            int belowThresholdCount = 0;
            int belowRelativeCutoffCount = 0;
            for (ScoredHit scored : scoredHits) {
                if (scored.rerankScore() < minRerankScore) {
                    belowThresholdCount++;
                    continue;
                }
                if (relativeCutoff > 0.0 && scored.rerankScore() < relativeCutoff) {
                    belowRelativeCutoffCount++;
                    continue;
                }
                if (selected.size() < safeTopK) {
                    selected.add(scored);
                }
            }

            List<RagService.SearchHit> rerankedHits = new ArrayList<>(selected.size());
            StringBuilder selectedSummary = new StringBuilder();
            for (ScoredHit scored : selected) {
                RagService.SearchHit hit = scored.hit();
                // 保留原始向量 score，同时写入 rerankScore，接口和日志都能看到两套分数
                rerankedHits.add(hit.withRerankScore(scored.rerankScore()));
                if (selectedSummary.length() > 0) {
                    selectedSummary.append(", ");
                }
                // 摘要只记录来源标识和分数，不记录片段正文
                selectedSummary.append(hit.docKey()).append('#').append(hit.chunkIndex())
                        .append('=').append(String.format("%.4f", scored.rerankScore()));
                if (log.isDebugEnabled()) {
                    log.debug("RAG 重排最终片段: keptCount={}, finalTopK={}, 原始序号={}, docKey={}, version={}, chunkIndex={}, 向量分={}, 重排分={}, 文本={}",
                            selected.size(), safeTopK, scored.originalIndex(),
                            hit.docKey(), hit.version(), hit.chunkIndex(),
                            String.format("%.4f", hit.score()), String.format("%.4f", scored.rerankScore()),
                            preview(hit.text(), 120));
                }
            }

            log.info("RAG 重排完成: candidateCount={}, keptCount={}, belowThresholdCount={}, belowRelativeCutoffCount={}, topRerankScore={}, minRerankScore={}, relativeCutoffRatio={}, relativeCutoff={}, costMs={}, selectedSources=[{}]",
                    candidates.size(), rerankedHits.size(), belowThresholdCount, belowRelativeCutoffCount,
                    topScore, minRerankScore, relativeCutoffRatio, relativeCutoff, costMs, selectedSummary);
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
     * 解析 429 冷却时间：优先使用服务端 Retry-After（支持秒数和 HTTP-date），并与本地配置的冷却时间取较大值；
     * 两者都为 0 时不进入冷却期（仅本次请求回退）。Retry-After 过长时上限 10 分钟，避免单次异常把冷却锁死。
     */
    private long resolveRateLimitCooldownMs(HttpResponse<String> response) {
        long configuredMs = rateLimitCooldown.toMillis();
        long headerMs = 0L;
        Optional<String> retryAfter = response.headers().firstValue("Retry-After");
        if (retryAfter.isPresent()) {
            headerMs = parseRetryAfterMillis(retryAfter.get(), Instant.now());
            if (log.isDebugEnabled()) {
                log.debug("RAG 重排解析 Retry-After: raw={}, parsedMs={}", retryAfter.get(), headerMs);
            }
        }
        return Math.max(configuredMs, headerMs);
    }

    /**
     * 解析 Retry-After 值为毫秒：支持秒数（如 "20"）和 HTTP-date（RFC 1123，如
     * "Wed, 21 Oct 2015 07:28:00 GMT"）。无效值/过去时间返回 0；未来时间超过 10 分钟时截断到 10 分钟。
     * 抽成静态方法便于单元测试，不依赖 HTTP 响应对象。
     */
    static long parseRetryAfterMillis(String rawValue, Instant now) {
        if (rawValue == null || rawValue.isBlank()) {
            return 0L;
        }
        String value = rawValue.trim();
        long millis = 0L;
        try {
            long seconds = Long.parseLong(value);
            if (seconds > 0) {
                millis = seconds * 1000L;
            }
        } catch (NumberFormatException ignored) {
            // 不是秒数，继续尝试 HTTP-date
        }
        if (millis <= 0L) {
            try {
                ZonedDateTime target = ZonedDateTime.parse(value, DateTimeFormatter.RFC_1123_DATE_TIME);
                long delta = target.toInstant().toEpochMilli() - now.toEpochMilli();
                if (delta > 0L) {
                    millis = delta;
                }
            } catch (DateTimeParseException ignored) {
                // 非法值按 0 处理，使用本地配置冷却时间
            }
        }
        long maxMillis = 10 * 60 * 1000L;
        if (millis > maxMillis) {
            log.debug("RAG 重排 Retry-After 超过上限，截断为 10 分钟: raw={}, parsedMs={}", value, millis);
            millis = maxMillis;
        }
        return millis;
    }

    /**
     * 读取剩余冷却时间：优先取 Redis 共享 TTL（跨实例生效），同时参考本实例单调时钟兜底值，取较大者；
     * Redis 异常时降级为本地冷却（告警节流，避免 Redis 故障时刷屏），不影响重排主流程。
     */
    private long rateLimitCooldownRemainingMs() {
        long localRemaining = localRateLimitCooldownRemainingMs();
        long redisRemaining = redisRateLimitCooldownRemainingMs();
        return Math.max(localRemaining, redisRemaining);
    }

    private long localRateLimitCooldownRemainingMs() {
        long untilNanos = rateLimitedUntilNanos.get();
        long nowNanos = System.nanoTime();
        if (untilNanos == 0L || untilNanos <= nowNanos) {
            return 0L;
        }
        return (untilNanos - nowNanos) / 1_000_000L;
    }

    private long redisRateLimitCooldownRemainingMs() {
        if (stringRedisTemplate == null) {
            return 0L;
        }
        try {
            Long ttlMs = stringRedisTemplate.getExpire(COOLDOWN_KEY, TimeUnit.MILLISECONDS);
            return ttlMs != null && ttlMs > 0 ? ttlMs : 0L;
        } catch (RuntimeException e) {
            warnRedisCooldownFailure("读取", e);
            return 0L;
        }
    }

    /**
     * 写入 429 冷却窗口：本地单调时钟 + Redis 共享 key（TTL=冷却时长）双写。
     * 本实例立即生效；其他实例通过 Redis key 是否存在判断是否仍在冷却期内。
     */
    private void startRateLimitCooldown(long cooldownMs) {
        if (cooldownMs <= 0) {
            return;
        }
        rateLimitedUntilNanos.set(System.nanoTime() + cooldownMs * 1_000_000L);
        if (stringRedisTemplate == null) {
            log.warn("RAG 重排限流冷却仅写入本地（未配置 Redis）: cooldownMs={}", cooldownMs);
            return;
        }
        try {
            stringRedisTemplate.opsForValue().set(COOLDOWN_KEY, "1", Duration.ofMillis(cooldownMs));
            log.warn("RAG 重排限流冷却已写入 Redis 共享窗口: key={}, cooldownMs={}", COOLDOWN_KEY, cooldownMs);
        } catch (RuntimeException e) {
            warnRedisCooldownFailure("写入", e);
        }
    }

    /** Redis 冷却读写异常告警节流：30 秒最多一条 WARN，避免 Redis 不可用时每次重排都刷日志。 */
    private void warnRedisCooldownFailure(String action, RuntimeException e) {
        long now = System.nanoTime();
        long last = lastRedisWarnNanos.get();
        if (now - last >= 30_000_000_000L && lastRedisWarnNanos.compareAndSet(last, now)) {
            log.warn("RAG 重排 Redis 冷却{}失败，降级为本地冷却: key={}, 异常类型={}, 异常信息={}",
                    action, COOLDOWN_KEY, e.getClass().getSimpleName(), e.getMessage());
        }
    }

    /**
     * 重试退避：base * attempt 并加入 ±20% 随机抖动，避免多个请求在 5xx 故障恢复瞬间同时重试形成惊群。
     */
    private void sleepBackoff(int attempt) {
        long baseMs = retryBackoff.toMillis() * Math.max(1, attempt);
        if (baseMs <= 0) {
            return;
        }
        long delayMs = Math.max(1L, Math.round(baseMs * ThreadLocalRandom.current().nextDouble(0.8, 1.2)));
        if (log.isDebugEnabled()) {
            log.debug("RAG 重排重试退避等待: attempt={}, baseMs={}, actualDelayMs={}", attempt, baseMs, delayMs);
        }
        try {
            Thread.sleep(delayMs);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("重排重试等待被中断", e);
        }
    }

    /**
     * 重排回退：按向量召回分（归一化余弦 score）应用 fallback-min-score 过滤后再截断 topK。
     *
     * <p>重排成功时用 rerankScore 阈值过滤；失败/限流冷却回退时没有 rerankScore，
     * 若配置了 fallback-min-score（>0）则按向量分过滤，避免低质片段仍进入上下文。
     * 默认 0 不过滤，保持与检索阶段传入的 minScore 一致。
     */
    private RerankResult fallback(List<RagService.SearchHit> candidates, int topK) {
        List<RagService.SearchHit> filtered = candidates;
        if (fallbackMinScore > 0.0) {
            filtered = new ArrayList<>(candidates.size());
            for (RagService.SearchHit hit : candidates) {
                if (hit.score() >= fallbackMinScore) {
                    filtered.add(hit);
                }
            }
            log.info("RAG 重排回退向量分过滤: fallbackMinScore={}, 回退前候选数={}, 回退后候选数={}, 截断TopK={}",
                    fallbackMinScore, candidates.size(), filtered.size(), topK);
        }
        return new RerankResult(limit(filtered, topK), false, true);
    }

    private List<RagService.SearchHit> limit(List<RagService.SearchHit> hits, int topK) {
        int end = Math.min(hits.size(), topK);
        return List.copyOf(hits.subList(0, end));
    }

    /** 候选片段 + 重排分数 + 原始候选序号，仅内部排序和日志使用。 */
    private record ScoredHit(int originalIndex, RagService.SearchHit hit, double rerankScore) {
    }

    /**
     * 构造传给重排服务的候选文本：在正文前补充 docKey / version / chunkIndex / headingPath。
     *
     * <p>重排模型原来只看到正文，跨文档同主题问题（如通用技术问题被其他文档的相似片段抢排名）
     * 无法判断片段归属；元数据前缀让 cross-encoder 能利用文档与章节信息判断相关性，同时保留正文完整内容。
     */
    private String buildRerankPassage(RagService.SearchHit hit) {
        String headingPath = hit.headingPath() == null || hit.headingPath().isBlank()
                ? "" : ", headingPath=" + hit.headingPath();
        return String.format("[docKey=%s, version=%d, chunkIndex=%d%s]\n%s",
                hit.docKey(), hit.version(), hit.chunkIndex(), headingPath,
                hit.text() == null ? "" : hit.text());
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
