package com.chat.service.service;

import com.alibaba.cloud.ai.graph.CompileConfig;
import com.alibaba.cloud.ai.graph.CompiledGraph;
import com.alibaba.cloud.ai.graph.KeyStrategy;
import com.alibaba.cloud.ai.graph.KeyStrategyFactory;
import com.alibaba.cloud.ai.graph.OverAllState;
import com.alibaba.cloud.ai.graph.StateGraph;
import com.alibaba.cloud.ai.graph.action.AsyncEdgeAction;
import com.alibaba.cloud.ai.graph.action.AsyncNodeAction;
import com.alibaba.cloud.ai.graph.exception.GraphStateException;
import com.chat.common.exception.BusinessException;
import com.fasterxml.jackson.databind.ObjectMapper;
import dev.langchain4j.data.message.ChatMessage;
import dev.langchain4j.data.message.SystemMessage;
import dev.langchain4j.data.message.UserMessage;
import dev.langchain4j.model.chat.ChatModel;
import dev.langchain4j.model.chat.response.ChatResponse;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Service;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicLong;

/**
 * 基于 Spring AI Alibaba Graph 的 RAG 知识库问答服务。
 *
 * <p>这是 RAG 知识库问答的统一实现（/api/rag/ask 与 /api/rag/ask/graph 都走本服务），
 * 把 RAG 问答流程显式拆成节点，并支持答案缓存、阶段耗时汇总和引用校验：
 * <pre>
 * START
 *   -> rewrite（第1步：RagQueryRewriter 规则清洗 + 可选大模型查询改写）
 *   -> retrieve（第2步：RagService.searchWithRewrittenQuery：问题向量化 + pgvector 余弦检索 + ACTIVE 版本过滤）
 *   -> rerank（第3步：bge-reranker-v2-m3 对向量召回候选精排，失败回退向量排序）
 *   -> build_context（第4步：拼接知识库上下文并裁剪来源）
 *   -> generate（第5步：拼提示词并调用大模型）
 *   -> END
 * 向量无召回、重排后无可用片段或上下文预算为空时走 refuse 节点，返回固定拒答文案，不调用大模型。
 * </pre>
 *
 * <p>注意：
 * <ul>
 *   <li>Graph 只负责流程编排，模型调用仍使用现有的 LangChain4j {@link ChatModel}；</li>
 *   <li>查询改写只影响 retrieve 使用的 retrievalQuery，generate 仍使用用户原始问题；</li>
 *   <li>当前不启用 checkpoint，单次请求无状态，不读写 Redis 会话记忆，也不写 MySQL 聊天记录；</li>
 *   <li>节点和路由的日志使用中文，便于和现有 RAG 检索日志串联排查。</li>
 * </ul>
 */
@Service
public class RagGraphAskService {

    private static final Logger log = LoggerFactory.getLogger(RagGraphAskService.class);

    // 状态 key：统一集中定义，避免节点之间用魔法字符串
    private static final String KEY_QUERY = "query";
    private static final String KEY_DOC_KEY = "docKey";
    private static final String KEY_MAX_RESULTS = "maxResults";
    private static final String KEY_MIN_SCORE = "minScore";
    // retrieve 节点写入的向量候选片段（尚未重排）；rerank 节点读取它做精排
    private static final String KEY_CANDIDATE_HITS = "candidateHits";
    // rerank 节点写入的最终片段（重排成功或回退后的结果）；build_context 读取它拼上下文
    private static final String KEY_HITS = "hits";
    private static final String KEY_RETRIEVAL_QUERY = "retrievalQuery";
    private static final String KEY_REWRITE_STRATEGY = "rewriteStrategy";
    private static final String KEY_REWRITE_FALLBACK = "rewriteFallback";
    private static final String KEY_CONTEXT_TEXT = "contextText";
    private static final String KEY_INCLUDED_HITS = "includedHits";
    private static final String KEY_ANSWER = "answer";
    // 各节点写入的阶段耗时（毫秒），ask 结束时汇总成一条结构化日志
    private static final String KEY_TIMING_REWRITE_MS = "timingRewriteMs";
    private static final String KEY_TIMING_RETRIEVE_MS = "timingRetrieveMs";
    private static final String KEY_TIMING_RERANK_MS = "timingRerankMs";
    private static final String KEY_TIMING_BUILD_CONTEXT_MS = "timingBuildContextMs";
    private static final String KEY_TIMING_GENERATE_MS = "timingGenerateMs";

    // 节点名称
    private static final String NODE_REWRITE = "rewrite";
    private static final String NODE_RETRIEVE = "retrieve";
    private static final String NODE_RERANK = "rerank";
    private static final String NODE_BUILD_CONTEXT = "build_context";
    private static final String NODE_GENERATE = "generate";
    private static final String NODE_REFUSE = "refuse";

    // 路由分支名称
    private static final String ROUTE_RERANK = "rerank";
    private static final String ROUTE_BUILD_CONTEXT = "build_context";
    private static final String ROUTE_GENERATE = "generate";
    private static final String ROUTE_REFUSE = "refuse";

    private final RagService ragService;
    private final RagAnswerService ragAnswerService;
    private final RagQueryRewriter ragQueryRewriter;
    private final ChatModel chatModel;
    private final RagRerankService ragRerankService;
    /** 向量召回阈值：-1 表示沿用请求 minScore；可单独调低以扩大重排候选池 */
    private final double candidateMinScore;
    /** 全局检索时每个 docKey 最多保留的候选片段数；0 表示不限制 */
    private final int maxCandidatesPerDoc;
    /** 检索级拒答门槛：0 表示关闭；重排成功比较 rerankScore，重排回退比较向量 score */
    private final double refuseMinScore;
    /** 相邻切片扩展窗口：0 关闭；1 表示前后各补 1 个切片 */
    private final int neighborWindow;
    /** 只对排序最靠前的多少个片段做相邻扩展 */
    private final int neighborMaxAnchors;
    /** 相邻扩展后的总片段数上限（含原片段） */
    private final int neighborMaxHits;
    /** 答案 Redis 缓存（默认关闭；开启后 key 包含 ACTIVE 版本指纹和全部检索/重排/上下文配置指纹） */
    private final StringRedisTemplate stringRedisTemplate;
    private final ObjectMapper objectMapper;
    private final boolean answerCacheEnabled;
    private final Duration answerCacheTtl;
    private final String answerCacheKeyPrefix;
    /** 答案缓存 Redis 异常告警节流：30 秒最多一条 WARN */
    private final AtomicLong lastCacheWarnNanos = new AtomicLong(0L);
    private final CompiledGraph graph;

    public RagGraphAskService(RagService ragService,
                              RagAnswerService ragAnswerService,
                              RagQueryRewriter ragQueryRewriter,
                              ChatModel chatModel,
                              RagRerankService ragRerankService,
                              @Value("${chat.rag.retrieval.candidate-min-score:-1}") double candidateMinScore,
                              @Value("${chat.rag.retrieval.max-candidates-per-doc:0}") int maxCandidatesPerDoc,
                              @Value("${chat.rag.retrieval.refuse-min-score:0.0}") double refuseMinScore,
                              @Value("${chat.rag.retrieval.neighbor-window:0}") int neighborWindow,
                              @Value("${chat.rag.retrieval.neighbor-max-anchors:2}") int neighborMaxAnchors,
                              @Value("${chat.rag.retrieval.neighbor-max-hits:10}") int neighborMaxHits,
                              @Value("${chat.rag.answer.cache.enabled:false}") boolean answerCacheEnabled,
                              @Value("${chat.rag.answer.cache.ttl:10m}") Duration answerCacheTtl,
                              @Value("${chat.rag.answer.cache.key-prefix:langchain4j:rag:answer:v1:}") String answerCacheKeyPrefix,
                              StringRedisTemplate stringRedisTemplate,
                              ObjectMapper objectMapper) {
        if (candidateMinScore != -1.0
                && (Double.isNaN(candidateMinScore) || candidateMinScore < 0.0 || candidateMinScore > 1.0)) {
            throw new IllegalArgumentException("chat.rag.retrieval.candidate-min-score 必须在 0 到 1 之间，或 -1 表示沿用请求 minScore");
        }
        if (maxCandidatesPerDoc < 0) {
            throw new IllegalArgumentException("chat.rag.retrieval.max-candidates-per-doc 不能为负数");
        }
        if (Double.isNaN(refuseMinScore) || refuseMinScore < 0.0 || refuseMinScore > 1.0) {
            throw new IllegalArgumentException("chat.rag.retrieval.refuse-min-score 必须在 0 到 1 之间，0 表示关闭");
        }
        if (neighborWindow < 0 || neighborWindow > 5) {
            throw new IllegalArgumentException("chat.rag.retrieval.neighbor-window 必须在 0 到 5 之间");
        }
        if (neighborMaxAnchors < 1 || neighborMaxAnchors > 10) {
            throw new IllegalArgumentException("chat.rag.retrieval.neighbor-max-anchors 必须在 1 到 10 之间");
        }
        if (neighborMaxHits < 1 || neighborMaxHits > 50) {
            throw new IllegalArgumentException("chat.rag.retrieval.neighbor-max-hits 必须在 1 到 50 之间");
        }
        if (answerCacheTtl == null || answerCacheTtl.isZero() || answerCacheTtl.isNegative()) {
            throw new IllegalArgumentException("chat.rag.answer.cache.ttl 必须大于 0");
        }
        if (answerCacheKeyPrefix == null || answerCacheKeyPrefix.isBlank()) {
            throw new IllegalArgumentException("chat.rag.answer.cache.key-prefix 不能为空");
        }
        this.ragService = ragService;
        this.ragAnswerService = ragAnswerService;
        this.ragQueryRewriter = ragQueryRewriter;
        this.chatModel = chatModel;
        this.ragRerankService = ragRerankService;
        this.candidateMinScore = candidateMinScore;
        this.maxCandidatesPerDoc = maxCandidatesPerDoc;
        this.refuseMinScore = refuseMinScore;
        this.neighborWindow = neighborWindow;
        this.neighborMaxAnchors = neighborMaxAnchors;
        this.neighborMaxHits = neighborMaxHits;
        this.stringRedisTemplate = stringRedisTemplate;
        this.objectMapper = objectMapper;
        this.answerCacheEnabled = answerCacheEnabled && stringRedisTemplate != null;
        this.answerCacheTtl = answerCacheTtl;
        this.answerCacheKeyPrefix = answerCacheKeyPrefix;
        this.graph = buildGraph();
        log.info("RAG Graph 问答配置初始化: candidateMinScore={}, maxCandidatesPerDoc={}, refuseMinScore={}, neighborWindow={}, neighborMaxAnchors={}, neighborMaxHits={}, answerCacheEnabled={}, answerCacheTtl={}",
                candidateMinScore, maxCandidatesPerDoc, refuseMinScore, neighborWindow,
                neighborMaxAnchors, neighborMaxHits, this.answerCacheEnabled, answerCacheTtl);
    }

    /**
     * 编译 RAG Graph。只在启动时执行一次，后续请求复用同一个 CompiledGraph。
     *
     * <p>检索为空直接拒答；重排/拒答 gate/上下文预算为空也拒答；有片段时才调用大模型。
     */
    private CompiledGraph buildGraph() {
        try {
            // 所有 key 使用 REPLACE 策略：节点返回的新值直接覆盖旧值，不做列表追加
            KeyStrategyFactory keyStrategyFactory = KeyStrategy.builder()
                    .defaultStrategy(KeyStrategy.REPLACE)
                    .build();

            StateGraph stateGraph = new StateGraph("rag-ask-graph", keyStrategyFactory);

            // 节点只做业务动作，流程走向由下面的边和条件边决定
            // 第 1 步：rewrite 节点 —— 调用 RagQueryRewriter 做规则清洗 + 可选大模型查询改写
            stateGraph.addNode(NODE_REWRITE, AsyncNodeAction.node_async(this::rewriteNode));
            // 第 2 步：retrieve 节点 —— 问题向量化 + pgvector 余弦相似度检索 + ACTIVE 版本过滤
            stateGraph.addNode(NODE_RETRIEVE, AsyncNodeAction.node_async(this::retrieveNode));
            // 第 3 步：rerank 节点 —— bge-reranker-v2-m3 对向量候选片段精排，失败回退向量排序
            stateGraph.addNode(NODE_RERANK, AsyncNodeAction.node_async(this::rerankNode));
            // 第 4 步：build_context 节点 —— 拼接知识库上下文并裁剪来源
            stateGraph.addNode(NODE_BUILD_CONTEXT, AsyncNodeAction.node_async(this::buildContextNode));
            // 第 5 步：generate 节点 —— 拼提示词并调用大模型
            stateGraph.addNode(NODE_GENERATE, AsyncNodeAction.node_async(this::generateNode));
            // 拒答节点 —— 无召回片段或上下文为空时直接返回固定文案
            stateGraph.addNode(NODE_REFUSE, AsyncNodeAction.node_async(this::refuseNode));

            // START -> rewrite -> retrieve
            stateGraph.addEdge(StateGraph.START, NODE_REWRITE);
            stateGraph.addEdge(NODE_REWRITE, NODE_RETRIEVE);

            // retrieve 后根据是否有向量候选片段决定走重排还是直接拒答
            stateGraph.addConditionalEdges(
                    NODE_RETRIEVE,
                    AsyncEdgeAction.edge_async(this::routeAfterRetrieve),
                    Map.of(
                            ROUTE_RERANK, NODE_RERANK,
                            ROUTE_REFUSE, NODE_REFUSE));

            // rerank 后根据精排结果是否有片段决定走上下文拼接还是拒答
            stateGraph.addConditionalEdges(
                    NODE_RERANK,
                    AsyncEdgeAction.edge_async(this::routeAfterRerank),
                    Map.of(
                            ROUTE_BUILD_CONTEXT, NODE_BUILD_CONTEXT,
                            ROUTE_REFUSE, NODE_REFUSE));

            // build_context 后根据实际放入上下文的片段数量决定生成还是拒答
            stateGraph.addConditionalEdges(
                    NODE_BUILD_CONTEXT,
                    AsyncEdgeAction.edge_async(this::routeAfterBuildContext),
                    Map.of(
                            ROUTE_GENERATE, NODE_GENERATE,
                            ROUTE_REFUSE, NODE_REFUSE));

            stateGraph.addEdge(NODE_GENERATE, StateGraph.END);
            stateGraph.addEdge(NODE_REFUSE, StateGraph.END);

            // 当前没有循环重试，recursionLimit 留出余量即可
            CompiledGraph compiledGraph = stateGraph.compile(
                    CompileConfig.builder().recursionLimit(20).build());
            log.info("RAG Graph 初始化完成: 节点={}, 入口={}, 出口={}",
                    List.of(NODE_REWRITE, NODE_RETRIEVE, NODE_RERANK, NODE_BUILD_CONTEXT, NODE_GENERATE, NODE_REFUSE),
                    StateGraph.START, StateGraph.END);
            return compiledGraph;
        } catch (GraphStateException e) {
            throw new IllegalStateException("RAG Graph 初始化失败", e);
        }
    }

    /**
     * 执行一次 Graph 问答。
     *
     * @param query      用户原始问题（回答阶段仍使用原始问题，不使用检索改写后的查询）
     * @param docKey     可选，只检索该文档的 ACTIVE 版本
     * @param maxResults 召回片段数量，范围由 RagService 校验
     * @param minScore   召回阈值（归一化余弦分数，0~1）
     * @return 与 {@link RagAnswerService#ask} 相同结构的答案和来源片段
     */
    public RagAnswerService.AskResult ask(String query, String docKey, int maxResults, double minScore) {
        long startNanos = System.nanoTime();
        log.info("RAG Graph 问答开始: docKey={}, queryChars={}, maxResults={}, minScore={}, answerCache={}",
                docKey, query == null ? 0 : query.length(), maxResults, minScore, answerCacheEnabled);

        // 答案缓存只在开启时生效；key 包含 ACTIVE 版本指纹和检索/重排/上下文配置指纹，文档更新或配置变化自然失效
        String cacheKey = buildAnswerCacheKey(query, docKey, maxResults, minScore);
        if (cacheKey != null) {
            RagAnswerService.AskResult cached = readAnswerCache(cacheKey, docKey);
            if (cached != null) {
                long totalMs = (System.nanoTime() - startNanos) / 1_000_000;
                log.info("RAG Graph 问答完成: docKey={}, sources={}, answerChars={}, totalCostMs={}, cacheHit=true",
                        docKey, cached.sources().size(), cached.answer() == null ? 0 : cached.answer().length(), totalMs);
                log.info("RAG Graph 阶段耗时汇总: docKey={}, cacheHit=true, queryChars={}, answerChars={}, sources={}, rewriteMs=0, retrieveMs=0, rerankMs=0, buildContextMs=0, generateMs=0, totalMs={}",
                        docKey, query == null ? 0 : query.length(),
                        cached.answer() == null ? 0 : cached.answer().length(), cached.sources().size(), totalMs);
                return cached;
            }
        }

        Map<String, Object> input = new HashMap<>();
        input.put(KEY_QUERY, query);
        // 使用空字符串代替 null，避免 Graph 状态序列化对 null 的处理差异；节点内会归一化为 null
        input.put(KEY_DOC_KEY, docKey == null ? "" : docKey);
        input.put(KEY_MAX_RESULTS, maxResults);
        input.put(KEY_MIN_SCORE, minScore);

        try {
            Optional<OverAllState> result = graph.invoke(input);
            OverAllState state = result.orElseThrow(
                    () -> new BusinessException(500, "知识库问答失败: Graph 未返回状态"));

            String answer = state.value(KEY_ANSWER, String.class).orElse(null);
            List<RagService.SearchHit> sources = getHits(state, KEY_INCLUDED_HITS);
            if (answer == null || answer.isBlank()) {
                log.error("RAG Graph 问答结束但答案为空: docKey={}, sources={}", docKey, sources.size());
                throw new BusinessException(500, "知识库问答失败: Graph 未生成答案");
            }

            long rewriteMs = readTimingMs(state, KEY_TIMING_REWRITE_MS);
            long retrieveMs = readTimingMs(state, KEY_TIMING_RETRIEVE_MS);
            long rerankMs = readTimingMs(state, KEY_TIMING_RERANK_MS);
            long buildContextMs = readTimingMs(state, KEY_TIMING_BUILD_CONTEXT_MS);
            long generateMs = readTimingMs(state, KEY_TIMING_GENERATE_MS);
            long totalMs = (System.nanoTime() - startNanos) / 1_000_000;

            log.info("RAG Graph 问答完成: docKey={}, sources={}, answerChars={}, totalCostMs={}, cacheHit=false",
                    docKey, sources.size(), answer.length(), totalMs);
            log.info("RAG Graph 阶段耗时汇总: docKey={}, cacheHit=false, queryChars={}, answerChars={}, sources={}, rewriteMs={}, retrieveMs={}, rerankMs={}, buildContextMs={}, generateMs={}, totalMs={}",
                    docKey, query == null ? 0 : query.length(), answer.length(), sources.size(),
                    rewriteMs, retrieveMs, rerankMs, buildContextMs, generateMs, totalMs);

            RagAnswerService.AskResult askResult = new RagAnswerService.AskResult(answer, List.copyOf(sources));
            if (cacheKey != null) {
                writeAnswerCache(cacheKey, askResult, docKey);
            }
            return askResult;
        } catch (Exception e) {
            // 节点内部可能抛出 BusinessException（参数错误/模型调用失败等），Graph 可能包装一层异常；
            // 这里沿 cause 链找回原始 BusinessException，保持和现有 /api/rag/ask 一致的状态码和错误文案。
            BusinessException businessException = findBusinessException(e);
            if (businessException != null) {
                throw businessException;
            }
            log.error("RAG Graph 执行失败: docKey={}, queryChars={}",
                    docKey, query == null ? 0 : query.length(), e);
            throw new BusinessException(500, "知识库问答失败: Graph 执行失败", e);
        }
    }

    /**
     * 第 1 步 rewrite 节点：把用户原始问题改写成更适合向量检索的查询。
     *
     * <p>具体代码入口在 {@link RagQueryRewriter#rewrite(String, String)}：
     * <ol>
     *   <li>规则清洗：NFKC、空白折叠、去首尾标点；</li>
     *   <li>可选大模型改写：口语化长问题改写成简洁检索查询；</li>
     *   <li>失败/超长/为空自动回退原始问题。</li>
     * </ol>
     * 改写结果只用于下一步向量检索，最终回答仍使用原始问题。
     */
    private Map<String, Object> rewriteNode(OverAllState state) {
        String query = state.value(KEY_QUERY, String.class).orElse(null);
        String docKey = normalizeDocKey(state.value(KEY_DOC_KEY, String.class).orElse(null));

        long startNanos = System.nanoTime();
        log.info("RAG Graph 第1步-查询改写开始: docKey={}, 原始问题长度={}",
                docKey, query == null ? 0 : query.length());
        RagQueryRewriter.RewriteResult rewriteResult = ragQueryRewriter.rewrite(query, docKey);
        String retrievalQuery = rewriteResult.effectiveQuery();
        log.info("RAG Graph 第1步-查询改写完成: docKey={}, 原始问题长度={}, 检索查询长度={}, 策略={}, 是否回退={}",
                docKey, query == null ? 0 : query.length(), retrievalQuery.length(),
                rewriteResult.strategyLabel(), rewriteResult.fallback());

        Map<String, Object> updates = new HashMap<>();
        updates.put(KEY_RETRIEVAL_QUERY, retrievalQuery);
        updates.put(KEY_REWRITE_STRATEGY, rewriteResult.strategyLabel());
        updates.put(KEY_REWRITE_FALLBACK, rewriteResult.fallback());
        updates.put(KEY_TIMING_REWRITE_MS, (System.nanoTime() - startNanos) / 1_000_000);
        return updates;
    }

    /**
     * 第 2 步 retrieve 节点：问题向量化 + pgvector 余弦相似度检索。
     *
     * <p>这里调用 {@link RagService#searchWithRewrittenQuery(String, String, int, double, String)}，
     * 不再重复查询改写；真正的向量化和余弦检索代码在 RagService.executeSearch 中。
     * 开启混合检索（{@code chat.rag.retrieval.hybrid.enabled=true}）时，会在向量化前并行提交关键词 SQL 召回，
     * 关键词从「原始问题 + 改写后检索查询」并集提取，融合结果再进入下一步重排：
     * <pre>
     * embeddingModel.embed(retrievalQuery)              // 问题转成 1024 维向量
     * embeddingStore.search(EmbeddingSearchRequest)      // pgvector 余弦距离 <=> 检索
     * buildActiveVersionFilter(activeDocuments)          // 只查当前 ACTIVE 版本
     * </pre>
     *
     * <p>召回数量：
     * <ul>
     *   <li>重排启用时，先召回 {@code chat.rag.rerank.candidate-top-k} 个候选（默认 20），
     *       交给下一步 rerank 精排后再取 maxResults；</li>
     *   <li>重排未启用时，直接按请求的 maxResults 召回。</li>
     * </ul>
     * 日志里会看到：
     * <ul>
     *   <li>RAG Graph 第2步-向量检索开始</li>
     *   <li>RAG 检索问题向量化完成</li>
     *   <li>RAG 检索完成（命中数、最高分、耗时）</li>
     *   <li>RAG Graph 第2步-向量检索完成</li>
     * </ul>
     */
    private Map<String, Object> retrieveNode(OverAllState state) {
        String query = state.value(KEY_QUERY, String.class).orElse(null);
        String docKey = normalizeDocKey(state.value(KEY_DOC_KEY, String.class).orElse(null));
        String retrievalQuery = state.value(KEY_RETRIEVAL_QUERY, String.class).orElse(null);
        int finalMaxResults = state.value(KEY_MAX_RESULTS, Integer.class).orElse(5);
        double requestMinScore = state.value(KEY_MIN_SCORE, Double.class).orElse(0.5);
        // 召回阈值和重排阈值解耦：candidate-min-score >= 0 时专门控制向量召回；-1 时沿用请求 minScore
        double recallMinScore = candidateMinScore >= 0.0 ? candidateMinScore : requestMinScore;

        // 重排启用时多召回一些候选（默认 20），否则只召回最终需要的数量；
        // Math.max 保证候选数不少于最终需要的 maxResults。
        int candidateTopK = ragRerankService.isActive()
                ? Math.max(finalMaxResults, ragRerankService.candidateTopK())
                : finalMaxResults;

        long startNanos = System.nanoTime();
        log.info("RAG Graph 第2步-向量检索开始: docKey={}, 检索查询长度={}, 最终TopK={}, 向量召回候选数={}, 请求minScore={}, 实际召回minScore={}, 重排启用={}",
                docKey, retrievalQuery == null ? 0 : retrievalQuery.length(),
                finalMaxResults, candidateTopK, requestMinScore, recallMinScore, ragRerankService.isActive());

        // 这里不调用 ragService.search(...)，因为那会再次执行查询改写；
        // 使用 searchWithRewrittenQuery 直接复用 rewrite 节点产出的 retrievalQuery。
        List<RagService.SearchHit> hits = ragService.searchWithRewrittenQuery(
                query, retrievalQuery, candidateTopK, recallMinScore, docKey);
        int rawHitCount = hits.size();
        // 不同 docKey 可能包含完全相同的切片（如重名/测试文档），先去重再重排，避免重复片段占用候选和上下文名额
        List<RagService.SearchHit> uniqueHits = dedupeHitsByChunkHash(hits, docKey);
        // 全局检索时可按文档限制候选占比，避免单篇文档/测试文档占满重排候选池
        List<RagService.SearchHit> diversifiedHits = applyCandidateDiversity(uniqueHits, docKey);
        double topScore = diversifiedHits.stream()
                .mapToDouble(RagService.SearchHit::score)
                .max()
                .orElse(0.0);
        log.info("RAG Graph 第2步-向量检索完成: docKey={}, 候选数={}, 去重前候选数={}, 最高向量分={}",
                docKey, diversifiedHits.size(), rawHitCount, topScore);

        Map<String, Object> updates = new HashMap<>();
        // 先存到 candidateHits，供 rerank 节点读取；最终片段由 rerank 节点写入 KEY_HITS
        updates.put(KEY_CANDIDATE_HITS, diversifiedHits);
        updates.put(KEY_TIMING_RETRIEVE_MS, (System.nanoTime() - startNanos) / 1_000_000);
        return updates;
    }

    /**
     * 全局检索的候选多样性控制：docKey 为空且配置了 max-candidates-per-doc > 0 时，
     * 按当前顺序保留每个 docKey 的前 N 个候选，避免测试文档或单篇长文档占满重排候选池。
     * 限定 docKey 检索时不做裁剪，因为所有候选本来就来自同一篇文档。
     */
    private List<RagService.SearchHit> applyCandidateDiversity(List<RagService.SearchHit> hits, String docKey) {
        if (hits.size() <= 1 || maxCandidatesPerDoc <= 0 || docKey != null) {
            return hits;
        }
        Map<String, Integer> keptPerDoc = new HashMap<>();
        List<RagService.SearchHit> kept = new ArrayList<>(hits.size());
        for (RagService.SearchHit hit : hits) {
            String key = hit.docKey() == null ? "" : hit.docKey();
            int count = keptPerDoc.getOrDefault(key, 0);
            if (count >= maxCandidatesPerDoc) {
                continue;
            }
            keptPerDoc.put(key, count + 1);
            kept.add(hit);
        }
        if (kept.size() == hits.size()) {
            return hits;
        }
        log.info("RAG Graph 第2步-文档多样性裁剪: docKey=null, 每文档上限={}, 裁剪前={}, 裁剪后={}, 移除={}",
                maxCandidatesPerDoc, hits.size(), kept.size(), hits.size() - kept.size());
        return kept;
    }

    /**
     * 按 chunkHash 对候选片段去重，保留首次出现（向量分最高）的片段。
     * 如果 chunkHash 缺失，则退化为 docKey + version + chunkIndex 作为唯一键。
     * 去重只影响候选用量，不修改切片文本和分数。
     */
    private List<RagService.SearchHit> dedupeHitsByChunkHash(List<RagService.SearchHit> hits, String docKey) {
        if (hits == null || hits.size() <= 1) {
            return hits == null ? List.of() : hits;
        }
        LinkedHashMap<String, RagService.SearchHit> uniqueByKey = new LinkedHashMap<>();
        for (RagService.SearchHit hit : hits) {
            String chunkHash = hit.chunkHash();
            String key = (chunkHash != null && !chunkHash.isBlank())
                    ? "hash:" + chunkHash
                    : "id:" + hit.docKey() + ":" + hit.version() + ":" + hit.chunkIndex();
            uniqueByKey.putIfAbsent(key, hit);
        }
        if (uniqueByKey.size() == hits.size()) {
            return hits;
        }
        log.info("RAG Graph 第2步-向量候选去重: docKey={}, 去重前={}, 去重后={}, 移除重复={}",
                docKey, hits.size(), uniqueByKey.size(), hits.size() - uniqueByKey.size());
        return new ArrayList<>(uniqueByKey.values());
    }

    /**
     * 第 3 步 rerank 节点：调用 bge-reranker-v2-m3 对向量召回候选精排。
     *
     * <p>为什么重排使用原始问题而不是 retrievalQuery：
     * retrievalQuery 只用于向量召回；重排需要判断“片段是否能回答用户原问题”，
     * 所以使用 KEY_QUERY（原始问题），避免查询改写偏差影响精排。
     *
     * <p>重排流程：
     * <ol>
     *   <li>读取 retrieve 节点写入的 candidateHits；</li>
     *   <li>调用 {@link RagRerankService#rerank(String, List, int)}；</li>
     *   <li>重排成功：按 rerankScore 降序取 finalMaxResults，低于 minRerankScore 的片段被过滤；</li>
     *   <li>重排关闭/失败：回退向量排序结果，保证问答流程不中断；</li>
     *   <li>检索级拒答 gate：低于 refuse-min-score 的片段丢弃，全部丢弃时走 refuse 节点；</li>
     *   <li>相邻切片扩展：开启 neighbor-window 时补充锚点相邻 chunk，缓解答案被切散；</li>
     *   <li>把最终片段写入 KEY_HITS，供 build_context 节点拼接上下文。</li>
     * </ol>
     */
    private Map<String, Object> rerankNode(OverAllState state) {
        String query = state.value(KEY_QUERY, String.class).orElse(null);
        String docKey = normalizeDocKey(state.value(KEY_DOC_KEY, String.class).orElse(null));
        List<RagService.SearchHit> candidates = getHits(state, KEY_CANDIDATE_HITS);
        int finalMaxResults = state.value(KEY_MAX_RESULTS, Integer.class).orElse(5);

        long startNanos = System.nanoTime();
        log.info("RAG Graph 第3步-重排开始: docKey={}, 向量候选数={}, 最终TopK={}, 重排启用={}, endpointConfigured={}",
                docKey, candidates.size(), finalMaxResults,
                ragRerankService.isEnabled(), ragRerankService.isActive());

        // 传入原始问题 query 做重排；重排服务内部负责超时、解析和失败回退
        RagRerankService.RerankResult rerankResult =
                ragRerankService.rerank(query, candidates, finalMaxResults);
        List<RagService.SearchHit> hits = rerankResult.hits();

        // 检索级拒答 gate：低于门槛的片段直接丢弃；全部丢弃后 routeAfterRerank 走 refuse，不调用大模型
        hits = applyRetrievalGate(hits, docKey);
        // 相邻切片扩展：补充锚点前后的相邻 chunk，缓解答案被切分到多个片段导致上下文不完整
        hits = expandNeighbors(hits, docKey, finalMaxResults);

        Double topRerankScore = hits.isEmpty() ? null : hits.get(0).rerankScore();

        log.info("RAG Graph 第3步-重排完成: docKey={}, 候选数={}, 保留数={}, 是否实际重排={}, 是否回退={}, 最高重排分={}, 拒答门槛={}, 相邻窗口={}",
                docKey, candidates.size(), hits.size(),
                rerankResult.reranked(), rerankResult.fallback(),
                topRerankScore == null ? "无" : String.format("%.4f", topRerankScore),
                refuseMinScore, neighborWindow);

        Map<String, Object> updates = new HashMap<>();
        // KEY_HITS 是最终用于上下文拼接和返回 sources 的片段
        updates.put(KEY_HITS, hits);
        updates.put(KEY_TIMING_RERANK_MS, (System.nanoTime() - startNanos) / 1_000_000);
        return updates;
    }

    /**
     * 检索级拒答 gate：按最终相关性分数过滤片段，避免无答案问题仍把低分片段展示为 sources。
     *
     * <p>重排成功时片段的 rerankScore 非空，使用 rerankScore 作为置信分；
     * 重排关闭/失败回退时没有 rerankScore，使用向量余弦 score。
     * 两套分数量纲不同，阈值需通过评测集分别在重排开/关场景下校准；refuseMinScore=0 表示关闭 gate。
     */
    private List<RagService.SearchHit> applyRetrievalGate(List<RagService.SearchHit> hits, String docKey) {
        if (hits == null || hits.isEmpty() || refuseMinScore <= 0.0) {
            return hits == null ? List.of() : hits;
        }
        List<RagService.SearchHit> kept = new ArrayList<>(hits.size());
        double topConfidence = 0.0;
        for (RagService.SearchHit hit : hits) {
            double confidence = hit.rerankScore() != null ? hit.rerankScore() : hit.score();
            topConfidence = Math.max(topConfidence, confidence);
            if (confidence >= refuseMinScore) {
                kept.add(hit);
            }
        }
        log.info("RAG Graph 检索级拒答 gate: docKey={}, 门槛={}, 输入片段数={}, 保留片段数={}, 最高置信分={}, 是否拒答={}",
                docKey, refuseMinScore, hits.size(), kept.size(),
                String.format("%.4f", topConfidence), kept.isEmpty());
        return kept;
    }

    /**
     * 相邻切片扩展：neighbor-window=0 时直接返回原片段；开启后调用 RagService 查询同文档同版本相邻切片，
     * 扩展后的片段数上限为 max(neighbor-max-hits, 请求 maxResults)，保证原有 TopK 片段不被挤掉。
     */
    private List<RagService.SearchHit> expandNeighbors(List<RagService.SearchHit> hits, String docKey, int finalMaxResults) {
        if (neighborWindow <= 0 || hits == null || hits.isEmpty()) {
            return hits == null ? List.of() : hits;
        }
        int maxHits = Math.max(neighborMaxHits, finalMaxResults);
        log.info("RAG Graph 第3步-相邻切片扩展开始: docKey={}, window={}, maxAnchors={}, maxHits={}, 输入片段数={}",
                docKey, neighborWindow, neighborMaxAnchors, maxHits, hits.size());
        List<RagService.SearchHit> expanded =
                ragService.expandNeighborChunks(hits, neighborWindow, neighborMaxAnchors, maxHits);
        log.info("RAG Graph 第3步-相邻切片扩展完成: docKey={}, 输入片段数={}, 扩展后片段数={}, 新增={}",
                docKey, hits.size(), expanded.size(), expanded.size() - hits.size());
        return expanded;
    }

    /**
     * 第 4 步 build_context 节点：复用 RagAnswerService 的上下文拼接和长度裁剪逻辑。
     * 返回的 includedHits 只包含真正放入上下文的来源，和最终 sources 保持一致。
     */
    private Map<String, Object> buildContextNode(OverAllState state) {
        long startNanos = System.nanoTime();
        List<RagService.SearchHit> hits = getHits(state, KEY_HITS);
        log.info("RAG Graph 第4步-上下文拼接开始: 重排后片段数={}", hits.size());
        RagAnswerService.ContextResult context = ragAnswerService.buildContext(hits);

        log.info("RAG Graph 第4步-上下文拼接完成: 重排后片段数={}, 实际放入来源数={}, 上下文字符数={}",
                hits.size(), context.hits().size(), context.text().length());

        Map<String, Object> updates = new HashMap<>();
        updates.put(KEY_CONTEXT_TEXT, context.text());
        updates.put(KEY_INCLUDED_HITS, context.hits());
        updates.put(KEY_TIMING_BUILD_CONTEXT_MS, (System.nanoTime() - startNanos) / 1_000_000);
        return updates;
    }

    /**
     * 第 5 步 generate 节点：使用原始问题和知识库上下文构造提示词，调用现有 LangChain4j ChatModel。
     */
    private Map<String, Object> generateNode(OverAllState state) {
        long startNanos = System.nanoTime();
        String query = state.value(KEY_QUERY, String.class).orElse(null);
        String docKey = normalizeDocKey(state.value(KEY_DOC_KEY, String.class).orElse(null));
        String contextText = state.value(KEY_CONTEXT_TEXT, String.class).orElse("");
        List<RagService.SearchHit> includedHits = getHits(state, KEY_INCLUDED_HITS);

        log.info("RAG Graph 第5步-生成回答开始: docKey={}, 来源数={}, 上下文字符数={}",
                docKey, includedHits.size(), contextText.length());

        // 与普通版 RagAnswerService 使用同一套 Prompt 构造逻辑，避免两个接口答案口径不一致
        String userPrompt = ragAnswerService.buildUserPrompt(contextText, query);
        List<ChatMessage> messages = List.of(
                SystemMessage.from(RagAnswerService.SYSTEM_PROMPT),
                UserMessage.from(userPrompt));
        log.info("RAG Graph 第5步-提示词构造完成: 来源数={}, 上下文字符数={}, 提示词字符数={}",
                includedHits.size(), contextText.length(), userPrompt.length());

        long modelStartNanos = System.nanoTime();
        ChatResponse response;
        try {
            response = chatModel.chat(messages);
        } catch (RuntimeException e) {
            log.error("RAG Graph 大模型调用失败: 来源数={}, 提示词字符数={}",
                    includedHits.size(), userPrompt.length(), e);
            throw new BusinessException(500, "知识库问答失败: 大模型调用失败", e);
        }

        String rawAnswer = response == null || response.aiMessage() == null
                ? null : response.aiMessage().text();
        if (rawAnswer == null || rawAnswer.isBlank()) {
            log.error("RAG Graph 大模型返回为空: 来源数={}", includedHits.size());
            throw new BusinessException(500, "知识库问答失败: 大模型返回为空");
        }
        // 引用校验：移除模型编造的、不在本次上下文来源中的 [docKey#chunkIndex]/[片段N]
        String answer = ragAnswerService.validateCitations(rawAnswer, includedHits, docKey);

        log.info("RAG Graph 第5步-生成回答完成: docKey={}, 来源数={}, 答案字符数={}, 模型耗时={}ms",
                docKey, includedHits.size(), answer.length(),
                (System.nanoTime() - modelStartNanos) / 1_000_000);

        Map<String, Object> updates = new HashMap<>();
        updates.put(KEY_ANSWER, answer);
        updates.put(KEY_TIMING_GENERATE_MS, (System.nanoTime() - startNanos) / 1_000_000);
        return updates;
    }

    /**
     * refuse 节点：没有可用知识库片段时返回固定拒答文案，不调用大模型，避免无资料时编造。
     */
    private Map<String, Object> refuseNode(OverAllState state) {
        String docKey = normalizeDocKey(state.value(KEY_DOC_KEY, String.class).orElse(null));
        String query = state.value(KEY_QUERY, String.class).orElse(null);
        log.info("RAG Graph 无可用知识库片段，进入拒答节点: docKey={}, 原始问题长度={}",
                docKey, query == null ? 0 : query.length());

        Map<String, Object> updates = new HashMap<>();
        updates.put(KEY_ANSWER, RagAnswerService.NO_CONTEXT_ANSWER);
        updates.put(KEY_INCLUDED_HITS, List.of());
        return updates;
    }

    /** retrieve 之后的条件边：有向量候选就进入重排，否则直接拒答。 */
    private String routeAfterRetrieve(OverAllState state) {
        boolean hasCandidates = !getHits(state, KEY_CANDIDATE_HITS).isEmpty();
        log.info("RAG Graph 路由: retrieve -> {}", hasCandidates ? ROUTE_RERANK : ROUTE_REFUSE);
        return hasCandidates ? ROUTE_RERANK : ROUTE_REFUSE;
    }

    /** rerank 之后的条件边：重排后还有片段就拼上下文，否则拒答。 */
    private String routeAfterRerank(OverAllState state) {
        boolean hasHits = !getHits(state, KEY_HITS).isEmpty();
        log.info("RAG Graph 路由: rerank -> {}", hasHits ? ROUTE_BUILD_CONTEXT : ROUTE_REFUSE);
        return hasHits ? ROUTE_BUILD_CONTEXT : ROUTE_REFUSE;
    }

    /** build_context 之后的条件边：上下文实际包含片段才调用大模型，否则拒答。 */
    private String routeAfterBuildContext(OverAllState state) {
        boolean hasContext = !getHits(state, KEY_INCLUDED_HITS).isEmpty();
        log.info("RAG Graph 路由: build_context -> {}", hasContext ? ROUTE_GENERATE : ROUTE_REFUSE);
        return hasContext ? ROUTE_GENERATE : ROUTE_REFUSE;
    }

    /** 空字符串归一化为 null，和 RagService 对 docKey 的处理保持一致。 */
    private String normalizeDocKey(String docKey) {
        if (docKey == null) {
            return null;
        }
        String trimmed = docKey.trim();
        return trimmed.isEmpty() ? null : trimmed;
    }

    /**
     * 从 Graph 状态中读取 SearchHit 列表。
     *
     * <p>Graph 正常执行时保留原始对象；如果将来启用序列化/检查点，列表元素可能变成 Map，
     * 这里兼容两种形态，避免因为状态序列化方式变化导致来源丢失。
     */
    private List<RagService.SearchHit> getHits(OverAllState state, String key) {
        Object value = state.value(key).orElse(null);
        if (value == null) {
            return List.of();
        }
        if (!(value instanceof List<?> rawList)) {
            log.warn("RAG Graph 状态字段不是列表: key={}, type={}", key, value.getClass().getName());
            return List.of();
        }
        List<RagService.SearchHit> hits = new ArrayList<>(rawList.size());
        for (Object item : rawList) {
            RagService.SearchHit hit = toSearchHit(item);
            if (hit != null) {
                hits.add(hit);
            }
        }
        return hits;
    }

    private long readTimingMs(OverAllState state, String key) {
        Object value = state.value(key).orElse(null);
        if (value instanceof Number number) {
            return number.longValue();
        }
        return 0L;
    }

    /**
     * 答案缓存 key：query + docKey + maxResults + minScore + 检索/重排/上下文/图配置指纹 + 当前 ACTIVE 版本指纹。
     * 任一配置或文档版本变化都会生成新 key；answerCacheEnabled=false 时返回 null 表示不缓存。
     */
    private String buildAnswerCacheKey(String query, String docKey, int maxResults, double minScore) {
        if (!answerCacheEnabled) {
            return null;
        }
        String activeVersionFingerprint = ragService.activeVersionFingerprint(docKey);
        if (activeVersionFingerprint == null) {
            log.debug("RAG Graph 答案缓存跳过: 无法获取 ACTIVE 版本指纹, docKey={}", docKey);
            return null;
        }
        String raw = "q=" + (query == null ? "" : query)
                + "|doc=" + (docKey == null ? "" : docKey)
                + "|max=" + maxResults
                + "|min=" + minScore
                + "|hybrid=" + ragService.isHybridEnabled()
                + "|candidateMinScore=" + candidateMinScore
                + "|maxCandidatesPerDoc=" + maxCandidatesPerDoc
                + "|refuseMinScore=" + refuseMinScore
                + "|neighborWindow=" + neighborWindow
                + "|neighborMaxAnchors=" + neighborMaxAnchors
                + "|neighborMaxHits=" + neighborMaxHits
                + "|" + ragRerankService.configFingerprint()
                + "|" + ragAnswerService.configFingerprint()
                + "|active=" + activeVersionFingerprint;
        return answerCacheKeyPrefix + sha256Hex(raw);
    }

    private RagAnswerService.AskResult readAnswerCache(String cacheKey, String docKey) {
        try {
            String json = stringRedisTemplate.opsForValue().get(cacheKey);
            if (json == null || json.isBlank()) {
                return null;
            }
            return objectMapper.readValue(json, RagAnswerService.AskResult.class);
        } catch (RuntimeException e) {
            warnAnswerCacheFailure("读取", docKey, e);
            return null;
        } catch (Exception e) {
            warnAnswerCacheFailure("反序列化", docKey, e);
            return null;
        }
    }

    private void writeAnswerCache(String cacheKey, RagAnswerService.AskResult result, String docKey) {
        try {
            String json = objectMapper.writeValueAsString(result);
            stringRedisTemplate.opsForValue().set(cacheKey, json, answerCacheTtl);
            log.debug("RAG Graph 答案写入缓存: docKey={}, key={}, ttl={}, payloadChars={}",
                    docKey, cacheKey, answerCacheTtl, json.length());
        } catch (RuntimeException | com.fasterxml.jackson.core.JsonProcessingException e) {
            warnAnswerCacheFailure("写入", docKey, e);
        }
    }

    private void warnAnswerCacheFailure(String action, String docKey, Exception e) {
        long now = System.nanoTime();
        long last = lastCacheWarnNanos.get();
        if (now - last >= 30_000_000_000L && lastCacheWarnNanos.compareAndSet(last, now)) {
            log.warn("RAG Graph 答案缓存{}失败，降级为直接执行 Graph: docKey={}, 异常类型={}, 异常信息={}",
                    action, docKey, e.getClass().getSimpleName(), e.getMessage());
        }
    }

    private static String sha256Hex(String value) {
        try {
            MessageDigest digest = MessageDigest.getInstance("SHA-256");
            byte[] hash = digest.digest(value.getBytes(StandardCharsets.UTF_8));
            return HexFormat.of().formatHex(hash);
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("SHA-256 算法不可用", e);
        }
    }

    private RagService.SearchHit toSearchHit(Object item) {
        if (item instanceof RagService.SearchHit hit) {
            return hit;
        }
        if (item instanceof Map<?, ?> map) {
            return new RagService.SearchHit(
                    asString(map.get("docKey")),
                    asInt(map.get("version")),
                    asString(map.get("text")),
                    asDouble(map.get("score")),
                    asInt(map.get("chunkIndex")),
                    asString(map.get("chunkHash")),
                    asString(map.get("headingPath")),
                    asNullableDouble(map.get("rerankScore")),
                    asNullableDouble(map.get("keywordScore")),
                    asNullableDouble(map.get("hybridScore")),
                    asString(map.get("retrievalSource")));
        }
        log.warn("RAG Graph 状态中无法识别的来源片段类型: {}", item == null ? "null" : item.getClass().getName());
        return null;
    }

    private String asString(Object value) {
        return value == null ? null : String.valueOf(value);
    }

    private int asInt(Object value) {
        if (value instanceof Number number) {
            return number.intValue();
        }
        return value == null ? 0 : Integer.parseInt(String.valueOf(value));
    }

    private double asDouble(Object value) {
        if (value instanceof Number number) {
            return number.doubleValue();
        }
        return value == null ? 0.0 : Double.parseDouble(String.valueOf(value));
    }

    private Double asNullableDouble(Object value) {
        if (value == null) {
            return null;
        }
        if (value instanceof Number number) {
            return number.doubleValue();
        }
        return Double.parseDouble(String.valueOf(value));
    }

    private BusinessException findBusinessException(Throwable throwable) {
        Throwable current = throwable;
        while (current != null) {
            if (current instanceof BusinessException businessException) {
                return businessException;
            }
            current = current.getCause();
        }
        return null;
    }
}
