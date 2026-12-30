package com.chat.service.service;

import com.chat.common.exception.BusinessException;
import com.chat.dao.rag.entity.RagChunkEmbeddingCacheEntity;
import com.chat.dao.rag.entity.RagDocumentEntity;
import com.chat.dao.rag.entity.RagDocumentVersionEntity;
import com.chat.dao.rag.entity.RagDocumentVersionStatus;
import com.chat.dao.rag.entity.RagIngestIdempotencyEntity;
import com.chat.dao.rag.mapper.RagChunkEmbeddingCacheMapper;
import com.chat.dao.rag.mapper.RagDocumentMapper;
import com.chat.dao.rag.mapper.RagDocumentVersionMapper;
import com.chat.dao.rag.mapper.RagIngestIdempotencyMapper;
import com.chat.service.trace.TraceContext;
import com.fasterxml.jackson.annotation.JsonInclude;
import dev.langchain4j.data.document.Document;
import dev.langchain4j.data.document.Metadata;
import dev.langchain4j.data.embedding.Embedding;
import dev.langchain4j.data.segment.TextSegment;
import dev.langchain4j.model.embedding.EmbeddingModel;
import dev.langchain4j.model.output.Response;
import dev.langchain4j.store.embedding.EmbeddingStore;
import dev.langchain4j.store.embedding.filter.Filter;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.scheduling.concurrent.ThreadPoolTaskExecutor;
import org.springframework.stereotype.Service;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;
import dev.langchain4j.store.embedding.EmbeddingMatch;
import dev.langchain4j.store.embedding.EmbeddingSearchRequest;
import dev.langchain4j.store.embedding.EmbeddingSearchResult;

import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.text.Normalizer;
import java.time.Duration;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicLong;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import static dev.langchain4j.store.embedding.filter.MetadataFilterBuilder.metadataKey;

/**
 * RAG 文档入库 / 列表 / 删除 / 检索业务入口。
 *
 * <p>当前已实现 {@link #ingestText}（文档入库，含幂等与多版本）、{@link #listDocuments}、{@link #deleteDocument}、
 * {@link #search}（向量检索，按当前 active_version 过滤）。
 *
 * <p><b>幂等设计（四层）</b>：
 * <ol>
 *   <li><b>文档级</b>：rag_document.doc_key 唯一 + insertIfAbsentReturnId ON CONFLICT DO NOTHING，
 *       同一 docKey 只建一行文档；并发首次创建串行化。</li>
 *   <li><b>请求级</b>：可选 HTTP 头 {@code Idempotency-Key}，记录在 rag_ingest_idempotency 表：
 *       首次 PROCESSING → SUCCEEDED 缓存 documentId/version/chunkCount/reused；
 *       同 key 同请求指纹重复提交直接回放结果；不同请求指纹 409；处理中 409；租约过期可接管；失败置 FAILED 允许重试。</li>
 *   <li><b>内容级</b>：相同 docKey + content_hash + embedding_model + embedding_dimension + chunk_size + chunk_overlap
 *       + chunk_strategy + tokenizer_model + source_format 视为同一内容：命中 ACTIVE 直接返回
 *       （reused=true，不重新 embedding，不改动数据）；
 *       命中 READY 直接激活；命中 FAILED 或超时 INGESTING 复用同一 version 重跑（配合确定性 embeddingId 幂等覆盖）；
 *       相同内容但配置变化/内容变化/force=true 才新建版本。</li>
 *   <li><b>向量级</b>：embedding_id 由 docKey+version+chunkIndex 确定性生成（UUID.nameUUIDFromBytes），
 *       PgVector ON CONFLICT (embedding_id) DO UPDATE 覆盖写；V2 迁移另有唯一索引
 *       uk_rag_embedding_doc_version_chunk(doc_key, version, chunk_index) 兜底。</li>
 * </ol>
 *
 * <p><b>多版本策略</b>：激活新版本时旧 ACTIVE 版本置 ARCHIVED，历史版本向量默认保留，
 * 由 {@code RagCleanupTask} 按 {@code chat.rag.versions.retention}（默认保留最近 5 个 ARCHIVED 版本）
 * 定期清理最旧版本及其向量，避免无限增长；{@link #search} 会按当前 active_version 过滤，
 * 避免召回旧版本内容。删除文档时会按 doc_key 删除所有版本的向量。
 *
 * <p><b>表结构与数据约定</b>（见 db/migration/V1、V2）：
 * <ul>
 *   <li>rag_document：doc_key 唯一标识逻辑文档，active_version 指向当前生效版本号。</li>
 *   <li>rag_document_version：每次入库一行，状态机 INGESTING -> READY -> ACTIVE -> ARCHIVED，失败为 FAILED；
 *       部分唯一索引 uk_rag_document_version_one_active 保证每篇文档最多一个 ACTIVE 版本。</li>
 *   <li>rag_embedding（pgvector）：metadata 必须包含 "doc_key" 和 "version"（生成列来源）；
 *       切分器还会写入 "index"（生成列 chunk_index 来源）。</li>
 *   <li>embeddingDimension 必须等于 Flyway 占位符 EMBEDDING_DIMENSION 和 EmbeddingModel 输出维度。</li>
 * </ul>
 *
 * <p><b>切片级向量缓存</b>：入库切分后按每个切片实际文本的 SHA-256 + embedding 模型 + 维度查询
 * {@code rag_chunk_embedding_cache}；命中直接复用缓存向量，未命中才调用向量模型，并把新向量写回缓存。
 * 缓存只减少模型调用，正式版本的向量仍然完整写入 {@code rag_embedding}；
 * 缓存查询/写入异常只记 WARN 并降级，不影响入库正确性。缓存开关由 {@code chat.rag.cache.enabled} 控制。
 */
@Service
public class RagService {

    private static final Logger log = LoggerFactory.getLogger(RagService.class);

    private static final String IDEMPOTENCY_STATUS_PROCESSING = "PROCESSING";
    private static final String IDEMPOTENCY_STATUS_SUCCEEDED = "SUCCEEDED";
    private static final String IDEMPOTENCY_STATUS_FAILED = "FAILED";

    /**
     * Idempotency-Key 允许格式：1~128 位字母数字及 _ . : -，防止日志注入/超长 key
     */
    private static final Pattern IDEMPOTENCY_KEY_PATTERN = Pattern.compile("[A-Za-z0-9_.:-]{1,128}");

    // 混合检索关键词提取：英文/数字 token + 中文连续片段 bigram
    private static final Pattern HYBRID_EN_TERM_PATTERN = Pattern.compile("[a-z0-9][a-z0-9._-]{1,}");
    private static final Pattern HYBRID_CJK_RUN_PATTERN = Pattern.compile("[\\u4e00-\\u9fff]{2,}");
    private static final Set<String> HYBRID_EN_STOPWORDS = Set.of(
            "the", "and", "for", "with", "from", "this", "that", "what", "which", "how", "why",
            "when", "where", "who", "are", "was", "were", "is", "to", "of", "in", "on", "at", "by",
            "or", "an", "a", "be", "do", "does", "did", "can", "could", "should", "would", "will",
            "your", "you", "please", "about");
    private static final Set<String> HYBRID_CJK_STOP_BIGRAMS = Set.of(
            "我们", "你们", "他们", "这个", "那个", "一个", "进行", "以及", "或者", "并且",
            "如何", "什么", "怎么", "哪些", "是否", "可以", "能否", "需要", "请问", "一下",
            "关于", "对于", "因为", "所以", "如果", "那么", "其中", "这些", "那些", "这里",
            "那里", "多少", "为什么", "怎么样", "是不是", "有没有");

    /**
     * 缓存批量查询/刷新单批 hash 数量上限，避免一次 IN 列表过长
     */
    private static final int CACHE_QUERY_BATCH_SIZE = 500;

    private final RagDocumentMapper ragDocumentMapper;
    private final RagDocumentVersionMapper ragDocumentVersionMapper;
    private final RagIngestIdempotencyMapper ragIngestIdempotencyMapper;
    private final RagChunkEmbeddingCacheMapper ragChunkEmbeddingCacheMapper;
    private final RagDocumentChunker ragDocumentChunker;
    /** 检索查询改写器：embedding 前对用户问题做规则清洗和可选大模型改写，失败自动回退原始问题 */
    private final RagQueryRewriter ragQueryRewriter;
    private final EmbeddingModel embeddingModel;
    private final EmbeddingStore<TextSegment> embeddingStore;
    private final JdbcTemplate ragJdbcTemplate;
    private final TransactionTemplate ragTransactionTemplate;
    private final String embeddingModelName;
    private final int embeddingDimension;
    private final int chunkSize;
    private final int chunkOverlap;
    private final String tokenizerModel;
    private final int embeddingBatchSize;
    private final int embeddingBatchMaxTokens;
    private final int embeddingBatchRetries;
    private final Duration embeddingBatchRetryBackoff;
    private final int vectorStoreBatchSize;
    private final int maxChunks;
    private final Duration cacheTouchInterval;
    private final ThreadPoolTaskExecutor embeddingBatchExecutor;
    /** 检索并行线程池：混合检索关键词 SQL 与 embedding/向量检索并行执行 */
    private final ThreadPoolTaskExecutor ragSearchExecutor;
    private final int maxContentChars;
    private final boolean chunkEmbeddingCacheEnabled;
    private final Duration staleTimeout;
    private final Duration idempotencyTtl;
    private final Duration idempotencyLease;
    private final boolean hybridEnabled;
    private final int hybridKeywordCandidateTopK;
    private final int hybridKeywordPoolLimit;
    private final int hybridMaxKeywordTerms;
    private final int hybridRrfK;
    private final double hybridVectorWeight;
    private final double hybridKeywordWeight;
    /** 关键词命中 heading_path 时的加分权重（相对正文命中 term 数） */
    private final double hybridHeadingTermWeight;
    /** 关键词完整短语命中正文/标题时的加分（相对单个 term 命中） */
    private final double hybridPhraseBoost;
    /** 查询向量 Redis 缓存开关、TTL、key 前缀；缓存只减少 embedding 调用，不改变检索结果 */
    private final StringRedisTemplate stringRedisTemplate;
    private final boolean queryEmbeddingCacheEnabled;
    private final Duration queryEmbeddingCacheTtl;
    private final String queryEmbeddingCacheKeyPrefix;
    /** 查询向量缓存 Redis 异常告警节流：30 秒最多一条 WARN */
    private final AtomicLong lastQueryCacheWarnNanos = new AtomicLong(0L);

    public RagService(RagDocumentMapper ragDocumentMapper,
                      RagDocumentVersionMapper ragDocumentVersionMapper,
                      RagIngestIdempotencyMapper ragIngestIdempotencyMapper,
                      RagChunkEmbeddingCacheMapper ragChunkEmbeddingCacheMapper,
                      RagDocumentChunker ragDocumentChunker,
                      RagQueryRewriter ragQueryRewriter,
                      EmbeddingModel embeddingModel,
                      @Qualifier("embeddingStore") EmbeddingStore<TextSegment> embeddingStore,
                      @Qualifier("ragJdbcTemplate") JdbcTemplate ragJdbcTemplate,
                      @Qualifier("ragTransactionManager") PlatformTransactionManager ragTransactionManager,
                      @Value("${langchain4j.open-ai.embedding-model.model-name}") String embeddingModelName,
                      @Qualifier("embeddingBatchExecutor") ThreadPoolTaskExecutor embeddingBatchExecutor,
                      @Qualifier("ragSearchExecutor") ThreadPoolTaskExecutor ragSearchExecutor,
                      @Value("${chat.rag.embedding-dimension}") int embeddingDimension,
                      @Value("${chat.rag.ingest.embedding-batch-size:10}") int embeddingBatchSize,
                      @Value("${chat.rag.ingest.embedding-batch-max-tokens:3000}") int embeddingBatchMaxTokens,
                      @Value("${chat.rag.ingest.embedding-batch-retries:2}") int embeddingBatchRetries,
                      @Value("${chat.rag.ingest.embedding-batch-retry-backoff:1s}") Duration embeddingBatchRetryBackoff,
                      @Value("${chat.rag.ingest.vector-store-batch-size:200}") int vectorStoreBatchSize,
                      @Value("${chat.rag.ingest.max-chunks:5000}") int maxChunks,
                      @Value("${chat.rag.cache.touch-interval:1h}") Duration cacheTouchInterval,
                      @Value("${chat.rag.ingest.max-content-chars:200000}") int maxContentChars,
                      @Value("${chat.rag.cache.enabled:true}") boolean chunkEmbeddingCacheEnabled,
                      @Value("${chat.rag.ingest.stale-timeout:30m}") Duration staleTimeout,
                      @Value("${chat.rag.idempotency.ttl:24h}") Duration idempotencyTtl,
                      @Value("${chat.rag.idempotency.lease:10m}") Duration idempotencyLease,
                      @Value("${chat.rag.retrieval.hybrid.enabled:false}") boolean hybridEnabled,
                      @Value("${chat.rag.retrieval.hybrid.keyword-candidate-top-k:20}") int hybridKeywordCandidateTopK,
                      @Value("${chat.rag.retrieval.hybrid.keyword-pool-limit:200}") int hybridKeywordPoolLimit,
                      @Value("${chat.rag.retrieval.hybrid.max-keyword-terms:16}") int hybridMaxKeywordTerms,
                      @Value("${chat.rag.retrieval.hybrid.rrf-k:60}") int hybridRrfK,
                      @Value("${chat.rag.retrieval.hybrid.vector-weight:1.0}") double hybridVectorWeight,
                      @Value("${chat.rag.retrieval.hybrid.keyword-weight:1.0}") double hybridKeywordWeight,
                      @Value("${chat.rag.retrieval.hybrid.heading-term-weight:0.5}") double hybridHeadingTermWeight,
                      @Value("${chat.rag.retrieval.hybrid.phrase-boost:0.5}") double hybridPhraseBoost,
                      @Value("${chat.rag.retrieval.query-embedding-cache.enabled:true}") boolean queryEmbeddingCacheEnabled,
                      @Value("${chat.rag.retrieval.query-embedding-cache.ttl:24h}") Duration queryEmbeddingCacheTtl,
                      @Value("${chat.rag.retrieval.query-embedding-cache.key-prefix:langchain4j:rag:query-embedding:v1:}") String queryEmbeddingCacheKeyPrefix,
                      StringRedisTemplate stringRedisTemplate) {
        if (staleTimeout == null || staleTimeout.toMillis() <= 0) {
            throw new IllegalArgumentException("chat.rag.ingest.stale-timeout must be positive");
        }
        if (idempotencyTtl == null || idempotencyTtl.toMillis() <= 0) {
            throw new IllegalArgumentException("chat.rag.idempotency.ttl must be positive");
        }
        if (idempotencyLease == null || idempotencyLease.toMillis() <= 0) {
            throw new IllegalArgumentException("chat.rag.idempotency.lease must be positive");
        }
        if (embeddingBatchSize <= 0) {
            throw new IllegalArgumentException("chat.rag.ingest.embedding-batch-size must be positive");
        }
        if (embeddingBatchMaxTokens <= 0) {
            throw new IllegalArgumentException("chat.rag.ingest.embedding-batch-max-tokens must be positive");
        }
        if (embeddingBatchRetries < 0 || embeddingBatchRetries > 10) {
            throw new IllegalArgumentException("chat.rag.ingest.embedding-batch-retries must be between 0 and 10");
        }
        if (embeddingBatchRetryBackoff == null || embeddingBatchRetryBackoff.toMillis() < 0) {
            throw new IllegalArgumentException(
                    "chat.rag.ingest.embedding-batch-retry-backoff must not be negative");
        }
        if (vectorStoreBatchSize <= 0) {
            throw new IllegalArgumentException("chat.rag.ingest.vector-store-batch-size must be positive");
        }
        if (maxChunks <= 0) {
            throw new IllegalArgumentException("chat.rag.ingest.max-chunks must be positive");
        }
        if (cacheTouchInterval == null || cacheTouchInterval.toMillis() <= 0) {
            throw new IllegalArgumentException("chat.rag.cache.touch-interval must be positive");
        }
        if (maxContentChars <= 0) {
            throw new IllegalArgumentException("chat.rag.ingest.max-content-chars must be positive");
        }
        if (hybridKeywordCandidateTopK < 1 || hybridKeywordCandidateTopK > 50) {
            throw new IllegalArgumentException("chat.rag.retrieval.hybrid.keyword-candidate-top-k must be between 1 and 50");
        }
        if (hybridKeywordPoolLimit < hybridKeywordCandidateTopK || hybridKeywordPoolLimit > 1000) {
            throw new IllegalArgumentException(
                    "chat.rag.retrieval.hybrid.keyword-pool-limit must be between keyword-candidate-top-k and 1000");
        }
        if (hybridMaxKeywordTerms < 1 || hybridMaxKeywordTerms > 32) {
            throw new IllegalArgumentException("chat.rag.retrieval.hybrid.max-keyword-terms must be between 1 and 32");
        }
        if (hybridRrfK < 1) {
            throw new IllegalArgumentException("chat.rag.retrieval.hybrid.rrf-k must be positive");
        }
        if (hybridVectorWeight < 0.0 || hybridKeywordWeight < 0.0
                || hybridVectorWeight + hybridKeywordWeight <= 0.0) {
            throw new IllegalArgumentException("chat.rag.retrieval.hybrid vector-weight/keyword-weight 必须非负且不能同时为 0");
        }
        if (hybridHeadingTermWeight < 0.0 || hybridHeadingTermWeight > 2.0) {
            throw new IllegalArgumentException("chat.rag.retrieval.hybrid.heading-term-weight 必须在 0 到 2 之间");
        }
        if (hybridPhraseBoost < 0.0 || hybridPhraseBoost > 2.0) {
            throw new IllegalArgumentException("chat.rag.retrieval.hybrid.phrase-boost 必须在 0 到 2 之间");
        }
        if (queryEmbeddingCacheTtl == null || queryEmbeddingCacheTtl.isZero() || queryEmbeddingCacheTtl.isNegative()) {
            throw new IllegalArgumentException("chat.rag.retrieval.query-embedding-cache.ttl 必须大于 0");
        }
        if (queryEmbeddingCacheKeyPrefix == null || queryEmbeddingCacheKeyPrefix.isBlank()) {
            throw new IllegalArgumentException("chat.rag.retrieval.query-embedding-cache.key-prefix 不能为空");
        }
        this.ragDocumentMapper = ragDocumentMapper;
        this.ragDocumentVersionMapper = ragDocumentVersionMapper;
        this.ragIngestIdempotencyMapper = ragIngestIdempotencyMapper;
        this.ragChunkEmbeddingCacheMapper = ragChunkEmbeddingCacheMapper;
        this.ragDocumentChunker = ragDocumentChunker;
        this.ragQueryRewriter = ragQueryRewriter;
        this.embeddingModel = embeddingModel;
        this.embeddingStore = embeddingStore;
        this.ragJdbcTemplate = ragJdbcTemplate;
        // 绑定 RAG 数据源（PostgreSQL）的事务管理器；不要用 @Primary 的 MySQL 事务管理器
        this.ragTransactionTemplate = new TransactionTemplate(ragTransactionManager);
        this.embeddingModelName = embeddingModelName;
        this.embeddingDimension = embeddingDimension;
        this.chunkSize = ragDocumentChunker.getChunkSize();
        this.chunkOverlap = ragDocumentChunker.getChunkOverlap();
        this.tokenizerModel = ragDocumentChunker.getTokenizerModel();
        this.embeddingBatchSize = embeddingBatchSize;
        this.embeddingBatchMaxTokens = embeddingBatchMaxTokens;
        this.embeddingBatchRetries = embeddingBatchRetries;
        this.embeddingBatchRetryBackoff = embeddingBatchRetryBackoff;
        this.vectorStoreBatchSize = vectorStoreBatchSize;
        this.maxChunks = maxChunks;
        this.cacheTouchInterval = cacheTouchInterval;
        this.embeddingBatchExecutor = embeddingBatchExecutor;
        this.ragSearchExecutor = ragSearchExecutor;
        this.maxContentChars = maxContentChars;
        this.chunkEmbeddingCacheEnabled = chunkEmbeddingCacheEnabled;
        this.staleTimeout = staleTimeout;
        this.idempotencyTtl = idempotencyTtl;
        this.idempotencyLease = idempotencyLease;
        this.hybridEnabled = hybridEnabled;
        this.hybridKeywordCandidateTopK = hybridKeywordCandidateTopK;
        this.hybridKeywordPoolLimit = hybridKeywordPoolLimit;
        this.hybridMaxKeywordTerms = hybridMaxKeywordTerms;
        this.hybridRrfK = hybridRrfK;
        this.hybridVectorWeight = hybridVectorWeight;
        this.hybridKeywordWeight = hybridKeywordWeight;
        this.hybridHeadingTermWeight = hybridHeadingTermWeight;
        this.hybridPhraseBoost = hybridPhraseBoost;
        this.stringRedisTemplate = stringRedisTemplate;
        this.queryEmbeddingCacheEnabled = queryEmbeddingCacheEnabled;
        this.queryEmbeddingCacheTtl = queryEmbeddingCacheTtl;
        this.queryEmbeddingCacheKeyPrefix = queryEmbeddingCacheKeyPrefix;
        log.info("RAG 检索配置初始化: hybridEnabled={}, keywordCandidateTopK={}, keywordPoolLimit={}, maxKeywordTerms={}, rrfK={}, vectorWeight={}, keywordWeight={}, headingTermWeight={}, phraseBoost={}, queryEmbeddingCacheEnabled={}, queryEmbeddingCacheTtl={}",
                hybridEnabled, hybridKeywordCandidateTopK, hybridKeywordPoolLimit, hybridMaxKeywordTerms,
                hybridRrfK, hybridVectorWeight, hybridKeywordWeight, hybridHeadingTermWeight, hybridPhraseBoost,
                queryEmbeddingCacheEnabled && stringRedisTemplate != null, queryEmbeddingCacheTtl);
    }

    /**
     * 入库/更新一篇纯文本文档（支持请求级幂等、内容级幂等、失败重试与多版本）。
     *
     * @param docKey         逻辑文档唯一标识
     * @param title          文档展示标题；内容幂等命中时若标题变化只更新标题，不新建版本
     * @param content        纯文本正文
     * @param force          true 时跳过内容级幂等复用，强制创建新版本（仍受请求级幂等约束）
     * @param idempotencyKey 可选请求级幂等键（HTTP 头 Idempotency-Key）；null/空表示不启用请求级幂等
     * @return documentId / version / chunkCount / reused（reused=true 表示没有重新切分和 embedding）
     */
    public IngestResult ingestText(String docKey, String title, String content,
                                   boolean force, String idempotencyKey) {
        return ingestText(docKey, title, content, force, idempotencyKey,
                false, IngestProgressListener.NOOP, null);
    }

    /**
     * 带来源格式的同步入库入口（文件上传同步接口使用）。
     *
     * @param sourceFormat 文档来源格式：AUTO/TEXT/MARKDOWN/PDF/DOC/DOCX；null/AUTO 时自动识别
     */
    public IngestResult ingestText(String docKey, String title, String content,
                                   boolean force, String idempotencyKey, String sourceFormat) {
        return ingestText(docKey, title, content, force, idempotencyKey,
                false, IngestProgressListener.NOOP, sourceFormat);
    }

    /**
     * 带进度回调的入库入口（供异步任务 Worker 调用）。
     *
     * @param takeoverIngesting true 时允许接管“新鲜 INGESTING”版本（仅用于异步任务自身重试，避免上次 Worker
     *                          崩溃后 version 仍停在 INGESTING 导致自己重试又返回 409）
     * @param progressListener  切分/embedding/写入向量/激活各阶段进度回调；同步入口传 NOOP
     */
    public IngestResult ingestText(String docKey, String title, String content,
                                   boolean force, String idempotencyKey,
                                   boolean takeoverIngesting,
                                   IngestProgressListener progressListener) {
        return ingestText(docKey, title, content, force, idempotencyKey,
                takeoverIngesting, progressListener, null);
    }

    /**
     * 完整入库入口：补充来源格式，由 {@link RagDocumentChunker} 解析出实际切分策略并写入版本指纹。
     */
    public IngestResult ingestText(String docKey, String title, String content,
                                   boolean force, String idempotencyKey,
                                   boolean takeoverIngesting,
                                   IngestProgressListener progressListener,
                                   String sourceFormat) {
        IngestProgressListener listener = progressListener == null ? IngestProgressListener.NOOP : progressListener;
        validateIngestArgs(docKey, title, content, maxContentChars);
        String normalizedKey = normalizeIdempotencyKey(idempotencyKey);
        String resolvedSourceFormat = ragDocumentChunker.resolveSourceFormat(content, sourceFormat);
        String chunkStrategy = ragDocumentChunker.resolveStrategy(resolvedSourceFormat);
        String contentHash = sha256Hex(content);
        String contentFingerprint = contentFingerprint(contentHash, chunkStrategy, resolvedSourceFormat);
        // 请求指纹 = 请求身份（不含服务端 embedding 配置）：同 key 但换了 docKey/title/content/force 视为冲突
        String requestFingerprint = normalizedKey == null ? null
                : sha256Hex("idem|" + docKey + "|" + title + "|" + contentHash + "|force=" + force);

        log.info("RAG ingest start: docKey={}, title={}, contentChars={}, contentHash={}, contentFingerprint={}, "
                        + "sourceFormat={}, chunkStrategy={}, tokenizerModel={}, force={}, idempotencyKey={}, "
                        + "requestFingerprint={}",
                docKey, title, content.length(), contentHash, contentFingerprint,
                resolvedSourceFormat, chunkStrategy, tokenizerModel, force, normalizedKey, requestFingerprint);

        // 1. 请求级幂等：命中 SUCCEEDED 直接回放；冲突/处理中抛 409；首次/重试继续执行
        if (normalizedKey != null) {
            IngestResult replay = claimIdempotencyOrReplay(normalizedKey, requestFingerprint, docKey, title);
            if (replay != null) {
                listener.onTotalChunks(replay.chunkCount());
                listener.onChunkProcessed(replay.chunkCount(), replay.chunkCount());
                return replay;
            }
        }

        listener.onPhase("RESERVING");
        // 2. 执行业务：失败时标记 FAILED（允许同 key 重试），成功时写入缓存结果
        IngestResult result;
        try {
            result = doIngest(docKey, title, content, contentHash, contentFingerprint, force,
                    normalizedKey, takeoverIngesting, listener, chunkStrategy, resolvedSourceFormat);
        } catch (RuntimeException e) {
            if (normalizedKey != null) {
                failIdempotency(normalizedKey, e);
            }
            throw e;
        }
        if (normalizedKey != null) {
            completeIdempotency(normalizedKey, result);
        }
        return result;
    }

    /**
     * 真正执行入库：先在一段短事务里做内容级幂等判断/占版本（含失败版本复用、僵尸版本接管、标题更新），
     * 再按计划复用已有结果、激活 READY 版本、或切分+向量化+激活。
     */
    private IngestResult doIngest(String docKey, String title, String content, String contentHash,
                                  String contentFingerprint, boolean force, String idempotencyKey,
                                  boolean takeoverIngesting, IngestProgressListener progressListener,
                                  String chunkStrategy, String sourceFormat) {
        VersionPlan plan = reserveOrReuseVersion(docKey, title, contentHash, contentFingerprint,
                force, idempotencyKey, takeoverIngesting, chunkStrategy, sourceFormat);

        switch (plan.action()) {
            case REUSE_ACTIVE -> {
                // 内容级幂等命中当前 ACTIVE 版本：不新建版本、不调 embedding、不改数据（标题未变时纯 no-op）
                log.info("RAG ingest content idempotency hit: docKey={}, documentId={}, version={}, versionId={}, "
                                + "chunkCount={}, fingerprint={}, status=ACTIVE, action=reuse existing version, "
                                + "reused=true, idempotencyKey={}",
                        docKey, plan.documentId(), plan.version(), plan.versionId(), plan.chunkCount(),
                        contentFingerprint, idempotencyKey);
                progressListener.onTotalChunks(plan.chunkCount());
                progressListener.onChunkProcessed(plan.chunkCount(), plan.chunkCount());
                return new IngestResult(plan.documentId(), plan.version(), plan.chunkCount(), true);
            }
            case REUSE_READY -> {
                progressListener.onPhase("ACTIVATING");
                // 上次写入完成但没来得及激活（进程中断）：直接激活，不重新 embedding
                Integer previousActiveVersion;
                try {
                    previousActiveVersion = activateVersion(plan.documentId(), plan.versionId(), plan.version());
                } catch (RuntimeException e) {
                    log.error("RAG activate READY version failed: docKey={}, version={}, versionId={}",
                            docKey, plan.version(), plan.versionId(), e);
                    throw e;
                }
                logOldVersionArchived(docKey, previousActiveVersion, plan.version());
                log.info("RAG ingest content idempotency hit: docKey={}, documentId={}, version={}, versionId={}, "
                                + "chunkCount={}, fingerprint={}, status=READY, action=activate existing version, "
                                + "reused=true, previousActiveVersion={}, idempotencyKey={}",
                        docKey, plan.documentId(), plan.version(), plan.versionId(), plan.chunkCount(),
                        contentFingerprint, previousActiveVersion, idempotencyKey);
                progressListener.onTotalChunks(plan.chunkCount());
                progressListener.onChunkProcessed(plan.chunkCount(), plan.chunkCount());
                return new IngestResult(plan.documentId(), plan.version(), plan.chunkCount(), true);
            }
            case NEW_VERSION, RETRY_VERSION -> {
                try {
                    if (plan.action() == PlanAction.RETRY_VERSION) {
                        progressListener.onPhase("CLEANING");
                        // 失败/僵尸版本重跑：先清掉该版本可能残留的部分向量，再用确定性 embeddingId 重写
                        log.info("RAG retry vector cleanup: docKey={}, version={}, versionId={}, reason={}",
                                docKey, plan.version(), plan.versionId(), plan.reason());
                        removeVersionEmbeddings(docKey, plan.version());
                    }

                    // 事务外：切分 + 逐段 embedding + 写 pgvector（metadata 带 doc_key/version/index）
                    progressListener.onPhase("SPLITTING");
                    List<TextSegment> segments = splitIntoSegments(docKey, plan.version(), content,
                            chunkStrategy, sourceFormat);
                    progressListener.onTotalChunks(segments.size());
                    progressListener.onPhase("EMBEDDING");
                    embedAndStore(docKey, plan.version(), segments, progressListener);
                    int chunkCount = segments.size();
                    progressListener.onPhase("ACTIVATING");
                    log.info("RAG ingest vectors written: docKey={}, version={}, chunkCount={}, "
                                    + "strategy=deterministicEmbeddingId, action={}",
                            docKey, plan.version(), chunkCount, plan.action());

                    // 回填 chunk_count 并置 READY（表示可激活）
                    ragDocumentVersionMapper.updateChunkCount(plan.versionId(), chunkCount);
                    ragDocumentVersionMapper.updateStatus(plan.versionId(), RagDocumentVersionStatus.READY, null);

                    // 短事务激活：旧 ACTIVE -> ARCHIVED，新版本 -> ACTIVE，同步 rag_document.active_version
                    Integer previousActiveVersion = activateVersion(plan.documentId(), plan.versionId(), plan.version());
                    logOldVersionArchived(docKey, previousActiveVersion, plan.version());
                    log.info("RAG ingest activated: docKey={}, documentId={}, version={}, versionId={}, "
                                    + "previousActiveVersion={}, chunkCount={}, vectorPolicy=retained, action={}",
                            docKey, plan.documentId(), plan.version(), plan.versionId(),
                            previousActiveVersion, chunkCount, plan.action());
                    return new IngestResult(plan.documentId(), plan.version(), chunkCount, false);
                } catch (RuntimeException e) {
                    handleIngestFailure(docKey, plan, e);
                    if (e instanceof BusinessException businessException) {
                        throw businessException;
                    }
                    throw new BusinessException(500, "文档入库失败: " + docKey, e);
                }
            }
            default -> throw new IllegalStateException("Unknown plan action: " + plan.action());
        }
    }

    /**
     * 短事务：内容级幂等判断 + 版本分配/重置。
     *
     * <p>流程：
     * <ol>
     *   <li>{@code insertIfAbsentReturnId} 原子建文档（ON CONFLICT DO NOTHING）：新建直接分配 version=1；</li>
     *   <li>已存在则 {@code selectIdByDocKeyForUpdate} 加行锁，串行化同一 doc_key 的并发入库/删除；</li>
     *   <li>非 force 时按指纹查同文档已有版本：
     *       ACTIVE -> 直接复用；READY -> 复用激活；FAILED/超时 INGESTING -> 复用同 version 重跑；
     *       新鲜 INGESTING -> 409 防止同内容并发重复 embedding；</li>
     *   <li>force/内容变化/配置变化/仅有 ARCHIVED 同内容 -> 分配新版本并同步文档标题与 updated_at。</li>
     * </ol>
     */
    private VersionPlan reserveOrReuseVersion(String docKey, String title, String contentHash,
                                              String contentFingerprint, boolean force, String idempotencyKey,
                                              boolean takeoverIngesting, String chunkStrategy, String sourceFormat) {
        VersionPlan plan = ragTransactionTemplate.execute(status ->
                planVersionInTransaction(docKey, title, contentHash, contentFingerprint, force,
                        idempotencyKey, takeoverIngesting, chunkStrategy, sourceFormat));
        if (plan == null) {
            throw new BusinessException(500, "分配文档版本失败");
        }
        return plan;
    }

    private VersionPlan planVersionInTransaction(String docKey, String title, String contentHash,
                                                 String contentFingerprint, boolean force, String idempotencyKey,
                                                 boolean takeoverIngesting, String chunkStrategy,
                                                 String sourceFormat) {
        LocalDateTime now = LocalDateTime.now();

        // 1) 首次入库：原子插入文档行（已存在则返回 null），新文档不可能有历史版本
        Long docId = ragDocumentMapper.insertIfAbsentReturnId(docKey, title, sourceFormat);
        if (docId != null) {
            log.info("RAG document created: docKey={}, documentId={}, title={}, sourceType={}",
                    docKey, docId, title, sourceFormat);
            RagDocumentVersionEntity version = buildVersionEntity(docId, 1, contentHash, title,
                    chunkStrategy, sourceFormat);
            ragDocumentVersionMapper.insert(version);
            log.info("RAG ingest reserved: docKey={}, documentId={}, versionId={}, version=1, reason=new document, "
                            + "contentFingerprint={}, chunkSize={}, chunkOverlap={}, chunkStrategy={}, "
                            + "tokenizerModel={}, sourceFormat={}, embeddingModel={}, embeddingDimension={}, "
                            + "force={}, idempotencyKey={}",
                    docKey, docId, version.getId(), contentFingerprint,
                    chunkSize, chunkOverlap, chunkStrategy, tokenizerModel, sourceFormat, embeddingModelName,
                    embeddingDimension, force, idempotencyKey);
            return new VersionPlan(PlanAction.NEW_VERSION, docId, version.getId(), 1, 0, "new document");
        }

        // 2) 文档已存在：加 FOR UPDATE 行锁，读取文档当前状态
        docId = ragDocumentMapper.selectIdByDocKeyForUpdate(docKey);
        if (docId == null) {
            // 理论上只可能发生在加锁前被删除；抛出让事务回滚，调用方重试
            throw new IllegalStateException("Document disappeared while locking, docKey=" + docKey);
        }
        RagDocumentEntity document = ragDocumentMapper.selectById(docId);
        if (document == null) {
            throw new IllegalStateException("Document not found after lock, docKey=" + docKey + ", docId=" + docId);
        }
        String oldTitle = document.getTitle();

        RagDocumentVersionEntity archivedMatch = null;
        if (!force) {
            // 3) 内容级幂等：查找 content_hash 与向量化配置完全一致的版本（version 倒序）
            List<RagDocumentVersionEntity> matches = ragDocumentVersionMapper.selectByFingerprint(
                    docId, contentHash, embeddingModelName, embeddingDimension, chunkSize, chunkOverlap,
                    chunkStrategy, tokenizerModel, sourceFormat);

            RagDocumentVersionEntity activeMatch = null;
            RagDocumentVersionEntity readyMatch = null;
            RagDocumentVersionEntity ingestingMatch = null;
            RagDocumentVersionEntity failedMatch = null;
            for (RagDocumentVersionEntity match : matches) {
                if (match.getStatus() == null) {
                    continue;
                }
                switch (match.getStatus()) {
                    case ACTIVE -> activeMatch = activeMatch == null ? match : activeMatch;
                    case READY -> readyMatch = readyMatch == null ? match : readyMatch;
                    case INGESTING -> ingestingMatch = ingestingMatch == null ? match : ingestingMatch;
                    case FAILED -> failedMatch = failedMatch == null ? match : failedMatch;
                    case ARCHIVED -> archivedMatch = archivedMatch == null ? match : archivedMatch;
                    default -> {
                    }
                }
            }

            // 3.1) 命中 ACTIVE：纯内容幂等，返回旧版本；仅当标题变化时更新展示标题（不新建版本、不重嵌入）
            if (activeMatch != null) {
                updateTitleIfChanged(docId, oldTitle, title, docKey, "reuse-ACTIVE", activeMatch.getVersion());
                int chunkCount = activeMatch.getChunkCount() == null ? 0 : activeMatch.getChunkCount();
                return new VersionPlan(PlanAction.REUSE_ACTIVE, docId, activeMatch.getId(),
                        activeMatch.getVersion(), chunkCount, "existing ACTIVE version");
            }

            // 3.2) 命中 READY：向量已写完但未激活（例如上次进程在激活前中断），直接复用并激活
            if (readyMatch != null) {
                updateTitleIfChanged(docId, oldTitle, title, docKey, "activate-READY", readyMatch.getVersion());
                int chunkCount = readyMatch.getChunkCount() == null ? 0 : readyMatch.getChunkCount();
                log.info("RAG ingest content idempotency hit: docKey={}, documentId={}, version={}, versionId={}, "
                                + "chunkCount={}, fingerprint={}, status=READY, action=activate existing version, "
                                + "reused=true, idempotencyKey={}",
                        docKey, docId, readyMatch.getVersion(), readyMatch.getId(), chunkCount,
                        contentFingerprint, idempotencyKey);
                return new VersionPlan(PlanAction.REUSE_READY, docId, readyMatch.getId(),
                        readyMatch.getVersion(), chunkCount, "existing READY version");
            }

            // 3.3) 命中 INGESTING：新鲜的说明同内容正在并发入库 -> 409；超过 stale-timeout 视为僵尸版本接管重跑
            if (ingestingMatch != null) {
                LocalDateTime staleCutoff = now.minus(staleTimeout);
                boolean stale = takeoverIngesting
                        || (ingestingMatch.getUpdatedAt() != null
                        && ingestingMatch.getUpdatedAt().isBefore(staleCutoff));
                if (!stale) {
                    log.warn("RAG ingest content idempotency conflict: docKey={}, documentId={}, version={}, "
                                    + "versionId={}, status=INGESTING, updatedAt={}, fingerprint={}, "
                                    + "action=reject 409 (same content is ingesting), idempotencyKey={}",
                            docKey, docId, ingestingMatch.getVersion(), ingestingMatch.getId(),
                            ingestingMatch.getUpdatedAt(), contentFingerprint, idempotencyKey);
                    throw new BusinessException(409, "该文档相同内容正在入库中，请稍后重试");
                }
                ragDocumentVersionMapper.resetForRetry(ingestingMatch.getId());
                updateTitleIfChanged(docId, oldTitle, title, docKey, "retry-stale-INGESTING",
                        ingestingMatch.getVersion());
                log.warn("RAG ingest content idempotency hit: docKey={}, documentId={}, version={}, versionId={}, "
                                + "fingerprint={}, status=INGESTING, stale=true, updatedAt={}, staleTimeout={}, "
                                + "action=takeover and retry same version, idempotencyKey={}",
                        docKey, docId, ingestingMatch.getVersion(), ingestingMatch.getId(),
                        contentFingerprint, ingestingMatch.getUpdatedAt(), staleTimeout, idempotencyKey);
                return new VersionPlan(PlanAction.RETRY_VERSION, docId, ingestingMatch.getId(),
                        ingestingMatch.getVersion(), 0, "stale INGESTING version takeover");
            }

            // 3.4) 命中 FAILED：复用同一 version 重跑（确定性 embeddingId 覆盖写，版本号不膨胀）
            if (failedMatch != null) {
                ragDocumentVersionMapper.resetForRetry(failedMatch.getId());
                updateTitleIfChanged(docId, oldTitle, title, docKey, "retry-FAILED", failedMatch.getVersion());
                log.info("RAG ingest content idempotency hit: docKey={}, documentId={}, version={}, versionId={}, "
                                + "fingerprint={}, status=FAILED, previousError={}, action=retry same version, "
                                + "idempotencyKey={}",
                        docKey, docId, failedMatch.getVersion(), failedMatch.getId(), contentFingerprint,
                        truncate(failedMatch.getErrorMessage(), 200), idempotencyKey);
                return new VersionPlan(PlanAction.RETRY_VERSION, docId, failedMatch.getId(),
                        failedMatch.getVersion(), 0, "retry FAILED version");
            }
        } else {
            log.info("RAG ingest content idempotency skipped: docKey={}, documentId={}, force=true, "
                    + "action=create new version, idempotencyKey={}", docKey, docId, idempotencyKey);
        }

        // 4) 新建版本：内容变化 / embedding 配置变化 / 仅剩 ARCHIVED 同内容 / force=true
        int nextVersion = ragDocumentVersionMapper.selectMaxVersion(docId) + 1;
        String reason;
        if (force) {
            reason = "force=true";
        } else if (archivedMatch != null) {
            reason = "content+config matches ARCHIVED version v" + archivedMatch.getVersion()
                    + " (history retained, create new version)";
        } else {
            RagDocumentVersionEntity currentActive = document.getActiveVersion() == null ? null
                    : ragDocumentVersionMapper.selectByDocumentIdAndVersion(docId, document.getActiveVersion());
            if (currentActive == null) {
                reason = "no reusable version";
            } else if (contentHash.equals(currentActive.getContentHash())) {
                reason = "embedding config changed (current chunk/model params differ)";
            } else {
                reason = "content changed";
            }
        }

        // 内容变化/新建版本时同步文档展示标题/来源类型并刷新 updated_at（纯幂等复用路径不会走到这里）
        ragDocumentMapper.updateTitleSourceAndTouch(docId, title, sourceFormat);
        if (!Objects.equals(oldTitle, title) || !Objects.equals(document.getSourceType(), sourceFormat)) {
            log.info("RAG document metadata updated: docKey={}, documentId={}, oldTitle={}, newTitle={}, "
                            + "oldSourceType={}, newSourceType={}, context=create-new-version, version={}",
                    docKey, docId, oldTitle, title, document.getSourceType(), sourceFormat, nextVersion);
        }
        RagDocumentVersionEntity version = buildVersionEntity(docId, nextVersion, contentHash, title,
                chunkStrategy, sourceFormat);
        ragDocumentVersionMapper.insert(version);
        log.info("RAG ingest reserved: docKey={}, documentId={}, versionId={}, version={}, reason={}, "
                        + "contentFingerprint={}, chunkSize={}, chunkOverlap={}, chunkStrategy={}, "
                        + "tokenizerModel={}, sourceFormat={}, embeddingModel={}, embeddingDimension={}, "
                        + "force={}, idempotencyKey={}",
                docKey, docId, version.getId(), nextVersion, reason, contentFingerprint,
                chunkSize, chunkOverlap, chunkStrategy, tokenizerModel, sourceFormat, embeddingModelName,
                embeddingDimension, force, idempotencyKey);
        return new VersionPlan(PlanAction.NEW_VERSION, docId, version.getId(), nextVersion, 0, reason);
    }

    private RagDocumentVersionEntity buildVersionEntity(Long documentId, int version, String contentHash,
                                                        String title, String chunkStrategy, String sourceFormat) {
        RagDocumentVersionEntity entity = new RagDocumentVersionEntity();
        entity.setDocumentId(documentId);
        entity.setVersion(version);
        entity.setStatus(RagDocumentVersionStatus.INGESTING);
        entity.setTitle(title);
        entity.setContentHash(contentHash);
        entity.setChunkSize(chunkSize);
        entity.setChunkOverlap(chunkOverlap);
        entity.setChunkStrategy(chunkStrategy);
        entity.setTokenizerModel(tokenizerModel);
        entity.setSourceFormat(sourceFormat);
        entity.setEmbeddingModel(embeddingModelName);
        entity.setEmbeddingDimension(embeddingDimension);
        entity.setChunkCount(0);
        return entity;
    }

    /**
     * 内容幂等复用且标题变化时，只更新 rag_document.title / updated_at（不新建版本、不重新 embedding）。
     * 标题没变则完全不写库，保证幂等重复请求是纯 no-op。
     */
    private boolean updateTitleIfChanged(Long docId, String oldTitle, String newTitle,
                                         String docKey, String context, int version) {
        if (Objects.equals(oldTitle, newTitle)) {
            return false;
        }
        ragDocumentMapper.updateTitleAndTouch(docId, newTitle);
        log.info("RAG document title updated without new version: docKey={}, documentId={}, "
                        + "oldTitle={}, newTitle={}, context={}, version={}",
                docKey, docId, oldTitle, newTitle, context, version);
        return true;
    }

    /**
     * 语义检索入口（兼容旧调用）：默认 minScore=0.0，不限定 docKey。
     * 实际检索逻辑复用四参数重载 {@link #search(String, int, double, String)}。
     */
    public List<SearchHit> search(String query, int maxResults) {
        return search(query, maxResults, 0.0, null);
    }

    /**
     * 分页查询文档列表，可按 docKey/title 关键字模糊搜索。
     *
     * <p>返回字段包含文档基本信息 + 当前 ACTIVE 版本的 chunkCount / embedding 信息；
     * ACTIVE 版本通过一次 IN 批量查询获取（避免分页内逐条查库的 N+1）。
     */
    public DocumentPage listDocuments(String keyword, int page, int size) {
        if (page < 1) {
            throw new BusinessException(400, "page 必须大于等于 1");
        }
        if (size < 1 || size > 100) {
            throw new BusinessException(400, "size 必须在 1 到 100 之间");
        }
        String normalizedKeyword = keyword == null ? null : keyword.trim();
        if (normalizedKeyword != null && normalizedKeyword.isEmpty()) {
            normalizedKeyword = null;
        }

        long total = ragDocumentMapper.countByKeyword(normalizedKeyword);
        if (total == 0) {
            return new DocumentPage(List.of(), 0, page, size);
        }
        long offset = (long) (page - 1) * size;
        List<RagDocumentEntity> documents =
                ragDocumentMapper.selectPage(normalizedKeyword, size, offset);
        if (documents.isEmpty()) {
            return new DocumentPage(List.of(), total, page, size);
        }

        List<Long> documentIds = documents.stream().map(RagDocumentEntity::getId).toList();
        List<RagDocumentVersionEntity> activeVersions =
                ragDocumentVersionMapper.selectActiveByDocumentIds(documentIds);
        Map<Long, RagDocumentVersionEntity> activeVersionByDocumentId = new HashMap<>();
        for (RagDocumentVersionEntity activeVersion : activeVersions) {
            activeVersionByDocumentId.put(activeVersion.getDocumentId(), activeVersion);
        }

        List<DocumentSummary> items = documents.stream()
                .map(document -> {
                    RagDocumentVersionEntity active = activeVersionByDocumentId.get(document.getId());
                    return new DocumentSummary(
                            document.getId(),
                            document.getDocKey(),
                            document.getTitle(),
                            document.getSourceType(),
                            document.getActiveVersion(),
                            active == null ? null : active.getChunkCount(),
                            active == null ? null : active.getEmbeddingModel(),
                            active == null ? null : active.getEmbeddingDimension(),
                            active == null ? null : active.getActivatedAt(),
                            document.getCreatedAt(),
                            document.getUpdatedAt());
                })
                .toList();
        return new DocumentPage(items, total, page, size);
    }

    /**
     * 删除逻辑文档及其所有版本、向量（幂等：doc_key 不存在时直接返回成功）。
     *
     * <p>RAG 事务内锁文档行 → 按 metadata doc_key 删除该文档所有版本向量 → 删除 rag_document
     * （rag_document_version 外键级联删除）。向量删除放在 DB 删除之前，DB 删除失败时事务回滚，可重试收敛。
     */
    public void deleteDocument(String docKey) {
        validateDocKey(docKey);
        log.info("RAG delete start: docKey={}", docKey);
        try {
            ragTransactionTemplate.executeWithoutResult(status -> {
                Long docId = ragDocumentMapper.selectIdByDocKeyForUpdate(docKey);
                if (docId == null) {
                    log.info("RAG delete skipped, document not found: docKey={}", docKey);
                    return;
                }

                // 删除该 doc_key 下所有版本的向量（保留历史策略下，一个 doc_key 会有多个 version 的向量）
                removeAllEmbeddingsByDocKey(docKey);

                // 删除文档行；外键 ON DELETE CASCADE 级联删除 rag_document_version
                int deletedRows = ragDocumentMapper.deleteById(docId);
                log.info("RAG document deleted: docKey={}, documentId={}, deletedRows={}",
                        docKey, docId, deletedRows);
            });
        } catch (RuntimeException e) {
            log.error("RAG delete failed: docKey={}", docKey, e);
            throw new BusinessException(500, "删除文档失败: " + docKey, e);
        }
    }

    /**
     * 入库结果：文档 id、版本号、chunk 数、是否复用已有版本（未重新 embedding）。
     */
    public record IngestResult(Long documentId, int version, int chunkCount, boolean reused) {
    }

    /**
     * 检索命中：来源文档 key、版本号、片段文本、相似度分数，
     * 以及用于 chunk 级评测和来源定位的切片序号、内容 hash、章节路径。
     *
     * @param score           向量检索的归一化余弦分数（0~1）；关键词独有候选没有向量分，使用 keywordScore 填充并由 retrievalSource=keyword 标记
     * @param chunkIndex      当前 ACTIVE 版本内的切片序号（0 开始；缺失时为 -1）
     * @param chunkHash       切片文本的 SHA-256（UTF-8，小写十六进制），用于内容级稳定标识
     * @param headingPath     切片所属 Markdown 章节路径；无章节时为空字符串
     * @param rerankScore     重排分数（bge-reranker-v2-m3 输出，0~1）；未经过重排时为 null
     * @param keywordScore    混合检索关键词加权得分（0~1）；仅向量召回时为 null
     * @param hybridScore     混合检索 RRF 融合分；未启用混合检索时为 null
     * @param retrievalSource 检索来源通道：vector / keyword / hybrid；未经过混合检索时为 null
     */
    public record SearchHit(
            String docKey,
            int version,
            String text,
            double score,
            int chunkIndex,
            String chunkHash,
            String headingPath,
            @JsonInclude(JsonInclude.Include.NON_NULL) Double rerankScore,
            @JsonInclude(JsonInclude.Include.NON_NULL) Double keywordScore,
            @JsonInclude(JsonInclude.Include.NON_NULL) Double hybridScore,
            @JsonInclude(JsonInclude.Include.NON_NULL) String retrievalSource) {

        /** 兼容未经过重排/混合检索的普通检索：rerankScore/keywordScore/hybridScore/retrievalSource 为空。 */
        public SearchHit(String docKey, int version, String text, double score,
                         int chunkIndex, String chunkHash, String headingPath) {
            this(docKey, version, text, score, chunkIndex, chunkHash, headingPath, null, null, null, null);
        }

        /** 兼容旧的 8 参数构造：只有重排分。 */
        public SearchHit(String docKey, int version, String text, double score,
                         int chunkIndex, String chunkHash, String headingPath, Double rerankScore) {
            this(docKey, version, text, score, chunkIndex, chunkHash, headingPath, rerankScore, null, null, null);
        }

        /** 兼容 10 参数构造（未带 retrievalSource）。 */
        public SearchHit(String docKey, int version, String text, double score,
                         int chunkIndex, String chunkHash, String headingPath,
                         Double rerankScore, Double keywordScore, Double hybridScore) {
            this(docKey, version, text, score, chunkIndex, chunkHash, headingPath,
                    rerankScore, keywordScore, hybridScore, null);
        }

        /** 重排后生成新的 SearchHit：保留向量 score、关键词分、混合分和来源通道，同时写入 rerankScore。 */
        public SearchHit withRerankScore(double rerankScore) {
            return new SearchHit(docKey, version, text, score, chunkIndex, chunkHash, headingPath,
                    rerankScore, keywordScore, hybridScore, retrievalSource);
        }

        /** 混合检索后写入关键词分和 RRF 融合分，retrievalSource 为空时按分数自动推断来源通道。 */
        public SearchHit withHybridScores(Double keywordScore, Double hybridScore) {
            String source = this.retrievalSource;
            if (source == null) {
                if (keywordScore != null && score > 0.0) {
                    source = "hybrid";
                } else if (keywordScore != null) {
                    source = "keyword";
                } else if (hybridScore != null) {
                    source = "vector";
                }
            }
            return withHybridScores(keywordScore, hybridScore, source);
        }

        /** 混合检索后写入关键词分、RRF 融合分和来源通道。 */
        public SearchHit withHybridScores(Double keywordScore, Double hybridScore, String retrievalSource) {
            return new SearchHit(docKey, version, text, score, chunkIndex, chunkHash, headingPath,
                    rerankScore, keywordScore, hybridScore, retrievalSource);
        }
    }

    /**
     * 文档列表项：文档基本信息 + 当前 ACTIVE 版本的向量化摘要。
     */
    public record DocumentSummary(
            Long documentId,
            String docKey,
            String title,
            String sourceType,
            Integer activeVersion,
            Integer chunkCount,
            String embeddingModel,
            Integer embeddingDimension,
            LocalDateTime activatedAt,
            LocalDateTime createdAt,
            LocalDateTime updatedAt) {
    }

    /**
     * 文档列表分页结果。
     */
    public record DocumentPage(List<DocumentSummary> items, long total, int page, int size) {
    }

    /**
     * 入库进度回调接口，默认全部为空操作；同步入库使用 {@link #NOOP}，异步任务 Worker 用其更新任务进度。
     */
    public interface IngestProgressListener {

        IngestProgressListener NOOP = new IngestProgressListener() {
        };

        default void onPhase(String phase) {
        }

        default void onTotalChunks(int totalChunks) {
        }

        default void onChunkProcessed(int processedChunks, int totalChunks) {
        }
    }

    /**
     * 短事务对本次入库给出的执行计划。
     */
    private enum PlanAction {
        /**
         * 命中现有 ACTIVE 版本：直接返回，不重新 embedding
         */
        REUSE_ACTIVE,
        /**
         * 命中现有 READY 版本：直接激活，不重新 embedding
         */
        REUSE_READY,
        /**
         * 复用 FAILED/超时 INGESTING 版本：清理该版本残留向量后重新 embedding（同 versionId/version）
         */
        RETRY_VERSION,
        /**
         * 新建版本：新文档 / 内容变化 / 配置变化 / force
         */
        NEW_VERSION
    }

    /**
     * 版本计划：documentId/versionId/version/chunkCount/reason（仅用于日志说明）。
     */
    private record VersionPlan(PlanAction action, Long documentId, Long versionId,
                               int version, int chunkCount, String reason) {
    }

    // ==================== 请求级幂等（Idempotency-Key） ====================

    /**
     * 请求级幂等占位/回放：
     * <ul>
     *   <li>首次请求：ON CONFLICT DO NOTHING 插入 PROCESSING 返回 null（继续执行入库）；</li>
     *   <li>已有 SUCCEEDED 且请求指纹相同：返回缓存结果（回放，不重复执行）；</li>
     *   <li>已有 PROCESSING 且租约未过期：409 处理中；租约过期：接管并重新执行；</li>
     *   <li>已有 FAILED 且指纹相同：重置 PROCESSING 允许重试；</li>
     *   <li>已有记录但请求指纹不同：409 幂等键冲突；</li>
     *   <li>已有记录已过期：覆盖为新请求重新执行。</li>
     * </ul>
     */
    private IngestResult claimIdempotencyOrReplay(String key, String requestFingerprint,
                                                  String docKey, String title) {
        return ragTransactionTemplate.execute(status -> {
            LocalDateTime now = LocalDateTime.now();
            LocalDateTime leaseExpiresAt = now.plus(idempotencyLease);
            LocalDateTime expiresAt = now.plus(idempotencyTtl);

            int inserted = ragIngestIdempotencyMapper.tryInsertProcessing(
                    key, requestFingerprint, leaseExpiresAt, expiresAt);
            if (inserted == 1) {
                log.info("RAG idempotency key claimed: idempotencyKey={}, requestFingerprint={}, "
                                + "status=PROCESSING, leaseExpiresAt={}, expiresAt={}, docKey={}",
                        key, requestFingerprint, leaseExpiresAt, expiresAt, docKey);
                return null;
            }

            RagIngestIdempotencyEntity existing = ragIngestIdempotencyMapper.selectByKeyForUpdate(key);
            if (existing == null) {
                // 极小概率：记录在 insert 冲突后、select 前被清理任务删除；重新尝试占位
                int retryInsert = ragIngestIdempotencyMapper.tryInsertProcessing(
                        key, requestFingerprint, leaseExpiresAt, expiresAt);
                if (retryInsert == 1) {
                    log.info("RAG idempotency key claimed after cleanup race: idempotencyKey={}, "
                            + "requestFingerprint={}, leaseExpiresAt={}", key, requestFingerprint, leaseExpiresAt);
                    return null;
                }
                log.warn("RAG idempotency key concurrent claim: idempotencyKey={}, docKey={}", key, docKey);
                throw new BusinessException(409, "幂等键正在并发处理中，请稍后重试");
            }

            // 过期记录：视为新请求，覆盖为新 PROCESSING（允许新请求指纹）
            if (existing.getExpiresAt() != null && !existing.getExpiresAt().isAfter(now)) {
                ragIngestIdempotencyMapper.restartProcessing(key, requestFingerprint, leaseExpiresAt, expiresAt);
                log.info("RAG idempotency expired record replaced: idempotencyKey={}, expiredAt={}, oldStatus={}, "
                                + "newRequestFingerprint={}, leaseExpiresAt={}",
                        key, existing.getExpiresAt(), existing.getStatus(), requestFingerprint, leaseExpiresAt);
                return null;
            }

            // 同 key 不同请求：拒绝
            if (!Objects.equals(existing.getRequestFingerprint(), requestFingerprint)) {
                log.warn("RAG idempotency conflict: idempotencyKey={}, expectedRequestFingerprint={}, "
                                + "actualRequestFingerprint={}, docKey={}, title={}",
                        key, existing.getRequestFingerprint(), requestFingerprint, docKey, title);
                throw new BusinessException(409, "幂等键冲突：相同 Idempotency-Key 被用于不同请求");
            }

            // 已完成：回放缓存结果
            if (IDEMPOTENCY_STATUS_SUCCEEDED.equals(existing.getStatus())) {
                IngestResult cached = new IngestResult(
                        existing.getDocumentId(),
                        existing.getVersion() == null ? 0 : existing.getVersion(),
                        existing.getChunkCount() == null ? 0 : existing.getChunkCount(),
                        Boolean.TRUE.equals(existing.getReused()));
                log.info("RAG idempotency replay: idempotencyKey={}, documentId={}, version={}, chunkCount={}, "
                                + "reused={}, expiresAt={}, docKey={}",
                        key, cached.documentId(), cached.version(), cached.chunkCount(), cached.reused(),
                        existing.getExpiresAt(), docKey);
                return cached;
            }

            // 处理中：租约未过期 -> 409；租约过期 -> 接管重试
            if (IDEMPOTENCY_STATUS_PROCESSING.equals(existing.getStatus())) {
                if (existing.getLeaseExpiresAt() != null && existing.getLeaseExpiresAt().isAfter(now)) {
                    log.warn("RAG idempotency in progress: idempotencyKey={}, leaseExpiresAt={}, "
                                    + "requestFingerprint={}, docKey={}, action=reject 409",
                            key, existing.getLeaseExpiresAt(), requestFingerprint, docKey);
                    throw new BusinessException(409, "相同幂等键的请求正在处理中，请稍后重试");
                }
                ragIngestIdempotencyMapper.restartProcessing(key, requestFingerprint, leaseExpiresAt, expiresAt);
                log.warn("RAG idempotency stale processing taken over: idempotencyKey={}, previousLeaseExpiresAt={}, "
                                + "newLeaseExpiresAt={}, requestFingerprint={}, docKey={}",
                        key, existing.getLeaseExpiresAt(), leaseExpiresAt, requestFingerprint, docKey);
                return null;
            }

            // 上次失败：允许同 key 重试
            if (IDEMPOTENCY_STATUS_FAILED.equals(existing.getStatus())) {
                ragIngestIdempotencyMapper.restartProcessing(key, requestFingerprint, leaseExpiresAt, expiresAt);
                log.info("RAG idempotency retry after failure: idempotencyKey={}, previousError={}, "
                                + "requestFingerprint={}, leaseExpiresAt={}",
                        key, truncate(existing.getErrorMessage(), 200), requestFingerprint, leaseExpiresAt);
                return null;
            }

            throw new IllegalStateException("Unknown idempotency status: " + existing.getStatus());
        });
    }

    /**
     * 入库成功：把结果写入幂等记录（SUCCEEDED）并刷新过期时间；写幂等记录失败只记错误日志，不影响已成功结果返回。
     */
    private void completeIdempotency(String key, IngestResult result) {
        try {
            LocalDateTime expiresAt = LocalDateTime.now().plus(idempotencyTtl);
            ragTransactionTemplate.executeWithoutResult(status ->
                    ragIngestIdempotencyMapper.markSucceeded(key, result.documentId(), result.version(),
                            result.chunkCount(), result.reused(), expiresAt));
            log.info("RAG idempotency succeeded: idempotencyKey={}, documentId={}, version={}, chunkCount={}, "
                            + "reused={}, expiresAt={}",
                    key, result.documentId(), result.version(), result.chunkCount(), result.reused(), expiresAt);
        } catch (RuntimeException e) {
            log.error("RAG idempotency mark SUCCEEDED failed (result still returned): idempotencyKey={}, "
                            + "documentId={}, version={}, chunkCount={}",
                    key, result.documentId(), result.version(), result.chunkCount(), e);
        }
    }

    /**
     * 入库失败：幂等记录置 FAILED（错误摘要截断到 500 字符），允许客户端用同一个 Idempotency-Key 重试。
     */
    private void failIdempotency(String key, RuntimeException cause) {
        String errorMessage = truncate(cause.getMessage(), 500);
        try {
            ragTransactionTemplate.executeWithoutResult(status ->
                    ragIngestIdempotencyMapper.markFailed(key, errorMessage));
            log.warn("RAG idempotency marked FAILED: idempotencyKey={}, error={}, action=same key can retry",
                    key, truncate(errorMessage, 200));
        } catch (RuntimeException e) {
            log.error("RAG idempotency mark FAILED failed: idempotencyKey={}, originalError={}",
                    key, errorMessage, e);
        }
    }

    // ==================== 切分 / 向量化 / 激活 / 失败清理 ====================

    private List<TextSegment> splitIntoSegments(String docKey, int version, String content,
                                                String chunkStrategy, String sourceFormat) {
        // doc_key / version 写入 Document metadata，切分器复制到每个 TextSegment 并追加 "index"；
        // rag_embedding 的生成列 doc_key/version/chunk_index 都依赖这些 metadata key
        Metadata metadata = Metadata.from(Map.of(
                "doc_key", docKey,
                "version", version));
        List<TextSegment> segments = ragDocumentChunker.split(
                Document.from(content, metadata), chunkStrategy, sourceFormat);
        if (segments == null || segments.isEmpty()) {
            throw new BusinessException(500, "文档切分结果为空");
        }
        log.info("RAG document chunked: docKey={}, version={}, sourceFormat={}, chunkStrategy={}, "
                        + "tokenizerModel={}, chunkSize={}, chunkOverlap={}, chunkUnit={}, segments={}",
                docKey, version, sourceFormat, chunkStrategy, tokenizerModel, chunkSize, chunkOverlap,
                RagDocumentChunker.STRATEGY_CHAR.equals(chunkStrategy) ? "chars" : "tokens", segments.size());
        return segments;
    }

    /**
     * 批量 embedding + 切片级内容缓存 + 写入 pgvector（向量级幂等）。
     *
     * <p>流程：
     * <ol>
     *   <li>按每个切片实际送去向量化的文本计算 SHA-256，相同 hash 的切片在文档内先归并；</li>
     *   <li>用 (chunk_hash, embedding_model, embedding_dimension) 批量查 rag_chunk_embedding_cache；</li>
     *   <li>缓存命中：直接复用缓存向量，并分批写入 rag_embedding；</li>
     *   <li>未命中：按“切片数量上限 + token 预算”动态组批，多个批次在共享有界线程池中并发执行
     *       {@code embeddingModel.embedAll}，每批带独立重试与退避；每批成功后立即写缓存，并按批写入
     *       rag_embedding（按 vector-store-batch-size 分片，避免一次性大事务）；</li>
     *   <li>embedding_id 仍由 docKey + version + chunkIndex 确定性生成，PgVector ON CONFLICT DO UPDATE
     *       保证重试覆盖写不产生重复向量。</li>
     * </ol>
     *
     * <p>注意：缓存只减少模型调用，不跳过正式向量表写入；缓存查询/写入/刷新异常均降级为 WARN，
     * 不影响入库正确性。缓存关闭（chat.rag.cache.enabled=false）时所有切片仍按批调用模型。
     */
    private void embedAndStore(String docKey, int version, List<TextSegment> segments,
                               IngestProgressListener progressListener) {
        int totalChunks = segments.size();
        if (totalChunks > maxChunks) {
            log.warn("RAG document has too many chunks: docKey={}, version={}, totalChunks={}, maxChunks={}",
                    docKey, version, totalChunks, maxChunks);
            throw new BusinessException(400,
                    "文档切片数量超过限制: " + maxChunks + "（当前 " + totalChunks + "）");
        }

        // 1) 切片文本 hash：必须和实际传给 embedding 的文本完全一致（不做 trim/大小写等改变语义的清洗）
        Map<String, List<Integer>> indexesByHash = new LinkedHashMap<>();
        for (int i = 0; i < totalChunks; i++) {
            String text = segments.get(i).text();
            String chunkHash = sha256Hex(text == null ? "" : text);
            indexesByHash.computeIfAbsent(chunkHash, key -> new ArrayList<>(1)).add(i);
        }

        // 2) 查缓存：只记录命中的 hash，等会统一映射回对应切片下标
        Map<String, Embedding> cachedEmbeddingsByHash = new HashMap<>();
        List<String> cacheHitHashes = new ArrayList<>();
        if (chunkEmbeddingCacheEnabled) {
            Map<String, Embedding> cached = loadCachedEmbeddings(indexesByHash.keySet(), docKey, version);
            for (String hash : indexesByHash.keySet()) {
                Embedding cachedEmbedding = cached.get(hash);
                if (cachedEmbedding != null) {
                    cachedEmbeddingsByHash.put(hash, cachedEmbedding);
                    cacheHitHashes.add(hash);
                }
            }
        }

        int processedChunks = 0;
        // 缓存命中向量先按 vector-store-batch-size 分片写入正式向量表；不调用向量模型
        if (!cacheHitHashes.isEmpty()) {
            List<Embedding> cacheHitEmbeddings = new ArrayList<>(cacheHitHashes.size());
            for (String hitHash : cacheHitHashes) {
                cacheHitEmbeddings.add(cachedEmbeddingsByHash.get(hitHash));
            }
            int hitChunks = writeVectorsForBatch(docKey, version, segments, indexesByHash,
                    cacheHitHashes, cacheHitEmbeddings);
            processedChunks += hitChunks;
            int finalCacheHitChunks = processedChunks;
            progressListener.onChunkProcessed(finalCacheHitChunks, totalChunks);
            log.info("RAG chunk embedding cache hit: docKey={}, version={}, totalChunks={}, cacheHitChunks={}, "
                            + "cacheMissChunks={}, cacheHitPercent={}, action=reuse cached vectors",
                    docKey, version, totalChunks, finalCacheHitChunks, totalChunks - finalCacheHitChunks,
                    percent(finalCacheHitChunks, totalChunks));
            touchCacheHashes(cacheHitHashes, docKey, version);
        }
        int cacheHitChunks = processedChunks;
        int cacheMissChunks = totalChunks - cacheHitChunks;

        // 3) 未命中切片按 hash 去重：同一文档出现相同文本只调用一次模型，结果再映射回所有切片下标
        List<Map.Entry<String, TextSegment>> missEntries = new ArrayList<>();
        for (Map.Entry<String, List<Integer>> entry : indexesByHash.entrySet()) {
            if (!cachedEmbeddingsByHash.containsKey(entry.getKey())) {
                missEntries.add(Map.entry(entry.getKey(), segments.get(entry.getValue().get(0))));
            }
        }
        // 缓存命中向量已写入正式向量表，释放内存；未命中 hash 集合已单独收集
        cachedEmbeddingsByHash.clear();
        int uniqueMissChunks = missEntries.size();
        List<EmbeddingBatch> batches = buildEmbeddingBatches(missEntries);
        int totalBatches = batches.size();
        long embedStartNanos = System.nanoTime();
        log.info("RAG vector embedding start: docKey={}, version={}, totalChunks={}, cacheEnabled={}, "
                        + "cacheHitChunks={}, cacheMissChunks={}, uniqueMissChunks={}, batchSize={}, "
                        + "batchMaxTokens={}, maxConcurrency={}, vectorStoreBatchSize={}, totalBatches={}",
                docKey, version, totalChunks, chunkEmbeddingCacheEnabled, cacheHitChunks, cacheMissChunks,
                uniqueMissChunks, embeddingBatchSize, embeddingBatchMaxTokens,
                embeddingBatchExecutor.getCorePoolSize(), vectorStoreBatchSize, totalBatches);

        if (totalBatches > 0) {
            // 并发提交全部批次：有界共享线程池控制同时进行的 embedAll 请求数；队列满时 CallerRunsPolicy 反压
            List<Future<EmbeddingBatchResult>> futures = new ArrayList<>(totalBatches);
            String traceId = TraceContext.currentTraceId();
            try {
                for (EmbeddingBatch batch : batches) {
                    futures.add(embeddingBatchExecutor.submit(
                            () -> TraceContext.callWithTraceId(traceId,
                                    () -> executeEmbeddingBatch(docKey, version, batch))));
                }
            } catch (RuntimeException e) {
                cancelEmbeddingFutures(futures);
                throw e;
            }

            // 按批次顺序等待结果：每批完成后立即写缓存（批内执行）并分批写入 pgvector，进度单调推进
            for (Future<EmbeddingBatchResult> future : futures) {
                EmbeddingBatchResult result = awaitEmbeddingBatch(future, futures);
                EmbeddingBatch batch = result.batch();
                int written = writeVectorsForBatch(docKey, version, segments, indexesByHash,
                        batch.hashes(), result.embeddings());
                processedChunks += written;
                int finalProcessedChunks = processedChunks;
                progressListener.onChunkProcessed(finalProcessedChunks, totalChunks);
                log.info("RAG embedding batch completed: docKey={}, version={}, batchIndex={}, batchStart={}, "
                                + "batchSize={}, estimatedTokens={}, totalChunks={}, uniqueMissChunks={}, "
                                + "totalBatches={}, attempts={}, costMs={}",
                        docKey, version, batch.batchIndex() + 1, batch.batchStart(),
                        batch.segments().size(), batch.estimatedTokens(), totalChunks, uniqueMissChunks,
                        totalBatches, result.attempts(), result.costMs());
            }
        } else if (chunkEmbeddingCacheEnabled) {
            log.info("RAG chunk embedding cache fully hit: docKey={}, version={}, totalChunks={}, "
                    + "action=skip embedding model", docKey, version, totalChunks);
        }

        if (processedChunks != totalChunks) {
            throw new BusinessException(500,
                    "向量写入数量不完整: expected=" + totalChunks + ", actual=" + processedChunks);
        }

        long embedCostMs = (System.nanoTime() - embedStartNanos) / 1_000_000L;
        log.info("RAG vector embedding completed: docKey={}, version={}, totalChunks={}, cacheHitChunks={}, "
                        + "cacheMissChunks={}, uniqueMissChunks={}, totalBatches={}, vectorStoreBatchSize={}, "
                        + "costMs={}",
                docKey, version, totalChunks, cacheHitChunks, cacheMissChunks, uniqueMissChunks,
                totalBatches, vectorStoreBatchSize, embedCostMs);
        progressListener.onPhase("WRITING_VECTORS");
    }

    /**
     * 按切片数量和 token 预算把未命中的唯一切片组批：任一维度超限就切下一批；
     * 单个切片超过 token 预算时仍单独成批（交给模型处理或由上游限制正文大小），避免死循环。
     */
    private List<EmbeddingBatch> buildEmbeddingBatches(List<Map.Entry<String, TextSegment>> missEntries) {
        List<EmbeddingBatch> batches = new ArrayList<>();
        if (missEntries == null || missEntries.isEmpty()) {
            return batches;
        }
        List<String> hashes = new ArrayList<>();
        List<TextSegment> batchSegments = new ArrayList<>();
        int estimatedTokens = 0;
        int batchStart = 0;
        int batchIndex = 0;
        for (int i = 0; i < missEntries.size(); i++) {
            Map.Entry<String, TextSegment> entry = missEntries.get(i);
            int entryTokens = ragDocumentChunker.estimateTokens(
                    entry.getValue() == null ? "" : entry.getValue().text());
            if (!hashes.isEmpty()
                    && (hashes.size() >= embeddingBatchSize
                    || estimatedTokens + entryTokens > embeddingBatchMaxTokens)) {
                batches.add(new EmbeddingBatch(batchIndex++, batchStart,
                        List.copyOf(hashes), List.copyOf(batchSegments), estimatedTokens));
                hashes.clear();
                batchSegments.clear();
                estimatedTokens = 0;
                batchStart = i;
            }
            if (hashes.isEmpty()) {
                batchStart = i;
            }
            hashes.add(entry.getKey());
            batchSegments.add(entry.getValue());
            estimatedTokens += entryTokens;
            if (hashes.size() >= embeddingBatchSize || estimatedTokens >= embeddingBatchMaxTokens) {
                batches.add(new EmbeddingBatch(batchIndex++, batchStart,
                        List.copyOf(hashes), List.copyOf(batchSegments), estimatedTokens));
                hashes.clear();
                batchSegments.clear();
                estimatedTokens = 0;
                batchStart = i + 1;
            }
        }
        if (!hashes.isEmpty()) {
            batches.add(new EmbeddingBatch(batchIndex, batchStart,
                    List.copyOf(hashes), List.copyOf(batchSegments), estimatedTokens));
        }
        return batches;
    }

    /**
     * 执行单批 embedding：调用 embedAll → 校验返回数量/维度 → 每批成功后立即写缓存。
     * 批级失败按 embedding-batch-retries / embedding-batch-retry-backoff 重试，避免整篇文档重跑。
     */
    private EmbeddingBatchResult executeEmbeddingBatch(String docKey, int version, EmbeddingBatch batch) {
        int maxAttempts = embeddingBatchRetries + 1;
        RuntimeException lastError = null;
        for (int attempt = 1; attempt <= maxAttempts; attempt++) {
            long batchStartNanos = System.nanoTime();
            try {
                List<TextSegment> batchSegments = batch.segments();
                log.debug("RAG embedding batch call start: docKey={}, version={}, batchIndex={}, batchStart={}, "
                                + "batchSize={}, estimatedTokens={}, attempt={}",
                        docKey, version, batch.batchIndex() + 1, batch.batchStart(),
                        batchSegments.size(), batch.estimatedTokens(), attempt);
                Response<List<Embedding>> response = embeddingModel.embedAll(batchSegments);
                List<Embedding> batchEmbeddings = response == null ? null : response.content();
                if (batchEmbeddings == null) {
                    throw new BusinessException(500,
                            "Embedding 批量调用返回为空: batch=" + (batch.batchIndex() + 1));
                }
                if (batchEmbeddings.size() != batchSegments.size()) {
                    throw new BusinessException(500,
                            "Embedding 批量调用返回数量不匹配: expected=" + batchSegments.size()
                                    + ", actual=" + batchEmbeddings.size());
                }

                List<RagChunkEmbeddingCacheEntity> newCacheEntries = new ArrayList<>(batchSegments.size());
                for (int j = 0; j < batchSegments.size(); j++) {
                    String hash = batch.hashes().get(j);
                    Embedding embedding = batchEmbeddings.get(j);
                    if (embedding == null) {
                        throw new BusinessException(500, "Embedding 批量调用返回空向量: chunkHash=" + hash);
                    }
                    if (embedding.vector() == null || embedding.dimension() != embeddingDimension) {
                        throw new BusinessException(500,
                                "Embedding 维度不匹配: expected=" + embeddingDimension
                                        + ", actual=" + (embedding.vector() == null ? null : embedding.dimension()));
                    }
                    if (chunkEmbeddingCacheEnabled) {
                        newCacheEntries.add(buildCacheEntity(hash, embedding));
                    }
                }
                // 每批成功后立即写缓存：后续批次失败/进程崩溃时已完成批次下次重试可直接命中
                if (chunkEmbeddingCacheEnabled && !newCacheEntries.isEmpty()) {
                    upsertCacheEntries(newCacheEntries, docKey, version);
                }
                long costMs = (System.nanoTime() - batchStartNanos) / 1_000_000L;
                return new EmbeddingBatchResult(batch, batchEmbeddings, costMs, attempt);
            } catch (RuntimeException e) {
                lastError = e;
                if (attempt < maxAttempts) {
                    long backoffMs = embeddingBatchRetryBackoff.toMillis();
                    log.warn("RAG embedding batch failed, retrying: docKey={}, version={}, batchIndex={}, "
                                    + "batchStart={}, batchSize={}, attempt={}, maxAttempts={}, backoffMs={}, error={}",
                            docKey, version, batch.batchIndex() + 1, batch.batchStart(),
                            batch.segments().size(), attempt, maxAttempts, backoffMs, e.getMessage());
                    if (backoffMs > 0) {
                        try {
                            Thread.sleep(backoffMs);
                        } catch (InterruptedException ie) {
                            Thread.currentThread().interrupt();
                            throw new BusinessException(500, "Embedding 批次重试被中断", ie);
                        }
                    }
                }
            }
        }
        throw lastError == null ? new BusinessException(500, "Embedding 批次执行失败") : lastError;
    }

    /**
     * 等待单批结果；任一批次失败/中断时取消其余未完成批次，避免继续消耗模型调用。
     */
    private static EmbeddingBatchResult awaitEmbeddingBatch(
            Future<EmbeddingBatchResult> future, List<Future<EmbeddingBatchResult>> allFutures) {
        try {
            return future.get();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            cancelEmbeddingFutures(allFutures);
            throw new BusinessException(500, "Embedding 批次等待被中断");
        } catch (ExecutionException e) {
            cancelEmbeddingFutures(allFutures);
            Throwable cause = e.getCause();
            if (cause instanceof RuntimeException runtimeException) {
                throw runtimeException;
            }
            throw new BusinessException(500,
                    "Embedding 批次执行失败: " + (cause == null ? e.getMessage() : cause.getMessage()), cause);
        } catch (RuntimeException e) {
            // CancellationException 等运行时异常：同样取消其余批次
            cancelEmbeddingFutures(allFutures);
            throw e;
        }
    }

    private static void cancelEmbeddingFutures(List<Future<EmbeddingBatchResult>> futures) {
        for (Future<?> future : futures) {
            if (future != null && !future.isDone()) {
                future.cancel(true);
            }
        }
    }

    /**
     * 把一批 embedding 结果按 hash 映射回所有对应切片下标，用确定性 embedding_id 批量写入 rag_embedding。
     * 每累计 vector-store-batch-size 条就 flush 一次，避免一次性 addAll 事务/内存过大；返回写入切片数。
     */
    private int writeVectorsForBatch(String docKey, int version, List<TextSegment> segments,
                                     Map<String, List<Integer>> indexesByHash,
                                     List<String> hashes, List<Embedding> embeddings) {
        int written = 0;
        List<String> ids = new ArrayList<>(Math.min(vectorStoreBatchSize, 64));
        List<Embedding> batchEmbeddings = new ArrayList<>(Math.min(vectorStoreBatchSize, 64));
        List<TextSegment> batchSegments = new ArrayList<>(Math.min(vectorStoreBatchSize, 64));
        for (int h = 0; h < hashes.size(); h++) {
            String hash = hashes.get(h);
            Embedding embedding = embeddings.get(h);
            List<Integer> indexes = indexesByHash.get(hash);
            if (indexes == null || indexes.isEmpty()) {
                continue;
            }
            if (embedding == null) {
                throw new BusinessException(500, "Embedding 结果缺失: chunkHash=" + hash);
            }
            for (int index : indexes) {
                int chunkIndex = resolveChunkIndex(segments.get(index), index);
                String embeddingId = deterministicEmbeddingId(docKey, version, chunkIndex);
                ids.add(embeddingId);
                batchEmbeddings.add(embedding);
                batchSegments.add(segments.get(index));
                written++;
                log.debug("RAG vector prepared: docKey={}, version={}, chunkIndex={}, embeddingId={}, textChars={}",
                        docKey, version, chunkIndex, embeddingId,
                        segments.get(index).text() == null ? 0 : segments.get(index).text().length());
                if (ids.size() >= vectorStoreBatchSize) {
                    flushVectorBatch(docKey, version, ids, batchEmbeddings, batchSegments, written);
                }
            }
        }
        flushVectorBatch(docKey, version, ids, batchEmbeddings, batchSegments, written);
        return written;
    }

    /**
     * 写入一批向量到 pgvector（ON CONFLICT DO UPDATE 幂等覆盖），写完后清空复用缓冲列表。
     */
    private void flushVectorBatch(String docKey, int version, List<String> ids,
                                  List<Embedding> batchEmbeddings, List<TextSegment> batchSegments,
                                  int totalWritten) {
        if (ids.isEmpty()) {
            return;
        }
        embeddingStore.addAll(ids, batchEmbeddings, batchSegments);
        log.debug("RAG vector store batch upserted: docKey={}, version={}, batchSize={}, totalWritten={}",
                docKey, version, ids.size(), totalWritten);
        ids.clear();
        batchEmbeddings.clear();
        batchSegments.clear();
    }

    private record EmbeddingBatch(int batchIndex, int batchStart,
                                  List<String> hashes, List<TextSegment> segments, int estimatedTokens) {
    }

    private record EmbeddingBatchResult(EmbeddingBatch batch, List<Embedding> embeddings,
                                        long costMs, int attempts) {
    }

    /**
     * 批量查询缓存：按 chunk_hash + 模型 + 维度精确匹配，返回 chunkHash -> Embedding。
     * 查询/解码异常一律降级为“未命中”（返回已成功解析的部分或空 map），不能阻塞入库；
     * 缓存行向量长度不合法时忽略该行并记录 WARN，后续该 hash 重新计算后会覆盖修正。
     */
    private Map<String, Embedding> loadCachedEmbeddings(Collection<String> chunkHashes,
                                                        String docKey, int version) {
        Map<String, Embedding> result = new HashMap<>();
        if (chunkHashes == null || chunkHashes.isEmpty()) {
            return result;
        }
        List<String> hashList = new ArrayList<>(chunkHashes);
        for (int start = 0; start < hashList.size(); start += CACHE_QUERY_BATCH_SIZE) {
            int end = Math.min(start + CACHE_QUERY_BATCH_SIZE, hashList.size());
            List<String> batch = hashList.subList(start, end);
            try {
                List<RagChunkEmbeddingCacheEntity> rows = ragChunkEmbeddingCacheMapper.selectByChunkHashes(
                        batch, embeddingModelName, embeddingDimension);
                if (rows == null || rows.isEmpty()) {
                    continue;
                }
                for (RagChunkEmbeddingCacheEntity row : rows) {
                    if (row == null || row.getChunkHash() == null) {
                        continue;
                    }
                    float[] vector = decodeVector(row.getEmbedding(), embeddingDimension);
                    if (vector == null) {
                        log.warn("RAG chunk cache entry invalid, ignored: docKey={}, version={}, chunkHash={}, "
                                        + "expectedBytes={}, actualBytes={}",
                                docKey, version, row.getChunkHash(), embeddingDimension * Float.BYTES,
                                row.getEmbedding() == null ? 0 : row.getEmbedding().length);
                        continue;
                    }
                    result.put(row.getChunkHash(), Embedding.from(vector));
                }
            } catch (RuntimeException e) {
                // 缓存查询失败按未命中处理：继续调用向量模型，保证入库可用
                log.warn("RAG chunk cache lookup failed, fallback to embedding model: docKey={}, version={}, "
                                + "queryBatchSize={}, reason={}",
                        docKey, version, batch.size(), e.getMessage(), e);
            }
        }
        return result;
    }

    /**
     * 批量刷新命中缓存的 last_accessed_at；失败只记 WARN，不影响入库结果。
     */
    private void touchCacheHashes(List<String> chunkHashes, String docKey, int version) {
        if (!chunkEmbeddingCacheEnabled || chunkHashes == null || chunkHashes.isEmpty()) {
            return;
        }
        LocalDateTime cutoff = LocalDateTime.now().minus(cacheTouchInterval);
        for (int start = 0; start < chunkHashes.size(); start += CACHE_QUERY_BATCH_SIZE) {
            int end = Math.min(start + CACHE_QUERY_BATCH_SIZE, chunkHashes.size());
            List<String> batch = chunkHashes.subList(start, end);
            try {
                // 只刷新超过 touch-interval 的缓存行，避免每次命中都 UPDATE 造成写放大
                ragChunkEmbeddingCacheMapper.touchByChunkHashes(
                        batch, embeddingModelName, embeddingDimension, cutoff);
            } catch (RuntimeException e) {
                log.warn("RAG chunk cache touch failed (ignored): docKey={}, version={}, batchSize={}, reason={}",
                        docKey, version, batch.size(), e.getMessage(), e);
            }
        }
    }

    /**
     * 批量写入新计算的向量到缓存表；失败只记 WARN（当前入库仍使用刚拿到的向量继续写入 rag_embedding）。
     */
    private void upsertCacheEntries(List<RagChunkEmbeddingCacheEntity> entries, String docKey, int version) {
        try {
            int affected = ragChunkEmbeddingCacheMapper.batchUpsert(entries);
            log.debug("RAG chunk embedding cache upserted: docKey={}, version={}, entries={}, affected={}",
                    docKey, version, entries.size(), affected);
        } catch (RuntimeException e) {
            log.warn("RAG chunk cache write failed (ignored): docKey={}, version={}, entries={}, reason={}",
                    docKey, version, entries.size(), e.getMessage(), e);
        }
    }

    /**
     * 构造缓存行：只保存文本 hash/模型/维度/向量二进制，不保存正文原文
     */
    private RagChunkEmbeddingCacheEntity buildCacheEntity(String chunkHash, Embedding embedding) {
        RagChunkEmbeddingCacheEntity entity = new RagChunkEmbeddingCacheEntity();
        entity.setChunkHash(chunkHash);
        entity.setEmbeddingModel(embeddingModelName);
        entity.setEmbeddingDimension(embeddingDimension);
        entity.setEmbedding(encodeVector(embedding.vector()));
        return entity;
    }

    /**
     * 向量编码：float32 little-endian 二进制；1024 维固定 4096 字节，比 JSON 体积更小且精度无损
     */
    private static byte[] encodeVector(float[] vector) {
        ByteBuffer buffer = ByteBuffer.allocate(vector.length * Float.BYTES).order(ByteOrder.LITTLE_ENDIAN);
        for (float value : vector) {
            buffer.putFloat(value);
        }
        return buffer.array();
    }

    /**
     * 向量解码：bytea 长度必须正好等于维度 * 4 字节，否则视为缓存损坏返回 null（按未命中处理）。
     */
    private static float[] decodeVector(byte[] bytes, int dimension) {
        if (bytes == null || bytes.length != dimension * Float.BYTES) {
            return null;
        }
        ByteBuffer buffer = ByteBuffer.wrap(bytes).order(ByteOrder.LITTLE_ENDIAN);
        float[] vector = new float[dimension];
        for (int i = 0; i < dimension; i++) {
            vector[i] = buffer.getFloat();
        }
        return vector;
    }

    private static int percent(int part, int total) {
        return total <= 0 ? 0 : (int) Math.round(part * 100.0 / total);
    }

    /**
     * 从 segment metadata 的 "index" 解析 chunk 序号（与数据库生成列 chunk_index 一致），缺失时用循环下标兜底
     */
    private int resolveChunkIndex(TextSegment segment, int fallback) {
        String raw = segment.metadata().getString("index");
        if (raw != null) {
            try {
                return Integer.parseInt(raw);
            } catch (NumberFormatException ignored) {
                // 非法 index 用循环下标兜底，不影响写入
            }
        }
        return fallback;
    }

    /**
     * 确定性 embedding_id：相同 docKey/version/chunkIndex 每次生成同一个 UUID（跨 JVM 稳定）
     */
    private static String deterministicEmbeddingId(String docKey, int version, int chunkIndex) {
        String seed = "rag-embedding:" + docKey + ":" + version + ":" + chunkIndex;
        return UUID.nameUUIDFromBytes(seed.getBytes(StandardCharsets.UTF_8)).toString();
    }

    /**
     * 短事务激活版本：旧 ACTIVE -> ARCHIVED，新版本 -> ACTIVE，同步 rag_document.active_version。
     * 返回切换前的 activeVersion（仅用于日志；旧版本向量先保留，由 RagCleanupTask 按版本保留策略清理）。
     */
    private Integer activateVersion(Long documentId, Long versionId, int version) {
        return ragTransactionTemplate.execute(status -> {
            RagDocumentEntity document = ragDocumentMapper.selectById(documentId);
            Integer previousActiveVersion = document == null ? null : document.getActiveVersion();

            ragDocumentVersionMapper.archiveActiveVersions(documentId);
            ragDocumentVersionMapper.activate(versionId);
            ragDocumentMapper.updateActiveVersion(documentId, version);
            return previousActiveVersion;
        });
    }

    private void logOldVersionArchived(String docKey, Integer previousActiveVersion, int newVersion) {
        if (previousActiveVersion != null && previousActiveVersion != newVersion) {
            log.info("RAG old version archived: docKey={}, previousActiveVersion={}, newActiveVersion={}, "
                    + "vectorPolicy=retained (old vectors kept for history)", docKey, previousActiveVersion, newVersion);
        }
    }

    /**
     * 按 metadata 过滤删除某文档某版本的全部向量（失败补偿/失败版本重试清理用）。
     */
    private void removeVersionEmbeddings(String docKey, int version) {
        Filter filter = metadataKey("doc_key").isEqualTo(docKey)
                .and(metadataKey("version").isEqualTo(version));
        embeddingStore.removeAll(filter);
    }

    /**
     * 删除某文档所有版本的向量（删除文档接口用）。
     */
    private void removeAllEmbeddingsByDocKey(String docKey) {
        embeddingStore.removeAll(metadataKey("doc_key").isEqualTo(docKey));
    }

    /**
     * 入库失败兜底：清理本版本已写向量 + 版本记录置 FAILED + 记录补偿结果日志。
     * 两步各自捕获异常，保证清理失败不掩盖原始异常。
     */
    private void handleIngestFailure(String docKey, VersionPlan plan, RuntimeException cause) {
        log.error("RAG ingest failed: docKey={}, version={}, versionId={}, action={}, reason={}",
                docKey, plan.version(), plan.versionId(), plan.action(), plan.reason(), cause);

        boolean vectorCleanupOk = true;
        try {
            removeVersionEmbeddings(docKey, plan.version());
        } catch (RuntimeException cleanupError) {
            vectorCleanupOk = false;
            log.warn("RAG ingest failure vector cleanup failed: docKey={}, version={}, versionId={}",
                    docKey, plan.version(), plan.versionId(), cleanupError);
        }

        boolean statusUpdateOk = true;
        try {
            ragDocumentVersionMapper.updateStatus(
                    plan.versionId(), RagDocumentVersionStatus.FAILED, truncate(cause.getMessage(), 500));
        } catch (RuntimeException statusError) {
            statusUpdateOk = false;
            log.error("RAG ingest failure mark FAILED failed: docKey={}, version={}, versionId={}",
                    docKey, plan.version(), plan.versionId(), statusError);
        }

        log.info("RAG ingest failure compensation finished: docKey={}, version={}, versionId={}, "
                        + "vectorCleanupOk={}, statusUpdateOk={}, retryPolicy=reuse same version",
                docKey, plan.version(), plan.versionId(), vectorCleanupOk, statusUpdateOk);
    }

    // ==================== 校验 / 工具方法 ====================

    static String normalizeIdempotencyKey(String idempotencyKey) {
        if (idempotencyKey == null) {
            return null;
        }
        String trimmed = idempotencyKey.trim();
        if (trimmed.isEmpty()) {
            return null;
        }
        if (!IDEMPOTENCY_KEY_PATTERN.matcher(trimmed).matches()) {
            throw new BusinessException(400,
                    "Idempotency-Key 长度需在 1~128 且只能包含字母、数字及 _ . : -");
        }
        return trimmed;
    }

    /**
     * 内容指纹：正文 hash + 影响向量结果的全部配置（embedding 模型/维度、切分大小/重叠、
     * 切分策略 CHAR/TOKEN/MARKDOWN、tokenizer 模型、来源格式），标题不参与（标题变化不重嵌入）。
     * 任何一项变化都会产生新版本，避免不同切分方式产生的切片/向量混用。
     */
    private String contentFingerprint(String contentHash, String chunkStrategy, String sourceFormat) {
        return sha256Hex("content=" + contentHash
                + "|embeddingModel=" + embeddingModelName
                + "|embeddingDimension=" + embeddingDimension
                + "|chunkSize=" + chunkSize
                + "|chunkOverlap=" + chunkOverlap
                + "|chunkStrategy=" + chunkStrategy
                + "|tokenizerModel=" + tokenizerModel
                + "|sourceFormat=" + sourceFormat);
    }

    public static void validateDocKey(String docKey) {
        if (docKey == null || docKey.isBlank() || docKey.length() > 128) {
            throw new BusinessException(400, "docKey 不能为空且长度不能超过 128");
        }
    }

    public static void validateTitle(String title) {
        if (title == null || title.isBlank() || title.length() > 255) {
            throw new BusinessException(400, "title 不能为空且长度不能超过 255");
        }
    }

    /**
     * 统一正文校验：同步 JSON、异步 JSON 提交、文件解析后的文本以及 Worker 最终入库都走这里。
     * 长度按 Java 字符数计算（UTF-16 单元），限制在配置 chat.rag.ingest.max-content-chars。
     */
    static void validateIngestArgs(String docKey, String title, String content, int maxContentChars) {
        validateDocKey(docKey);
        validateTitle(title);
        if (content == null || content.isBlank()) {
            throw new BusinessException(400, "content 不能为空");
        }
        if (content.length() > maxContentChars) {
            log.warn("RAG content too large: contentChars={}, maxContentChars={}",
                    content.length(), maxContentChars);
            throw new BusinessException(400,
                    "文档正文超过最大长度限制: " + maxContentChars + " 字符（当前 " + content.length() + " 字符）");
        }
    }

    /**
     * 计算字节序列的 SHA-256 十六进制小写摘要（64 位）；上传文件指纹使用原始字节。
     */
    static String sha256Hex(byte[] bytes) {
        try {
            MessageDigest digest = MessageDigest.getInstance("SHA-256");
            byte[] hash = digest.digest(bytes);
            return HexFormat.of().formatHex(hash);
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("SHA-256 algorithm not available", e);
        }
    }

    /**
     * 计算 UTF-8 文本的 SHA-256 十六进制小写摘要（64 位）
     */
    static String sha256Hex(String content) {
        return sha256Hex(content.getBytes(StandardCharsets.UTF_8));
    }

    static String truncate(String message, int maxLength) {
        if (message == null || message.isBlank()) {
            return "unknown error";
        }
        return message.length() <= maxLength ? message : message.substring(0, maxLength);
    }

    /**
     * 查询问题最大字符数，防止超大问题拖垮 embedding 调用
     */
    private static final int SEARCH_QUERY_MAX_CHARS = 2000;

    /**
     * 单次最多返回条数上限，避免一次性返回过多片段
     */
    private static final int SEARCH_MAX_RESULTS_LIMIT = 20;


    /**
     * 语义检索：问题向量化后按余弦相似度检索 pgvector。
     *
     * <p>检索前先查 rag_document 的当前 active_version，并构造
     * (doc_key = ? AND version = active_version) 的过滤条件，
     * 避免召回已归档旧版本的向量。
     *
     * <p>查询改写：embedding 之前通过 {@link RagQueryRewriter} 做规则清洗和可选大模型单次改写；
     * 改写失败会自动回退原始问题，因此检索接口可用性不依赖改写是否成功。
     *
     * <p>注意：PgVectorEmbeddingStore 返回的 score 是归一化余弦分数，
     * 范围 0~1（原始余弦相似度 = 2 * score - 1）；minScore 按这个 score 过滤。
     */
    public List<SearchHit> search(String query, int maxResults, double minScore, String docKey) {
        long startNanos = System.nanoTime();

        // 第 1 步：参数校验 + 查询当前 ACTIVE 文档（公共准备逻辑）
        SearchPreparation preparation = prepareSearch(query, docKey, maxResults, minScore);
        if (preparation.activeVersionByDocKey().isEmpty()) {
            log.info("RAG 检索跳过: 没有可检索的 ACTIVE 文档, docKey={}, 原始问题长度={}",
                    preparation.normalizedDocKey(), preparation.normalizedQuery().length());
            return List.of();
        }

        // 第 2 步：查询改写（普通检索接口在 RagService 内部完成；Graph 接口在 rewrite 节点完成）
        RagQueryRewriter.RewriteResult rewriteResult =
                ragQueryRewriter.rewrite(preparation.normalizedQuery(), preparation.normalizedDocKey());
        String retrievalQuery = rewriteResult.effectiveQuery();
        log.info("RAG 检索使用查询改写结果: docKey={}, 原始问题长度={}, 检索查询长度={}, 策略={}, 是否回退={}",
                preparation.normalizedDocKey(), preparation.normalizedQuery().length(), retrievalQuery.length(),
                rewriteResult.strategyLabel(), rewriteResult.fallback());

        // 第 3 步：问题向量化 + pgvector 余弦检索 + ACTIVE 版本过滤 + 结果映射
        return executeSearch(preparation, retrievalQuery, rewriteResult.strategyLabel(),
                rewriteResult.fallback(), maxResults, minScore, startNanos);
    }

    /**
     * Graph 编排专用检索入口：查询改写已经在 Graph 的 rewrite 节点完成，这里只做
     * 参数校验、ACTIVE 文档查询、问题向量化、pgvector 余弦检索和结果映射，避免重复改写。
     *
     * <p>Graph 节点里能看到“查询改写”和“向量检索”分开的代码入口：
     * <ul>
     *   <li>rewrite 节点：{@link RagQueryRewriter#rewrite(String, String)}</li>
     *   <li>retrieve 节点：本方法（内部调用 embeddingModel.embed + embeddingStore.search）</li>
     * </ul>
     */
    public List<SearchHit> searchWithRewrittenQuery(String query, String rewrittenQuery,
                                                    int maxResults, double minScore, String docKey) {
        long startNanos = System.nanoTime();

        // 第 1 步：参数校验 + 查询当前 ACTIVE 文档
        SearchPreparation preparation = prepareSearch(query, docKey, maxResults, minScore);
        if (preparation.activeVersionByDocKey().isEmpty()) {
            log.info("RAG 检索跳过: 没有可检索的 ACTIVE 文档, docKey={}, 原始问题长度={}",
                    preparation.normalizedDocKey(), preparation.normalizedQuery().length());
            return List.of();
        }

        // 第 2 步：使用 Graph rewrite 节点传入的检索查询；为空或超长时回退原始问题
        String retrievalQuery = rewrittenQuery == null ? "" : rewrittenQuery.trim();
        if (retrievalQuery.isEmpty() || retrievalQuery.length() > SEARCH_QUERY_MAX_CHARS) {
            retrievalQuery = preparation.normalizedQuery();
        }
        log.info("RAG 检索使用 Graph 查询改写结果: docKey={}, 原始问题长度={}, 检索查询长度={}",
                preparation.normalizedDocKey(), preparation.normalizedQuery().length(), retrievalQuery.length());

        // 第 3 步：问题向量化 + pgvector 余弦检索 + ACTIVE 版本过滤 + 结果映射
        return executeSearch(preparation, retrievalQuery, "GRAPH_REWRITE", false,
                maxResults, minScore, startNanos);
    }

    /**
     * 相邻切片扩展（轻量 context window）：对排序最靠前的锚点片段，补充同 docKey + version 下
     * chunkIndex ± window 的相邻切片，缓解答案被切分到相邻两个 chunk 时上下文不完整的问题。
     *
     * <p>规则：
     * <ul>
     *   <li>只对排序最靠前的 maxAnchors 个锚点扩展，避免整篇文档被拉进来；</li>
     *   <li>相邻片段继承锚点的向量 score 作为展示分，rerankScore 保持 null（未经过重排）；</li>
     *   <li>按 docKey + version + chunkIndex 去重，原片段全部保留，结果总片段数不超过 maxHits；</li>
     *   <li>查询失败只记录 WARN 并返回原片段列表，不影响主流程。</li>
     * </ul>
     */
    public List<SearchHit> expandNeighborChunks(List<SearchHit> hits, int window, int maxAnchors, int maxHits) {
        if (hits == null || hits.isEmpty() || window <= 0 || maxHits <= hits.size()) {
            return hits == null ? List.of() : hits;
        }
        long startNanos = System.nanoTime();
        int anchorLimit = Math.min(Math.max(1, maxAnchors), hits.size());
        int neighborBudget = maxHits - hits.size();
        try {
            Set<String> existingKeys = new HashSet<>();
            for (SearchHit hit : hits) {
                existingKeys.add(neighborKey(hit.docKey(), hit.version(), hit.chunkIndex()));
            }

            // 先收集所有锚点需要查询的相邻 chunkIndex（按 docKey+version 分组），再统一查库，
            // 避免每个锚点/每个偏移量单独发 SQL。
            Map<String, NeighborGroup> groups = new LinkedHashMap<>();
            Set<String> targetKeys = new LinkedHashSet<>();
            for (int i = 0; i < anchorLimit; i++) {
                SearchHit anchor = hits.get(i);
                if (anchor.chunkIndex() < 0) {
                    continue;
                }
                for (int offset = -window; offset <= window; offset++) {
                    if (offset == 0) {
                        continue;
                    }
                    int neighborIndex = anchor.chunkIndex() + offset;
                    if (neighborIndex < 0) {
                        continue;
                    }
                    String targetKey = neighborKey(anchor.docKey(), anchor.version(), neighborIndex);
                    if (existingKeys.contains(targetKey) || !targetKeys.add(targetKey)) {
                        continue;
                    }
                    String groupKey = (anchor.docKey() == null ? "" : anchor.docKey()) + "|" + anchor.version();
                    NeighborGroup group = groups.computeIfAbsent(groupKey,
                            k -> new NeighborGroup(anchor.docKey(), anchor.version(), new LinkedHashSet<>()));
                    group.chunkIndices().add(neighborIndex);
                }
            }
            if (groups.isEmpty()) {
                log.debug("RAG 相邻切片扩展跳过: 无可用相邻切片候选, window={}, 锚点数={}, 输入片段数={}",
                        window, anchorLimit, hits.size());
                return hits;
            }

            Map<String, NeighborRow> fetched = fetchNeighborRows(groups);

            // 重建顺序：每个锚点后紧跟其相邻片段（按 chunkIndex 升序），原片段全部保留；
            // neighborBudget 预留了原片段位置，不会因为插入邻居而丢掉原有 TopK 片段。
            List<SearchHit> expanded = new ArrayList<>(Math.min(maxHits, hits.size() + fetched.size()));
            Set<String> addedKeys = new HashSet<>();
            int addedNeighbors = 0;
            for (int i = 0; i < hits.size(); i++) {
                SearchHit anchor = hits.get(i);
                String anchorKey = neighborKey(anchor.docKey(), anchor.version(), anchor.chunkIndex());
                if (addedKeys.add(anchorKey)) {
                    expanded.add(anchor);
                }
                if (i >= anchorLimit || anchor.chunkIndex() < 0) {
                    continue;
                }
                for (int offset = -window; offset <= window && addedNeighbors < neighborBudget; offset++) {
                    if (offset == 0) {
                        continue;
                    }
                    int neighborIndex = anchor.chunkIndex() + offset;
                    if (neighborIndex < 0) {
                        continue;
                    }
                    String targetKey = neighborKey(anchor.docKey(), anchor.version(), neighborIndex);
                    if (addedKeys.contains(targetKey)) {
                        continue;
                    }
                    NeighborRow row = fetched.get(targetKey);
                    if (row == null) {
                        continue;
                    }
                    SearchHit neighborHit = new SearchHit(
                            row.docKey(), row.version(), row.text(), anchor.score(),
                            row.chunkIndex(), sha256Hex(row.text()),
                            row.headingPath() == null ? "" : row.headingPath());
                    addedKeys.add(targetKey);
                    expanded.add(neighborHit);
                    addedNeighbors++;
                    if (log.isDebugEnabled()) {
                        log.debug("RAG 相邻切片扩展新增: 锚点序号={}, 锚点docKey={}, 锚点chunkIndex={}, 邻居chunkIndex={}, 继承锚点向量分={}",
                                i, anchor.docKey(), anchor.chunkIndex(), row.chunkIndex(), anchor.score());
                    }
                }
            }
            if (addedNeighbors == 0) {
                log.debug("RAG 相邻切片扩展完成: 无新增相邻切片, window={}, 锚点数={}, 输入片段数={}, 耗时={}ms",
                        window, anchorLimit, hits.size(), (System.nanoTime() - startNanos) / 1_000_000);
                return hits;
            }
            log.info("RAG 相邻切片扩展完成: window={}, 锚点数={}, 待查邻居数={}, 实际新增={}, 输入片段数={}, 扩展后片段数={}, 耗时={}ms",
                    window, anchorLimit, targetKeys.size(), addedNeighbors, hits.size(), expanded.size(),
                    (System.nanoTime() - startNanos) / 1_000_000);
            return expanded;
        } catch (RuntimeException e) {
            log.warn("RAG 相邻切片扩展失败，返回原片段列表: window={}, 锚点数={}, 输入片段数={}, 异常类型={}, 异常信息={}",
                    window, anchorLimit, hits.size(), e.getClass().getSimpleName(), e.getMessage());
            return hits;
        }
    }

    /**
     * 按 (docKey, version) 分组查询相邻切片正文；使用 ragJdbcTemplate 绑定 RAG PostgreSQL 数据源，
     * 走 (doc_key, version, chunk_index) 唯一索引。空文本行忽略。
     */
    private Map<String, NeighborRow> fetchNeighborRows(Map<String, NeighborGroup> groups) {
        Map<String, NeighborRow> fetched = new HashMap<>();
        for (NeighborGroup group : groups.values()) {
            StringBuilder placeholders = new StringBuilder();
            List<Object> params = new ArrayList<>();
            params.add(group.docKey());
            params.add(group.version());
            int i = 0;
            for (Integer chunkIndex : group.chunkIndices()) {
                if (i++ > 0) {
                    placeholders.append(", ");
                }
                placeholders.append('?');
                params.add(chunkIndex);
            }
            String sql = "SELECT doc_key, version, chunk_index, text, metadata->>'heading_path' AS heading_path "
                    + "FROM rag_embedding WHERE doc_key = ? AND version = ? AND chunk_index IN (" + placeholders + ")";
            List<NeighborRow> rows = ragJdbcTemplate.query(sql, (rs, rowNum) -> {
                String text = rs.getString("text");
                if (text == null || text.isBlank()) {
                    return null;
                }
                return new NeighborRow(
                        rs.getString("doc_key"),
                        rs.getInt("version"),
                        rs.getInt("chunk_index"),
                        text,
                        rs.getString("heading_path"));
            }, params.toArray());
            for (NeighborRow row : rows) {
                if (row != null) {
                    fetched.put(neighborKey(row.docKey(), row.version(), row.chunkIndex()), row);
                }
            }
        }
        return fetched;
    }

    /** 相邻切片去重键：docKey + version + chunkIndex。 */
    private static String neighborKey(String docKey, int version, int chunkIndex) {
        return (docKey == null ? "" : docKey) + "|" + version + "|" + chunkIndex;
    }

    /** 同一 docKey + version 下待查询的相邻 chunkIndex 集合。 */
    private record NeighborGroup(String docKey, int version, Set<Integer> chunkIndices) {
    }

    /** 相邻切片查询结果行。 */
    private record NeighborRow(String docKey, int version, int chunkIndex, String text, String headingPath) {
    }

    /**
     * 检索公共准备：参数校验 + 查询当前 ACTIVE 文档。
     * 不包含查询改写和向量检索，便于普通检索与 Graph 检索复用同一套校验/版本过滤逻辑。
     */
    private SearchPreparation prepareSearch(String query, String docKey, int maxResults, double minScore) {
        // 参数校验：不合法直接 400，不要进入模型和数据库查询
        String normalizedQuery = query == null ? null : query.trim();
        if (normalizedQuery == null || normalizedQuery.isEmpty()) {
            throw new BusinessException(400, "query 不能为空");
        }
        if (normalizedQuery.length() > SEARCH_QUERY_MAX_CHARS) {
            throw new BusinessException(400,
                    "query 长度不能超过 " + SEARCH_QUERY_MAX_CHARS + " 字符");
        }
        if (maxResults < 1 || maxResults > SEARCH_MAX_RESULTS_LIMIT) {
            throw new BusinessException(400,
                    "maxResults 必须在 1 到 " + SEARCH_MAX_RESULTS_LIMIT + " 之间");
        }
        if (Double.isNaN(minScore) || minScore < 0.0 || minScore > 1.0) {
            throw new BusinessException(400, "minScore 必须在 0 到 1 之间");
        }

        String normalizedDocKey = docKey == null ? null : docKey.trim();
        if (normalizedDocKey != null && normalizedDocKey.isEmpty()) {
            normalizedDocKey = null;
        }
        if (normalizedDocKey != null && normalizedDocKey.length() > 128) {
            throw new BusinessException(400, "docKey 长度不能超过 128");
        }

        // 查当前 ACTIVE 文档。没有可检索文档就不用浪费一次 embedding 调用
        List<RagDocumentEntity> activeDocuments =
                ragDocumentMapper.selectActiveDocuments(normalizedDocKey);
        Map<String, Integer> activeVersionByDocKey = new HashMap<>();
        for (RagDocumentEntity document : activeDocuments) {
            if (document.getDocKey() != null && document.getActiveVersion() != null) {
                activeVersionByDocKey.put(document.getDocKey(), document.getActiveVersion());
            }
        }
        return new SearchPreparation(normalizedQuery, normalizedDocKey, activeDocuments, activeVersionByDocKey);
    }

    /**
     * 执行向量检索的公共部分：embedding -> pgvector 余弦检索 -> ACTIVE 版本过滤 -> SearchHit 映射。
     */
    private List<SearchHit> executeSearch(SearchPreparation preparation, String retrievalQuery,
                                          String strategyLabel, boolean fallback,
                                          int maxResults, double minScore, long startNanos) {
        String normalizedQuery = preparation.normalizedQuery();
        String normalizedDocKey = preparation.normalizedDocKey();
        List<RagDocumentEntity> activeDocuments = preparation.activeDocuments();
        Map<String, Integer> activeVersionByDocKey = preparation.activeVersionByDocKey();

        // 构造过滤条件：每篇文档的 doc_key + 当前 active_version 必须同时匹配
        Filter activeVersionFilter = buildActiveVersionFilter(activeDocuments);

        // 混合检索：关键词召回只依赖检索查询 + ACTIVE 版本信息，和问题向量化/向量检索互不依赖。
        // 先把关键词 SQL 提交到 ragSearchExecutor，与 embedding + pgvector 检索并行执行，融合前再等待结果；
        // 这样关键词通道的 DB 延迟被 embedding/向量检索耗时覆盖，不再与两路召回串行累加。
        List<String> hybridKeywordTerms = List.of();
        CompletableFuture<List<KeywordCandidate>> keywordCandidatesFuture = null;
        if (hybridEnabled) {
            // 关键词并集：原始问题保留精确字面 token（工具名/编号/英文缩写），改写查询补充清洗/扩展后的检索词；
            // LLM 改写可能丢掉原始字面 token，只用 retrievalQuery 提取会让关键词通道漏召回。
            hybridKeywordTerms = extractKeywordTerms(normalizedQuery, retrievalQuery);
            if (hybridKeywordTerms.isEmpty()) {
                log.info("RAG 混合检索跳过关键词召回: 未提取到关键词, docKey={}, 原始问题长度={}, 检索查询长度={}",
                        normalizedDocKey, normalizedQuery.length(), retrievalQuery.length());
            } else {
                List<String> termsForTask = hybridKeywordTerms;
                String phraseForTask = normalizeKeywordPhrase(normalizedQuery);
                String traceId = TraceContext.currentTraceId();
                // 关键词 SQL 在独立线程执行，显式透传 traceId（MDC），保证并行线程日志能和请求日志串联
                keywordCandidatesFuture = CompletableFuture.supplyAsync(
                        () -> searchKeywordCandidatesWithTrace(preparation, termsForTask, phraseForTask, traceId, normalizedDocKey),
                        ragSearchExecutor);
                log.info("RAG 混合检索关键词召回已提交并行执行: docKey={}, 关键词数={}, 原始问题长度={}, 检索查询长度={}",
                        normalizedDocKey, hybridKeywordTerms.size(),
                        normalizedQuery.length(), retrievalQuery.length());
                if (log.isDebugEnabled()) {
                    log.debug("RAG 混合检索关键词并集: docKey={}, 关键词={}",
                            normalizedDocKey, hybridKeywordTerms);
                }
            }
        }

        // 问题向量化：必须和入库使用同一个 EmbeddingModel/维度；使用改写后的检索查询。
        // 查询向量缓存命中时直接复用 Redis 中的向量，避免重复调用 embedding 模型（结果与实时计算一致）。
        long embedStartNanos = System.nanoTime();
        Embedding queryEmbedding;
        boolean embeddingCacheHit = false;
        try {
            QueryEmbeddingResult embeddingResult = embedQueryWithCache(retrievalQuery, normalizedDocKey);
            queryEmbedding = embeddingResult.embedding();
            embeddingCacheHit = embeddingResult.cacheHit();
        } catch (RuntimeException e) {
            log.error("RAG 检索问题向量化失败: docKey={}, 原始问题长度={}, 检索查询长度={}, 活跃文档数={}",
                    normalizedDocKey, normalizedQuery.length(), retrievalQuery.length(),
                    activeVersionByDocKey.size(), e);
            throw new BusinessException(500, "向量检索失败: 问题向量化失败", e);
        }
        if (queryEmbedding == null) {
            log.error("RAG 检索问题向量为空: docKey={}, 原始问题长度={}, 检索查询长度={}",
                    normalizedDocKey, normalizedQuery.length(), retrievalQuery.length());
            throw new BusinessException(500, "向量检索失败: 问题向量为空");
        }
        if (queryEmbedding.dimension() != embeddingDimension) {
            log.error("RAG 检索问题向量维度不一致: 期望维度={}, 实际维度={}",
                    embeddingDimension, queryEmbedding.dimension());
            throw new BusinessException(500, "向量检索失败: 查询向量维度与向量库不一致");
        }
        log.info("RAG 检索问题向量化完成: docKey={}, 原始问题长度={}, 检索查询长度={}, 向量维度={}, 缓存命中={}, 耗时={}ms",
                normalizedDocKey, normalizedQuery.length(), retrievalQuery.length(),
                queryEmbedding.dimension(), embeddingCacheHit, (System.nanoTime() - embedStartNanos) / 1_000_000);

        // 调用向量库检索：maxResults / minScore / active_version 过滤一起传；
        // PgVectorEmbeddingStore 底层使用余弦距离 <=>，返回归一化余弦分数 score
        EmbeddingSearchRequest searchRequest = EmbeddingSearchRequest.builder()
                .queryEmbedding(queryEmbedding)
                .maxResults(maxResults)
                .minScore(minScore)
                .filter(activeVersionFilter)
                .build();

        List<EmbeddingMatch<TextSegment>> matches;
        try {
            EmbeddingSearchResult<TextSegment> searchResult = embeddingStore.search(searchRequest);
            matches = searchResult == null || searchResult.matches() == null
                    ? List.of() : searchResult.matches();
        } catch (RuntimeException e) {
            log.error("RAG 向量检索失败: docKey={}, 活跃文档数={}, maxResults={}, minScore={}",
                    normalizedDocKey, activeVersionByDocKey.size(), maxResults, minScore, e);
            throw new BusinessException(500, "向量检索失败", e);
        }

        // 映射结果：过滤掉缺少 metadata 的异常向量，并二次校验版本仍在 ACTIVE 集合
        List<SearchHit> hits = new ArrayList<>(matches.size());
        for (EmbeddingMatch<TextSegment> match : matches) {
            TextSegment segment = match.embedded();
            if (segment == null) {
                continue;
            }
            Metadata metadata = segment.metadata();
            String hitDocKey = metadata == null ? null : metadata.getString("doc_key");
            Integer hitVersion = metadata == null ? null : metadata.getInteger("version");
            if (hitDocKey == null || hitVersion == null) {
                log.warn("RAG 检索结果忽略: 缺少 metadata 中的 doc_key/version, embeddingId={}",
                        match.embeddingId());
                continue;
            }
            Integer expectedVersion = activeVersionByDocKey.get(hitDocKey);
            if (!Objects.equals(expectedVersion, hitVersion)) {
                log.warn("RAG 检索结果忽略: 不是当前 ACTIVE 版本, docKey={}, version={}, activeVersion={}",
                        hitDocKey, hitVersion, expectedVersion);
                continue;
            }
            double score = match.score() == null ? 0.0 : match.score();
            // chunk 级评测/引用定位字段：index 来自切分器 metadata，与 rag_embedding.chunk_index 一致；
            // chunkHash 与切片缓存使用同一 SHA-256 算法；headingPath 来自 Markdown 章节解析。
            int chunkIndex = resolveChunkIndex(segment, -1);
            String chunkHash = sha256Hex(segment.text() == null ? "" : segment.text());
            String headingPath = metadata.getString("heading_path");
            hits.add(new SearchHit(
                    hitDocKey,
                    hitVersion,
                    segment.text(),
                    score,
                    chunkIndex,
                    chunkHash,
                    headingPath == null ? "" : headingPath));
        }

        // 混合检索：向量召回（语义相似） + 关键词召回（精确词/编号/工具名），按 RRF 融合后再交给重排或返回。
        // 关键词召回已在向量化前并行提交，这里等待并行结果后再融合；
        // 任务异常/关键词 SQL 失败都已在任务内部降级为空列表，融合步骤会保留纯向量结果。
        if (hybridEnabled && !hybridKeywordTerms.isEmpty()) {
            List<KeywordCandidate> keywordCandidates = awaitKeywordCandidates(
                    keywordCandidatesFuture, normalizedDocKey, hybridKeywordTerms, hits.size());
            hits = fuseHybridResults(hits, hybridKeywordTerms, keywordCandidates, maxResults);
        }

        double topScore = hits.stream().mapToDouble(SearchHit::score).max().orElse(0.0);
        log.info("RAG 检索完成: docKey={}, 活跃文档数={}, maxResults={}, minScore={}, "
                        + "原始问题长度={}, 检索查询长度={}, 改写策略={}, 是否回退={}, "
                        + "混合检索={}, 关键词数={}, 命中数={}, 最高分={}, 总耗时={}ms",
                normalizedDocKey, activeVersionByDocKey.size(), maxResults, minScore,
                normalizedQuery.length(), retrievalQuery.length(), strategyLabel,
                fallback, hybridEnabled, hybridKeywordTerms.size(), hits.size(), topScore,
                (System.nanoTime() - startNanos) / 1_000_000);
        return hits;
    }

    /**
     * 混合检索融合：向量候选 + 关键词候选按 RRF（Reciprocal Rank Fusion）合并。
     *
     * <p>融合公式：score = vectorWeight / (rrfK + 向量排名) + keywordWeight / (rrfK + 关键词排名)。
     * 向量候选保留原始余弦 score；关键词独有候选的 score 记为 0，同时返回 keywordScore/hybridScore，
     * 后续 rerank 会按重排分重新排序。关键词 SQL 失败时记录 WARN 并降级为纯向量结果，不影响检索可用性。
     *
     * <p>关键词召回已由 executeSearch 在向量化阶段并行提交，这里只负责等待结果后的融合：
     * terms 来自「原始问题 + 改写后检索查询」并集，keywordCandidates 由调用方传入。
     */
    private List<SearchHit> fuseHybridResults(List<SearchHit> vectorHits,
                                             List<String> terms,
                                             List<KeywordCandidate> keywordCandidates,
                                             int maxResults) {
        long startNanos = System.nanoTime();
        if (terms == null || terms.isEmpty()) {
            log.info("RAG 混合检索跳过: 未提取到关键词, 向量候选数={}", vectorHits.size());
            return vectorHits;
        }
        if (keywordCandidates == null || keywordCandidates.isEmpty()) {
            log.info("RAG 混合检索未命中关键词候选，保留向量结果: 向量候选数={}, 关键词数={}",
                    vectorHits.size(), terms.size());
            return vectorHits;
        }

        Map<String, HybridFusion> fused = new LinkedHashMap<>();
        for (int i = 0; i < vectorHits.size(); i++) {
            SearchHit hit = vectorHits.get(i);
            String key = hybridCandidateKey(hit.docKey(), hit.version(), hit.chunkIndex(), hit.chunkHash());
            HybridFusion entry = fused.computeIfAbsent(key, k -> new HybridFusion(hit));
            entry.vectorRank = i + 1;
        }
        for (int i = 0; i < keywordCandidates.size(); i++) {
            KeywordCandidate candidate = keywordCandidates.get(i);
            String key = hybridCandidateKey(candidate.docKey(), candidate.version(),
                    candidate.chunkIndex(), candidate.chunkHash());
            HybridFusion entry = fused.get(key);
            if (entry == null) {
                entry = new HybridFusion(null);
                fused.put(key, entry);
            }
            entry.keywordCandidate = candidate;
            entry.keywordRank = i + 1;
        }

        List<HybridFusion> ordered = new ArrayList<>(fused.values());
        for (HybridFusion entry : ordered) {
            double score = 0.0;
            if (entry.vectorRank != null) {
                score += hybridVectorWeight / (hybridRrfK + entry.vectorRank);
            }
            if (entry.keywordRank != null) {
                score += hybridKeywordWeight / (hybridRrfK + entry.keywordRank);
            }
            entry.hybridScore = score;
        }
        ordered.sort((a, b) -> Double.compare(b.hybridScore, a.hybridScore));

        List<SearchHit> result = new ArrayList<>(Math.min(maxResults, ordered.size()));
        int keywordOnlyOutputCount = 0;
        for (HybridFusion entry : ordered) {
            if (result.size() >= maxResults) {
                break;
            }
            SearchHit base = entry.vectorHit;
            String retrievalSource;
            if (base == null) {
                KeywordCandidate candidate = entry.keywordCandidate;
                // 关键词独有候选没有向量分：用 keywordScore（0~1）作为对外展示分，并由 retrievalSource=keyword 明确标记，
                // 避免前端看到 score=0 误解为无关片段；下游 gate/回退过滤也因此有一致的 0~1 置信分。
                base = new SearchHit(candidate.docKey(), candidate.version(), candidate.text(),
                        Math.min(1.0, Math.max(0.0, candidate.keywordScore())),
                        candidate.chunkIndex(), candidate.chunkHash(),
                        candidate.headingPath() == null ? "" : candidate.headingPath());
                retrievalSource = "keyword";
                keywordOnlyOutputCount++;
            } else if (entry.keywordCandidate != null) {
                retrievalSource = "hybrid";
            } else {
                retrievalSource = "vector";
            }
            Double keywordScore = entry.keywordCandidate == null
                    ? null : entry.keywordCandidate.keywordScore();
            result.add(base.withHybridScores(keywordScore, entry.hybridScore, retrievalSource));
        }

        log.info("RAG 混合检索融合完成: 关键词数={}, 向量候选数={}, 关键词候选数={}, 融合候选数={}, 输出数={}, 关键词独有输出数={}, 耗时={}ms",
                terms.size(), vectorHits.size(), keywordCandidates.size(), ordered.size(),
                result.size(), keywordOnlyOutputCount, (System.nanoTime() - startNanos) / 1_000_000);
        return result;
    }

    /**
     * 从「原始问题 + 改写后检索查询」提取关键词并集：英文/数字 token + 中文连续片段 bigram。
     *
     * <p>originalQuery 保留用户原始字面 token（工具名、编号、英文缩写等），避免 LLM 查询改写丢失精确词；
     * rewrittenQuery 补充改写后更适合检索的表述。两段文本的 token 按出现顺序去重，统一受
     * {@code chat.rag.retrieval.hybrid.max-keyword-terms} 上限约束。
     * 只用于关键词召回，不改变向量召回使用的 retrievalQuery。
     */
    private List<String> extractKeywordTerms(String originalQuery, String rewrittenQuery) {
        return extractKeywordTerms(originalQuery, rewrittenQuery, hybridMaxKeywordTerms);
    }

    /**
     * 关键词并集提取的可测试入口：先原始问题（保留精确字面 token），再改写后查询，按上限去重。
     */
    static List<String> extractKeywordTerms(String originalQuery, String rewrittenQuery, int maxTerms) {
        LinkedHashSet<String> terms = new LinkedHashSet<>();
        // 先提取原始问题，保证精确字面 token 在达到上限前优先进入关键词集合
        collectKeywordTerms(originalQuery, terms, maxTerms);
        // 再补充改写后查询，直到达到上限；collectKeywordTerms 内部对已存在的 token 自动去重
        if (terms.size() < maxTerms) {
            collectKeywordTerms(rewrittenQuery, terms, maxTerms);
        }
        return new ArrayList<>(terms);
    }

    /**
     * 从单段文本收集关键词到共享集合：英文/数字 token + 中文连续片段 bigram。
     * 仅向集合加入尚未存在且不命中停用词的 token，达到 hybridMaxKeywordTerms 后停止。
     */
    private static void collectKeywordTerms(String query, LinkedHashSet<String> terms, int maxTerms) {
        if (query == null || query.isBlank() || terms.size() >= maxTerms) {
            return;
        }
        String normalized = Normalizer.normalize(query, Normalizer.Form.NFKC).toLowerCase(Locale.ROOT);

        Matcher enMatcher = HYBRID_EN_TERM_PATTERN.matcher(normalized);
        while (enMatcher.find() && terms.size() < maxTerms) {
            String token = enMatcher.group();
            if (!HYBRID_EN_STOPWORDS.contains(token)) {
                terms.add(token);
            }
        }

        Matcher cjkMatcher = HYBRID_CJK_RUN_PATTERN.matcher(normalized);
        while (cjkMatcher.find() && terms.size() < maxTerms) {
            String cleaned = cjkMatcher.group().replaceAll("[的了吗呢么什哪怎]", "");
            for (int i = 0; i + 1 < cleaned.length() && terms.size() < maxTerms; i++) {
                String bigram = cleaned.substring(i, i + 2);
                if (!HYBRID_CJK_STOP_BIGRAMS.contains(bigram)) {
                    terms.add(bigram);
                }
            }
        }
    }

    /**
     * 在并行线程中执行关键词 SQL 召回，并透传请求线程的 traceId（MDC），保证关键词召回日志能与请求日志串联。
     * 任务内部异常不向上抛：记录 WARN 并返回空列表，由融合步骤保留纯向量结果。
     */
    private List<KeywordCandidate> searchKeywordCandidatesWithTrace(SearchPreparation preparation,
                                                                    List<String> terms,
                                                                    String phrase,
                                                                    String traceId,
                                                                    String docKey) {
        try {
            if (traceId == null || traceId.isBlank()) {
                return searchKeywordCandidates(preparation, terms, phrase);
            }
            return TraceContext.callWithTraceId(traceId,
                    () -> searchKeywordCandidates(preparation, terms, phrase));
        } catch (Exception e) {
            log.warn("RAG 混合检索关键词召回并行任务异常，降级为纯向量结果: docKey={}, 关键词数={}, 异常类型={}, 异常信息={}",
                    docKey, terms.size(), e.getClass().getSimpleName(), e.getMessage());
            return List.of();
        }
    }

    /**
     * 等待并行关键词召回任务完成；任务异常时降级为空列表，随后融合步骤保留纯向量结果。
     * 等待耗时打到 DEBUG（混合检索开启时才需要观察并行是否真正重叠）。
     */
    private List<KeywordCandidate> awaitKeywordCandidates(CompletableFuture<List<KeywordCandidate>> future,
                                                          String docKey,
                                                          List<String> terms,
                                                          int vectorHitCount) {
        if (future == null) {
            return List.of();
        }
        long startNanos = System.nanoTime();
        try {
            List<KeywordCandidate> candidates = future.join();
            if (log.isDebugEnabled()) {
                log.debug("RAG 混合检索等待关键词任务完成: docKey={}, 关键词数={}, 向量候选数={}, 等待耗时={}ms, 关键词候选数={}",
                        docKey, terms.size(), vectorHitCount,
                        (System.nanoTime() - startNanos) / 1_000_000,
                        candidates == null ? 0 : candidates.size());
            }
            return candidates == null ? List.of() : candidates;
        } catch (RuntimeException e) {
            log.warn("RAG 混合检索等待关键词召回失败，降级为纯向量结果: docKey={}, 关键词数={}, 向量候选数={}, 异常类型={}, 异常信息={}",
                    docKey, terms.size(), vectorHitCount, e.getClass().getSimpleName(), e.getMessage());
            return List.of();
        }
    }

    /**
     * 关键词召回：直接查询 RAG PostgreSQL 数据库的 rag_embedding，限定当前 ACTIVE 的 doc_key + version，
     * 用 ILIKE 匹配关键词，并按命中关键词数（term_hits）降序取候选。
     * 依赖 V8 迁移创建的 pg_trgm GIN 索引；SQL 异常时降级为纯向量检索。
     */
    private List<KeywordCandidate> searchKeywordCandidates(SearchPreparation preparation,
                                                           List<String> terms,
                                                           String phrase) {
        Map<String, Integer> activeVersionByDocKey = preparation.activeVersionByDocKey();
        if (activeVersionByDocKey.isEmpty() || terms.isEmpty()) {
            return List.of();
        }
        long startNanos = System.nanoTime();
        List<String> likePatterns = new ArrayList<>(terms.size());
        for (String term : terms) {
            likePatterns.add("%" + escapeLike(term) + "%");
        }

        List<Object> params = new ArrayList<>();
        // SQL 占位符参数顺序必须和文本中 ? 出现顺序一致：先 SELECT 中的 CASE，再 WHERE，再 LIMIT。
        StringBuilder termScoreExpr = new StringBuilder();
        for (int i = 0; i < likePatterns.size(); i++) {
            if (i > 0) {
                termScoreExpr.append(" + ");
            }
            termScoreExpr.append("(CASE WHEN text ILIKE ? ESCAPE '\\' THEN 1 ELSE 0 END)");
            params.add(likePatterns.get(i));
        }

        StringBuilder activeClause = new StringBuilder();
        boolean first = true;
        for (Map.Entry<String, Integer> entry : activeVersionByDocKey.entrySet()) {
            if (!first) {
                activeClause.append(" OR ");
            }
            first = false;
            activeClause.append("(doc_key = ? AND version = ?)");
            params.add(entry.getKey());
            params.add(entry.getValue());
        }
        // WHERE 使用单个正则匹配一次完成候选过滤，命中 pg_trgm GIN 索引（~* 支持索引），
        // 避免原来 WHERE 中 N 个 ILIKE 与 SELECT 中 N 个 ILIKE 重复计算；CASE 只在正则命中的行上统计每个 term 命中数。
        params.add(buildKeywordRegex(terms));
        params.add(hybridKeywordPoolLimit);

        String sql = "SELECT doc_key, version, text, metadata->>'index' AS chunk_index, "
                + "metadata->>'heading_path' AS heading_path, (" + termScoreExpr + ") AS term_hits "
                + "FROM rag_embedding WHERE (" + activeClause + ") AND (text ~* ?) "
                + "ORDER BY term_hits DESC, length(text) ASC LIMIT ?";
        try {
            List<KeywordCandidate> pool = ragJdbcTemplate.query(sql, (rs, rowNum) -> {
                String text = rs.getString("text");
                if (text == null) {
                    return null;
                }
                int chunkIndex = parseKeywordChunkIndex(rs.getString("chunk_index"));
                int termHits = rs.getInt("term_hits");
                String headingPath = rs.getString("heading_path");
                double keywordScore = scoreKeywordCandidate(
                        text, headingPath, termHits, terms, phrase,
                        hybridHeadingTermWeight, hybridPhraseBoost);
                return new KeywordCandidate(
                        rs.getString("doc_key"),
                        rs.getInt("version"),
                        text,
                        chunkIndex,
                        sha256Hex(text),
                        headingPath,
                        keywordScore);
            }, params.toArray());

            List<KeywordCandidate> nonNull = new ArrayList<>(pool.size());
            for (KeywordCandidate row : pool) {
                if (row != null) {
                    nonNull.add(row);
                }
            }
            // SQL 的 term_hits 只按正文命中数排序取池；Java 侧再按加权得分（正文 + heading_path + 完整短语）
            // 重新排序，确保章节标题命中/完整短语命中的片段优先进入关键词候选。
            nonNull.sort((a, b) -> {
                int scoreCompare = Double.compare(b.keywordScore(), a.keywordScore());
                if (scoreCompare != 0) {
                    return scoreCompare;
                }
                int lengthCompare = Integer.compare(
                        a.text() == null ? 0 : a.text().length(),
                        b.text() == null ? 0 : b.text().length());
                if (lengthCompare != 0) {
                    return lengthCompare;
                }
                return Long.compare(a.chunkIndex(), b.chunkIndex());
            });
            List<KeywordCandidate> candidates = new ArrayList<>(Math.min(hybridKeywordCandidateTopK, nonNull.size()));
            for (KeywordCandidate row : nonNull) {
                if (candidates.size() >= hybridKeywordCandidateTopK) {
                    break;
                }
                candidates.add(row);
            }
            log.info("RAG 混合检索关键词召回完成: docKey={}, 关键词数={}, 短语加权={}, 池候选数={}, 输出候选数={}, 耗时={}ms",
                    preparation.normalizedDocKey(), terms.size(),
                    phrase != null && !phrase.isBlank(), nonNull.size(), candidates.size(),
                    (System.nanoTime() - startNanos) / 1_000_000);
            if (log.isDebugEnabled()) {
                for (KeywordCandidate candidate : candidates) {
                    log.debug("RAG 混合检索关键词候选: docKey={}, chunkIndex={}, keywordScore={}, headingPath={}",
                            candidate.docKey(), candidate.chunkIndex(),
                            String.format("%.4f", candidate.keywordScore()),
                            candidate.headingPath());
                }
            }
            return candidates;
        } catch (RuntimeException e) {
            log.warn("RAG 混合检索关键词召回失败，降级为纯向量结果: docKey={}, 关键词数={}, 异常类型={}, 异常信息={}",
                    preparation.normalizedDocKey(), terms.size(), e.getClass().getSimpleName(), e.getMessage());
            return List.of();
        }
    }

    /**
     * 关键词候选加权打分：正文命中 term 数（权重 1）+ heading_path 命中 term 数（headingWeight）
     * + 完整短语命中正文或标题（phraseBoost），最终归一化到 0~1 并截断上限。
     */
    static double scoreKeywordCandidate(String text, String headingPath, int bodyTermHits,
                                        List<String> terms, String phrase,
                                        double headingWeight, double phraseBoost) {
        if (terms == null || terms.isEmpty()) {
            return 0.0;
        }
        String normalizedText = normalizeForKeywordMatch(text);
        String normalizedHeading = normalizeForKeywordMatch(headingPath);
        int headingHits = 0;
        for (String term : terms) {
            if (normalizedHeading.contains(term)) {
                headingHits++;
            }
        }
        boolean phraseHit = phrase != null && phrase.length() >= 2
                && (normalizedText.contains(phrase) || normalizedHeading.contains(phrase));
        double weighted = bodyTermHits + headingWeight * headingHits + (phraseHit ? phraseBoost : 0.0);
        double normalized = weighted / terms.size();
        if (normalized > 1.0) {
            normalized = 1.0;
        }
        if (normalized < 0.0) {
            normalized = 0.0;
        }
        return normalized;
    }

    private static String normalizeForKeywordMatch(String value) {
        if (value == null || value.isBlank()) {
            return "";
        }
        return Normalizer.normalize(value, Normalizer.Form.NFKC)
                .toLowerCase(Locale.ROOT)
                .replaceAll("\\s+", " ");
    }

    /** 完整短语：原始问题做 NFKC + 小写 + 空白折叠，长度 >= 2 时才参与短语加分。 */
    private static String normalizeKeywordPhrase(String query) {
        if (query == null || query.isBlank()) {
            return null;
        }
        String normalized = normalizeForKeywordMatch(query).trim();
        return normalized.length() >= 2 ? normalized : null;
    }

    /** 把关键词转成 PostgreSQL 正则备选表达式；转义正则元字符，避免用户输入破坏正则语法。 */
    private static String buildKeywordRegex(List<String> terms) {
        StringBuilder regex = new StringBuilder("(");
        for (int i = 0; i < terms.size(); i++) {
            if (i > 0) {
                regex.append('|');
            }
            regex.append(escapeRegex(terms.get(i)));
        }
        regex.append(')');
        return regex.toString();
    }

    private static String escapeRegex(String value) {
        return value.replaceAll("([\\\\.^$|?*+()\\[\\]{}])", "\\\\$1");
    }

    private int parseKeywordChunkIndex(String raw) {
        if (raw == null || raw.isBlank()) {
            return -1;
        }
        try {
            return Integer.parseInt(raw.trim());
        } catch (NumberFormatException e) {
            return -1;
        }
    }

    private String escapeLike(String term) {
        return term.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_");
    }

    /**
     * 查询向量 Redis 缓存：key = 前缀 + embedding 模型 + 维度 + sha256(retrievalQuery)，
     * value 为逗号分隔的 float 数组。Redis 故障时降级为直接调用 embedding 模型（WARN 节流），不影响检索正确性。
     */
    private QueryEmbeddingResult embedQueryWithCache(String retrievalQuery, String docKey) {
        String cacheKey = queryEmbeddingCacheKeyPrefix + embeddingModelName + ":" + embeddingDimension
                + ":" + sha256Hex(retrievalQuery);
        if (queryEmbeddingCacheEnabled && stringRedisTemplate != null) {
            try {
                String cached = stringRedisTemplate.opsForValue().get(cacheKey);
                if (cached != null && !cached.isBlank()) {
                    Embedding cachedEmbedding = parseCachedEmbedding(cached);
                    if (cachedEmbedding != null && cachedEmbedding.dimension() == embeddingDimension) {
                        log.debug("RAG 查询向量缓存命中: docKey={}, key={}", docKey, cacheKey);
                        return new QueryEmbeddingResult(cachedEmbedding, true);
                    }
                    // 维度不一致/内容损坏视为脏缓存，删除后重新计算
                    stringRedisTemplate.delete(cacheKey);
                    log.warn("RAG 查询向量缓存内容无效，已清理并重新向量化: docKey={}, key={}", docKey, cacheKey);
                }
            } catch (RuntimeException e) {
                warnQueryCacheFailure("读取", cacheKey, e);
            }
        }

        Response<Embedding> response = embeddingModel.embed(retrievalQuery);
        Embedding embedding = response == null ? null : response.content();
        if (queryEmbeddingCacheEnabled && stringRedisTemplate != null && embedding != null
                && embedding.dimension() == embeddingDimension) {
            try {
                stringRedisTemplate.opsForValue().set(cacheKey, serializeEmbedding(embedding), queryEmbeddingCacheTtl);
                log.debug("RAG 查询向量写入缓存: docKey={}, key={}, ttl={}", docKey, cacheKey, queryEmbeddingCacheTtl);
            } catch (RuntimeException e) {
                warnQueryCacheFailure("写入", cacheKey, e);
            }
        }
        return new QueryEmbeddingResult(embedding, false);
    }

    private String serializeEmbedding(Embedding embedding) {
        float[] vector = embedding.vector();
        StringBuilder builder = new StringBuilder(vector.length * 10);
        for (int i = 0; i < vector.length; i++) {
            if (i > 0) {
                builder.append(',');
            }
            builder.append(Float.toString(vector[i]));
        }
        return builder.toString();
    }

    private Embedding parseCachedEmbedding(String cached) {
        String[] parts = cached.split(",");
        float[] vector = new float[parts.length];
        try {
            for (int i = 0; i < parts.length; i++) {
                vector[i] = Float.parseFloat(parts[i].trim());
                if (!Float.isFinite(vector[i])) {
                    return null;
                }
            }
            return Embedding.from(vector);
        } catch (NumberFormatException e) {
            return null;
        }
    }

    private void warnQueryCacheFailure(String action, String key, RuntimeException e) {
        long now = System.nanoTime();
        long last = lastQueryCacheWarnNanos.get();
        if (now - last >= 30_000_000_000L && lastQueryCacheWarnNanos.compareAndSet(last, now)) {
            log.warn("RAG 查询向量 Redis 缓存{}失败，降级为实时向量化: key={}, 异常类型={}, 异常信息={}",
                    action, key, e.getClass().getSimpleName(), e.getMessage());
        }
    }

    private record QueryEmbeddingResult(Embedding embedding, boolean cacheHit) {
    }

    /**
     * 混合检索开关（供答案缓存指纹判断配置是否变化）。
     */
    public boolean isHybridEnabled() {
        return hybridEnabled;
    }

    /**
     * 当前 ACTIVE 版本指纹：按 docKey 查询 rag_document.active_version 后排序拼接并 SHA-256，
     * 供答案缓存 key 使用；查询失败返回 null（调用方跳过缓存，避免返回过期答案）。
     */
    public String activeVersionFingerprint(String docKey) {
        try {
            List<RagDocumentEntity> documents = ragDocumentMapper.selectActiveDocuments(docKey);
            StringBuilder raw = new StringBuilder();
            documents.stream()
                    .filter(d -> d.getDocKey() != null && d.getActiveVersion() != null)
                    .sorted((a, b) -> a.getDocKey().compareTo(b.getDocKey()))
                    .forEach(d -> raw.append(d.getDocKey()).append(':').append(d.getActiveVersion()).append(';'));
            return sha256Hex(raw.toString());
        } catch (RuntimeException e) {
            log.warn("RAG ACTIVE 版本指纹查询失败: docKey={}, 异常类型={}, 异常信息={}",
                    docKey, e.getClass().getSimpleName(), e.getMessage());
            return null;
        }
    }

    private String hybridCandidateKey(String docKey, int version, int chunkIndex, String chunkHash) {
        String safeDocKey = docKey == null ? "" : docKey;
        if (chunkIndex >= 0) {
            return safeDocKey + "|" + version + "|" + chunkIndex;
        }
        return safeDocKey + "|" + version + "|" + (chunkHash == null ? "" : chunkHash);
    }

    /** 关键词召回的单个候选；chunkHash 用于与向量候选合并去重。 */
    private record KeywordCandidate(String docKey, int version, String text, int chunkIndex,
                                    String chunkHash, String headingPath, double keywordScore) {
    }

    /** RRF 融合中间对象：同时保存向量候选和关键词候选的排名。 */
    private static final class HybridFusion {
        private final SearchHit vectorHit;
        private KeywordCandidate keywordCandidate;
        private Integer vectorRank;
        private Integer keywordRank;
        private double hybridScore;

        private HybridFusion(SearchHit vectorHit) {
            this.vectorHit = vectorHit;
        }
    }

    /** 检索准备中间结果：参数校验后的查询、docKey、ACTIVE 文档及版本映射。 */
    private record SearchPreparation(String normalizedQuery,
                                     String normalizedDocKey,
                                     List<RagDocumentEntity> activeDocuments,
                                     Map<String, Integer> activeVersionByDocKey) {
    }

    /**
     * 把每篇 ACTIVE 文档转换成 (doc_key = ? AND version = ?) 条件并 OR 起来。
     * 不能只按 doc_key 过滤，因为同一文档的历史版本向量可能仍保留在 rag_embedding 中。
     */
    private Filter buildActiveVersionFilter(List<RagDocumentEntity> activeDocuments) {
        Filter filter = null;
        for (RagDocumentEntity document : activeDocuments) {
            if (document.getDocKey() == null || document.getActiveVersion() == null) {
                continue;
            }
            Filter condition = Filter.and(
                    metadataKey("doc_key").isEqualTo(document.getDocKey()),
                    metadataKey("version").isEqualTo(document.getActiveVersion()));
            filter = filter == null ? condition : Filter.or(filter, condition);
        }
        return filter;
    }
}
