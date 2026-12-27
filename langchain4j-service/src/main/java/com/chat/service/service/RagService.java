package com.chat.service.service;

import com.chat.common.exception.BusinessException;
import com.chat.dao.rag.entity.RagDocumentEntity;
import com.chat.dao.rag.entity.RagDocumentVersionEntity;
import com.chat.dao.rag.entity.RagDocumentVersionStatus;
import com.chat.dao.rag.entity.RagIngestIdempotencyEntity;
import com.chat.dao.rag.mapper.RagDocumentMapper;
import com.chat.dao.rag.mapper.RagDocumentVersionMapper;
import com.chat.dao.rag.mapper.RagIngestIdempotencyMapper;
import dev.langchain4j.data.document.Document;
import dev.langchain4j.data.document.DocumentSplitter;
import dev.langchain4j.data.document.Metadata;
import dev.langchain4j.data.embedding.Embedding;
import dev.langchain4j.data.segment.TextSegment;
import dev.langchain4j.model.embedding.EmbeddingModel;
import dev.langchain4j.store.embedding.EmbeddingStore;
import dev.langchain4j.store.embedding.filter.Filter;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Duration;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;
import java.util.regex.Pattern;

import static dev.langchain4j.store.embedding.filter.MetadataFilterBuilder.metadataKey;

/**
 * RAG 文档入库 / 列表 / 删除业务入口。
 *
 * <p>当前已实现 {@link #ingestText}（文档入库，含幂等与多版本）、{@link #listDocuments}、{@link #deleteDocument}；
 * {@link #search} 待实现。
 *
 * <p><b>幂等设计（四层）</b>：
 * <ol>
 *   <li><b>文档级</b>：rag_document.doc_key 唯一 + insertIfAbsentReturnId ON CONFLICT DO NOTHING，
 *       同一 docKey 只建一行文档；并发首次创建串行化。</li>
 *   <li><b>请求级</b>：可选 HTTP 头 {@code Idempotency-Key}，记录在 rag_ingest_idempotency 表：
 *       首次 PROCESSING → SUCCEEDED 缓存 documentId/version/chunkCount/reused；
 *       同 key 同请求指纹重复提交直接回放结果；不同请求指纹 409；处理中 409；租约过期可接管；失败置 FAILED 允许重试。</li>
 *   <li><b>内容级</b>：相同 docKey + content_hash + embedding_model + embedding_dimension + chunk_size + chunk_overlap
 *       视为同一内容：命中 ACTIVE 直接返回（reused=true，不重新 embedding，不改动数据）；
 *       命中 READY 直接激活；命中 FAILED 或超时 INGESTING 复用同一 version 重跑（配合确定性 embeddingId 幂等覆盖）；
 *       相同内容但配置变化/内容变化/force=true 才新建版本。</li>
 *   <li><b>向量级</b>：embedding_id 由 docKey+version+chunkIndex 确定性生成（UUID.nameUUIDFromBytes），
 *       PgVector ON CONFLICT (embedding_id) DO UPDATE 覆盖写；V2 迁移另有唯一索引
 *       uk_rag_embedding_doc_version_chunk(doc_key, version, chunk_index) 兜底。</li>
 * </ol>
 *
 * <p><b>多版本策略</b>：激活新版本时旧 ACTIVE 版本置 ARCHIVED，但<b>保留旧版本向量</b>（不再删除），
 * 以便历史追溯/未来回滚；因此后续实现 {@link #search} 时必须按当前 active_version 过滤，
 * 否则会召回旧版本内容。删除文档时会按 doc_key 删除所有版本的向量。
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
 */
@Service
public class RagService {

    private static final Logger log = LoggerFactory.getLogger(RagService.class);

    private static final String IDEMPOTENCY_STATUS_PROCESSING = "PROCESSING";
    private static final String IDEMPOTENCY_STATUS_SUCCEEDED = "SUCCEEDED";
    private static final String IDEMPOTENCY_STATUS_FAILED = "FAILED";

    /** Idempotency-Key 允许格式：1~128 位字母数字及 _ . : -，防止日志注入/超长 key */
    private static final Pattern IDEMPOTENCY_KEY_PATTERN = Pattern.compile("[A-Za-z0-9_.:-]{1,128}");

    private final RagDocumentMapper ragDocumentMapper;
    private final RagDocumentVersionMapper ragDocumentVersionMapper;
    private final RagIngestIdempotencyMapper ragIngestIdempotencyMapper;
    private final DocumentSplitter documentSplitter;
    private final EmbeddingModel embeddingModel;
    private final EmbeddingStore<TextSegment> embeddingStore;
    private final TransactionTemplate ragTransactionTemplate;
    private final String embeddingModelName;
    private final int embeddingDimension;
    private final int chunkSize;
    private final int chunkOverlap;
    private final Duration staleTimeout;
    private final Duration idempotencyTtl;
    private final Duration idempotencyLease;

    public RagService(RagDocumentMapper ragDocumentMapper,
                      RagDocumentVersionMapper ragDocumentVersionMapper,
                      RagIngestIdempotencyMapper ragIngestIdempotencyMapper,
                      DocumentSplitter documentSplitter,
                      EmbeddingModel embeddingModel,
                      @Qualifier("embeddingStore") EmbeddingStore<TextSegment> embeddingStore,
                      @Qualifier("ragTransactionManager") PlatformTransactionManager ragTransactionManager,
                      @Value("${langchain4j.open-ai.embedding-model.model-name}") String embeddingModelName,
                      @Value("${chat.rag.embedding-dimension}") int embeddingDimension,
                      @Value("${chat.rag.ingest.chunk-size:300}") int chunkSize,
                      @Value("${chat.rag.ingest.chunk-overlap:30}") int chunkOverlap,
                      @Value("${chat.rag.ingest.stale-timeout:30m}") Duration staleTimeout,
                      @Value("${chat.rag.idempotency.ttl:24h}") Duration idempotencyTtl,
                      @Value("${chat.rag.idempotency.lease:10m}") Duration idempotencyLease) {
        if (staleTimeout == null || staleTimeout.toMillis() <= 0) {
            throw new IllegalArgumentException("chat.rag.ingest.stale-timeout must be positive");
        }
        if (idempotencyTtl == null || idempotencyTtl.toMillis() <= 0) {
            throw new IllegalArgumentException("chat.rag.idempotency.ttl must be positive");
        }
        if (idempotencyLease == null || idempotencyLease.toMillis() <= 0) {
            throw new IllegalArgumentException("chat.rag.idempotency.lease must be positive");
        }
        this.ragDocumentMapper = ragDocumentMapper;
        this.ragDocumentVersionMapper = ragDocumentVersionMapper;
        this.ragIngestIdempotencyMapper = ragIngestIdempotencyMapper;
        this.documentSplitter = documentSplitter;
        this.embeddingModel = embeddingModel;
        this.embeddingStore = embeddingStore;
        // 绑定 RAG 数据源（PostgreSQL）的事务管理器；不要用 @Primary 的 MySQL 事务管理器
        this.ragTransactionTemplate = new TransactionTemplate(ragTransactionManager);
        this.embeddingModelName = embeddingModelName;
        this.embeddingDimension = embeddingDimension;
        this.chunkSize = chunkSize;
        this.chunkOverlap = chunkOverlap;
        this.staleTimeout = staleTimeout;
        this.idempotencyTtl = idempotencyTtl;
        this.idempotencyLease = idempotencyLease;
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
                false, IngestProgressListener.NOOP);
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
        IngestProgressListener listener = progressListener == null ? IngestProgressListener.NOOP : progressListener;
        validateIngestArgs(docKey, title, content);
        String normalizedKey = normalizeIdempotencyKey(idempotencyKey);
        String contentHash = sha256Hex(content);
        String contentFingerprint = contentFingerprint(contentHash);
        // 请求指纹 = 请求身份（不含服务端 embedding 配置）：同 key 但换了 docKey/title/content/force 视为冲突
        String requestFingerprint = normalizedKey == null ? null
                : sha256Hex("idem|" + docKey + "|" + title + "|" + contentHash + "|force=" + force);

        log.info("RAG ingest start: docKey={}, title={}, contentChars={}, contentHash={}, contentFingerprint={}, "
                        + "force={}, idempotencyKey={}, requestFingerprint={}",
                docKey, title, content.length(), contentHash, contentFingerprint,
                force, normalizedKey, requestFingerprint);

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
                    normalizedKey, takeoverIngesting, listener);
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
                                  boolean takeoverIngesting, IngestProgressListener progressListener) {
        VersionPlan plan = reserveOrReuseVersion(docKey, title, contentHash, contentFingerprint,
                force, idempotencyKey, takeoverIngesting);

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
                    List<TextSegment> segments = splitIntoSegments(docKey, plan.version(), content);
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
                                             boolean takeoverIngesting) {
        VersionPlan plan = ragTransactionTemplate.execute(status ->
                planVersionInTransaction(docKey, title, contentHash, contentFingerprint, force,
                        idempotencyKey, takeoverIngesting));
        if (plan == null) {
            throw new BusinessException(500, "分配文档版本失败");
        }
        return plan;
    }

    private VersionPlan planVersionInTransaction(String docKey, String title, String contentHash,
                                                 String contentFingerprint, boolean force, String idempotencyKey,
                                                 boolean takeoverIngesting) {
        LocalDateTime now = LocalDateTime.now();

        // 1) 首次入库：原子插入文档行（已存在则返回 null），新文档不可能有历史版本
        Long docId = ragDocumentMapper.insertIfAbsentReturnId(docKey, title);
        if (docId != null) {
            log.info("RAG document created: docKey={}, documentId={}, title={}",
                    docKey, docId, title);
            RagDocumentVersionEntity version = buildVersionEntity(docId, 1, contentHash, title);
            ragDocumentVersionMapper.insert(version);
            log.info("RAG ingest reserved: docKey={}, documentId={}, versionId={}, version=1, reason=new document, "
                            + "contentFingerprint={}, chunkSize={}, chunkOverlap={}, embeddingModel={}, "
                            + "embeddingDimension={}, force={}, idempotencyKey={}",
                    docKey, docId, version.getId(), contentFingerprint,
                    chunkSize, chunkOverlap, embeddingModelName, embeddingDimension, force, idempotencyKey);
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
                    docId, contentHash, embeddingModelName, embeddingDimension, chunkSize, chunkOverlap);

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

        // 内容变化/新建版本时同步文档展示标题并刷新 updated_at（纯幂等复用路径不会走到这里）
        ragDocumentMapper.updateTitleAndTouch(docId, title);
        if (!Objects.equals(oldTitle, title)) {
            log.info("RAG document title updated: docKey={}, documentId={}, oldTitle={}, newTitle={}, "
                            + "context=create-new-version, version={}",
                    docKey, docId, oldTitle, title, nextVersion);
        }
        RagDocumentVersionEntity version = buildVersionEntity(docId, nextVersion, contentHash, title);
        ragDocumentVersionMapper.insert(version);
        log.info("RAG ingest reserved: docKey={}, documentId={}, versionId={}, version={}, reason={}, "
                        + "contentFingerprint={}, chunkSize={}, chunkOverlap={}, embeddingModel={}, "
                        + "embeddingDimension={}, force={}, idempotencyKey={}",
                docKey, docId, version.getId(), nextVersion, reason, contentFingerprint,
                chunkSize, chunkOverlap, embeddingModelName, embeddingDimension, force, idempotencyKey);
        return new VersionPlan(PlanAction.NEW_VERSION, docId, version.getId(), nextVersion, 0, reason);
    }

    private RagDocumentVersionEntity buildVersionEntity(Long documentId, int version, String contentHash, String title) {
        RagDocumentVersionEntity entity = new RagDocumentVersionEntity();
        entity.setDocumentId(documentId);
        entity.setVersion(version);
        entity.setStatus(RagDocumentVersionStatus.INGESTING);
        entity.setTitle(title);
        entity.setContentHash(contentHash);
        entity.setChunkSize(chunkSize);
        entity.setChunkOverlap(chunkOverlap);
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
     * 语义检索：按 query 找最相关的文档片段（待实现）。
     *
     * <p><b>注意多版本</b>：当前入库策略在激活新版本时保留旧版本向量，
     * 所以实现检索时必须过滤 active_version（或 join rag_document.active_version）：
     * 例如先查文档 active_version，或在 metadata 过滤里限制 version = 当前 ACTIVE 版本，
     * 否则会召回旧版本内容。
     */
    public List<SearchHit> search(String query, int maxResults) {
        /*
         * 实现步骤：
         *
         * 1. 校验 query 非空；maxResults 限制在 1..20，不合法抛 BusinessException(400, ...)。
         * 2. Embedding queryEmbedding = embeddingModel.embed(query).content();
         * 3. 查询当前 ACTIVE 版本（doc_key/version），构造 EmbeddingSearchRequest：
         *      queryEmbedding、maxResults、minScore（可选）、filter（只匹配 ACTIVE 版本的 doc_key+version）。
         * 4. embeddingStore.search(request) 后把 EmbeddingMatch<TextSegment> 映射成 SearchHit：
         *      docKey = match.embedded().metadata().getString("doc_key")
         *      version = match.embedded().metadata().getInteger("version")
         *      text = match.embedded().text()
         *      score = match.score()
         * 5. 返回 List<SearchHit>（按相似度顺序）。
         */
        throw new UnsupportedOperationException("TODO: 实现 RagService.search");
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

    /** 入库结果：文档 id、版本号、chunk 数、是否复用已有版本（未重新 embedding）。 */
    public record IngestResult(Long documentId, int version, int chunkCount, boolean reused) {
    }

    /** 检索命中：来源文档 key、版本号、片段文本、相似度分数。 */
    public record SearchHit(String docKey, int version, String text, double score) {
    }

    /** 文档列表项：文档基本信息 + 当前 ACTIVE 版本的向量化摘要。 */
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

    /** 文档列表分页结果。 */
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

    /** 短事务对本次入库给出的执行计划。 */
    private enum PlanAction {
        /** 命中现有 ACTIVE 版本：直接返回，不重新 embedding */
        REUSE_ACTIVE,
        /** 命中现有 READY 版本：直接激活，不重新 embedding */
        REUSE_READY,
        /** 复用 FAILED/超时 INGESTING 版本：清理该版本残留向量后重新 embedding（同 versionId/version） */
        RETRY_VERSION,
        /** 新建版本：新文档 / 内容变化 / 配置变化 / force */
        NEW_VERSION
    }

    /** 版本计划：documentId/versionId/version/chunkCount/reason（仅用于日志说明）。 */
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

    private List<TextSegment> splitIntoSegments(String docKey, int version, String content) {
        // doc_key / version 写入 Document metadata，切分器复制到每个 TextSegment 并追加 "index"；
        // rag_embedding 的生成列 doc_key/version/chunk_index 都依赖这些 metadata key
        Metadata metadata = Metadata.from(Map.of(
                "doc_key", docKey,
                "version", version));
        List<TextSegment> segments = documentSplitter.split(Document.from(content, metadata));
        if (segments == null || segments.isEmpty()) {
            throw new BusinessException(500, "文档切分结果为空");
        }
        return segments;
    }

    /**
     * 逐段 embedding 并写入 pgvector（向量级幂等）：
     * <ul>
     *   <li>embedding_id = UUID(docKey + ":" + version + ":" + chunkIndex) 确定性生成；</li>
     *   <li>PgVector 的 INSERT ... ON CONFLICT (embedding_id) DO UPDATE 使同一版本重跑时覆盖旧向量而不是新增；</li>
     *   <li>metadata 的 "index" 生成 chunk_index 列，V2 唯一索引 (doc_key, version, chunk_index) 兜底防重复。</li>
     * </ul>
     */
    private void embedAndStore(String docKey, int version, List<TextSegment> segments,
                               IngestProgressListener progressListener) {
        List<String> embeddingIds = new ArrayList<>(segments.size());
        List<Embedding> embeddings = new ArrayList<>(segments.size());

        for (int i = 0; i < segments.size(); i++) {
            TextSegment segment = segments.get(i);
            int chunkIndex = resolveChunkIndex(segment, i);
            Embedding embedding = embeddingModel.embed(segment).content();
            String embeddingId = deterministicEmbeddingId(docKey, version, chunkIndex);
            embeddingIds.add(embeddingId);
            embeddings.add(embedding);
            log.debug("RAG vector prepared: docKey={}, version={}, chunkIndex={}, embeddingId={}, textChars={}",
                    docKey, version, chunkIndex, embeddingId, segment.text() == null ? 0 : segment.text().length());
            progressListener.onChunkProcessed(i + 1, segments.size());
        }

        progressListener.onPhase("WRITING_VECTORS");
        // PgVector 的 addAll(ids, embeddings, segments) 使用 INSERT ... ON CONFLICT (embedding_id) DO UPDATE，
        // 相同 deterministic embeddingId 重跑时覆盖旧向量而不是新增；一次批量写入减少连接/往返开销
        embeddingStore.addAll(embeddingIds, embeddings, segments);
        log.debug("RAG vectors batch upserted: docKey={}, version={}, chunkCount={}",
                docKey, version, segments.size());
    }

    /** 从 segment metadata 的 "index" 解析 chunk 序号（与数据库生成列 chunk_index 一致），缺失时用循环下标兜底 */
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

    /** 确定性 embedding_id：相同 docKey/version/chunkIndex 每次生成同一个 UUID（跨 JVM 稳定） */
    private static String deterministicEmbeddingId(String docKey, int version, int chunkIndex) {
        String seed = "rag-embedding:" + docKey + ":" + version + ":" + chunkIndex;
        return UUID.nameUUIDFromBytes(seed.getBytes(StandardCharsets.UTF_8)).toString();
    }

    /**
     * 短事务激活版本：旧 ACTIVE -> ARCHIVED，新版本 -> ACTIVE，同步 rag_document.active_version。
     * 返回切换前的 activeVersion（仅用于日志；旧版本向量按保留策略不删除）。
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

    /** 内容指纹：正文 hash + 影响向量结果的配置（模型/维度/切分参数），标题不参与（标题变化不重嵌入） */
    private String contentFingerprint(String contentHash) {
        return sha256Hex("content=" + contentHash
                + "|embeddingModel=" + embeddingModelName
                + "|embeddingDimension=" + embeddingDimension
                + "|chunkSize=" + chunkSize
                + "|chunkOverlap=" + chunkOverlap);
    }

    private static void validateDocKey(String docKey) {
        if (docKey == null || docKey.isBlank() || docKey.length() > 128) {
            throw new BusinessException(400, "docKey 不能为空且长度不能超过 128");
        }
    }

    static void validateIngestArgs(String docKey, String title, String content) {
        validateDocKey(docKey);
        if (title == null || title.isBlank() || title.length() > 255) {
            throw new BusinessException(400, "title 不能为空且长度不能超过 255");
        }
        if (content == null || content.isBlank()) {
            throw new BusinessException(400, "content 不能为空");
        }
    }

    /** 计算 UTF-8 文本的 SHA-256 十六进制小写摘要（64 位） */
    static String sha256Hex(String content) {
        try {
            MessageDigest digest = MessageDigest.getInstance("SHA-256");
            byte[] hash = digest.digest(content.getBytes(StandardCharsets.UTF_8));
            return HexFormat.of().formatHex(hash);
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("SHA-256 algorithm not available", e);
        }
    }

    static String truncate(String message, int maxLength) {
        if (message == null || message.isBlank()) {
            return "unknown error";
        }
        return message.length() <= maxLength ? message : message.substring(0, maxLength);
    }
}
