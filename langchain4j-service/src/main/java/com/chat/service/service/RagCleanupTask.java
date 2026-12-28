package com.chat.service.service;

import com.chat.dao.rag.entity.RagDocumentEntity;
import com.chat.dao.rag.entity.RagDocumentVersionEntity;
import com.chat.dao.rag.entity.RagDocumentVersionStatus;
import com.chat.dao.rag.mapper.RagChunkEmbeddingCacheMapper;
import com.chat.dao.rag.mapper.RagDocumentMapper;
import com.chat.dao.rag.mapper.RagDocumentVersionMapper;
import com.chat.dao.rag.mapper.RagIngestIdempotencyMapper;
import com.chat.dao.rag.mapper.RagIngestJobMapper;
import dev.langchain4j.data.segment.TextSegment;
import dev.langchain4j.store.embedding.EmbeddingStore;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.time.LocalDateTime;
import java.util.List;

import static dev.langchain4j.store.embedding.filter.MetadataFilterBuilder.metadataKey;

/**
 * RAG 幂等/失败恢复定时清理任务（@EnableScheduling 在 ChatServiceApplication 开启）。
 *
 * <p>每轮做四件事：
 * <ol>
 *   <li>扫描超时仍为 INGESTING 的僵尸版本（updated_at 早于 now - staleTimeout）：
 *       先清理该版本残留向量（失败则保留 INGESTING 让下一轮重试），再置 FAILED；
 *       之后客户端用相同内容重试时会命中「失败版本复用」逻辑，复用同一 version 重跑。</li>
 *   <li>按历史版本保留策略清理过旧的 ARCHIVED 版本：先删该版本向量，再删对应幂等记录和版本行，
 *       防止旧版本向量无限增长；ACTIVE 版本不受影响。</li>
 *   <li>删除过期的 Idempotency-Key 记录（expires_at < now），防止幂等表无限增长。</li>
 *   <li>清理长期未访问的切片级向量缓存（rag_chunk_embedding_cache.last_accessed_at < now - cacheTtl），
 *       每轮最多删 cleanup-batch-size 条，避免一次删除过大事务；命中缓存时会刷新 last_accessed_at。</li>
 * </ol>
 *
 * <p>日志内容：每条僵尸版本处理结果（含 vectorCleanupOk）、每轮汇总（仅当有动作时打 INFO，否则 DEBUG）；
 * 所有日志自动带 TraceIdFilter 的 traceId（调度线程无请求上下文时显示 -）。
 */
@Component
public class RagCleanupTask {

    private static final Logger log = LoggerFactory.getLogger(RagCleanupTask.class);

    private final RagDocumentMapper ragDocumentMapper;
    private final RagDocumentVersionMapper ragDocumentVersionMapper;
    private final RagIngestIdempotencyMapper ragIngestIdempotencyMapper;
    private final RagIngestJobMapper ragIngestJobMapper;
    private final RagChunkEmbeddingCacheMapper ragChunkEmbeddingCacheMapper;
    private final EmbeddingStore<TextSegment> embeddingStore;
    private final Duration staleTimeout;
    private final Duration cacheTtl;
    private final int cacheCleanupBatchSize;
    private final int versionRetention;
    private final int versionCleanupBatchSize;

    public RagCleanupTask(RagDocumentMapper ragDocumentMapper,
                          RagDocumentVersionMapper ragDocumentVersionMapper,
                          RagIngestIdempotencyMapper ragIngestIdempotencyMapper,
                          RagIngestJobMapper ragIngestJobMapper,
                          RagChunkEmbeddingCacheMapper ragChunkEmbeddingCacheMapper,
                          @Qualifier("embeddingStore") EmbeddingStore<TextSegment> embeddingStore,
                          @Value("${chat.rag.ingest.stale-timeout:30m}") Duration staleTimeout,
                          @Value("${chat.rag.cache.ttl:30d}") Duration cacheTtl,
                          @Value("${chat.rag.cache.cleanup-batch-size:1000}") int cacheCleanupBatchSize,
                          @Value("${chat.rag.versions.retention:5}") int versionRetention,
                          @Value("${chat.rag.versions.cleanup-batch-size:100}") int versionCleanupBatchSize) {
        if (staleTimeout == null || staleTimeout.toMillis() <= 0) {
            throw new IllegalArgumentException("chat.rag.ingest.stale-timeout must be positive");
        }
        if (cacheTtl == null || cacheTtl.toMillis() <= 0) {
            throw new IllegalArgumentException("chat.rag.cache.ttl must be positive");
        }
        if (cacheCleanupBatchSize <= 0) {
            throw new IllegalArgumentException("chat.rag.cache.cleanup-batch-size must be positive");
        }
        if (versionRetention < 0) {
            throw new IllegalArgumentException("chat.rag.versions.retention must not be negative");
        }
        if (versionCleanupBatchSize <= 0) {
            throw new IllegalArgumentException("chat.rag.versions.cleanup-batch-size must be positive");
        }
        this.ragDocumentMapper = ragDocumentMapper;
        this.ragDocumentVersionMapper = ragDocumentVersionMapper;
        this.ragIngestIdempotencyMapper = ragIngestIdempotencyMapper;
        this.ragIngestJobMapper = ragIngestJobMapper;
        this.ragChunkEmbeddingCacheMapper = ragChunkEmbeddingCacheMapper;
        this.embeddingStore = embeddingStore;
        this.staleTimeout = staleTimeout;
        this.cacheTtl = cacheTtl;
        this.cacheCleanupBatchSize = cacheCleanupBatchSize;
        this.versionRetention = versionRetention;
        this.versionCleanupBatchSize = versionCleanupBatchSize;
    }

    /**
     * 定时清理：默认首次延迟 60s、每 5 分钟执行一次（可配置）。
     */
    @Scheduled(fixedDelayString = "${chat.rag.cleanup.interval-ms:300000}",
            initialDelayString = "${chat.rag.cleanup.initial-delay-ms:60000}")
    public void cleanup() {
        long startMs = System.currentTimeMillis();
        int staleScanned = 0;
        int markedFailed = 0;
        int vectorCleanupFailed = 0;
        int expiredIdempotencyDeleted = 0;
        int expiredChunkCacheDeleted = 0;
        int oldVersionsScanned = 0;
        int oldVersionsDeleted = 0;
        int oldVersionVectorCleanupFailed = 0;

        try {
            // 1. 超时仍为 INGESTING 的僵尸版本
            LocalDateTime cutoff = LocalDateTime.now().minus(staleTimeout);
            List<RagDocumentVersionEntity> staleVersions = ragDocumentVersionMapper.selectStaleIngesting(cutoff);
            staleScanned = staleVersions.size();

            for (RagDocumentVersionEntity version : staleVersions) {
                RagDocumentEntity document = ragDocumentMapper.selectById(version.getDocumentId());
                String docKey = document == null ? null : document.getDocKey();
                if (docKey == null) {
                    log.warn("RAG stale ingesting version has no document row: versionId={}, documentId={}",
                            version.getId(), version.getDocumentId());
                    continue;
                }

                // 异步入库任务正在执行时，即使版本 updated_at 很老也不能判僵尸：Worker 会续租 job，
                // 等任务结束后若仍残留 INGESTING，再由下一轮清理任务处理。
                long runningJobs = ragIngestJobMapper.countRunningByDocKey(docKey);
                if (runningJobs > 0) {
                    log.debug("RAG stale ingesting version skipped because async job is running: docKey={}, "
                                    + "version={}, versionId={}, runningJobs={}",
                            docKey, version.getVersion(), version.getId(), runningJobs);
                    continue;
                }

                // 先清理该版本残留向量；失败则保留 INGESTING，等下一轮定时任务重试清理
                try {
                    embeddingStore.removeAll(metadataKey("doc_key").isEqualTo(docKey)
                            .and(metadataKey("version").isEqualTo(version.getVersion())));
                } catch (RuntimeException e) {
                    vectorCleanupFailed++;
                    log.warn("RAG stale ingesting vector cleanup failed, will retry next run: docKey={}, "
                                    + "version={}, versionId={}, updatedAt={}",
                            docKey, version.getVersion(), version.getId(), version.getUpdatedAt(), e);
                    continue;
                }

                try {
                    ragDocumentVersionMapper.updateStatus(version.getId(), RagDocumentVersionStatus.FAILED,
                            truncate("入库超时：版本处于 INGESTING 超过 " + staleTimeout + "，被定时任务置 FAILED", 500));
                    markedFailed++;
                    log.info("RAG stale ingesting version marked FAILED: docKey={}, version={}, versionId={}, "
                                    + "updatedAt={}, staleTimeout={}, vectorCleanupOk=true, action=reusable by retry",
                            docKey, version.getVersion(), version.getId(), version.getUpdatedAt(), staleTimeout);
                } catch (RuntimeException e) {
                    log.error("RAG stale ingesting mark FAILED failed: docKey={}, version={}, versionId={}",
                            docKey, version.getVersion(), version.getId(), e);
                }
            }

            // 2. 按保留策略清理过旧的 ARCHIVED 版本（先删向量，再删幂等记录和版本行）
            if (versionRetention > 0) {
                List<RagDocumentVersionEntity> oldVersions = ragDocumentVersionMapper
                        .selectArchivedBeyondRetention(versionRetention, versionCleanupBatchSize);
                oldVersionsScanned = oldVersions.size();
                for (RagDocumentVersionEntity version : oldVersions) {
                    RagDocumentEntity document = ragDocumentMapper.selectById(version.getDocumentId());
                    String docKey = document == null ? null : document.getDocKey();
                    if (docKey == null) {
                        log.warn("RAG archived version has no document row, skip pruning: versionId={}, documentId={}",
                                version.getId(), version.getDocumentId());
                        continue;
                    }
                    try {
                        embeddingStore.removeAll(metadataKey("doc_key").isEqualTo(docKey)
                                .and(metadataKey("version").isEqualTo(version.getVersion())));
                    } catch (RuntimeException e) {
                        oldVersionVectorCleanupFailed++;
                        log.warn("RAG archived version vector cleanup failed, will retry next run: docKey={}, "
                                        + "version={}, versionId={}",
                                docKey, version.getVersion(), version.getId(), e);
                        continue;
                    }
                    try {
                        int idemDeleted = ragIngestIdempotencyMapper.deleteByDocumentVersion(
                                version.getDocumentId(), version.getVersion());
                        int deleted = ragDocumentVersionMapper.deleteArchivedById(version.getId());
                        if (deleted == 1) {
                            oldVersionsDeleted++;
                            log.info("RAG archived version pruned: docKey={}, version={}, versionId={}, "
                                            + "vectorCleanupOk=true, idempotencyDeleted={}, retention={}",
                                    docKey, version.getVersion(), version.getId(), idemDeleted, versionRetention);
                        } else {
                            log.warn("RAG archived version prune skipped (status changed?): docKey={}, version={}, "
                                            + "versionId={}, deleted={}",
                                    docKey, version.getVersion(), version.getId(), deleted);
                        }
                    } catch (RuntimeException e) {
                        log.error("RAG archived version row delete failed: docKey={}, version={}, versionId={}",
                                docKey, version.getVersion(), version.getId(), e);
                    }
                }
            }

            // 3. 清理过期的 Idempotency-Key 记录
            expiredIdempotencyDeleted = ragIngestIdempotencyMapper.deleteExpired(LocalDateTime.now());
            if (expiredIdempotencyDeleted > 0) {
                log.info("RAG expired idempotency records deleted: count={}", expiredIdempotencyDeleted);
            }

            // 4. 清理长期未访问的切片级向量缓存（每轮最多删一批）
            LocalDateTime cacheCutoff = LocalDateTime.now().minus(cacheTtl);
            expiredChunkCacheDeleted = ragChunkEmbeddingCacheMapper.deleteOlderThan(
                    cacheCutoff, cacheCleanupBatchSize);
            if (expiredChunkCacheDeleted > 0) {
                log.info("RAG expired chunk embedding cache deleted: count={}, ttl={}, cutoff={}, batchLimit={}",
                        expiredChunkCacheDeleted, cacheTtl, cacheCutoff, cacheCleanupBatchSize);
            }

            long costMs = System.currentTimeMillis() - startMs;
            if (staleScanned > 0 || oldVersionsScanned > 0 || expiredIdempotencyDeleted > 0
                    || expiredChunkCacheDeleted > 0) {
                log.info("RAG cleanup run finished: staleScanned={}, markedFailed={}, vectorCleanupFailed={}, "
                                + "oldVersionsScanned={}, oldVersionsDeleted={}, oldVersionVectorCleanupFailed={}, "
                                + "expiredIdempotencyDeleted={}, expiredChunkCacheDeleted={}, costMs={}",
                        staleScanned, markedFailed, vectorCleanupFailed, oldVersionsScanned, oldVersionsDeleted,
                        oldVersionVectorCleanupFailed, expiredIdempotencyDeleted, expiredChunkCacheDeleted, costMs);
            } else {
                log.debug("RAG cleanup run: nothing to clean, costMs={}", costMs);
            }
        } catch (RuntimeException e) {
            // 调度任务异常必须兜底，否则后续调度可能停止
            log.error("RAG cleanup run failed", e);
        }
    }

    private static String truncate(String message, int maxLength) {
        if (message == null || message.isBlank()) {
            return "unknown error";
        }
        return message.length() <= maxLength ? message : message.substring(0, maxLength);
    }
}
