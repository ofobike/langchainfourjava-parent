package com.chat.service.service;

import com.chat.common.exception.BusinessException;
import com.chat.dao.rag.entity.RagIngestJobEntity;
import com.chat.dao.rag.entity.RagIngestJobFileEntity;
import com.chat.dao.rag.mapper.RagIngestJobFileMapper;
import com.chat.dao.rag.mapper.RagIngestJobMapper;
import com.chat.service.trace.TraceContext;
import jakarta.annotation.PreDestroy;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.scheduling.concurrent.ThreadPoolTaskExecutor;
import org.springframework.stereotype.Component;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

import java.time.Duration;
import java.time.LocalDateTime;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.Executors;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;

/**
 * RAG 异步入库任务 Worker（DB 任务队列 + 有界线程池）。
 *
 * <p><b>调度模型</b>：
 * <ol>
 *   <li>{@link #poll()} 定时扫描 PENDING 任务，在短事务内用 {@code FOR UPDATE SKIP LOCKED}
 *       抢占一条并置 RUNNING（带 workerId + 租约），保证多实例不会重复执行；</li>
 *   <li>任务提交到 {@code ragIngestExecutor} 有界线程池执行，HTTP/调度线程不等待切分和 embedding；</li>
 *   <li>执行期间通过进度回调更新 phase/totalChunks/processedChunks，并定期心跳续租；</li>
 *   <li>成功置 SUCCEEDED + 结果；可重试失败退回 PENDING 并设置 next_run_at 退避；
 *       重试次数耗尽或不可重试错误置 FAILED；</li>
 *   <li>{@link #recoverExpiredAndCleanup()} 定时回收租约过期的 RUNNING 任务（进程崩溃/被杀），
 *       并清理超过保留期的已完成任务。</li>
 * </ol>
 *
 * <p>任务状态与版本状态衔接：Worker 调用 {@link RagService#ingestText} 复用完整幂等/版本逻辑；
 * 首次执行允许普通并发保护，重试（attempt &gt; 1）允许接管上次自己崩溃留下的新鲜 INGESTING 版本。
 */
@Component
public class RagIngestJobWorker {

    private static final Logger log = LoggerFactory.getLogger(RagIngestJobWorker.class);

    private final RagIngestJobMapper ragIngestJobMapper;
    private final RagIngestJobFileMapper ragIngestJobFileMapper;
    private final RagFileParser ragFileParser;
    private final RagService ragService;
    private final ThreadPoolTaskExecutor ragIngestExecutor;
    private final TransactionTemplate ragTransactionTemplate;
    private final Semaphore permits;
    private final String workerId;
    private final Duration lease;
    private final Duration heartbeatInterval;
    private final Duration retryBackoff;
    private final Duration retention;
    private final ScheduledExecutorService heartbeatScheduler;

    public RagIngestJobWorker(RagIngestJobMapper ragIngestJobMapper,
                              RagIngestJobFileMapper ragIngestJobFileMapper,
                              RagFileParser ragFileParser,
                              RagService ragService,
                              @Qualifier("ragIngestExecutor") ThreadPoolTaskExecutor ragIngestExecutor,
                              @Qualifier("ragTransactionManager") PlatformTransactionManager ragTransactionManager,
                              @Value("${chat.rag.job.worker-threads:2}") int workerThreads,
                              @Value("${chat.rag.job.lease:10m}") Duration lease,
                              @Value("${chat.rag.job.heartbeat-interval:30s}") Duration heartbeatInterval,
                              @Value("${chat.rag.job.retry-backoff:30s}") Duration retryBackoff,
                              @Value("${chat.rag.job.retention:7d}") Duration retention) {
        if (workerThreads < 1 || workerThreads > 16) {
            throw new IllegalArgumentException("chat.rag.job.worker-threads must be between 1 and 16");
        }
        if (lease == null || lease.toMillis() <= 0) {
            throw new IllegalArgumentException("chat.rag.job.lease must be positive");
        }
        if (heartbeatInterval == null || heartbeatInterval.toMillis() <= 0
                || heartbeatInterval.compareTo(lease) >= 0) {
            throw new IllegalArgumentException("chat.rag.job.heartbeat-interval must be positive and less than lease");
        }
        if (retryBackoff == null || retryBackoff.toMillis() <= 0) {
            throw new IllegalArgumentException("chat.rag.job.retry-backoff must be positive");
        }
        if (retention == null || retention.toMillis() <= 0) {
            throw new IllegalArgumentException("chat.rag.job.retention must be positive");
        }
        this.ragIngestJobMapper = ragIngestJobMapper;
        this.ragIngestJobFileMapper = ragIngestJobFileMapper;
        this.ragFileParser = ragFileParser;
        this.ragService = ragService;
        this.ragIngestExecutor = ragIngestExecutor;
        this.ragTransactionTemplate = new TransactionTemplate(ragTransactionManager);
        this.permits = new Semaphore(workerThreads, true);
        this.workerId = "rag-worker-" + UUID.randomUUID().toString().substring(0, 8);
        this.lease = lease;
        this.heartbeatInterval = heartbeatInterval;
        this.retryBackoff = retryBackoff;
        this.retention = retention;
        this.heartbeatScheduler = Executors.newSingleThreadScheduledExecutor(r -> {
            Thread thread = new Thread(r, "rag-job-heartbeat");
            thread.setDaemon(true);
            return thread;
        });
        log.info("RAG job worker initialized: workerId={}, workerThreads={}, lease={}, heartbeatInterval={}, "
                        + "retryBackoff={}, retention={}",
                workerId, workerThreads, lease, heartbeatInterval, retryBackoff, retention);
    }

    @PreDestroy
    public void shutdown() {
        heartbeatScheduler.shutdownNow();
    }

    /**
     * 定时拉取 PENDING 任务并提交到线程池；默认每 2 秒扫一次，首次延迟 5 秒。
     */
    @Scheduled(fixedDelayString = "${chat.rag.job.poll-interval-ms:2000}",
            initialDelayString = "${chat.rag.job.initial-delay-ms:5000}")
    public void poll() {
        int claimed = 0;
        try {
            while (permits.tryAcquire()) {
                RagIngestJobEntity job;
                try {
                    job = claimOne();
                } catch (RuntimeException e) {
                    permits.release();
                    log.error("RAG job claim failed", e);
                    break;
                }
                if (job == null) {
                    permits.release();
                    break;
                }
                try {
                    ragIngestExecutor.execute(() -> {
                        try {
                            process(job);
                        } finally {
                            permits.release();
                        }
                    });
                    claimed++;
                } catch (RejectedExecutionException e) {
                    permits.release();
                    // 线程池拒绝：任务退回 PENDING，不计入本次 attempt
                    try {
                        ragTransactionTemplate.executeWithoutResult(status ->
                                ragIngestJobMapper.requeueClaimedJob(job.getId(), workerId));
                    } catch (RuntimeException requeueError) {
                        log.error("RAG job requeue after executor rejection failed: jobId={}", job.getId(), requeueError);
                    }
                    log.warn("RAG job executor rejected, requeued: jobId={}, docKey={}",
                            job.getId(), job.getDocKey(), e);
                    break;
                }
            }
            if (claimed > 0) {
                log.debug("RAG job poll finished: claimed={}, workerId={}", claimed, workerId);
            }
        } catch (RuntimeException e) {
            // 调度方法必须兜底，否则后续调度可能停止
            log.error("RAG job poll failed", e);
        }
    }

    /**
     * 短事务抢占一条 PENDING 任务：SELECT ... FOR UPDATE SKIP LOCKED → markRunning → 返回更新后的行。
     */
    private RagIngestJobEntity claimOne() {
        return ragTransactionTemplate.execute(status -> {
            RagIngestJobEntity pending = ragIngestJobMapper.selectNextPendingForUpdate();
            if (pending == null) {
                return null;
            }
            LocalDateTime leaseUntil = LocalDateTime.now().plus(lease);
            int updated = ragIngestJobMapper.markRunning(pending.getId(), workerId, leaseUntil);
            if (updated != 1) {
                return null;
            }
            RagIngestJobEntity claimed = ragIngestJobMapper.selectById(pending.getId());
            if (claimed != null) {
                log.info("RAG job claimed: jobId={}, docKey={}, attempt={}, maxAttempts={}, workerId={}, "
                                + "leaseExpiresAt={}, traceId={}",
                        claimed.getId(), claimed.getDocKey(), claimed.getAttempt(), claimed.getMaxAttempts(),
                        workerId, leaseUntil, claimed.getTraceId());
            }
            return claimed;
        });
    }

    /**
     * 执行单个任务；恢复提交时的 traceId 让任务日志和提交接口串联。
     */
    private void process(RagIngestJobEntity job) {
        TraceContext.runWithTraceId(job.getTraceId(), () -> {
            log.info("RAG job started: jobId={}, docKey={}, attempt={}, maxAttempts={}, force={}, sourceFormat={}, "
                            + "workerId={}",
                    job.getId(), job.getDocKey(), job.getAttempt(), job.getMaxAttempts(),
                    Boolean.TRUE.equals(job.getForce()), job.getSourceFormat(), workerId);
            ScheduledFuture<?> heartbeat = startHeartbeat(job);
            try {
                boolean takeoverIngesting = job.getAttempt() != null && job.getAttempt() > 1;
                JobProgressListener progressListener = new JobProgressListener(job);

                // 文件任务：原始字节在 rag_ingest_job_file，Worker 先解析成文本再进入通用入库流程
                RagIngestJobFileEntity jobFile = null;
                String content = job.getContent();
                if (content == null || content.isBlank()) {
                    jobFile = ragIngestJobFileMapper.selectById(job.getId());
                    if (jobFile == null || jobFile.getContent() == null || jobFile.getContent().length == 0) {
                        throw new BusinessException(400, "入库任务正文/文件内容为空: jobId=" + job.getId());
                    }
                    progressListener.onPhase(RagIngestJobService.PHASE_PARSING);
                    long parseStartNanos = System.nanoTime();
                    log.info("RAG job file parsing start: jobId={}, fileName={}, sourceFormat={}, fileBytes={}",
                            job.getId(), jobFile.getFileName(), job.getSourceFormat(), jobFile.getContent().length);
                    content = ragFileParser.extractText(
                            jobFile.getContent(), jobFile.getFileName(), job.getSourceFormat());
                    log.info("RAG job file parsed: jobId={}, fileName={}, sourceFormat={}, textChars={}, costMs={}",
                            job.getId(), jobFile.getFileName(), job.getSourceFormat(), content.length(),
                            (System.nanoTime() - parseStartNanos) / 1_000_000L);
                }

                RagService.IngestResult result = ragService.ingestText(
                        job.getDocKey(),
                        job.getTitle(),
                        content,
                        Boolean.TRUE.equals(job.getForce()),
                        null,
                        takeoverIngesting,
                        progressListener,
                        job.getSourceFormat());
                // 先停心跳再标记成功，避免心跳和 markSucceeded 竞争打出“lease lost”误告警
                heartbeat.cancel(false);
                heartbeat = null;
                int updated = ragIngestJobMapper.markSucceeded(
                        job.getId(), workerId, result.documentId(), result.version(),
                        result.chunkCount(), result.reused());
                if (updated == 1) {
                    if (jobFile != null) {
                        cleanupJobFile(job.getId(), jobFile.getFileName());
                    }
                    log.info("RAG job succeeded: jobId={}, docKey={}, documentId={}, version={}, chunkCount={}, "
                                    + "reused={}, attempt={}, workerId={}",
                            job.getId(), job.getDocKey(), result.documentId(), result.version(),
                            result.chunkCount(), result.reused(), job.getAttempt(), workerId);
                } else {
                    log.warn("RAG job success update skipped (lease lost or worker changed): jobId={}, "
                                    + "workerId={}, documentId={}, version={}",
                            job.getId(), workerId, result.documentId(), result.version());
                }
            } catch (RuntimeException e) {
                handleFailure(job, e);
            } finally {
                if (heartbeat != null) {
                    heartbeat.cancel(false);
                }
            }
        });
    }

    /**
     * 文件任务成功后删除原始文件字节，避免大文件在任务表留到 retention 过期；
     * 删除失败只记 WARN，任务保留期清理时外键 ON DELETE CASCADE 仍会兜底删除。
     */
    private void cleanupJobFile(Long jobId, String fileName) {
        try {
            int deleted = ragIngestJobFileMapper.deleteByJobId(jobId);
            log.info("RAG job file cleaned: jobId={}, fileName={}, deleted={}",
                    jobId, fileName, deleted);
        } catch (RuntimeException e) {
            log.warn("RAG job file cleanup failed (ignored, cascade cleanup will handle): jobId={}, "
                    + "fileName={}, reason={}", jobId, fileName, e.getMessage(), e);
        }
    }

    /**
     * 任务执行失败：可重试且未达 maxAttempts → 退回 PENDING 并按 attempt 递增退避；否则置 FAILED。
     */
    private void handleFailure(RagIngestJobEntity job, RuntimeException cause) {
        String errorMessage = errorMessage(cause);
        boolean retryable = isRetryable(cause);
        int attempt = job.getAttempt() == null ? 0 : job.getAttempt();
        int maxAttempts = job.getMaxAttempts() == null ? 0 : job.getMaxAttempts();
        boolean autoRetry = retryable && attempt < maxAttempts;

        if (autoRetry) {
            Duration backoff = retryBackoff.multipliedBy(Math.max(1, attempt));
            LocalDateTime nextRunAt = LocalDateTime.now().plus(backoff);
            int updated = ragIngestJobMapper.markPendingRetry(
                    job.getId(), workerId, errorMessage, nextRunAt);
            log.warn("RAG job failed, scheduled retry: jobId={}, docKey={}, attempt={}, maxAttempts={}, "
                            + "backoff={}, nextRunAt={}, error={}, updated={}",
                    job.getId(), job.getDocKey(), attempt, maxAttempts, backoff, nextRunAt,
                    RagService.truncate(errorMessage, 200), updated);
        } else {
            int updated = ragIngestJobMapper.markFailed(job.getId(), workerId, errorMessage);
            log.error("RAG job failed permanently: jobId={}, docKey={}, attempt={}, maxAttempts={}, "
                            + "retryable={}, error={}, updated={}",
                    job.getId(), job.getDocKey(), attempt, maxAttempts, retryable,
                    RagService.truncate(errorMessage, 200), updated);
        }
    }

    /**
     * 可重试判断：400/404 等参数/资源错误不重试；409 冲突（内容正在入库）和 5xx/网络异常可重试。
     */
    private static boolean isRetryable(Throwable error) {
        if (error instanceof BusinessException businessException) {
            int code = businessException.getCode();
            return code == 409 || code >= 500;
        }
        return true;
    }

    private static String errorMessage(Throwable error) {
        Throwable cause = error;
        while (cause.getCause() != null && cause.getCause() != cause) {
            cause = cause.getCause();
        }
        String message = cause.getMessage();
        if (message == null || message.isBlank()) {
            message = cause.getClass().getSimpleName();
        }
        return RagService.truncate(message, 500);
    }

    private ScheduledFuture<?> startHeartbeat(RagIngestJobEntity job) {
        long intervalMs = heartbeatInterval.toMillis();
        return heartbeatScheduler.scheduleWithFixedDelay(() -> {
            try {
                LocalDateTime leaseUntil = LocalDateTime.now().plus(lease);
                int updated = ragIngestJobMapper.updateProgress(
                        job.getId(), workerId, null, null, null, leaseUntil);
                if (updated == 0) {
                    log.warn("RAG job heartbeat skipped (lease lost or worker changed): jobId={}, workerId={}",
                            job.getId(), workerId);
                }
            } catch (RuntimeException e) {
                log.warn("RAG job heartbeat failed: jobId={}, workerId={}", job.getId(), workerId, e);
            }
        }, intervalMs, intervalMs, TimeUnit.MILLISECONDS);
    }

    /**
     * 进度回调：把 RagService 的 phase/totalChunks/processedChunks 写入任务表并续租。
     * 写进度失败只记日志，不能影响入库主流程。
     */
    private final class JobProgressListener implements RagService.IngestProgressListener {

        private final Long jobId;

        private JobProgressListener(RagIngestJobEntity job) {
            this.jobId = job.getId();
        }

        @Override
        public void onPhase(String phase) {
            update(null, null, phase);
        }

        @Override
        public void onTotalChunks(int totalChunks) {
            update(totalChunks, null, null);
        }

        @Override
        public void onChunkProcessed(int processedChunks, int totalChunks) {
            update(totalChunks, processedChunks, "EMBEDDING");
        }

        private void update(Integer totalChunks, Integer processedChunks, String phase) {
            try {
                LocalDateTime leaseUntil = LocalDateTime.now().plus(lease);
                int updated = ragIngestJobMapper.updateProgress(
                        jobId, workerId, phase, totalChunks, processedChunks, leaseUntil);
                if (updated == 0) {
                    log.warn("RAG job progress update skipped (lease lost or worker changed): jobId={}, "
                                    + "workerId={}, phase={}, totalChunks={}, processedChunks={}",
                            jobId, workerId, phase, totalChunks, processedChunks);
                }
            } catch (RuntimeException e) {
                log.warn("RAG job progress update failed: jobId={}, workerId={}, phase={}",
                        jobId, workerId, phase, e);
            }
        }
    }

    /**
     * 定时回收租约过期的 RUNNING 任务并清理过期已完成任务：默认每 60 秒执行一次，首次延迟 30 秒。
     */
    @Scheduled(fixedDelayString = "${chat.rag.job.recover-interval-ms:60000}",
            initialDelayString = "${chat.rag.job.recover-initial-delay-ms:30000}")
    public void recoverExpiredAndCleanup() {
        try {
            LocalDateTime now = LocalDateTime.now();
            List<RagIngestJobEntity> expired = ragIngestJobMapper.selectExpiredRunning(now);
            int requeued = 0;
            int failed = 0;
            for (RagIngestJobEntity job : expired) {
                int attempt = job.getAttempt() == null ? 0 : job.getAttempt();
                int maxAttempts = job.getMaxAttempts() == null ? 0 : job.getMaxAttempts();
                if (attempt < maxAttempts) {
                    int updated = ragIngestJobMapper.requeueExpiredJob(
                            job.getId(), "worker lease expired, requeued by recovery", now);
                    if (updated == 1) {
                        requeued++;
                        log.warn("RAG job lease expired, requeued: jobId={}, docKey={}, attempt={}, "
                                        + "maxAttempts={}, previousWorkerId={}, leaseExpiresAt={}",
                                job.getId(), job.getDocKey(), attempt, maxAttempts,
                                job.getWorkerId(), job.getLeaseExpiresAt());
                    }
                } else {
                    int updated = ragIngestJobMapper.failExpiredJob(
                            job.getId(), "worker lease expired after max attempts", now);
                    if (updated == 1) {
                        failed++;
                        log.error("RAG job lease expired, marked FAILED: jobId={}, docKey={}, attempt={}, "
                                        + "maxAttempts={}, previousWorkerId={}, leaseExpiresAt={}",
                                job.getId(), job.getDocKey(), attempt, maxAttempts,
                                job.getWorkerId(), job.getLeaseExpiresAt());
                    }
                }
            }

            int deleted = ragIngestJobMapper.deleteFinishedBefore(now.minus(retention));
            if (!expired.isEmpty() || deleted > 0) {
                log.info("RAG job recovery/cleanup finished: expiredScanned={}, requeued={}, failed={}, "
                                + "finishedDeleted={}, retention={}",
                        expired.size(), requeued, failed, deleted, retention);
            } else {
                log.debug("RAG job recovery/cleanup: nothing to do");
            }
        } catch (RuntimeException e) {
            // 调度任务异常必须兜底，否则后续调度可能停止
            log.error("RAG job recovery/cleanup failed", e);
        }
    }
}
