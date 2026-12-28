package com.chat.service.service;

import com.chat.common.exception.BusinessException;
import com.chat.dao.rag.entity.RagIngestJobEntity;
import com.chat.dao.rag.entity.RagIngestJobFileEntity;
import com.chat.dao.rag.mapper.RagIngestJobFileMapper;
import com.chat.dao.rag.mapper.RagIngestJobMapper;
import com.chat.service.trace.TraceContext;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.stereotype.Service;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

import java.time.LocalDateTime;
import java.util.Objects;

/**
 * RAG 异步入库任务（长任务）提交与查询服务。
 *
 * <p><b>提交接口只做受理</b>：参数校验、计算 hash/请求指纹、短事务落一条 rag_ingest_job（PENDING），
 * 立即返回 jobId；切分、embedding、写向量、激活版本全部由 {@link RagIngestJobWorker} 异步执行。
 *
 * <p><b>提交幂等</b>：
 * <ul>
 *   <li>带 Idempotency-Key：同 key 同请求指纹返回已有 jobId（PENDING/RUNNING/SUCCEEDED 原样返回；
 *       FAILED 重置同一任务重新排队）；同 key 不同请求指纹 409 幂等键冲突</li>
 *   <li>不带 key：同一 docKey 已有 PENDING/RUNNING 任务时 409 并提示已有 jobId
 *       （数据库唯一索引 uk_rag_ingest_job_doc_active 兜底）</li>
 * </ul>
 *
 * <p>任务状态与 rag_document_version 状态分开：任务管队列/进度/重试/租约，版本管内容生效状态；
 * 任务可能命中内容幂等直接 SUCCEEDED（reused=true）而不新增版本。
 */
@Service
public class RagIngestJobService {

    private static final Logger log = LoggerFactory.getLogger(RagIngestJobService.class);

    public static final String STATUS_PENDING = "PENDING";
    public static final String STATUS_RUNNING = "RUNNING";
    public static final String STATUS_SUCCEEDED = "SUCCEEDED";
    public static final String STATUS_FAILED = "FAILED";
    public static final String STATUS_CANCELED = "CANCELED";

    public static final String PHASE_QUEUED = "QUEUED";
    public static final String PHASE_PARSING = "PARSING";
    public static final String PHASE_RETRYING = "RETRYING";
    public static final String PHASE_DONE = "DONE";
    public static final String PHASE_FAILED = "FAILED";

    public static final String ERROR_CODE_INGEST_FAILED = "INGEST_FAILED";

    private final RagIngestJobMapper ragIngestJobMapper;
    private final RagIngestJobFileMapper ragIngestJobFileMapper;
    private final RagDocumentChunker ragDocumentChunker;
    private final TransactionTemplate ragTransactionTemplate;
    private final int maxAttempts;
    private final int maxContentChars;

    public RagIngestJobService(RagIngestJobMapper ragIngestJobMapper,
                               RagIngestJobFileMapper ragIngestJobFileMapper,
                               RagDocumentChunker ragDocumentChunker,
                               @Qualifier("ragTransactionManager") PlatformTransactionManager ragTransactionManager,
                               @Value("${chat.rag.job.max-attempts:3}") int maxAttempts,
                               @Value("${chat.rag.ingest.max-content-chars:200000}") int maxContentChars) {
        if (maxAttempts < 1 || maxAttempts > 20) {
            throw new IllegalArgumentException("chat.rag.job.max-attempts must be between 1 and 20");
        }
        if (maxContentChars <= 0) {
            throw new IllegalArgumentException("chat.rag.ingest.max-content-chars must be positive");
        }
        this.ragIngestJobMapper = ragIngestJobMapper;
        this.ragIngestJobFileMapper = ragIngestJobFileMapper;
        this.ragDocumentChunker = ragDocumentChunker;
        this.ragTransactionTemplate = new TransactionTemplate(ragTransactionManager);
        this.maxAttempts = maxAttempts;
        this.maxContentChars = maxContentChars;
    }

    /**
     * 提交/重放异步入库任务：秒级返回 jobId，不等待切分和 embedding。
     *
     * @param docKey         文档逻辑键
     * @param title          文档标题
     * @param content        纯文本正文
     * @param force          true 跳过内容级幂等，强制生成新版本
     * @param idempotencyKey 可选 Idempotency-Key（请求级幂等）
     */
    public JobSubmitResponse submit(String docKey, String title, String content,
                                    boolean force, String idempotencyKey) {
        return submit(docKey, title, content, force, idempotencyKey, null);
    }

    /**
     * 文本异步入库：解析来源格式并保存到任务表，Worker 执行时按该格式选择 token/Markdown 切分策略。
     */
    public JobSubmitResponse submit(String docKey, String title, String content,
                                    boolean force, String idempotencyKey, String sourceFormat) {
        // 在落任务表前校验正文长度：超大 JSON 正文直接 400，不创建任务也不写库
        RagService.validateIngestArgs(docKey, title, content, maxContentChars);
        String resolvedSourceFormat = ragDocumentChunker.resolveSourceFormat(content, sourceFormat);
        String normalizedKey = RagService.normalizeIdempotencyKey(idempotencyKey);
        String contentHash = RagService.sha256Hex(content);
        // 请求指纹保持历史公式（job|docKey|title|contentHash|force），保证已有 Idempotency-Key 可继续回放/重试
        String requestFingerprint = normalizedKey == null ? null
                : RagService.sha256Hex("job|" + docKey + "|" + title + "|" + contentHash + "|force=" + force);
        String traceId = TraceContext.currentTraceId();

        log.info("RAG job submit start: docKey={}, title={}, contentChars={}, contentHash={}, sourceFormat={}, "
                        + "force={}, idempotencyKey={}, requestFingerprint={}, traceId={}",
                docKey, title, content.length(), contentHash, resolvedSourceFormat, force,
                normalizedKey, requestFingerprint, traceId);

        return submitInternal(docKey, title, content, contentHash, resolvedSourceFormat, force,
                normalizedKey, requestFingerprint, traceId, null, null);
    }

    /**
     * 文件异步入库：提交阶段只校验文件元信息并把原始字节写入 rag_ingest_job_file，
     * 解析（PDF/Word）和切分/embedding 都由 Worker 执行，接口保持快速返回 202。
     *
     * @param fileBytes    原始文件字节
     * @param fileName     规范化后的文件名
     * @param sourceFormat 由扩展名识别出的格式：PDF/DOC/DOCX/MARKDOWN/TEXT
     */
    public JobSubmitResponse submitFile(String docKey, String title, byte[] fileBytes, String fileName,
                                        String sourceFormat, boolean force, String idempotencyKey) {
        RagService.validateDocKey(docKey);
        RagService.validateTitle(title);
        if (fileBytes == null || fileBytes.length == 0) {
            throw new BusinessException(400, "上传文件内容为空");
        }
        if (fileName == null || fileName.isBlank() || fileName.length() > 255) {
            throw new BusinessException(400, "文件名不能为空且长度不能超过 255");
        }
        String resolvedSourceFormat = ragDocumentChunker.resolveSourceFormat("", sourceFormat);
        String normalizedKey = RagService.normalizeIdempotencyKey(idempotencyKey);
        String fileHash = RagService.sha256Hex(fileBytes);
        String requestFingerprint = normalizedKey == null ? null
                : RagService.sha256Hex("jobFile|" + docKey + "|" + title + "|" + fileHash
                + "|fileName=" + fileName + "|sourceFormat=" + resolvedSourceFormat + "|force=" + force);
        String traceId = TraceContext.currentTraceId();

        log.info("RAG file job submit start: docKey={}, title={}, fileName={}, fileBytes={}, fileHash={}, "
                        + "sourceFormat={}, force={}, idempotencyKey={}, requestFingerprint={}, traceId={}",
                docKey, title, fileName, fileBytes.length, fileHash, resolvedSourceFormat, force,
                normalizedKey, requestFingerprint, traceId);

        // 文件任务的 content 设为空串（列 NOT NULL）；Worker 通过 rag_ingest_job_file 读取并解析原始文件
        return submitInternal(docKey, title, "", fileHash, resolvedSourceFormat, force,
                normalizedKey, requestFingerprint, traceId, fileBytes, fileName);
    }

    private JobSubmitResponse submitInternal(String docKey, String title, String content,
                                             String contentHash, String sourceFormat, boolean force,
                                             String normalizedKey, String requestFingerprint,
                                             String traceId, byte[] fileBytes, String fileName) {
        try {
            JobSubmitResponse response = ragTransactionTemplate.execute(status ->
                    submitInTransaction(docKey, title, content, contentHash, sourceFormat, force,
                            normalizedKey, requestFingerprint, traceId, fileBytes, fileName));
            if (response == null) {
                throw new BusinessException(500, "提交入库任务失败");
            }
            return response;
        } catch (DataIntegrityViolationException e) {
            // 并发提交同 key 或同 docKey 时数据库唯一索引冲突：重新读取已存在记录并处理幂等/冲突
            log.warn("RAG job submit unique conflict: docKey={}, idempotencyKey={}, action=resolve race",
                    docKey, normalizedKey);
            JobSubmitResponse resolved = ragTransactionTemplate.execute(status -> {
                if (normalizedKey != null) {
                    RagIngestJobEntity existing = ragIngestJobMapper.selectByIdempotencyKeyForUpdate(normalizedKey);
                    if (existing != null) {
                        return handleExistingKey(existing, normalizedKey, requestFingerprint, docKey, title);
                    }
                }
                RagIngestJobEntity active = ragIngestJobMapper.selectActiveByDocKeyForUpdate(docKey);
                if (active != null) {
                    log.warn("RAG job submit conflict: docKey={}, existingJobId={}, existingStatus={}, "
                                    + "action=reject 409 (doc already has active job)",
                            docKey, active.getId(), active.getStatus());
                    throw new BusinessException(409, "该文档已有入库任务处理中，jobId=" + active.getId());
                }
                throw new BusinessException(409, "任务提交冲突，请稍后重试");
            });
            if (resolved == null) {
                throw new BusinessException(500, "解决任务提交冲突失败");
            }
            return resolved;
        }
    }

    private JobSubmitResponse submitInTransaction(String docKey, String title, String content,
                                                  String contentHash, String sourceFormat, boolean force,
                                                  String normalizedKey, String requestFingerprint,
                                                  String traceId, byte[] fileBytes, String fileName) {
        // 1) 请求级幂等：同 Idempotency-Key 已存在时回放/冲突/失败重试
        if (normalizedKey != null) {
            RagIngestJobEntity existing = ragIngestJobMapper.selectByIdempotencyKeyForUpdate(normalizedKey);
            if (existing != null) {
                return handleExistingKey(existing, normalizedKey, requestFingerprint, docKey, title);
            }
        }

        // 2) 同一文档已有 PENDING/RUNNING 任务：拒绝并返回已有 jobId
        RagIngestJobEntity active = ragIngestJobMapper.selectActiveByDocKeyForUpdate(docKey);
        if (active != null) {
            log.warn("RAG job submit conflict: docKey={}, existingJobId={}, existingStatus={}, "
                            + "idempotencyKey={}, action=reject 409 (doc already has active job)",
                    docKey, active.getId(), active.getStatus(), normalizedKey);
            throw new BusinessException(409, "该文档已有入库任务处理中，jobId=" + active.getId());
        }

        // 3) 新建 PENDING 任务；文件任务另存原始字节到 rag_ingest_job_file，保持任务表轻量
        RagIngestJobEntity job = new RagIngestJobEntity();
        job.setDocKey(docKey);
        job.setTitle(title);
        job.setContent(content == null ? "" : content);
        job.setContentHash(contentHash);
        job.setSourceFormat(sourceFormat);
        job.setForce(force);
        job.setIdempotencyKey(normalizedKey);
        job.setRequestFingerprint(requestFingerprint);
        job.setTraceId(traceId);
        job.setStatus(STATUS_PENDING);
        job.setPhase(PHASE_QUEUED);
        job.setProcessedChunks(0);
        job.setAttempt(0);
        job.setMaxAttempts(maxAttempts);
        LocalDateTime now = LocalDateTime.now();
        job.setNextRunAt(now);
        job.setCreatedAt(now);
        job.setUpdatedAt(now);
        ragIngestJobMapper.insert(job);
        if (job.getId() == null) {
            throw new IllegalStateException("rag_ingest_job insert did not return id");
        }
        if (fileBytes != null) {
            RagIngestJobFileEntity file = new RagIngestJobFileEntity();
            file.setJobId(job.getId());
            file.setFileName(fileName);
            file.setContent(fileBytes);
            file.setCreatedAt(now);
            ragIngestJobFileMapper.insert(file);
            log.info("RAG job submitted: jobId={}, docKey={}, title={}, fileName={}, fileBytes={}, "
                            + "sourceFormat={}, force={}, maxAttempts={}, idempotencyKey={}, traceId={}",
                    job.getId(), docKey, title, fileName, fileBytes.length, sourceFormat, force,
                    maxAttempts, normalizedKey, traceId);
        } else {
            log.info("RAG job submitted: jobId={}, docKey={}, title={}, contentChars={}, sourceFormat={}, "
                            + "force={}, maxAttempts={}, idempotencyKey={}, traceId={}",
                    job.getId(), docKey, title, content.length(), sourceFormat, force,
                    maxAttempts, normalizedKey, traceId);
        }
        // 回读数据库行，返回与 DB 一致的 created_at（timestamp(3) 毫秒精度）
        RagIngestJobEntity saved = ragIngestJobMapper.selectById(job.getId());
        return toSubmitResponse(saved == null ? job : saved);
    }

    /**
     * 已存在同 Idempotency-Key 的任务：指纹不同 409；FAILED 允许重置同任务重新排队；其它状态回放同一 jobId。
     */
    private JobSubmitResponse handleExistingKey(RagIngestJobEntity existing, String key,
                                                String requestFingerprint, String docKey, String title) {
        if (!Objects.equals(existing.getRequestFingerprint(), requestFingerprint)) {
            log.warn("RAG job submit idempotency conflict: jobId={}, idempotencyKey={}, "
                            + "expectedRequestFingerprint={}, actualRequestFingerprint={}, docKey={}, title={}",
                    existing.getId(), key, existing.getRequestFingerprint(), requestFingerprint, docKey, title);
            throw new BusinessException(409, "幂等键冲突：相同 Idempotency-Key 被用于不同请求");
        }

        if (STATUS_FAILED.equals(existing.getStatus())) {
            RagIngestJobEntity active = ragIngestJobMapper.selectActiveByDocKeyForUpdate(docKey);
            if (active != null && !Objects.equals(active.getId(), existing.getId())) {
                log.warn("RAG job retry conflict: jobId={}, existingActiveJobId={}, docKey={}, "
                                + "idempotencyKey={}, action=reject 409",
                        existing.getId(), active.getId(), docKey, key);
                throw new BusinessException(409, "该文档已有入库任务处理中，jobId=" + active.getId());
            }
            ragIngestJobMapper.resetFailedForResubmit(existing.getId());
            RagIngestJobEntity reloaded = ragIngestJobMapper.selectById(existing.getId());
            log.info("RAG job retried by idempotency key: jobId={}, docKey={}, idempotencyKey={}, "
                            + "previousAttempt={}, previousError={}, action=requeue same job",
                    existing.getId(), docKey, key, existing.getAttempt(),
                    RagService.truncate(existing.getLastError(), 200));
            return toSubmitResponse(reloaded == null ? existing : reloaded);
        }

        log.info("RAG job submit idempotency replay: jobId={}, docKey={}, status={}, phase={}, "
                        + "idempotencyKey={}, reusedExistingJob=true",
                existing.getId(), existing.getDocKey(), existing.getStatus(), existing.getPhase(), key);
        return toSubmitResponse(existing);
    }

    /**
     * 查询任务状态/进度/结果/错误。
     */
    public JobStatus getJob(Long jobId) {
        if (jobId == null || jobId <= 0) {
            throw new BusinessException(400, "jobId 必须大于 0");
        }
        RagIngestJobEntity job = ragIngestJobMapper.selectById(jobId);
        if (job == null) {
            log.info("RAG job not found: jobId={}", jobId);
            throw new BusinessException(404, "任务不存在");
        }
        return toJobStatus(job);
    }

    private JobSubmitResponse toSubmitResponse(RagIngestJobEntity job) {
        return new JobSubmitResponse(
                job.getId(),
                job.getDocKey(),
                job.getStatus(),
                "/api/rag/ingest-jobs/" + job.getId(),
                job.getCreatedAt());
    }

    private JobStatus toJobStatus(RagIngestJobEntity job) {
        Integer total = job.getTotalChunks();
        Integer processed = job.getProcessedChunks();
        int percent;
        if (STATUS_SUCCEEDED.equals(job.getStatus())) {
            percent = 100;
        } else if (total == null || total <= 0 || processed == null) {
            percent = 0;
        } else {
            percent = Math.min(100, processed * 100 / total);
        }
        Progress progress = new Progress(total, processed == null ? 0 : processed, percent);

        RagService.IngestResult result = null;
        if (STATUS_SUCCEEDED.equals(job.getStatus()) && job.getDocumentId() != null && job.getVersion() != null) {
            result = new RagService.IngestResult(
                    job.getDocumentId(),
                    job.getVersion(),
                    job.getChunkCount() == null ? 0 : job.getChunkCount(),
                    Boolean.TRUE.equals(job.getReused()));
        }

        JobError error = null;
        if (STATUS_FAILED.equals(job.getStatus())) {
            String message = job.getLastError() == null || job.getLastError().isBlank()
                    ? "入库任务失败" : job.getLastError();
            boolean retryable = job.getAttempt() != null && job.getMaxAttempts() != null
                    && job.getAttempt() < job.getMaxAttempts();
            error = new JobError(ERROR_CODE_INGEST_FAILED, message, retryable);
        }

        return new JobStatus(
                job.getId(),
                job.getDocKey(),
                job.getStatus(),
                job.getPhase(),
                progress,
                result,
                error,
                job.getAttempt() == null ? 0 : job.getAttempt(),
                job.getCreatedAt(),
                job.getStartedAt(),
                job.getFinishedAt());
    }

    /** 提交响应（HTTP 202 Accepted 的 data）。 */
    public record JobSubmitResponse(
            Long jobId,
            String docKey,
            String status,
            String statusUrl,
            LocalDateTime createdAt) {
    }

    /** 任务状态查询响应。 */
    public record JobStatus(
            Long jobId,
            String docKey,
            String status,
            String phase,
            Progress progress,
            RagService.IngestResult result,
            JobError error,
            int attempt,
            LocalDateTime createdAt,
            LocalDateTime startedAt,
            LocalDateTime finishedAt) {
    }

    /** 任务进度快照（percent 0~100）。 */
    public record Progress(Integer totalChunks, Integer processedChunks, int percent) {
    }

    /** 任务失败信息。 */
    public record JobError(String code, String message, boolean retryable) {
    }
}
