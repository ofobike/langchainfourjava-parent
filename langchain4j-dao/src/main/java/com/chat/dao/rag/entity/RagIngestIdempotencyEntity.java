package com.chat.dao.rag.entity;

import com.baomidou.mybatisplus.annotation.IdType;
import com.baomidou.mybatisplus.annotation.TableId;
import com.baomidou.mybatisplus.annotation.TableName;

import java.time.LocalDateTime;

/**
 * PostgreSQL 表 rag_ingest_idempotency：请求级幂等（Idempotency-Key）记录。
 *
 * <p>状态机：PROCESSING -> SUCCEEDED（缓存结果，重复 key 直接回放）
 * 或 PROCESSING -> FAILED（允许同 key 重试，重新占为 PROCESSING）。
 * lease_expires_at 是 PROCESSING 租约：进程崩溃后超过租约可被同 key 请求接管；
 * expires_at 是记录过期时间，过期后可被新请求覆盖，并由定时任务清理。
 */
@TableName("rag_ingest_idempotency")
public class RagIngestIdempotencyEntity {

    /** 幂等键（客户端请求头 Idempotency-Key） */
    @TableId(type = IdType.INPUT)
    private String idempotencyKey;

    /** 请求指纹：docKey + title + contentHash + force 的 SHA-256，用于检测同 key 不同请求 */
    private String requestFingerprint;

    /** PROCESSING / SUCCEEDED / FAILED */
    private String status;

    /** 成功时缓存的入库结果 */
    private Long documentId;
    private Integer version;
    private Integer chunkCount;
    /** 成功时是否复用了已有版本（content 幂等命中） */
    private Boolean reused;

    /** FAILED 时的错误摘要 */
    private String errorMessage;

    /** PROCESSING 租约到期时间（超时可被接管） */
    private LocalDateTime leaseExpiresAt;

    /** 记录过期时间（过期后可被覆盖/清理） */
    private LocalDateTime expiresAt;

    private LocalDateTime createdAt;
    private LocalDateTime updatedAt;

    public String getIdempotencyKey() {
        return idempotencyKey;
    }

    public void setIdempotencyKey(String idempotencyKey) {
        this.idempotencyKey = idempotencyKey;
    }

    public String getRequestFingerprint() {
        return requestFingerprint;
    }

    public void setRequestFingerprint(String requestFingerprint) {
        this.requestFingerprint = requestFingerprint;
    }

    public String getStatus() {
        return status;
    }

    public void setStatus(String status) {
        this.status = status;
    }

    public Long getDocumentId() {
        return documentId;
    }

    public void setDocumentId(Long documentId) {
        this.documentId = documentId;
    }

    public Integer getVersion() {
        return version;
    }

    public void setVersion(Integer version) {
        this.version = version;
    }

    public Integer getChunkCount() {
        return chunkCount;
    }

    public void setChunkCount(Integer chunkCount) {
        this.chunkCount = chunkCount;
    }

    public Boolean getReused() {
        return reused;
    }

    public void setReused(Boolean reused) {
        this.reused = reused;
    }

    public String getErrorMessage() {
        return errorMessage;
    }

    public void setErrorMessage(String errorMessage) {
        this.errorMessage = errorMessage;
    }

    public LocalDateTime getLeaseExpiresAt() {
        return leaseExpiresAt;
    }

    public void setLeaseExpiresAt(LocalDateTime leaseExpiresAt) {
        this.leaseExpiresAt = leaseExpiresAt;
    }

    public LocalDateTime getExpiresAt() {
        return expiresAt;
    }

    public void setExpiresAt(LocalDateTime expiresAt) {
        this.expiresAt = expiresAt;
    }

    public LocalDateTime getCreatedAt() {
        return createdAt;
    }

    public void setCreatedAt(LocalDateTime createdAt) {
        this.createdAt = createdAt;
    }

    public LocalDateTime getUpdatedAt() {
        return updatedAt;
    }

    public void setUpdatedAt(LocalDateTime updatedAt) {
        this.updatedAt = updatedAt;
    }
}
