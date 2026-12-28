package com.chat.dao.rag.entity;

import com.baomidou.mybatisplus.annotation.IdType;
import com.baomidou.mybatisplus.annotation.TableId;
import com.baomidou.mybatisplus.annotation.TableName;

import java.time.LocalDateTime;

/**
 * PostgreSQL 表 rag_ingest_job_file：异步入库任务携带的原始文件。
 *
 * <p>文件字节与任务表分开存放，避免前端轮询任务状态时 MyBatis 每次都把大文件读进内存。
 * 外键 ON DELETE CASCADE：任务保留期清理时自动删除文件行；任务成功后 Worker 也会主动删除文件行，
 * 只有待执行/重试中的任务才保留原始文件。文件解析在 Worker 内完成，提交接口只做校验与落库，快速返回 202。
 */
@TableName("rag_ingest_job_file")
public class RagIngestJobFileEntity {

    @TableId(type = IdType.INPUT)
    private Long jobId;
    private String fileName;
    private byte[] content;
    private LocalDateTime createdAt;

    public Long getJobId() {
        return jobId;
    }

    public void setJobId(Long jobId) {
        this.jobId = jobId;
    }

    public String getFileName() {
        return fileName;
    }

    public void setFileName(String fileName) {
        this.fileName = fileName;
    }

    public byte[] getContent() {
        return content;
    }

    public void setContent(byte[] content) {
        this.content = content;
    }

    public LocalDateTime getCreatedAt() {
        return createdAt;
    }

    public void setCreatedAt(LocalDateTime createdAt) {
        this.createdAt = createdAt;
    }
}
