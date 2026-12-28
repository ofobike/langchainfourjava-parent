-- V6：后端文件上传异步入库支持。
-- 任务表记录来源格式；原始文件字节单独保存，Worker 执行时再解析，保持提交接口快速返回 202。
-- 文件行通过外键随任务删除级联清理；任务成功后会主动删除文件行，避免大文件长期占用数据库。
ALTER TABLE rag_ingest_job
    ADD COLUMN IF NOT EXISTS source_format VARCHAR(32) NOT NULL DEFAULT 'AUTO';

CREATE TABLE IF NOT EXISTS rag_ingest_job_file (
    job_id BIGINT PRIMARY KEY REFERENCES rag_ingest_job (id) ON DELETE CASCADE,
    file_name VARCHAR(255) NOT NULL,
    content BYTEA NOT NULL,
    created_at TIMESTAMP(3) NOT NULL DEFAULT CURRENT_TIMESTAMP
);
