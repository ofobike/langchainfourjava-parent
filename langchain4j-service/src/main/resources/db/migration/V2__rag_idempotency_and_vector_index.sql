-- V2：内容幂等查询索引 + 向量 chunk 级唯一性 + 请求级幂等表

-- 1. 内容幂等：同一文档按 content_hash（+ model/chunk 参数）查已有版本
CREATE INDEX IF NOT EXISTS idx_rag_document_version_doc_content_hash
    ON rag_document_version (document_id, content_hash);

-- 2. 向量幂等：切分器在 metadata 里写入 "index"（0,1,2...），生成 chunk_index 列并建立唯一索引
--    配合应用层确定性 embedding_id（PgVector ON CONFLICT (embedding_id) DO UPDATE），
--    同一 (doc_key, version, chunk_index) 不会产生重复向量。
ALTER TABLE rag_embedding
    ADD COLUMN IF NOT EXISTS chunk_index INTEGER
        GENERATED ALWAYS AS ((metadata->>'index')::INTEGER) STORED;

CREATE UNIQUE INDEX IF NOT EXISTS uk_rag_embedding_doc_version_chunk
    ON rag_embedding (doc_key, version, chunk_index);

-- 3. 请求级幂等（Idempotency-Key）：PROCESSING / SUCCEEDED / FAILED
CREATE TABLE IF NOT EXISTS rag_ingest_idempotency (
    idempotency_key VARCHAR(128) PRIMARY KEY,
    request_fingerprint VARCHAR(64) NOT NULL,
    status VARCHAR(16) NOT NULL,
    document_id BIGINT,
    version INTEGER,
    chunk_count INTEGER,
    reused BOOLEAN,
    error_message TEXT,
    lease_expires_at TIMESTAMP(3) NOT NULL,
    expires_at TIMESTAMP(3) NOT NULL,
    created_at TIMESTAMP(3) NOT NULL DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP(3) NOT NULL DEFAULT CURRENT_TIMESTAMP,
    CONSTRAINT ck_rag_ingest_idempotency_status
        CHECK (status IN ('PROCESSING', 'SUCCEEDED', 'FAILED'))
);

CREATE INDEX IF NOT EXISTS idx_rag_ingest_idempotency_expires
    ON rag_ingest_idempotency (expires_at);
