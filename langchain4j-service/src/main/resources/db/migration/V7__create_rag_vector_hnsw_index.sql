-- V7：为 rag_embedding.embedding 创建 HNSW 近似最近邻索引
-- 说明：
--   1. 选择 HNSW 而非 IVFFlat：适合向量持续增量写入（RAG 多版本入库），查询延迟和召回率更稳定；
--   2. 操作符类 vector_cosine_ops 对应余弦距离操作符 <=>，后续向量检索必须使用匹配的距离度量，
--      否则 PostgreSQL 查询优化器不会使用该索引；
--   3. 当前表数据量小，直接 CREATE INDEX 即可随 Flyway 迁移执行；生产大表如需避免阻塞写入，
--      可改为在运维窗口单独执行 CREATE INDEX CONCURRENTLY（不能放在事务/Flyway 迁移内）；
--   4. 参数 m / ef_construction 使用 pgvector 常用默认值，后续可按数据规模和召回率压测调整；
--      查询时可通过 SET hnsw.ef_search = ... 调整搜索广度。
CREATE INDEX IF NOT EXISTS idx_rag_embedding_embedding_hnsw
    ON rag_embedding USING hnsw (embedding vector_cosine_ops)
    WITH (m = 16, ef_construction = 64);
