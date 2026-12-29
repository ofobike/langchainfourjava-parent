-- V8：混合检索关键词辅助索引
-- 关键词召回使用 ILIKE '%关键词%' 对 rag_embedding.text 做子串匹配；
-- pg_trgm 的 GIN 索引可以加速中英文关键词的 ILIKE / 相似度查询。
-- 生产环境若当前数据库账号无 CREATE EXTENSION 权限，需由 DBA 预先执行
-- CREATE EXTENSION IF NOT EXISTS pg_trgm; 后再运行本脚本。
CREATE EXTENSION IF NOT EXISTS pg_trgm;

CREATE INDEX IF NOT EXISTS idx_rag_embedding_text_trgm
    ON rag_embedding USING gin (text gin_trgm_ops);
