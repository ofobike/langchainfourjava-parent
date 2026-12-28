-- V5：支持按 token 切分和 Markdown 结构化切分。
-- 版本表记录切分策略、tokenizer 模型和来源格式，一起参与内容指纹，
-- 避免不同切分方式/模型产生的向量被错误复用到同一版本。
-- 已有版本行此前都使用字符递归切分，因此默认值设为 CHAR，保证历史数据语义不变。
ALTER TABLE rag_document_version
    ADD COLUMN IF NOT EXISTS chunk_strategy VARCHAR(32) NOT NULL DEFAULT 'CHAR',
    ADD COLUMN IF NOT EXISTS tokenizer_model VARCHAR(128) NOT NULL DEFAULT 'text-embedding-3-small',
    ADD COLUMN IF NOT EXISTS source_format VARCHAR(32) NOT NULL DEFAULT 'TEXT';
