package com.chat.dao.rag.entity;

import com.baomidou.mybatisplus.annotation.IdType;
import com.baomidou.mybatisplus.annotation.TableId;
import com.baomidou.mybatisplus.annotation.TableName;

import java.time.LocalDateTime;

/**
 * PostgreSQL 表 rag_chunk_embedding_cache：切片级向量缓存。
 *
 * <p>缓存键由 (chunkHash, embeddingModel, embeddingDimension) 唯一确定：
 * <ul>
 *   <li>chunkHash：实际送去 embedding 的切片文本 SHA-256；</li>
 *   <li>embeddingModel / embeddingDimension：模型配置变化不能复用旧向量；</li>
 *   <li>embedding：向量 float32 little-endian 二进制（bytea），由 RagService 编码/解码。</li>
 * </ul>
 *
 * <p>该表只供精确键查询复用，不参与向量相似度检索；正式检索仍读取 rag_embedding。
 */
@TableName("rag_chunk_embedding_cache")
public class RagChunkEmbeddingCacheEntity {

    /** 自增主键，仅用于排序/清理定位，不作为业务缓存键 */
    @TableId(type = IdType.AUTO)
    private Long id;

    /** 切片文本 SHA-256（64 位十六进制小写） */
    private String chunkHash;

    /** embedding 模型名，对应 rag_document_version.embedding_model */
    private String embeddingModel;

    /** embedding 向量维度，对应 rag_document_version.embedding_dimension */
    private Integer embeddingDimension;

    /** 向量二进制：float32 little-endian，长度必须等于 embeddingDimension * 4 */
    private byte[] embedding;

    private LocalDateTime createdAt;

    /** 最近访问时间，用于 TTL 清理：命中缓存时会批量刷新 */
    private LocalDateTime lastAccessedAt;

    public Long getId() {
        return id;
    }

    public void setId(Long id) {
        this.id = id;
    }

    public String getChunkHash() {
        return chunkHash;
    }

    public void setChunkHash(String chunkHash) {
        this.chunkHash = chunkHash;
    }

    public String getEmbeddingModel() {
        return embeddingModel;
    }

    public void setEmbeddingModel(String embeddingModel) {
        this.embeddingModel = embeddingModel;
    }

    public Integer getEmbeddingDimension() {
        return embeddingDimension;
    }

    public void setEmbeddingDimension(Integer embeddingDimension) {
        this.embeddingDimension = embeddingDimension;
    }

    public byte[] getEmbedding() {
        return embedding;
    }

    public void setEmbedding(byte[] embedding) {
        this.embedding = embedding;
    }

    public LocalDateTime getCreatedAt() {
        return createdAt;
    }

    public void setCreatedAt(LocalDateTime createdAt) {
        this.createdAt = createdAt;
    }

    public LocalDateTime getLastAccessedAt() {
        return lastAccessedAt;
    }

    public void setLastAccessedAt(LocalDateTime lastAccessedAt) {
        this.lastAccessedAt = lastAccessedAt;
    }
}
