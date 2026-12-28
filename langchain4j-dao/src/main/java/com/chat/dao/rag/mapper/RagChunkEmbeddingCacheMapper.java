package com.chat.dao.rag.mapper;

import com.baomidou.mybatisplus.core.mapper.BaseMapper;
import com.chat.dao.rag.entity.RagChunkEmbeddingCacheEntity;
import org.apache.ibatis.annotations.Delete;
import org.apache.ibatis.annotations.Insert;
import org.apache.ibatis.annotations.Mapper;
import org.apache.ibatis.annotations.Param;
import org.apache.ibatis.annotations.Select;
import org.apache.ibatis.annotations.Update;

import java.time.LocalDateTime;
import java.util.Collection;
import java.util.List;

/**
 * PostgreSQL rag_chunk_embedding_cache 表 Mapper：切片级向量缓存的批量查询、写入、刷新访问时间与过期清理。
 *
 * <p>缓存表按 (chunk_hash, embedding_model, embedding_dimension) 唯一，只做精确键查询；
 * 缓存读失败应降级为未命中继续调用向量模型，因此这里的方法全部返回普通结果/影响行数，由调用方 catch。
 */
@Mapper
public interface RagChunkEmbeddingCacheMapper extends BaseMapper<RagChunkEmbeddingCacheEntity> {

    /**
     * 按切片的文本 hash 批量查询当前模型/维度下已缓存的向量。
     * 只查询 chunk_hash 和 embedding 两列，避免读取无关字段；IN 列表由调用方分批控制大小。
     */
    @Select("""
            <script>
            SELECT chunk_hash, embedding
            FROM rag_chunk_embedding_cache
            WHERE embedding_model = #{embeddingModel}
              AND embedding_dimension = #{embeddingDimension}
              AND chunk_hash IN
            <foreach collection="chunkHashes" item="chunkHash" open="(" separator="," close=")">
                #{chunkHash}
            </foreach>
            </script>
            """)
    List<RagChunkEmbeddingCacheEntity> selectByChunkHashes(@Param("chunkHashes") Collection<String> chunkHashes,
                                                           @Param("embeddingModel") String embeddingModel,
                                                           @Param("embeddingDimension") int embeddingDimension);

    /**
     * 批量写入缓存：未命中后新计算出的向量按唯一键插入；并发/重试产生相同 key 时覆盖向量并刷新访问时间。
     * ON CONFLICT DO UPDATE 保证同一 (chunk_hash, model, dimension) 永远只有一行。
     */
    @Insert("""
            <script>
            INSERT INTO rag_chunk_embedding_cache
                (chunk_hash, embedding_model, embedding_dimension, embedding)
            VALUES
            <foreach collection="entries" item="entry" separator=",">
                (#{entry.chunkHash}, #{entry.embeddingModel}, #{entry.embeddingDimension}, #{entry.embedding})
            </foreach>
            ON CONFLICT (chunk_hash, embedding_model, embedding_dimension)
            DO UPDATE SET embedding = EXCLUDED.embedding,
                          last_accessed_at = CURRENT_TIMESTAMP
            </script>
            """)
    int batchUpsert(@Param("entries") List<RagChunkEmbeddingCacheEntity> entries);

    /**
     * 命中缓存时按需刷新 last_accessed_at：只更新 last_accessed_at 早于 cutoff 的记录，
     * 避免高频命中每次都产生 UPDATE（写放大）；超过 touch-interval 未刷新的热点会在下次命中刷新。
     */
    @Update("""
            <script>
            UPDATE rag_chunk_embedding_cache
            SET last_accessed_at = CURRENT_TIMESTAMP
            WHERE embedding_model = #{embeddingModel}
              AND embedding_dimension = #{embeddingDimension}
              AND last_accessed_at &lt; #{cutoff}
              AND chunk_hash IN
            <foreach collection="chunkHashes" item="chunkHash" open="(" separator="," close=")">
                #{chunkHash}
            </foreach>
            </script>
            """)
    int touchByChunkHashes(@Param("chunkHashes") Collection<String> chunkHashes,
                           @Param("embeddingModel") String embeddingModel,
                           @Param("embeddingDimension") int embeddingDimension,
                           @Param("cutoff") LocalDateTime cutoff);

    /**
     * 按 last_accessed_at 清理指定时间之前未被访问的缓存记录。
     * 使用 LIMIT 避免单次删除过大事务；每轮定时任务最多删 limit 条，剩余下一轮继续清理。
     */
    @Delete("""
            DELETE FROM rag_chunk_embedding_cache
            WHERE id IN (
                SELECT id
                FROM rag_chunk_embedding_cache
                WHERE last_accessed_at < #{cutoff}
                ORDER BY last_accessed_at
                LIMIT #{limit}
            )
            """)
    int deleteOlderThan(@Param("cutoff") LocalDateTime cutoff, @Param("limit") int limit);
}
