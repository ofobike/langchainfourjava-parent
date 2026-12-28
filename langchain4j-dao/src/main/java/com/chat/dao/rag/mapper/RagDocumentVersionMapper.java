package com.chat.dao.rag.mapper;

import com.baomidou.mybatisplus.core.mapper.BaseMapper;
import com.chat.dao.rag.entity.RagDocumentVersionEntity;
import com.chat.dao.rag.entity.RagDocumentVersionStatus;
import org.apache.ibatis.annotations.Delete;
import org.apache.ibatis.annotations.Mapper;
import org.apache.ibatis.annotations.Param;
import org.apache.ibatis.annotations.Select;
import org.apache.ibatis.annotations.Update;

import java.time.LocalDateTime;
import java.util.Collection;
import java.util.List;

/**
 * PostgreSQL rag_document_version 表 Mapper。
 * 单条 CRUD（按 id / document_id 查询）可直接用 BaseMapper + QueryWrapper，这里只补充原子状态迁移。
 */
@Mapper
public interface RagDocumentVersionMapper extends BaseMapper<RagDocumentVersionEntity> {

    /**
     * 当前文档已分配的最大版本号；没有版本时返回 0，下一个版本号 = 返回值 + 1。
     */
    @Select("SELECT COALESCE(MAX(version), 0) FROM rag_document_version WHERE document_id = #{documentId}")
    int selectMaxVersion(@Param("documentId") Long documentId);

    /**
     * 更新状态及错误信息（READY 时 errorMessage 传 null；FAILED 时可写入截断后的失败原因）。
     */
    @Update("""
            UPDATE rag_document_version
            SET status = #{status},
                error_message = #{errorMessage},
                updated_at = CURRENT_TIMESTAMP
            WHERE id = #{id}
            """)
    int updateStatus(@Param("id") Long id,
                     @Param("status") RagDocumentVersionStatus status,
                     @Param("errorMessage") String errorMessage);

    @Update("""
            UPDATE rag_document_version
            SET chunk_count = #{chunkCount},
                updated_at = CURRENT_TIMESTAMP
            WHERE id = #{id}
            """)
    int updateChunkCount(@Param("id") Long id, @Param("chunkCount") int chunkCount);

    /**
     * 激活新版本前先归档该文档现有的 ACTIVE 版本，避免触发部分唯一索引
     * uk_rag_document_version_one_active。
     */
    @Update("""
            UPDATE rag_document_version
            SET status = 'ARCHIVED',
                updated_at = CURRENT_TIMESTAMP
            WHERE document_id = #{documentId}
              AND status = 'ACTIVE'
            """)
    int archiveActiveVersions(@Param("documentId") Long documentId);

    /**
     * 将指定版本置为 ACTIVE 并记录激活时间；需先调用 archiveActiveVersions。
     */
    @Update("""
            UPDATE rag_document_version
            SET status = 'ACTIVE',
                activated_at = CURRENT_TIMESTAMP,
                updated_at = CURRENT_TIMESTAMP
            WHERE id = #{id}
            """)
    int activate(@Param("id") Long id);

    /**
     * 批量查询若干文档的当前 ACTIVE 版本（每篇文档最多一条），供列表接口补充 chunkCount/embedding 信息，
     * 避免在循环里逐条查库（N+1）。调用方需保证 documentIds 非空。
     */
    @Select("""
            <script>
            SELECT * FROM rag_document_version
            WHERE status = 'ACTIVE'
              AND document_id IN
            <foreach collection="documentIds" item="documentId" open="(" separator="," close=")">
                #{documentId}
            </foreach>
            </script>
            """)
    List<RagDocumentVersionEntity> selectActiveByDocumentIds(@Param("documentIds") Collection<Long> documentIds);

    /**
     * 内容级幂等核心查询：同一文档下内容 hash 与向量化/切分配置完全一致的版本（含所有状态），
     * 按版本号倒序返回，由 RagService 根据状态决定：复用 ACTIVE / 激活 READY / 重试 FAILED 或超时 INGESTING。
     *
     * <p>切分策略（CHAR/TOKEN/MARKDOWN）、tokenizer 模型和来源格式也参与指纹比较，
     * 避免同一份文本因为切分方式不同却误复用旧版本向量。
     */
    @Select("""
            SELECT * FROM rag_document_version
            WHERE document_id = #{documentId}
              AND content_hash = #{contentHash}
              AND embedding_model = #{embeddingModel}
              AND embedding_dimension = #{embeddingDimension}
              AND chunk_size = #{chunkSize}
              AND chunk_overlap = #{chunkOverlap}
              AND chunk_strategy = #{chunkStrategy}
              AND tokenizer_model = #{tokenizerModel}
              AND source_format = #{sourceFormat}
            ORDER BY version DESC
            """)
    List<RagDocumentVersionEntity> selectByFingerprint(@Param("documentId") Long documentId,
                                                      @Param("contentHash") String contentHash,
                                                      @Param("embeddingModel") String embeddingModel,
                                                      @Param("embeddingDimension") int embeddingDimension,
                                                      @Param("chunkSize") int chunkSize,
                                                      @Param("chunkOverlap") int chunkOverlap,
                                                      @Param("chunkStrategy") String chunkStrategy,
                                                      @Param("tokenizerModel") String tokenizerModel,
                                                      @Param("sourceFormat") String sourceFormat);

    /**
     * 按 (document_id, version) 查版本行，用于日志原因判断（如内容未变但 embedding 配置变了）。
     */
    @Select("SELECT * FROM rag_document_version WHERE document_id = #{documentId} AND version = #{version}")
    RagDocumentVersionEntity selectByDocumentIdAndVersion(@Param("documentId") Long documentId,
                                                          @Param("version") int version);

    /**
     * 失败版本/超时 INGESTING 版本复用重试：重置状态回 INGESTING、清空错误和 chunk_count。
     * 同一 version 行重跑，配合确定性 embedding_id 覆盖写向量，不产生新版本号。
     */
    @Update("""
            UPDATE rag_document_version
            SET status = 'INGESTING',
                error_message = NULL,
                chunk_count = 0,
                updated_at = CURRENT_TIMESTAMP
            WHERE id = #{id}
            """)
    int resetForRetry(@Param("id") Long id);

    /**
     * 定时清理任务用：查询状态仍是 INGESTING 且 updated_at 早于截止时间的僵尸版本。
     */
    @Select("""
            SELECT * FROM rag_document_version
            WHERE status = 'INGESTING'
              AND updated_at < #{cutoff}
            ORDER BY id
            LIMIT 200
            """)
    List<RagDocumentVersionEntity> selectStaleIngesting(@Param("cutoff") LocalDateTime cutoff);

    /**
     * 旧版本保留清理：按文档分组，取 ARCHIVED 版本按版本号倒序后超出 keep 的旧版本（每次最多 limit 条）。
     * ACTIVE/READY/INGESTING/FAILED 不参与该查询，避免清理正在使用或可重试的版本。
     */
    @Select("""
            SELECT t.id, t.document_id, t.version, t.status
            FROM (
                SELECT id, document_id, version, status,
                       ROW_NUMBER() OVER (PARTITION BY document_id ORDER BY version DESC) AS rn
                FROM rag_document_version
                WHERE status = 'ARCHIVED'
            ) t
            WHERE t.rn > #{keep}
            ORDER BY t.document_id, t.version
            LIMIT #{limit}
            """)
    List<RagDocumentVersionEntity> selectArchivedBeyondRetention(@Param("keep") int keep,
                                                                 @Param("limit") int limit);

    /**
     * 删除指定 ARCHIVED 版本行（调用前需先清理该版本向量和对应幂等记录）。
     */
    @Delete("DELETE FROM rag_document_version WHERE id = #{id} AND status = 'ARCHIVED'")
    int deleteArchivedById(@Param("id") Long id);
}
