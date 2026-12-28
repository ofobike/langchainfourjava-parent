package com.chat.dao.rag.mapper;

import com.baomidou.mybatisplus.core.mapper.BaseMapper;
import com.chat.dao.rag.entity.RagIngestIdempotencyEntity;
import org.apache.ibatis.annotations.Delete;
import org.apache.ibatis.annotations.Insert;
import org.apache.ibatis.annotations.Mapper;
import org.apache.ibatis.annotations.Param;
import org.apache.ibatis.annotations.Select;
import org.apache.ibatis.annotations.Update;

import java.time.LocalDateTime;

/**
 * PostgreSQL rag_ingest_idempotency 表 Mapper（请求级幂等 Idempotency-Key）。
 */
@Mapper
public interface RagIngestIdempotencyMapper extends BaseMapper<RagIngestIdempotencyEntity> {

    /**
     * 原子占位：主键不存在则插入 PROCESSING 返回 1；已存在（ON CONFLICT DO NOTHING）返回 0。
     * 并发相同 idempotencyKey 时，后到事务会阻塞等待先到事务提交后再走到冲突分支。
     */
    @Insert("""
            INSERT INTO rag_ingest_idempotency
                (idempotency_key, request_fingerprint, status, lease_expires_at, expires_at)
            VALUES (#{key}, #{requestFingerprint}, 'PROCESSING', #{leaseExpiresAt}, #{expiresAt})
            ON CONFLICT (idempotency_key) DO NOTHING
            """)
    int tryInsertProcessing(@Param("key") String key,
                           @Param("requestFingerprint") String requestFingerprint,
                           @Param("leaseExpiresAt") LocalDateTime leaseExpiresAt,
                           @Param("expiresAt") LocalDateTime expiresAt);

    /**
     * 行锁读取幂等记录（必须在事务内调用），用于冲突/回放/接管判断。
     */
    @Select("SELECT * FROM rag_ingest_idempotency WHERE idempotency_key = #{key} FOR UPDATE")
    RagIngestIdempotencyEntity selectByKeyForUpdate(@Param("key") String key);

    /**
     * 重新占为 PROCESSING：用于过期记录覆盖、FAILED 重试、PROCESSING 租约过期接管。
     * 会清空上次结果/错误，刷新租约/过期时间。
     */
    @Update("""
            UPDATE rag_ingest_idempotency
            SET request_fingerprint = #{requestFingerprint},
                status = 'PROCESSING',
                document_id = NULL,
                version = NULL,
                chunk_count = NULL,
                reused = NULL,
                error_message = NULL,
                lease_expires_at = #{leaseExpiresAt},
                expires_at = #{expiresAt},
                updated_at = CURRENT_TIMESTAMP
            WHERE idempotency_key = #{key}
            """)
    int restartProcessing(@Param("key") String key,
                          @Param("requestFingerprint") String requestFingerprint,
                          @Param("leaseExpiresAt") LocalDateTime leaseExpiresAt,
                          @Param("expiresAt") LocalDateTime expiresAt);

    /**
     * 入库成功后缓存结果；重复请求命中 SUCCEEDED 时原样回放这些字段。
     */
    @Update("""
            UPDATE rag_ingest_idempotency
            SET status = 'SUCCEEDED',
                document_id = #{documentId},
                version = #{version},
                chunk_count = #{chunkCount},
                reused = #{reused},
                error_message = NULL,
                expires_at = #{expiresAt},
                updated_at = CURRENT_TIMESTAMP
            WHERE idempotency_key = #{key}
            """)
    int markSucceeded(@Param("key") String key,
                      @Param("documentId") Long documentId,
                      @Param("version") int version,
                      @Param("chunkCount") int chunkCount,
                      @Param("reused") boolean reused,
                      @Param("expiresAt") LocalDateTime expiresAt);

    /**
     * 入库失败：标记 FAILED + 错误摘要；同 key 重试时会被重新占为 PROCESSING。
     */
    @Update("""
            UPDATE rag_ingest_idempotency
            SET status = 'FAILED',
                error_message = #{errorMessage},
                updated_at = CURRENT_TIMESTAMP
            WHERE idempotency_key = #{key}
            """)
    int markFailed(@Param("key") String key, @Param("errorMessage") String errorMessage);

    /**
     * 清理过期记录（定时任务调用）。
     */
    @Delete("DELETE FROM rag_ingest_idempotency WHERE expires_at < #{now}")
    int deleteExpired(@Param("now") LocalDateTime now);

    /**
     * 删除指向指定文档版本的幂等记录：旧版本被保留策略清理后，避免旧 Idempotency-Key 回放已删除版本。
     */
    @Delete("DELETE FROM rag_ingest_idempotency WHERE document_id = #{documentId} AND version = #{version}")
    int deleteByDocumentVersion(@Param("documentId") Long documentId, @Param("version") int version);
}
