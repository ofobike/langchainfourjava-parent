package com.chat.dao.rag.mapper;

import com.baomidou.mybatisplus.core.mapper.BaseMapper;
import com.chat.dao.rag.entity.RagIngestJobEntity;
import org.apache.ibatis.annotations.Delete;
import org.apache.ibatis.annotations.Mapper;
import org.apache.ibatis.annotations.Param;
import org.apache.ibatis.annotations.Select;
import org.apache.ibatis.annotations.Update;

import java.time.LocalDateTime;
import java.util.List;

/**
 * PostgreSQL rag_ingest_job 表 Mapper：任务提交幂等、Worker 抢占、进度/心跳、重试/失败和过期回收。
 *
 * <p>所有“抢占/回放/冲突”查询都使用 FOR UPDATE 或条件更新，确保多实例并发下任务不会被重复执行。
 */
@Mapper
public interface RagIngestJobMapper extends BaseMapper<RagIngestJobEntity> {

    /**
     * 提交幂等：按 Idempotency-Key 读取任务并加行锁（必须在事务内调用）。
     */
    @Select("SELECT * FROM rag_ingest_job WHERE idempotency_key = #{key} FOR UPDATE")
    RagIngestJobEntity selectByIdempotencyKeyForUpdate(@Param("key") String key);

    /**
     * 同一文档是否已有 PENDING/RUNNING 任务；加行锁用于提交冲突判断（必须在事务内调用）。
     */
    @Select("""
            SELECT * FROM rag_ingest_job
            WHERE doc_key = #{docKey}
              AND status IN ('PENDING', 'RUNNING')
            FOR UPDATE
            """)
    RagIngestJobEntity selectActiveByDocKeyForUpdate(@Param("docKey") String docKey);

    /**
     * Worker 抢占下一条到期的 PENDING 任务：SKIP LOCKED 保证多实例不会抢到同一条，
     * LIMIT 在 FOR UPDATE 之前，按创建时间/ID 先入先出；必须在事务内调用。
     */
    @Select("""
            SELECT * FROM rag_ingest_job
            WHERE status = 'PENDING'
              AND (next_run_at IS NULL OR next_run_at <= CURRENT_TIMESTAMP)
            ORDER BY created_at, id
            LIMIT 1
            FOR UPDATE SKIP LOCKED
            """)
    RagIngestJobEntity selectNextPendingForUpdate();

    /**
     * 把 PENDING 任务置为 RUNNING：attempt+1，记录 worker/租约/首次开始时间。
     */
    @Update("""
            UPDATE rag_ingest_job
            SET status = 'RUNNING',
                phase = 'RESERVING',
                worker_id = #{workerId},
                attempt = attempt + 1,
                started_at = COALESCE(started_at, CURRENT_TIMESTAMP),
                lease_expires_at = #{leaseUntil},
                heartbeat_at = CURRENT_TIMESTAMP,
                updated_at = CURRENT_TIMESTAMP
            WHERE id = #{id}
              AND status = 'PENDING'
            """)
    int markRunning(@Param("id") Long id,
                    @Param("workerId") String workerId,
                    @Param("leaseUntil") LocalDateTime leaseUntil);

    /**
     * 更新任务进度/阶段并同时续租 + 心跳；只允许当前持有租约的 worker 更新（worker_id + RUNNING）。
     * 返回 0 表示任务被回收/被其他 worker 接管，调用方应视为租约丢失。
     */
    @Update("""
            <script>
            UPDATE rag_ingest_job
            <set>
                <if test="phase != null">phase = #{phase},</if>
                <if test="totalChunks != null">total_chunks = #{totalChunks},</if>
                <if test="processedChunks != null">processed_chunks = #{processedChunks},</if>
                heartbeat_at = CURRENT_TIMESTAMP,
                lease_expires_at = #{leaseUntil},
                updated_at = CURRENT_TIMESTAMP
            </set>
            WHERE id = #{id}
              AND worker_id = #{workerId}
              AND status = 'RUNNING'
            </script>
            """)
    int updateProgress(@Param("id") Long id,
                       @Param("workerId") String workerId,
                       @Param("phase") String phase,
                       @Param("totalChunks") Integer totalChunks,
                       @Param("processedChunks") Integer processedChunks,
                       @Param("leaseUntil") LocalDateTime leaseUntil);

    /**
     * 任务成功：写入 documentId/version/chunkCount/reused，进度填满，清理租约/错误。
     */
    @Update("""
            UPDATE rag_ingest_job
            SET status = 'SUCCEEDED',
                phase = 'DONE',
                total_chunks = #{chunkCount},
                processed_chunks = #{chunkCount},
                document_id = #{documentId},
                version = #{version},
                chunk_count = #{chunkCount},
                reused = #{reused},
                last_error = NULL,
                worker_id = NULL,
                lease_expires_at = NULL,
                heartbeat_at = NULL,
                finished_at = CURRENT_TIMESTAMP,
                updated_at = CURRENT_TIMESTAMP
            WHERE id = #{id}
              AND worker_id = #{workerId}
              AND status = 'RUNNING'
            """)
    int markSucceeded(@Param("id") Long id,
                      @Param("workerId") String workerId,
                      @Param("documentId") Long documentId,
                      @Param("version") int version,
                      @Param("chunkCount") int chunkCount,
                      @Param("reused") boolean reused);

    /**
     * 可重试失败：回到 PENDING 等待下次退避执行，记录 last_error 和 next_run_at，释放 worker/租约。
     */
    @Update("""
            UPDATE rag_ingest_job
            SET status = 'PENDING',
                phase = 'RETRYING',
                next_run_at = #{nextRunAt},
                last_error = #{errorMessage},
                worker_id = NULL,
                lease_expires_at = NULL,
                heartbeat_at = NULL,
                updated_at = CURRENT_TIMESTAMP
            WHERE id = #{id}
              AND worker_id = #{workerId}
              AND status = 'RUNNING'
            """)
    int markPendingRetry(@Param("id") Long id,
                         @Param("workerId") String workerId,
                         @Param("errorMessage") String errorMessage,
                         @Param("nextRunAt") LocalDateTime nextRunAt);

    /**
     * 最终失败（不可重试或重试次数耗尽）：status=FAILED，记录错误和完成时间。
     */
    @Update("""
            UPDATE rag_ingest_job
            SET status = 'FAILED',
                phase = 'FAILED',
                last_error = #{errorMessage},
                worker_id = NULL,
                lease_expires_at = NULL,
                heartbeat_at = NULL,
                finished_at = CURRENT_TIMESTAMP,
                updated_at = CURRENT_TIMESTAMP
            WHERE id = #{id}
              AND worker_id = #{workerId}
              AND status = 'RUNNING'
            """)
    int markFailed(@Param("id") Long id,
                   @Param("workerId") String workerId,
                   @Param("errorMessage") String errorMessage);

    /**
     * 执行器拒绝任务（线程池满等极端情况）：退回 PENDING 并回滚本次 attempt 计数。
     */
    @Update("""
            UPDATE rag_ingest_job
            SET status = 'PENDING',
                phase = 'QUEUED',
                attempt = CASE WHEN attempt > 0 THEN attempt - 1 ELSE 0 END,
                next_run_at = CURRENT_TIMESTAMP,
                worker_id = NULL,
                lease_expires_at = NULL,
                heartbeat_at = NULL,
                updated_at = CURRENT_TIMESTAMP
            WHERE id = #{id}
              AND worker_id = #{workerId}
              AND status = 'RUNNING'
            """)
    int requeueClaimedJob(@Param("id") Long id, @Param("workerId") String workerId);

    /**
     * 同 Idempotency-Key 失败后再次提交：重置为 PENDING 重新排队（attempt 清零）。
     */
    @Update("""
            UPDATE rag_ingest_job
            SET status = 'PENDING',
                phase = 'QUEUED',
                attempt = 0,
                next_run_at = CURRENT_TIMESTAMP,
                last_error = NULL,
                document_id = NULL,
                version = NULL,
                chunk_count = NULL,
                reused = NULL,
                worker_id = NULL,
                lease_expires_at = NULL,
                heartbeat_at = NULL,
                started_at = NULL,
                finished_at = NULL,
                updated_at = CURRENT_TIMESTAMP
            WHERE id = #{id}
              AND status = 'FAILED'
            """)
    int resetFailedForResubmit(@Param("id") Long id);

    /**
     * 查询租约过期的 RUNNING 任务（Worker 崩溃/被杀死后的回收）。
     */
    @Select("""
            SELECT * FROM rag_ingest_job
            WHERE status = 'RUNNING'
              AND lease_expires_at IS NOT NULL
              AND lease_expires_at < #{now}
            ORDER BY id
            LIMIT 100
            """)
    List<RagIngestJobEntity> selectExpiredRunning(@Param("now") LocalDateTime now);

    /**
     * 租约过期且还有重试次数：退回 PENDING 重新执行。
     */
    @Update("""
            UPDATE rag_ingest_job
            SET status = 'PENDING',
                phase = 'RETRYING',
                next_run_at = #{now},
                last_error = #{errorMessage},
                worker_id = NULL,
                lease_expires_at = NULL,
                heartbeat_at = NULL,
                updated_at = CURRENT_TIMESTAMP
            WHERE id = #{id}
              AND status = 'RUNNING'
              AND lease_expires_at IS NOT NULL
              AND lease_expires_at < #{now}
            """)
    int requeueExpiredJob(@Param("id") Long id,
                          @Param("errorMessage") String errorMessage,
                          @Param("now") LocalDateTime now);

    /**
     * 租约过期且重试次数耗尽：置 FAILED。
     */
    @Update("""
            UPDATE rag_ingest_job
            SET status = 'FAILED',
                phase = 'FAILED',
                last_error = #{errorMessage},
                worker_id = NULL,
                lease_expires_at = NULL,
                heartbeat_at = NULL,
                finished_at = CURRENT_TIMESTAMP,
                updated_at = CURRENT_TIMESTAMP
            WHERE id = #{id}
              AND status = 'RUNNING'
              AND lease_expires_at IS NOT NULL
              AND lease_expires_at < #{now}
            """)
    int failExpiredJob(@Param("id") Long id,
                       @Param("errorMessage") String errorMessage,
                       @Param("now") LocalDateTime now);

    /**
     * 清理超过保留期的已完成任务记录（保留最近任务便于排查）。
     */
    @Delete("""
            DELETE FROM rag_ingest_job
            WHERE status IN ('SUCCEEDED', 'FAILED', 'CANCELED')
              AND finished_at IS NOT NULL
              AND finished_at < #{cutoff}
            """)
    int deleteFinishedBefore(@Param("cutoff") LocalDateTime cutoff);

    /**
     * 文档版本僵尸清理任务用：判断该文档是否有 RUNNING 的异步入库任务，避免误杀正在执行的长任务。
     */
    @Select("SELECT COUNT(*) FROM rag_ingest_job WHERE doc_key = #{docKey} AND status = 'RUNNING'")
    long countRunningByDocKey(@Param("docKey") String docKey);
}
