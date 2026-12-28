package com.chat.dao.rag.mapper;

import com.baomidou.mybatisplus.core.mapper.BaseMapper;
import com.chat.dao.rag.entity.RagIngestJobFileEntity;
import org.apache.ibatis.annotations.Delete;
import org.apache.ibatis.annotations.Mapper;
import org.apache.ibatis.annotations.Param;

/**
 * PostgreSQL rag_ingest_job_file 表 Mapper：保存/读取待解析的原始文件，成功后主动清理。
 */
@Mapper
public interface RagIngestJobFileMapper extends BaseMapper<RagIngestJobFileEntity> {

    /**
     * 删除某任务携带的原始文件（任务成功后调用；失败只记日志，保留期清理时由外键级联删除兜底）。
     */
    @Delete("DELETE FROM rag_ingest_job_file WHERE job_id = #{jobId}")
    int deleteByJobId(@Param("jobId") Long jobId);
}
