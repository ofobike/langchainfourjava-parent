package com.chat.dao.rag.mapper;

import com.baomidou.mybatisplus.core.mapper.BaseMapper;
import com.chat.dao.rag.entity.RagDocumentEntity;
import org.apache.ibatis.annotations.Mapper;
import org.apache.ibatis.annotations.Param;
import org.apache.ibatis.annotations.Select;
import org.apache.ibatis.annotations.Update;

import java.util.List;

/**
 * PostgreSQL rag_document 表 Mapper，使用 RagMybatisConfig 注册的 ragSqlSessionTemplate。
 */
@Mapper
public interface RagDocumentMapper extends BaseMapper<RagDocumentEntity> {

    /**
     * 幂等占位：doc_key 不存在则插入并返回新 id；已存在则 DO NOTHING 返回 null。
     * 并发首次入库同一 doc_key 时，后到的 insert 会等待先到事务提交后再返回 null，
     * 随后由 selectIdByDocKeyForUpdate 加行锁继续处理，避免重复建文档/版本号冲突。
     */
    @Select("""
            INSERT INTO rag_document (doc_key, title, source_type)
            VALUES (#{docKey}, #{title}, #{sourceType})
            ON CONFLICT (doc_key) DO NOTHING
            RETURNING id
            """)
    Long insertIfAbsentReturnId(@Param("docKey") String docKey,
                                @Param("title") String title,
                                @Param("sourceType") String sourceType);

    /**
     * 对 doc_key 对应文档行加 FOR UPDATE 行锁，用于串行化同一文档的并发入库/删除/版本分配。
     * 必须在事务内调用（例如 TransactionTemplate 或 @Transactional("ragTransactionManager")）。
     */
    @Select("SELECT id FROM rag_document WHERE doc_key = #{docKey} FOR UPDATE")
    Long selectIdByDocKeyForUpdate(@Param("docKey") String docKey);

    /**
     * 更新文档展示标题并刷新 updated_at（内容变化 / 新建版本时调用）。
     * 纯内容幂等复用且标题未变时不需要调用，保证 no-op 请求不改动任何数据。
     */
    @Update("""
            UPDATE rag_document
            SET title = #{title},
                updated_at = CURRENT_TIMESTAMP
            WHERE id = #{id}
            """)
    int updateTitleAndTouch(@Param("id") Long id, @Param("title") String title);

    /**
     * 新建版本时同步更新文档标题和来源类型（TEXT/MARKDOWN/PDF/DOC/DOCX）。
     * 标题未变但来源格式变化时也需要更新 source_type，保证列表接口展示的来源准确。
     */
    @Update("""
            UPDATE rag_document
            SET title = #{title},
                source_type = #{sourceType},
                updated_at = CURRENT_TIMESTAMP
            WHERE id = #{id}
            """)
    int updateTitleSourceAndTouch(@Param("id") Long id,
                                  @Param("title") String title,
                                  @Param("sourceType") String sourceType);

    @Update("""
            UPDATE rag_document
            SET active_version = #{version},
                updated_at = CURRENT_TIMESTAMP
            WHERE id = #{id}
            """)
    int updateActiveVersion(@Param("id") Long id, @Param("version") int version);

    /**
     * 分页查询文档列表（按 updated_at 倒序）；keyword 非空时按 doc_key/title 模糊匹配（不区分大小写）。
     * 用 <script> 动态 SQL，所有参数通过 #{} 预编译绑定，避免 SQL 注入。
     */
    @Select("""
            <script>
            SELECT * FROM rag_document
            <where>
                <if test="keyword != null and keyword != ''">
                    AND (doc_key ILIKE CONCAT('%', #{keyword}, '%')
                         OR title ILIKE CONCAT('%', #{keyword}, '%'))
                </if>
            </where>
            ORDER BY updated_at DESC, id DESC
            LIMIT #{limit} OFFSET #{offset}
            </script>
            """)
    List<RagDocumentEntity> selectPage(@Param("keyword") String keyword,
                                       @Param("limit") int limit,
                                       @Param("offset") long offset);

    /**
     * 与 {@link #selectPage} 相同的 keyword 过滤条件，返回总条数用于分页。
     */
    @Select("""
            <script>
            SELECT COUNT(*) FROM rag_document
            <where>
                <if test="keyword != null and keyword != ''">
                    AND (doc_key ILIKE CONCAT('%', #{keyword}, '%')
                         OR title ILIKE CONCAT('%', #{keyword}, '%'))
                </if>
            </where>
            </script>
            """)
    long countByKeyword(@Param("keyword") String keyword);


    /**
     * 查询当前有 ACTIVE 版本的文档，用于检索时构造 active_version 过滤条件。
     * docKey 非空时只查单个文档；返回结果里 activeVersion 一定非空。
     */
    @Select("""
            <script>
            SELECT * FROM rag_document
            WHERE active_version IS NOT NULL
            <if test="docKey != null and docKey != ''">
              AND doc_key = #{docKey}
            </if>
            ORDER BY id
            </script>
            """)
    List<RagDocumentEntity> selectActiveDocuments(@Param("docKey") String docKey);
}
