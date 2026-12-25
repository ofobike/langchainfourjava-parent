package com.chat.dao.rag.mapper;

import org.apache.ibatis.annotations.Mapper;
import org.apache.ibatis.annotations.Param;
import org.apache.ibatis.annotations.Select;
import org.apache.ibatis.annotations.Update;

@Mapper
public interface RagDocumentMapper {

    @Select("""
            INSERT INTO rag_document (doc_key, title, source_type)
            VALUES (#{docKey}, #{title}, 'TEXT')
            ON CONFLICT (doc_key) DO UPDATE
                SET title = EXCLUDED.title,
                    updated_at = CURRENT_TIMESTAMP
            RETURNING id
            """)
    Long upsertAndReturnId(@Param("docKey") String docKey, @Param("title") String title);

    @Select("SELECT id FROM rag_document WHERE doc_key = #{docKey} FOR UPDATE")
    Long selectIdByDocKeyForUpdate(@Param("docKey") String docKey);

    @Update("""
            UPDATE rag_document
            SET active_version = #{version},
                updated_at = CURRENT_TIMESTAMP
            WHERE id = #{id}
            """)
    int updateActiveVersion(@Param("id") Long id, @Param("version") int version);
}
