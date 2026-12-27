package com.chat.dao.mapper;

import com.baomidou.mybatisplus.core.mapper.BaseMapper;
import com.chat.dao.entity.ChatMessageEntity;
import org.apache.ibatis.annotations.Mapper;

/**
 * MySQL chat_message 表 Mapper，使用 MysqlMybatisConfig 注册的 mysqlSqlSessionTemplate。
 */
@Mapper
public interface ChatMessageMapper extends BaseMapper<ChatMessageEntity> {
}
