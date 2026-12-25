package com.chat.service.config;

import org.apache.ibatis.session.SqlSessionFactory;
import org.mybatis.spring.SqlSessionTemplate;
import org.mybatis.spring.annotation.MapperScan;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.transaction.PlatformTransactionManager;

import javax.sql.DataSource;

@Configuration
@MapperScan(basePackages = "com.chat.dao.rag.mapper", sqlSessionTemplateRef = "ragSqlSessionTemplate")
public class RagMybatisConfig {

    @Bean("ragSqlSessionFactory")
    public SqlSessionFactory ragSqlSessionFactory(
            @Qualifier("ragDataSource") DataSource dataSource) throws Exception {
        return MysqlMybatisConfig.buildSqlSessionFactory(dataSource);
    }

    @Bean("ragSqlSessionTemplate")
    public SqlSessionTemplate ragSqlSessionTemplate(
            @Qualifier("ragSqlSessionFactory") SqlSessionFactory sqlSessionFactory) {
        return new SqlSessionTemplate(sqlSessionFactory);
    }

    @Bean("ragTransactionManager")
    public PlatformTransactionManager ragTransactionManager(
            @Qualifier("ragDataSource") DataSource dataSource) {
        return new DataSourceTransactionManager(dataSource);
    }
}