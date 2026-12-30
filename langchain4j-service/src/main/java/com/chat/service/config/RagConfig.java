package com.chat.service.config;

import dev.langchain4j.data.segment.TextSegment;
import dev.langchain4j.store.embedding.EmbeddingStore;
import dev.langchain4j.store.embedding.pgvector.DefaultMetadataStorageConfig;
import dev.langchain4j.store.embedding.pgvector.MetadataStorageConfig;
import dev.langchain4j.store.embedding.pgvector.MetadataStorageMode;
import dev.langchain4j.store.embedding.pgvector.PgVectorEmbeddingStore;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.scheduling.concurrent.ThreadPoolTaskExecutor;

import javax.sql.DataSource;
import java.util.List;
import java.util.concurrent.ThreadPoolExecutor;

/**
 * RAG 基础设施装配：PostgreSQL(pgvector) 向量库读写与文档切分器。
 * 表结构由 Flyway 迁移脚本 V1__init_rag_schema.sql 创建，这里不自动建表。
 */
@Configuration
public class RagConfig {

    @Bean
    public MetadataStorageConfig ragMetadataStorageConfig() {
        return DefaultMetadataStorageConfig.builder()
                .storageMode(MetadataStorageMode.COMBINED_JSONB)
                .columnDefinitions(List.of("metadata JSONB NULL"))
                .build();
    }

    /**
     * pgvector 向量库：使用 ragDataSource（PostgreSQL），表名/维度来自配置，
     * 对应 rag_embedding 表（embedding_id / embedding / text / metadata）。
     */
    @Bean
    public EmbeddingStore<TextSegment> embeddingStore(
            @Qualifier("ragDataSource") DataSource ragDataSource,
            MetadataStorageConfig ragMetadataStorageConfig,
            @Value("${chat.rag.table:rag_embedding}") String table,
            @Value("${chat.rag.embedding-dimension}") int embeddingDimension) {

        return PgVectorEmbeddingStore.datasourceBuilder()
                .datasource(ragDataSource)
                .table(table)
                .dimension(embeddingDimension)
                .createTable(false)
                .dropTableFirst(false)
                .useIndex(false)
                .skipCreateVectorExtension(true)
                .metadataStorageConfig(ragMetadataStorageConfig)
                .build();
    }

    /**
     * RAG PostgreSQL 专用 JdbcTemplate：混合检索的关键词召回直接查询 rag_embedding，
     * 必须绑定 ragDataSource，不能使用 Spring Boot 默认（MySQL）数据源。
     */
    @Bean("ragJdbcTemplate")
    public JdbcTemplate ragJdbcTemplate(@Qualifier("ragDataSource") DataSource ragDataSource) {
        return new JdbcTemplate(ragDataSource);
    }
    /**
     * RAG 检索并行线程池：混合检索时把关键词 SQL 提交到该线程池，与 embedding + 向量检索并行执行，
     * 避免一次检索请求串行等待两次召回；有界队列 + CallerRunsPolicy 在池满时由请求线程执行，任务不会被丢弃。
     */
    @Bean("ragSearchExecutor")
    public ThreadPoolTaskExecutor ragSearchExecutor(
            @Value("${chat.rag.retrieval.search-concurrency:4}") int concurrency) {
        if (concurrency < 1 || concurrency > 16) {
            throw new IllegalArgumentException(
                    "chat.rag.retrieval.search-concurrency must be between 1 and 16");
        }
        ThreadPoolTaskExecutor executor = new ThreadPoolTaskExecutor();
        executor.setCorePoolSize(concurrency);
        executor.setMaxPoolSize(concurrency);
        executor.setQueueCapacity(64);
        executor.setThreadNamePrefix("rag-search-");
        executor.setRejectedExecutionHandler(new ThreadPoolExecutor.CallerRunsPolicy());
        executor.setWaitForTasksToCompleteOnShutdown(true);
        executor.setAwaitTerminationSeconds(30);
        executor.initialize();
        return executor;
    }


    /**
     * Embedding 批次并发线程池：同一文档的多个 embedding 批次并发执行，多个入库任务共享该并发上限，
     * 防止单篇文档占满资源或请求供应商过猛；队列满时 CallerRunsPolicy 反压到调用线程（不会丢批）。
     */
    @Bean("embeddingBatchExecutor")
    public ThreadPoolTaskExecutor embeddingBatchExecutor(
            @Value("${chat.rag.ingest.embedding-max-concurrency:4}") int maxConcurrency) {
        if (maxConcurrency < 1 || maxConcurrency > 16) {
            throw new IllegalArgumentException(
                    "chat.rag.ingest.embedding-max-concurrency must be between 1 and 16");
        }
        ThreadPoolTaskExecutor executor = new ThreadPoolTaskExecutor();
        executor.setCorePoolSize(maxConcurrency);
        executor.setMaxPoolSize(maxConcurrency);
        // 有界队列 + CallerRunsPolicy：队列满时调用线程自己执行任务，形成反压，不抛拒绝异常
        executor.setQueueCapacity(64);
        executor.setThreadNamePrefix("embedding-batch-");
        executor.setRejectedExecutionHandler(new ThreadPoolExecutor.CallerRunsPolicy());
        executor.setWaitForTasksToCompleteOnShutdown(true);
        executor.setAwaitTerminationSeconds(30);
        executor.initialize();
        return executor;
    }

    /**
     * RAG 异步入库任务专用线程池：与 Web 请求线程隔离，有界线程数 + 无队列（由 DB 任务队列背压），
     * Worker 通过 Semaphore 控制并发不超过 workerThreads。
     */
    @Bean("ragIngestExecutor")
    public ThreadPoolTaskExecutor ragIngestExecutor(
            @Value("${chat.rag.job.worker-threads:2}") int workerThreads) {
        if (workerThreads < 1 || workerThreads > 16) {
            throw new IllegalArgumentException("chat.rag.job.worker-threads must be between 1 and 16");
        }
        ThreadPoolTaskExecutor executor = new ThreadPoolTaskExecutor();
        executor.setCorePoolSize(workerThreads);
        executor.setMaxPoolSize(workerThreads);
        executor.setQueueCapacity(0);
        executor.setThreadNamePrefix("rag-ingest-");
        executor.setWaitForTasksToCompleteOnShutdown(true);
        executor.setAwaitTerminationSeconds(30);
        executor.initialize();
        return executor;
    }
}
