package com.chat.service.config;

import dev.langchain4j.data.document.DocumentSplitter;
import dev.langchain4j.data.document.splitter.DocumentSplitters;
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
import org.springframework.scheduling.concurrent.ThreadPoolTaskExecutor;

import javax.sql.DataSource;
import java.util.List;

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
     * 文档切分器，供 RagService 入库时使用；参数与 rag_document_version.chunk_size / chunk_overlap 一致。
     */
    @Bean
    public DocumentSplitter documentSplitter(
            @Value("${chat.rag.ingest.chunk-size:300}") int chunkSize,
            @Value("${chat.rag.ingest.chunk-overlap:30}") int chunkOverlap) {
        if (chunkSize <= 0) {
            throw new IllegalArgumentException("chat.rag.ingest.chunk-size must be positive");
        }
        if (chunkOverlap < 0 || chunkOverlap >= chunkSize) {
            throw new IllegalArgumentException(
                    "chat.rag.ingest.chunk-overlap must be >= 0 and < chunk-size");
        }
        return DocumentSplitters.recursive(chunkSize, chunkOverlap);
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
