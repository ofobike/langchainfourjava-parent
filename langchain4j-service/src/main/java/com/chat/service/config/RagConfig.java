package com.chat.service.config;

import dev.langchain4j.data.document.splitter.DocumentSplitters;
import dev.langchain4j.data.segment.TextSegment;
import dev.langchain4j.model.embedding.EmbeddingModel;
import dev.langchain4j.store.embedding.EmbeddingStore;
import dev.langchain4j.store.embedding.EmbeddingStoreIngestor;
import dev.langchain4j.store.embedding.pgvector.DefaultMetadataStorageConfig;
import dev.langchain4j.store.embedding.pgvector.MetadataStorageConfig;
import dev.langchain4j.store.embedding.pgvector.MetadataStorageMode;
import dev.langchain4j.store.embedding.pgvector.PgVectorEmbeddingStore;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import javax.sql.DataSource;
import java.util.List;

@Configuration
public class RagConfig {

    @Bean
    public MetadataStorageConfig ragMetadataStorageConfig() {
        return DefaultMetadataStorageConfig.builder()
                .storageMode(MetadataStorageMode.COMBINED_JSONB)
                .columnDefinitions(List.of("metadata JSONB NULL"))
                .build();
    }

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
}







