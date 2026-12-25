package com.chat.service.config;

import com.chat.service.ai.ChatAssistant;
import dev.langchain4j.memory.chat.ChatMemoryProvider;
import dev.langchain4j.model.chat.ChatModel;
import dev.langchain4j.model.chat.StreamingChatModel;
import dev.langchain4j.service.AiServices;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

/**
 * 手工装配 AiServices 的对照版本。
 *
 * 声明式链路（starter 自动做掉的事）：
 *   @AiService -> AiServicesAutoConfig 扫描 + AiServiceFactory(FactoryBean)
 *              -> 内部执行下面同样的 AiServices.builder(...).build()
 *
 * 手工链路（本类显式写出）：
 *   1. ChatModel 由 langchain4j-open-ai-spring-boot-starter 的 AutoConfig 根据
 *      langchain4j.open-ai.chat-model.* 创建
 *   2. ChatMemoryProvider 由 ChatMemoryConfig 创建，底层使用 RedisChatMemoryStore
 *   3. AiServices.builder(接口) 在 build() 中生成 JDK 动态代理：
 *      调用方法 -> 读取 @SystemMessage/@UserMessage/@MemoryId -> 读写 ChatMemory
 *      -> ChatModel.chat(ChatRequest) -> ServiceOutputParser 按返回类型解析
 */
@Configuration
public class ProgrammaticAiConfig {

    @Bean
    public ChatAssistant programmaticChatAssistant(ChatModel chatModel,
                                                   StreamingChatModel streamingChatModel,
                                                   ChatMemoryProvider chatMemoryProvider) {
        return AiServices.builder(ChatAssistant.class)
                .chatModel(chatModel)
                .streamingChatModel(streamingChatModel)
                .chatMemoryProvider(chatMemoryProvider)
                .build();
    }
}
