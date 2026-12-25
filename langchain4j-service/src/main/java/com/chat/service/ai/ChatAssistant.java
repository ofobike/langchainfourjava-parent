package com.chat.service.ai;

import dev.langchain4j.service.MemoryId;
import dev.langchain4j.service.SystemMessage;
import dev.langchain4j.service.TokenStream;
import dev.langchain4j.service.UserMessage;
import dev.langchain4j.service.spring.AiService;

@AiService(chatMemoryProvider = "chatMemoryProvider")
public interface ChatAssistant {

    @SystemMessage("你是一个简洁、准确的中文助手。")
    String chat(@MemoryId String conversationId, @UserMessage String message);

    /** 返回 TokenStream 时 AiServices 走 StreamingChatModel，记忆在流结束后统一写回 */
    @SystemMessage("你是一个简洁、准确的中文助手。")
    TokenStream chatStream(@MemoryId String conversationId, @UserMessage String message);
}
