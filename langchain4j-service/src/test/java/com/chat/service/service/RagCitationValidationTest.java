package com.chat.service.service;

import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

class RagCitationValidationTest {

    private static RagService.SearchHit hit(String docKey, int chunkIndex) {
        return new RagService.SearchHit(docKey, 1, "片段正文", 0.8, chunkIndex, "hash", "");
    }

    @Test
    void keepsValidCitationsAndRemovesInvalidOnes() {
        List<RagService.SearchHit> sources = List.of(hit("faq-leave", 0));
        String answer = "答案[faq-leave#0]，另见[faq-leave#9]和[片段1]以及[片段7]，普通[备注]保留";

        RagAnswerService.CitationValidationResult result =
                RagAnswerService.cleanCitations(answer, sources);

        assertEquals("答案[faq-leave#0]，另见和[片段1]以及，普通[备注]保留", result.answer());
        assertEquals(4, result.total());
        assertEquals(2, result.valid());
        assertEquals(2, result.invalid());
        assertEquals(List.of("[faq-leave#9]", "[片段7]"), result.invalidTokens());
    }

    @Test
    void treatsNegativeSourceChunkIndexAsInvalid() {
        List<RagService.SearchHit> sources = List.of(hit("faq-leave", -1));

        RagAnswerService.CitationValidationResult result =
                RagAnswerService.cleanCitations("引用[faq-leave#0]", sources);

        assertEquals("引用", result.answer());
        assertEquals(1, result.invalid());
    }

    @Test
    void keepsAnswerWithoutCitationsUnchanged() {
        RagAnswerService.CitationValidationResult result =
                RagAnswerService.cleanCitations("普通回答，没有引用。", List.of());

        assertEquals("普通回答，没有引用。", result.answer());
        assertEquals(0, result.total());
    }

    @Test
    void handlesBlankAnswer() {
        RagAnswerService.CitationValidationResult result =
                RagAnswerService.cleanCitations("   ", List.of());
        assertEquals("   ", result.answer());
        result = RagAnswerService.cleanCitations(null, List.of());
        assertNull(result.answer());
    }
}
