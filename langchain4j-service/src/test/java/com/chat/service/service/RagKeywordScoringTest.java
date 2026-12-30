package com.chat.service.service;

import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class RagKeywordScoringTest {

    @Test
    void extractsOriginalPrecisionTokensBeforeRewrittenTerms() {
        List<String> terms = RagService.extractKeywordTerms("ERR-404 服务", "配置说明", 10);

        assertEquals("err-404", terms.get(0));
        assertTrue(terms.contains("服务"));
        assertTrue(terms.contains("配置"));
        assertTrue(terms.contains("说明"));
    }

    @Test
    void respectsMaxTermsAndDeduplicatesAcrossOriginalAndRewritten() {
        List<String> terms = RagService.extractKeywordTerms("docker 部署", "docker 部署说明", 2);

        assertEquals(2, terms.size());
        assertEquals("docker", terms.get(0));
        assertFalse(terms.contains("docker") && terms.indexOf("docker") != 0);
    }

    @Test
    void scoresBodyHeadingAndPhraseWithWeightsAndClampsToOne() {
        List<String> terms = List.of("docker", "部署");
        // bodyTermHits=1 + headingHits*docker,部署=2 * 0.5 + phraseHit 1 * 0.5 = 2.5，归一化后截断为 1.0
        assertEquals(1.0, RagService.scoreKeywordCandidate(
                "使用 Docker 部署", "部署 / Docker", 1, terms, "使用 docker 部署", 0.5, 0.5), 0.0001);
    }

    @Test
    void headingHitGivesPartialKeywordScoreWhenBodyDoesNotMatch() {
        // 仅 heading 命中 "部署"：0 + 0.5 / 2 = 0.25
        assertEquals(0.25, RagService.scoreKeywordCandidate(
                "正文内容", "部署指南", 0, List.of("docker", "部署"), null, 0.5, 0.5), 0.0001);
    }

    @Test
    void zeroTermsOrNoHitsScoresZero() {
        assertEquals(0.0, RagService.scoreKeywordCandidate("任意正文", "", 0, List.of(), null, 0.5, 0.5));
        assertEquals(0.0, RagService.scoreKeywordCandidate("任意正文", "", 0, List.of("docker"), null, 0.5, 0.5));
    }
}
