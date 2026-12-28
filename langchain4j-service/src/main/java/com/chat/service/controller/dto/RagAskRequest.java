package com.chat.service.controller.dto;

import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.Size;

/**
 * RAG 知识库问答请求体（POST /api/rag/ask）。
 *
 * <p>接口流程：先用 query 做向量检索召回知识库片段，再把片段和 query 拼接成提示词交给大模型回答。
 * <ul>
 *   <li>query：用户问题，必填，最长 2000 字符</li>
 *   <li>docKey：可选，只在该逻辑文档的当前 ACTIVE 版本中召回</li>
 *   <li>maxResults：召回片段数量，默认 5，范围 1~20</li>
 *   <li>minScore：召回阈值（归一化余弦分数），默认 0.5，范围 0~1</li>
 * </ul>
 */
public class RagAskRequest {

    @NotBlank(message = "query 不能为空")
    @Size(max = 2000, message = "query 长度不能超过 2000")
    private String query;

    @Size(max = 128, message = "docKey 长度不能超过 128")
    private String docKey;

    /** 召回片段数量，默认 5；范围 1~20 由 RagService 校验 */
    private Integer maxResults = 5;

    /** 归一化余弦分数阈值，默认 0.5；范围 0~1 由 RagService 校验 */
    private Double minScore = 0.5;

    public String getQuery() {
        return query;
    }

    public void setQuery(String query) {
        this.query = query;
    }

    public String getDocKey() {
        return docKey;
    }

    public void setDocKey(String docKey) {
        this.docKey = docKey;
    }

    public Integer getMaxResults() {
        return maxResults;
    }

    public void setMaxResults(Integer maxResults) {
        this.maxResults = maxResults;
    }

    public Double getMinScore() {
        return minScore;
    }

    public void setMinScore(Double minScore) {
        this.minScore = minScore;
    }
}
