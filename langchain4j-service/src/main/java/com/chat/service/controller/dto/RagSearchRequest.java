package com.chat.service.controller.dto;

import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.Size;

/**
 * RAG 向量检索请求体（POST /api/rag/search）。
 *
 * <p>query 必填；maxResults/minScore 不传时使用默认值；
 * docKey 可选，传了只在该逻辑文档的当前 ACTIVE 版本里检索。
 */
public class RagSearchRequest {

    /** 用户问题；不让空串进入向量模型 */
    @NotBlank(message = "query 不能为空")
    @Size(max = 2000, message = "query 长度不能超过 2000")
    private String query;

    /** 返回最相似的片段数量，默认 5；服务层还会限制 1~20 */
    private Integer maxResults = 5;

    /** 归一化余弦分数阈值，默认 0.5；0 表示不过滤，1 表示最相似 */
    private Double minScore = 0.5;

    /** 可选：只查这个 docKey 对应的当前 ACTIVE 版本 */
    @Size(max = 128, message = "docKey 长度不能超过 128")
    private String docKey;

    public String getQuery() {
        return query;
    }

    public void setQuery(String query) {
        this.query = query;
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

    public String getDocKey() {
        return docKey;
    }

    public void setDocKey(String docKey) {
        this.docKey = docKey;
    }
}
