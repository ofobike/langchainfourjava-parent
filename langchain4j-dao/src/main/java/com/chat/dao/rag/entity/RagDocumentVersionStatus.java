package com.chat.dao.rag.entity;

/**
 * 文档版本状态，与 rag_document_version 表的 CHECK 约束一一对应：
 * INGESTING（切分/向量化中）-> READY（可激活）-> ACTIVE（当前生效）-> ARCHIVED（被新版本替代）；
 * 任意阶段失败 -> FAILED。
 */
public enum RagDocumentVersionStatus {
    INGESTING,
    READY,
    ACTIVE,
    ARCHIVED,
    FAILED
}
