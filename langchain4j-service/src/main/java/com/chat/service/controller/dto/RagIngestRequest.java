package com.chat.service.controller.dto;

import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.Size;

/**
 * 文档入库请求体（POST /api/rag/documents）。
 *
 * <p>字段与数据库表约束对齐：
 * <ul>
 *   <li>docKey：逻辑文档唯一标识，对应 rag_document.doc_key VARCHAR(128)；相同 docKey 再次入库会生成新版本</li>
 *   <li>title：文档标题，对应 rag_document.title / rag_document_version.title VARCHAR(255)</li>
 *   <li>content：纯文本正文，入库时切分并向量化（不直接落 MySQL，只通过切分后的片段写入向量库）；
 *       长度受 chat.rag.ingest.max-content-chars 限制，超限返回 400</li>
 * </ul>
 *
 * <p>这里用 Bean Validation 做第一层校验；RagService 内还有一层校验，防止绕过 Controller 直接调用时传入非法参数。
 * 校验失败由 GlobalExceptionHandler 转成 {@code Result.fail(400, "...")}。
 */
public class RagIngestRequest {

    @NotBlank(message = "docKey 不能为空")
    @Size(max = 128, message = "docKey 长度不能超过 128")
    private String docKey;

    @NotBlank(message = "title 不能为空")
    @Size(max = 255, message = "title 长度不能超过 255")
    private String title;

    @NotBlank(message = "content 不能为空")
    private String content;
    // 注：content 最大长度由 chat.rag.ingest.max-content-chars 动态控制，避免 Bean Validation 固定上限与配置不一致

    /**
     * 可选来源格式：AUTO（默认，自动识别 Markdown/TEXT）、TEXT、MARKDOWN。
     * 上传接口由扩展名自动识别，无需传该字段；纯文本接口可显式传 MARKDOWN 启用结构化切分。
     */
    @Size(max = 32, message = "sourceFormat 长度不能超过 32")
    private String sourceFormat;

    public String getDocKey() {
        return docKey;
    }

    public void setDocKey(String docKey) {
        this.docKey = docKey;
    }

    public String getTitle() {
        return title;
    }

    public void setTitle(String title) {
        this.title = title;
    }

    public String getContent() {
        return content;
    }

    public void setContent(String content) {
        this.content = content;
    }

    public String getSourceFormat() {
        return sourceFormat;
    }

    public void setSourceFormat(String sourceFormat) {
        this.sourceFormat = sourceFormat;
    }
}
