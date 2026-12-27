package com.chat.service.controller;

import com.chat.common.api.Result;
import com.chat.service.controller.dto.RagIngestRequest;
import com.chat.service.service.RagService;
import jakarta.validation.Valid;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.web.bind.annotation.DeleteMapping;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

/**
 * RAG 文档管理 HTTP 入口。
 *
 * <p>当前提供：
 * <ul>
 *   <li>{@code POST /api/rag/documents}：文档入库/更新（切分 -> 向量化 -> 写 pgvector -> 激活新版本）</li>
 *   <li>{@code GET /api/rag/documents}：分页查询文档列表（可按 docKey/title 关键字过滤）</li>
 *   <li>{@code DELETE /api/rag/documents/{docKey}}：删除文档及其所有版本、向量</li>
 * </ul>
 * 检索（RagService.search）仍待实现，后续按同样风格补上。
 * 所有接口日志由 TraceIdFilter 写入 MDC，日志行带 [traceId=...] 可串联同一请求。
 */
@RestController
@RequestMapping("/api/rag")
public class RagController {

    private static final Logger log = LoggerFactory.getLogger(RagController.class);

    private final RagService ragService;

    public RagController(RagService ragService) {
        this.ragService = ragService;
    }

    /**
     * 文档入库/更新：把一段纯文本切分、向量化并写入 pgvector，成功后切换为当前生效版本。
     *
     * <p>请求：{@code POST /api/rag/documents}，{@code Content-Type: application/json}
     * <pre>
     * {
     *   "docKey": "faq-login",
     *   "title": "登录常见问题",
     *   "content": "……纯文本正文……"
     * }
     * </pre>
     *
     * <p>可选请求头/参数（幂等）：
     * <ul>
     *   <li>{@code Idempotency-Key}（Header，可选）：请求级幂等键（1~128 位字母数字及 _ . : -）。
     *       同 key 同请求重复提交直接回放上次结果；同 key 不同请求返回 code=409；
     *       处理中返回 code=409（租约过期可接管）；失败后同 key 可重试</li>
     *   <li>{@code force=true}（Query，可选，默认 false）：跳过内容级幂等，强制生成新版本</li>
     * </ul>
     *
     * <p>行为：
     * <ul>
     *   <li><b>内容级幂等</b>：相同 docKey + 相同正文 + 相同 embedding 配置重复提交，
     *       命中当前 ACTIVE 版本直接返回（{@code reused=true}，不重新切分/embedding、不改数据）；
     *       标题变化只更新 rag_document.title（不新建版本）；命中 READY 直接激活；
     *       命中 FAILED 或超时 INGESTING 复用同一 version 重跑（配合确定性 embeddingId 覆盖向量）</li>
     *   <li><b>多版本</b>：内容变化/embedding 配置变化/force 时生成新版本（version + 1），
     *       新版本写好（READY）后事务内切换 ACTIVE；旧 ACTIVE 变 ARCHIVED，旧版本向量保留用于历史追溯</li>
     *   <li>首次入库 version = 1</li>
     *   <li>入库失败时版本置 FAILED 并清理本版本已写向量，接口返回 code=500；参数校验失败返回 code=400</li>
     *   <li>切分参数取 chat.rag.ingest.chunk-size / chunk-overlap；向量维度取 chat.rag.embedding-dimension</li>
     * </ul>
     *
     * <p>日志：Controller 打印请求摘要（含 force/idempotencyKey）和响应（含 reused/idempotencyKey）；
     * RagService 打印请求幂等占位/回放/冲突、内容幂等命中/重试/新建原因、占版本、向量写入、激活、
     * 失败补偿等阶段日志，均带同一个 traceId；不打印完整正文和向量，避免日志膨胀与内容泄露。
     *
     * <p>成功响应示例：
     * <pre>
     * {
     *   "code": 0,
     *   "message": "ok",
     *   "data": { "documentId": 1, "version": 1, "chunkCount": 3, "reused": false }
     * }
     * </pre>
     * chunkCount 为本次切分出的片段数量（即写入 pgvector 的向量条数）；
     * reused=true 表示命中内容幂等/READY 复用，未重新切分和 embedding（非首次幂等键回放也会原样返回上次 reused）。
     *
     * <p>业务异常（BusinessException / 参数校验 MethodArgumentNotValidException）不在这里 catch，
     * 交给 GlobalExceptionHandler 统一转成 Result.fail。
     */
    @PostMapping("/documents")
    public Result<RagService.IngestResult> ingest(
            @RequestHeader(value = "Idempotency-Key", required = false) String idempotencyKey,
            @RequestParam(defaultValue = "false") boolean force,
            @Valid @RequestBody RagIngestRequest request) {
        // 请求日志：只打印摘要（正文字数而非全文），同时记录幂等键/force 便于排查幂等分支
        log.info("RAG ingest request: docKey={}, title={}, contentChars={}, force={}, idempotencyKey={}",
                request.getDocKey(), request.getTitle(), request.getContent().length(), force, idempotencyKey);

        // Controller 只做 HTTP 协议适配：幂等判断、版本分配、切分、embedding、向量写入、激活、失败清理在 RagService 内
        RagService.IngestResult result = ragService.ingestText(
                request.getDocKey(), request.getTitle(), request.getContent(), force, idempotencyKey);

        // 响应日志：与请求同一 traceId，便于串联整条入库链路；reused 表示是否复用已有版本未重新 embedding
        log.info("RAG ingest response: docKey={}, documentId={}, version={}, chunkCount={}, reused={}, idempotencyKey={}",
                request.getDocKey(), result.documentId(), result.version(), result.chunkCount(),
                result.reused(), idempotencyKey);
        return Result.ok(result);
    }

    /**
     * 分页查询文档列表，支持按 docKey / title 模糊搜索。
     *
     * <p>请求：{@code GET /api/rag/documents?keyword=faq&page=1&size=10}
     * <ul>
     *   <li>{@code keyword}：可选，对 docKey 和 title 做不区分大小写的模糊匹配（PostgreSQL ILIKE）</li>
     *   <li>{@code page}：页码，从 1 开始，默认 1</li>
     *   <li>{@code size}：每页条数，范围 1~100，默认 10</li>
     * </ul>
     *
     * <p>返回文档基本信息 + 当前 ACTIVE 版本的 chunkCount / embeddingModel / embeddingDimension / activatedAt，
     * 按 updatedAt 倒序排列。page/size 非法返回 code=400。
     *
     * <p>响应示例：
     * <pre>
     * {
     *   "code": 0,
     *   "message": "ok",
     *   "data": {
     *     "items": [
     *       {
     *         "documentId": 1,
     *         "docKey": "faq-login",
     *         "title": "登录常见问题",
     *         "sourceType": "TEXT",
     *         "activeVersion": 2,
     *         "chunkCount": 3,
     *         "embeddingModel": "qwen3.7-text-embedding-flash",
     *         "embeddingDimension": 1024,
     *         "activatedAt": "2026-12-25T12:00:00",
     *         "createdAt": "2026-12-25T11:50:00",
     *         "updatedAt": "2026-12-25T12:00:00"
     *       }
     *     ],
     *     "total": 1,
     *     "page": 1,
     *     "size": 10
     *   }
     * }
     * </pre>
     */
    @GetMapping("/documents")
    public Result<RagService.DocumentPage> listDocuments(
            @RequestParam(required = false) String keyword,
            @RequestParam(defaultValue = "1") int page,
            @RequestParam(defaultValue = "10") int size) {
        return Result.ok(ragService.listDocuments(keyword, page, size));
    }

    /**
     * 删除文档及其所有版本、向量（幂等：docKey 不存在也返回成功）。
     *
     * <p>请求：{@code DELETE /api/rag/documents/{docKey}}
     * 例如：{@code DELETE /api/rag/documents/faq-login}
     *
     * <p>行为：
     * <ul>
     *   <li>RAG 事务内锁住 rag_document 行，先按 metadata doc_key 删除 pgvector 中该文档所有版本的向量，
     *       再删除 rag_document（rag_document_version 由外键级联删除）</li>
     *   <li>docKey 为空/超 128 字符返回 code=400（路径参数 URL 解码后校验）</li>
     *   <li>成功响应：{@code {"code":0,"message":"ok","data":null}}</li>
     * </ul>
     *
     * <p>注意：docKey 含空格/中文等特殊字符时需要 URL 编码；docKey 中不能包含 "/"（会被路径分段）。
     */
    @DeleteMapping("/documents/{docKey}")
    public Result<Void> deleteDocument(@PathVariable String docKey) {
        ragService.deleteDocument(docKey);
        return Result.ok();
    }
}
