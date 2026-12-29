package com.chat.service.controller;

import com.chat.common.api.Result;
import com.chat.service.controller.dto.RagAskRequest;
import com.chat.service.controller.dto.RagIngestRequest;
import com.chat.service.controller.dto.RagSearchRequest;
import com.chat.service.service.RagAnswerService;
import com.chat.service.service.RagFileParser;
import com.chat.service.service.RagGraphAskService;
import com.chat.service.service.RagIngestJobService;
import com.chat.service.service.RagService;
import jakarta.validation.Valid;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.DeleteMapping;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.multipart.MultipartFile;

import java.util.List;

/**
 * RAG 文档管理 HTTP 入口。
 *
 * <p>当前提供：
 * <ul>
 *   <li>{@code POST /api/rag/documents}：文档入库/更新（同步等待完成，适合小文档/兼容调用）</li>
 *   <li>{@code POST /api/rag/documents/async}：文档异步入库（长任务，立即返回 202 + jobId，Worker 后台执行）</li>
 *   <li>{@code POST /api/rag/documents/upload}：multipart 文件上传并同步解析 PDF/DOC/DOCX/Markdown/TXT 入库</li>
 *   <li>{@code POST /api/rag/documents/upload/async}：multipart 文件上传异步入库（202 + jobId，Worker 解析/入库）</li>
 *   <li>{@code GET /api/rag/ingest-jobs/{jobId}}：查询异步入库任务状态/进度/结果</li>
 *   <li>{@code GET /api/rag/documents}：分页查询文档列表（可按 docKey/title 关键字过滤）</li>
 *   <li>{@code DELETE /api/rag/documents/{docKey}}：删除文档及其所有版本、向量</li>
 *   <li>{@code POST /api/rag/search}：向量检索，返回当前 ACTIVE 版本的相似片段</li>
 *   <li>{@code POST /api/rag/ask}：召回片段 + 拼接提示词，调用大模型生成知识库回答</li>
 *   <li>{@code POST /api/rag/ask/graph}：与 /ask 行为一致，使用 Spring AI Alibaba Graph 编排回答流程</li>
 * </ul>
 * 所有接口日志由 TraceIdFilter 写入 MDC，日志行带 [traceId=...] 可串联同一请求。
 */
@RestController
@RequestMapping("/api/rag")
public class RagController {

    private static final Logger log = LoggerFactory.getLogger(RagController.class);

    private final RagService ragService;
    private final RagAnswerService ragAnswerService;
    private final RagGraphAskService ragGraphAskService;
    private final RagIngestJobService ragIngestJobService;
    private final RagFileParser ragFileParser;

    public RagController(RagService ragService,
                         RagAnswerService ragAnswerService,
                         RagGraphAskService ragGraphAskService,
                         RagIngestJobService ragIngestJobService,
                         RagFileParser ragFileParser) {
        this.ragService = ragService;
        this.ragAnswerService = ragAnswerService;
        this.ragGraphAskService = ragGraphAskService;
        this.ragIngestJobService = ragIngestJobService;
        this.ragFileParser = ragFileParser;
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
                request.getDocKey(), request.getTitle(), request.getContent(), force, idempotencyKey,
                request.getSourceFormat());

        // 响应日志：与请求同一 traceId，便于串联整条入库链路；reused 表示是否复用已有版本未重新 embedding
        log.info("RAG ingest response: docKey={}, documentId={}, version={}, chunkCount={}, reused={}, idempotencyKey={}",
                request.getDocKey(), result.documentId(), result.version(), result.chunkCount(),
                result.reused(), idempotencyKey);
        return Result.ok(result);
    }

    /**
     * 异步入库/更新（长任务）：提交接口只落任务表并立即返回 HTTP 202 + jobId，不等待切分/embedding。
     *
     * <p>请求：{@code POST /api/rag/documents/async}，参数与同步接口一致：
     * <pre>
     * Header: Idempotency-Key: req-001（可选，提交幂等）
     * Query : force=true（可选，强制新版本）
     * Body  :
     * {
     *   "docKey": "faq-login",
     *   "title": "登录常见问题",
     *   "content": "……纯文本正文……"
     * }
     * </pre>
     *
     * <p>响应：HTTP 202 Accepted，Header {@code Location: /api/rag/ingest-jobs/{jobId}}，
     * data 包含 jobId/docKey/status=PENDING/statusUrl/createdAt。后续前端轮询状态接口。
     *
     * <p>幂等：同 Idempotency-Key 同请求返回已有 jobId；同 key 不同请求 409；同 docKey 已有 PENDING/RUNNING 任务 409。
     */
    @PostMapping("/documents/async")
    public ResponseEntity<Result<RagIngestJobService.JobSubmitResponse>> ingestAsync(
            @RequestHeader(value = "Idempotency-Key", required = false) String idempotencyKey,
            @RequestParam(defaultValue = "false") boolean force,
            @Valid @RequestBody RagIngestRequest request) {
        log.info("RAG async ingest request: docKey={}, title={}, contentChars={}, force={}, idempotencyKey={}",
                request.getDocKey(), request.getTitle(), request.getContent().length(), force, idempotencyKey);
        RagIngestJobService.JobSubmitResponse accepted = ragIngestJobService.submit(
                request.getDocKey(), request.getTitle(), request.getContent(), force, idempotencyKey,
                request.getSourceFormat());
        log.info("RAG async ingest accepted: jobId={}, docKey={}, status={}, idempotencyKey={}",
                accepted.jobId(), accepted.docKey(), accepted.status(), idempotencyKey);
        return ResponseEntity.status(HttpStatus.ACCEPTED)
                .header(HttpHeaders.LOCATION, accepted.statusUrl())
                .body(new Result<>(Result.SUCCESS_CODE, "accepted", accepted));
    }

    /**
     * 文件上传入库（同步）：multipart/form-data，服务端解析 PDF/Word/Markdown/TXT 后立即切分、向量化入库。
     *
     * <p>请求：{@code POST /api/rag/documents/upload}，{@code Content-Type: multipart/form-data}
     * <ul>
     *   <li>{@code file}（必填）：支持 .md/.markdown（Markdown 结构化切分）、.txt（token 切分）、
     *       .pdf/.doc/.docx（Apache Tika 提取文本后按 token 切分）</li>
     *   <li>{@code docKey}（必填）：逻辑文档唯一标识</li>
     *   <li>{@code title}（可选）：未传时使用文件名去掉扩展名</li>
     *   <li>{@code force}（Query，可选，默认 false）：强制生成新版本</li>
     *   <li>{@code Idempotency-Key}（Header，可选）：请求级幂等键</li>
     * </ul>
     * <p>返回与 JSON 同步入库一致：{@code documentId/version/chunkCount/reused}。
     * 文件解析/入库失败由 GlobalExceptionHandler 转成 code=400/500。
     */
    @PostMapping(value = "/documents/upload", consumes = MediaType.MULTIPART_FORM_DATA_VALUE)
    public Result<RagService.IngestResult> uploadDocument(
            @RequestHeader(value = "Idempotency-Key", required = false) String idempotencyKey,
            @RequestParam(defaultValue = "false") boolean force,
            @RequestParam("docKey") String docKey,
            @RequestParam(value = "title", required = false) String title,
            @RequestParam("file") MultipartFile file) {
        RagService.validateDocKey(docKey);
        RagFileParser.PreparedFile prepared = ragFileParser.prepare(file);
        String resolvedTitle = resolveUploadTitle(title, prepared);
        log.info("RAG upload ingest request: docKey={}, title={}, fileName={}, sourceFormat={}, fileBytes={}, "
                        + "force={}, idempotencyKey={}",
                docKey, resolvedTitle, prepared.fileName(), prepared.sourceFormat(), prepared.bytes().length,
                force, idempotencyKey);

        String content = ragFileParser.extractText(
                prepared.bytes(), prepared.fileName(), prepared.sourceFormat());
        RagService.IngestResult result = ragService.ingestText(
                docKey, resolvedTitle, content, force, idempotencyKey, prepared.sourceFormat());

        log.info("RAG upload ingest response: docKey={}, fileName={}, sourceFormat={}, documentId={}, version={}, "
                        + "chunkCount={}, reused={}, idempotencyKey={}",
                docKey, prepared.fileName(), prepared.sourceFormat(), result.documentId(), result.version(),
                result.chunkCount(), result.reused(), idempotencyKey);
        return Result.ok(result);
    }

    /**
     * 文件上传入库（异步长任务）：只做文件校验和落任务/文件表，立即返回 HTTP 202 + jobId；
     * PDF/Word 解析、Markdown/token 切分、embedding 都在 Worker 中执行，前端轮询 /api/rag/ingest-jobs/{jobId}。
     *
     * <p>与同步上传参数相同，但请求体只读取原始字节（文件保存在 rag_ingest_job_file），
     * 不占用 HTTP 请求线程做 Tika 解析；文件大小限制由 spring.servlet.multipart 控制。
     */
    @PostMapping(value = "/documents/upload/async", consumes = MediaType.MULTIPART_FORM_DATA_VALUE)
    public ResponseEntity<Result<RagIngestJobService.JobSubmitResponse>> uploadDocumentAsync(
            @RequestHeader(value = "Idempotency-Key", required = false) String idempotencyKey,
            @RequestParam(defaultValue = "false") boolean force,
            @RequestParam("docKey") String docKey,
            @RequestParam(value = "title", required = false) String title,
            @RequestParam("file") MultipartFile file) {
        RagService.validateDocKey(docKey);
        RagFileParser.PreparedFile prepared = ragFileParser.prepare(file);
        String resolvedTitle = resolveUploadTitle(title, prepared);
        log.info("RAG async upload ingest request: docKey={}, title={}, fileName={}, sourceFormat={}, fileBytes={}, "
                        + "force={}, idempotencyKey={}",
                docKey, resolvedTitle, prepared.fileName(), prepared.sourceFormat(), prepared.bytes().length,
                force, idempotencyKey);

        RagIngestJobService.JobSubmitResponse accepted = ragIngestJobService.submitFile(
                docKey, resolvedTitle, prepared.bytes(), prepared.fileName(), prepared.sourceFormat(),
                force, idempotencyKey);
        log.info("RAG async upload accepted: jobId={}, docKey={}, fileName={}, sourceFormat={}, status={}, "
                        + "idempotencyKey={}",
                accepted.jobId(), docKey, prepared.fileName(), prepared.sourceFormat(), accepted.status(),
                idempotencyKey);
        return ResponseEntity.status(HttpStatus.ACCEPTED)
                .header(HttpHeaders.LOCATION, accepted.statusUrl())
                .body(new Result<>(Result.SUCCESS_CODE, "accepted", accepted));
    }

    /** 上传时 title 为空则回退文件名（去扩展名）；统一校验长度等约束。 */
    private String resolveUploadTitle(String title, RagFileParser.PreparedFile prepared) {
        String resolvedTitle = title == null || title.isBlank()
                ? ragFileParser.defaultTitle(prepared.fileName()) : title;
        RagService.validateTitle(resolvedTitle);
        return resolvedTitle;
    }

    /**
     * 查询异步入库任务状态：前端轮询本接口获取进度、结果或错误。
     *
     * <p>请求：{@code GET /api/rag/ingest-jobs/{jobId}}
     * <p>返回 code=0 表示查询成功；任务本身状态在 data.status：
     * PENDING/RUNNING（继续轮询）、SUCCEEDED（看 data.result）、FAILED（看 data.error）。
     * 任务不存在返回 code=404（GlobalExceptionHandler 统一输出 HTTP 200 + code 非 0）。
     */
    @GetMapping("/ingest-jobs/{jobId}")
    public Result<RagIngestJobService.JobStatus> getIngestJob(@PathVariable Long jobId) {
        return Result.ok(ragIngestJobService.getJob(jobId));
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

    // 说明：任务状态查询与提交接口共用 TraceIdFilter 的 traceId；Worker 执行时会恢复提交任务时保存的 traceId。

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


    /**
     * 向量检索：把问题转成向量，按余弦相似度在 pgvector 中匹配当前 ACTIVE 版本片段。
     *
     * <p>请求：{@code POST /api/rag/search}
     * <pre>
     * {
     *   "query": "年假怎么计算",
     *   "maxResults": 5,
     *   "minScore": 0.5,
     *   "docKey": "faq-leave"
     * }
     * </pre>
     *
     * <p>maxResults 默认 5（范围 1~20）；minScore 默认 0.5（范围 0~1）；
     * docKey 可选，不传表示在所有文档的当前 ACTIVE 版本里检索。
     * minScore 过滤的是 PgVector 的归一化余弦分数（原始余弦 = 2 * score - 1）。
     */
    @PostMapping("/search")
    public Result<List<RagService.SearchHit>> search(@Valid @RequestBody RagSearchRequest request) {
        int maxResults = request.getMaxResults() == null ? 5 : request.getMaxResults();
        double minScore = request.getMinScore() == null ? 0.5 : request.getMinScore();
        log.info("RAG search request: queryChars={}, maxResults={}, minScore={}, docKey={}",
                request.getQuery() == null ? 0 : request.getQuery().length(),
                maxResults, minScore, request.getDocKey());

        List<RagService.SearchHit> hits = ragService.search(
                request.getQuery(), maxResults, minScore, request.getDocKey());

        log.info("RAG search response: hits={}, docKey={}", hits.size(), request.getDocKey());
        return Result.ok(hits);
    }

    /**
     * RAG 知识库问答：先向量检索召回片段，再把片段和问题拼成提示词调用大模型。
     *
     * <p>请求：{@code POST /api/rag/ask}
     * <pre>
     * {
     *   "query": "年假怎么计算",
     *   "maxResults": 5,
     *   "minScore": 0.5,
     *   "docKey": "faq-leave"
     * }
     * </pre>
     *
     * <p>响应 data 包含：
     * <ul>
     *   <li>{@code answer}：大模型基于召回片段生成的回答</li>
     *   <li>{@code sources}：实际放入提示词的召回片段（docKey/version/text/score）</li>
     * </ul>
     * 没有召回片段时返回固定文案“根据当前知识库无法回答该问题”，且不调用大模型。
     * 该接口是单次无状态问答，不使用 Redis 会话记忆，也不写 MySQL chat_message。
     */
    @PostMapping("/ask")
    public Result<RagAnswerService.AskResult> ask(@Valid @RequestBody RagAskRequest request) {
        int maxResults = request.getMaxResults() == null ? 5 : request.getMaxResults();
        double minScore = request.getMinScore() == null ? 0.5 : request.getMinScore();
        log.info("RAG ask request: queryChars={}, maxResults={}, minScore={}, docKey={}",
                request.getQuery() == null ? 0 : request.getQuery().length(),
                maxResults, minScore, request.getDocKey());

        RagAnswerService.AskResult result = ragAnswerService.ask(
                request.getQuery(), request.getDocKey(), maxResults, minScore);
        log.info("RAG ask response: answerChars={}, sources={}, docKey={}",
                result.answer() == null ? 0 : result.answer().length(),
                result.sources().size(), request.getDocKey());
        return Result.ok(result);
    }

    /**
     * Graph 版 RAG 知识库问答：请求参数、返回结构和 {@code POST /api/rag/ask} 完全一致。
     *
     * <p>流程使用 Spring AI Alibaba Graph 显式编排：
     * {@code rewrite -> retrieve -> rerank -> build_context -> generate -> END}，
     * 无召回片段、重排后无片段或上下文为空时走 {@code refuse} 分支返回固定拒答文案。
     * 当前是单次无状态问答，不启用 checkpoint，不读写 Redis 会话记忆，也不写 MySQL 聊天记录。
     */
    @PostMapping("/ask/graph")
    public Result<RagAnswerService.AskResult> askGraph(@Valid @RequestBody RagAskRequest request) {
        int maxResults = request.getMaxResults() == null ? 5 : request.getMaxResults();
        double minScore = request.getMinScore() == null ? 0.5 : request.getMinScore();
        log.info("RAG graph ask request: queryChars={}, maxResults={}, minScore={}, docKey={}",
                request.getQuery() == null ? 0 : request.getQuery().length(),
                maxResults, minScore, request.getDocKey());

        RagAnswerService.AskResult result = ragGraphAskService.ask(
                request.getQuery(), request.getDocKey(), maxResults, minScore);
        log.info("RAG graph ask response: answerChars={}, sources={}, docKey={}",
                result.answer() == null ? 0 : result.answer().length(),
                result.sources().size(), request.getDocKey());
        return Result.ok(result);
    }
}
