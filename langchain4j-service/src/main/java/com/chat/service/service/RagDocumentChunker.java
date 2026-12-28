package com.chat.service.service;

import com.chat.common.exception.BusinessException;
import dev.langchain4j.data.document.Document;
import dev.langchain4j.data.document.DocumentSplitter;
import dev.langchain4j.data.document.Metadata;
import dev.langchain4j.data.document.splitter.DocumentSplitters;
import dev.langchain4j.data.segment.TextSegment;
import dev.langchain4j.model.TokenCountEstimator;
import dev.langchain4j.model.openai.OpenAiTokenCountEstimator;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Objects;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * 文档切分器：支持字符递归、token 递归和 Markdown 结构化切分。
 *
 * <p><b>策略选择</b>（{@code chat.rag.ingest.chunk-strategy}）：
 * <ul>
 *   <li>{@code AUTO}（默认）：来源格式是 Markdown 时使用 Markdown 结构化切分，否则使用 token 递归切分；</li>
 *   <li>{@code TOKEN}：使用 {@link TokenCountEstimator} 和 LangChain4j recursive splitter，按 token 数控制大小；</li>
 *   <li>{@code MARKDOWN}：强制按 Markdown 结构切分（标题路径、代码块、表格、列表、段落）；</li>
 *   <li>{@code CHAR}：兼容旧的字符递归切分。</li>
 * </ul>
 *
 * <p><b>Markdown 结构化切分规则</b>：
 * <ol>
 *   <li>维护 H1~H6 标题栈，生成 {@code heading_path}（如 {@code 员工制度 > 考勤管理 > 年假规则}）；</li>
 *   <li>每个片段开头加入章节路径前缀「章节: A > B」，并写入 metadata {@code heading_path}，避免切片脱离章节语义；</li>
 *   <li>代码块和表格尽量整体保留，不把围栏或表头截断；超长时按行/行组分片，并给每片补全代码围栏/表头；</li>
 *   <li>overlap 只在同一章节的普通文本片段之间生效，不跨章节、不进入代码块/表格边界；</li>
 *   <li>每个片段 metadata 写入 {@code doc_key/version/index/chunk_strategy/tokenizer_model/source_format/heading_path/block_type}；
 *       其中 {@code index} 是顺序号，供 rag_embedding.chunk_index 生成列与确定性 embedding_id 使用。</li>
 * </ol>
 *
 * <p>chunkSize/chunkOverlap 的单位：TOKEN/MARKDOWN 为 token 数（由 jtokkit 估算），CHAR 为字符数。
 * 切分结果受模型 tokenizer 影响，所以 tokenizerModel 会参与 rag_document_version 的内容指纹。
 */
@Component
public class RagDocumentChunker {

    public static final String STRATEGY_AUTO = "AUTO";
    public static final String STRATEGY_CHAR = "CHAR";
    public static final String STRATEGY_TOKEN = "TOKEN";
    public static final String STRATEGY_MARKDOWN = "MARKDOWN";

    public static final String FORMAT_AUTO = "AUTO";
    public static final String FORMAT_TEXT = "TEXT";
    public static final String FORMAT_MARKDOWN = "MARKDOWN";
    public static final String FORMAT_PDF = "PDF";
    public static final String FORMAT_DOC = "DOC";
    public static final String FORMAT_DOCX = "DOCX";

    private static final Pattern HEADING_PATTERN = Pattern.compile("^(#{1,6})\\s+(.+?)(?:\\s+#+)?\\s*$");
    private static final Pattern FENCE_OPEN_PATTERN = Pattern.compile("^\\s*(```+|~~~+).*$");
    private static final Pattern TABLE_SEPARATOR_PATTERN =
            Pattern.compile("^\\s*\\|?\\s*:?-{3,}:?\\s*(?:\\|\\s*:?-{3,}:?\\s*)+\\|?\\s*$");
    private static final Pattern LIST_ITEM_PATTERN = Pattern.compile("^(\\s{0,3})([-*+]|\\d+[.)])\\s+.*$");
    private static final Pattern MARKDOWN_HEADING_HINT = Pattern.compile("(?m)^#{1,6}\\s+\\S");
    private static final Pattern MARKDOWN_FENCE_HINT = Pattern.compile("(?m)^\\s*(```|~~~)");
    private static final Pattern MARKDOWN_TABLE_HINT =
            Pattern.compile("(?m)^\\s*\\|?\\s*:?-{3,}:?\\s*(?:\\|\\s*:?-{3,}:?\\s*)+\\|?\\s*$");
    private static final Pattern MARKDOWN_LINK_HINT = Pattern.compile("(?m)^\\s*\\[[^\\]]+]\\([^)]+\\)\\s*$");

    private final String configuredStrategy;
    private final int chunkSize;
    private final int chunkOverlap;
    private final String tokenizerModel;
    private final TokenCountEstimator tokenCountEstimator;
    private final DocumentSplitter charSplitter;
    private final DocumentSplitter tokenSplitter;

    public RagDocumentChunker(
            @Value("${chat.rag.ingest.chunk-strategy:AUTO}") String chunkStrategy,
            @Value("${chat.rag.ingest.chunk-size:300}") int chunkSize,
            @Value("${chat.rag.ingest.chunk-overlap:30}") int chunkOverlap,
            @Value("${chat.rag.ingest.tokenizer-model:text-embedding-3-small}") String tokenizerModel) {
        if (chunkSize <= 0) {
            throw new IllegalArgumentException("chat.rag.ingest.chunk-size must be positive");
        }
        if (chunkOverlap < 0 || chunkOverlap >= chunkSize) {
            throw new IllegalArgumentException(
                    "chat.rag.ingest.chunk-overlap must be >= 0 and < chunk-size");
        }
        if (tokenizerModel == null || tokenizerModel.isBlank()) {
            throw new IllegalArgumentException("chat.rag.ingest.tokenizer-model must not be blank");
        }
        String normalizedStrategy = normalizeConfiguredStrategy(chunkStrategy);
        TokenCountEstimator estimator;
        try {
            estimator = new OpenAiTokenCountEstimator(tokenizerModel.trim());
        } catch (RuntimeException e) {
            throw new IllegalArgumentException(
                    "Unsupported chat.rag.ingest.tokenizer-model: " + tokenizerModel, e);
        }
        this.configuredStrategy = normalizedStrategy;
        this.chunkSize = chunkSize;
        this.chunkOverlap = chunkOverlap;
        this.tokenizerModel = tokenizerModel.trim();
        this.tokenCountEstimator = estimator;
        this.charSplitter = DocumentSplitters.recursive(chunkSize, chunkOverlap);
        this.tokenSplitter = DocumentSplitters.recursive(chunkSize, chunkOverlap, estimator);
    }

    public int getChunkSize() {
        return chunkSize;
    }

    public int getChunkOverlap() {
        return chunkOverlap;
    }

    public String getTokenizerModel() {
        return tokenizerModel;
    }

    public String getConfiguredStrategy() {
        return configuredStrategy;
    }

    /**
     * 估算文本 token 数：供 embedding 组批按 token 预算动态分批，与切分使用同一个 tokenizer。
     */
    public int estimateTokens(String text) {
        return estimate(text == null ? "" : text);
    }

    /**
     * 解析请求的来源格式：AUTO/空值时通过内容特征判断 Markdown，否则规范化为确定格式。
     * 支持 TEXT/MARKDOWN/PDF/DOC/DOCX（PDF/DOC/DOCX 主要由上传接口传入）。
     */
    public String resolveSourceFormat(String content, String requestedFormat) {
        String normalized = requestedFormat == null ? "" : requestedFormat.trim().toUpperCase(Locale.ROOT);
        if (normalized.isEmpty() || FORMAT_AUTO.equals(normalized)) {
            return looksLikeMarkdown(content) ? FORMAT_MARKDOWN : FORMAT_TEXT;
        }
        return switch (normalized) {
            case FORMAT_TEXT, FORMAT_MARKDOWN, FORMAT_PDF, FORMAT_DOC, FORMAT_DOCX -> normalized;
            default -> throw new BusinessException(400,
                    "不支持的 sourceFormat: " + requestedFormat + "，可选 AUTO/TEXT/MARKDOWN/PDF/DOC/DOCX");
        };
    }

    /**
     * 根据来源格式和配置解析实际使用的切分策略（写入版本表并参与内容指纹）。
     */
    public String resolveStrategy(String resolvedSourceFormat) {
        return switch (configuredStrategy) {
            case STRATEGY_CHAR -> STRATEGY_CHAR;
            case STRATEGY_TOKEN -> STRATEGY_TOKEN;
            case STRATEGY_MARKDOWN -> STRATEGY_MARKDOWN;
            case STRATEGY_AUTO -> FORMAT_MARKDOWN.equals(resolvedSourceFormat)
                    ? STRATEGY_MARKDOWN : STRATEGY_TOKEN;
            default -> throw new IllegalStateException("Unknown chunk strategy: " + configuredStrategy);
        };
    }

    /**
     * 实际切分入口：根据已解析策略选择字符/token/Markdown 切分器，并补全所有片段 metadata。
     */
    public List<TextSegment> split(Document document, String strategy, String sourceFormat) {
        if (document == null || document.text() == null || document.text().isBlank()) {
            return List.of();
        }
        String normalizedStrategy = strategy == null ? STRATEGY_TOKEN
                : strategy.trim().toUpperCase(Locale.ROOT);
        String normalizedSourceFormat = sourceFormat == null ? FORMAT_TEXT : sourceFormat;
        return switch (normalizedStrategy) {
            case STRATEGY_CHAR -> enrichSegments(charSplitter.split(document),
                    STRATEGY_CHAR, normalizedSourceFormat);
            case STRATEGY_TOKEN -> enrichSegments(tokenSplitter.split(document),
                    STRATEGY_TOKEN, normalizedSourceFormat);
            case STRATEGY_MARKDOWN -> splitMarkdown(document, normalizedSourceFormat);
            default -> throw new BusinessException(400, "不支持的切分策略: " + strategy);
        };
    }

    /**
     * 为 LangChain4j splitter 生成的片段补全 metadata，并重写顺序 index 为字符串 0..n-1。
     * 统一重写 index 可以避免不同 splitter 对 index 存储类型不一致影响 chunk_index 生成列。
     */
    private List<TextSegment> enrichSegments(List<TextSegment> rawSegments, String strategy,
                                             String sourceFormat) {
        List<TextSegment> result = new ArrayList<>();
        if (rawSegments == null) {
            return result;
        }
        for (TextSegment raw : rawSegments) {
            if (raw == null || raw.text() == null || raw.text().isBlank()) {
                continue;
            }
            Metadata metadata = raw.metadata() == null ? new Metadata() : raw.metadata().copy();
            metadata.put("index", String.valueOf(result.size()));
            metadata.put("chunk_strategy", strategy);
            metadata.put("tokenizer_model", tokenizerModel);
            metadata.put("source_format", sourceFormat);
            result.add(TextSegment.from(raw.text(), metadata));
        }
        return result;
    }

    // ==================== Markdown 结构化切分 ====================

    private enum BlockType {
        PARAGRAPH, LIST, CODE, TABLE
    }

    private record Heading(int level, String title) {
    }

    private record MarkdownBlock(BlockType type, List<String> headingPath, String text) {
    }

    private List<TextSegment> splitMarkdown(Document document, String sourceFormat) {
        String normalized = normalizeLineEndings(document.text());
        List<MarkdownBlock> blocks = parseMarkdownBlocks(normalized);
        MarkdownAccumulator accumulator = new MarkdownAccumulator(document, sourceFormat);
        for (MarkdownBlock block : blocks) {
            accumulator.accept(block);
        }
        accumulator.finish();
        return accumulator.segments;
    }

    /**
     * 按 Markdown 语法把文档解析为带章节路径的逻辑块。
     * 标题只更新章节栈，不单独成块；代码块、表格、列表项、段落各自成块，供后续按 token 预算组合。
     */
    private List<MarkdownBlock> parseMarkdownBlocks(String text) {
        String[] lines = text.split("\n", -1);
        List<Heading> headingStack = new ArrayList<>();
        List<MarkdownBlock> blocks = new ArrayList<>();
        int i = 0;
        while (i < lines.length) {
            String line = lines[i];
            if (line.isBlank()) {
                i++;
                continue;
            }

            Matcher headingMatcher = HEADING_PATTERN.matcher(line);
            if (headingMatcher.matches()) {
                int level = headingMatcher.group(1).length();
                String title = headingMatcher.group(2).trim();
                while (!headingStack.isEmpty()
                        && headingStack.get(headingStack.size() - 1).level() >= level) {
                    headingStack.remove(headingStack.size() - 1);
                }
                if (!title.isEmpty()) {
                    headingStack.add(new Heading(level, title));
                }
                i++;
                continue;
            }

            if (FENCE_OPEN_PATTERN.matcher(line).matches()) {
                String marker = fenceOpeningMarker(line);
                List<String> buffer = new ArrayList<>();
                buffer.add(line);
                int j = i + 1;
                while (j < lines.length) {
                    String next = lines[j];
                    buffer.add(next);
                    j++;
                    if (isFenceClose(next, marker)) {
                        break;
                    }
                }
                blocks.add(new MarkdownBlock(BlockType.CODE, currentHeadingPath(headingStack),
                        String.join("\n", buffer)));
                i = j;
                continue;
            }

            if (isTableStart(lines, i)) {
                List<String> buffer = new ArrayList<>();
                buffer.add(line);
                buffer.add(lines[i + 1]);
                int j = i + 2;
                while (j < lines.length) {
                    String next = lines[j];
                    if (next.isBlank() || !next.contains("|") || isHeadingLine(next)
                            || isFenceOpen(next)) {
                        break;
                    }
                    buffer.add(next);
                    j++;
                }
                blocks.add(new MarkdownBlock(BlockType.TABLE, currentHeadingPath(headingStack),
                        String.join("\n", buffer)));
                i = j;
                continue;
            }

            Matcher listMatcher = LIST_ITEM_PATTERN.matcher(line);
            if (listMatcher.matches()) {
                int baseIndent = listMatcher.group(1).length();
                List<String> buffer = new ArrayList<>();
                buffer.add(line);
                int j = i + 1;
                while (j < lines.length) {
                    String next = lines[j];
                    if (next.isBlank() || isHeadingLine(next) || isFenceOpen(next)
                            || isTableStart(lines, j)) {
                        break;
                    }
                    Matcher nextList = LIST_ITEM_PATTERN.matcher(next);
                    if (nextList.matches() && nextList.group(1).length() <= baseIndent) {
                        break;
                    }
                    buffer.add(next);
                    j++;
                }
                blocks.add(new MarkdownBlock(BlockType.LIST, currentHeadingPath(headingStack),
                        String.join("\n", buffer)));
                i = j;
                continue;
            }

            // 普通段落：遇到空行、标题、围栏、列表项或表格开头即结束
            List<String> buffer = new ArrayList<>();
            buffer.add(line);
            int j = i + 1;
            while (j < lines.length) {
                String next = lines[j];
                if (next.isBlank() || isHeadingLine(next) || isFenceOpen(next)
                        || LIST_ITEM_PATTERN.matcher(next).matches() || isTableStart(lines, j)) {
                    break;
                }
                buffer.add(next);
                j++;
            }
            blocks.add(new MarkdownBlock(BlockType.PARAGRAPH, currentHeadingPath(headingStack),
                    String.join("\n", buffer)));
            i = j;
        }
        return blocks;
    }

    private boolean isHeadingLine(String line) {
        return HEADING_PATTERN.matcher(line).matches();
    }

    private boolean isFenceOpen(String line) {
        return FENCE_OPEN_PATTERN.matcher(line).matches();
    }

    private String fenceOpeningMarker(String line) {
        Matcher matcher = FENCE_OPEN_PATTERN.matcher(line);
        if (!matcher.matches()) {
            return "```";
        }
        return matcher.group(1);
    }

    private boolean isFenceClose(String line, String openingMarker) {
        if (line == null || openingMarker == null) {
            return false;
        }
        String trimmed = line.trim();
        if (trimmed.length() < openingMarker.length()) {
            return false;
        }
        char fenceChar = openingMarker.charAt(0);
        for (int i = 0; i < trimmed.length(); i++) {
            if (trimmed.charAt(i) != fenceChar) {
                return false;
            }
        }
        return true;
    }

    private boolean isTableStart(String[] lines, int index) {
        if (index < 0 || index + 1 >= lines.length) {
            return false;
        }
        return lines[index].contains("|")
                && TABLE_SEPARATOR_PATTERN.matcher(lines[index + 1]).matches();
    }

    private boolean isTableSeparator(String line) {
        return TABLE_SEPARATOR_PATTERN.matcher(line).matches();
    }

    private static List<String> currentHeadingPath(List<Heading> headingStack) {
        if (headingStack.isEmpty()) {
            return List.of();
        }
        List<String> path = new ArrayList<>(headingStack.size());
        for (Heading heading : headingStack) {
            path.add(heading.title());
        }
        return List.copyOf(path);
    }

    private static String normalizeLineEndings(String text) {
        if (text == null) {
            return "";
        }
        return text.replace("\r\n", "\n").replace('\r', '\n');
    }

    private static boolean looksLikeMarkdown(String content) {
        if (content == null || content.isBlank()) {
            return false;
        }
        return MARKDOWN_HEADING_HINT.matcher(content).find()
                || MARKDOWN_FENCE_HINT.matcher(content).find()
                || MARKDOWN_TABLE_HINT.matcher(content).find()
                || MARKDOWN_LINK_HINT.matcher(content).find();
    }

    /**
     * Markdown 片段装配器：按章节累积普通块，控制 token 预算和同章节 overlap；
     * 代码块/表格单独发出，超长时按行/行组拆分并补齐围栏/表头。
     */
    private final class MarkdownAccumulator {

        private final Document document;
        private final String sourceFormat;
        private final List<TextSegment> segments = new ArrayList<>();
        private String currentHeadingPath;
        private String currentBlockType;
        private final StringBuilder currentBody = new StringBuilder();
        private int currentPrefixTokens;
        private String lastRegularHeadingPath;
        private String lastRegularBody;

        private MarkdownAccumulator(Document document, String sourceFormat) {
            this.document = document;
            this.sourceFormat = sourceFormat;
        }

        private void accept(MarkdownBlock block) {
            String headingPath = String.join(" > ", block.headingPath());
            if (currentHeadingPath != null && !currentHeadingPath.equals(headingPath)) {
                flushCurrent();
                currentHeadingPath = null;
                lastRegularHeadingPath = null;
                lastRegularBody = null;
            }
            if (currentHeadingPath == null) {
                currentHeadingPath = headingPath;
                currentPrefixTokens = estimate(buildHeadingPrefix(headingPath));
            }

            if (block.type() == BlockType.CODE || block.type() == BlockType.TABLE) {
                flushCurrent();
                emitSpecialBlock(block, headingPath);
                lastRegularHeadingPath = null;
                lastRegularBody = null;
                return;
            }
            appendRegularBlock(block, headingPath);
        }

        private void finish() {
            flushCurrent();
        }

        private void appendRegularBlock(MarkdownBlock block, String headingPath) {
            String blockText = block.text() == null ? "" : block.text().strip();
            if (blockText.isEmpty()) {
                return;
            }
            int bodyBudget = chunkSize - currentPrefixTokens;
            if (bodyBudget <= 1) {
                throw new BusinessException(500,
                        "章节标题过长，切分预算不足: heading=" + headingPath);
            }
            if (estimate(blockText) > bodyBudget) {
                flushCurrent();
                splitRegularBlock(headingPath, block.type(), blockText, bodyBudget);
                return;
            }

            if (currentBody.length() == 0) {
                // 新片段开头：如果同一章节上一段有内容，带上一小段 overlap；放不下则放弃 overlap 保证预算
                String tail = overlapTail(lastRegularHeadingPath, headingPath, lastRegularBody,
                        blockText, bodyBudget);
                String initial = tail.isEmpty() ? blockText : tail + "\n\n" + blockText;
                if (estimate(initial) > bodyBudget) {
                    initial = blockText;
                }
                currentBody.append(initial);
                currentBlockType = block.type().name();
                return;
            }

            String separator = separatorFor(currentBlockType, block.type());
            String candidate = currentBody + separator + blockText;
            if (estimate(candidate) <= bodyBudget) {
                currentBody.setLength(0);
                currentBody.append(candidate);
                currentBlockType = mergeBlockType(currentBlockType, block.type().name());
                return;
            }

            // 当前片段放不下：先 flush，再考虑同章节 overlap 后开启新片段
            flushCurrent();
            String previousHeading = lastRegularHeadingPath;
            String previousBody = lastRegularBody;
            String tail = overlapTail(previousHeading, headingPath, previousBody, blockText, bodyBudget);
            String nextBody = tail.isEmpty() ? blockText : tail + "\n\n" + blockText;
            if (estimate(nextBody) > bodyBudget) {
                nextBody = blockText;
            }
            currentBody.setLength(0);
            currentBody.append(nextBody);
            currentBlockType = block.type().name();
        }

        private void flushCurrent() {
            if (currentBody.length() == 0) {
                return;
            }
            String body = currentBody.toString();
            if (!body.isBlank()) {
                addSegment(currentHeadingPath, currentBlockType == null ? "TEXT" : currentBlockType, body);
                if (!BlockType.CODE.name().equals(currentBlockType)
                        && !BlockType.TABLE.name().equals(currentBlockType)) {
                    lastRegularHeadingPath = currentHeadingPath;
                    lastRegularBody = body;
                }
            }
            currentBody.setLength(0);
            currentBlockType = null;
        }

        /**
         * 普通块（段落/列表项）本身超过 token 预算时，使用临时 token splitter 按预算切分；
         * 每片仍然带章节前缀，片间 overlap 由 splitter 处理。
         */
        private void splitRegularBlock(String headingPath, BlockType blockType, String blockText,
                                       int bodyBudget) {
            List<TextSegment> pieces = splitWithBudget(blockText, bodyBudget);
            String lastText = null;
            for (TextSegment piece : pieces) {
                if (piece == null || piece.text() == null || piece.text().isBlank()) {
                    continue;
                }
                addSegment(headingPath, blockType.name(), piece.text());
                lastText = piece.text();
            }
            if (lastText != null) {
                lastRegularHeadingPath = headingPath;
                lastRegularBody = lastText;
            }
        }

        /**
         * 代码块/表格尽量整体保留；超过预算时才拆分，并分别补齐围栏或表头。
         */
        private void emitSpecialBlock(MarkdownBlock block, String headingPath) {
            String text = block.text() == null ? "" : block.text().strip();
            if (text.isEmpty()) {
                return;
            }
            int bodyBudget = chunkSize - currentPrefixTokens;
            if (bodyBudget <= 1) {
                throw new BusinessException(500, "章节标题过长，切分预算不足: heading=" + headingPath);
            }
            if (estimate(text) <= bodyBudget) {
                addSegment(headingPath, block.type().name(), text);
                return;
            }
            if (block.type() == BlockType.CODE) {
                splitCodeBlock(text, headingPath, bodyBudget);
            } else {
                splitTableBlock(text, headingPath, bodyBudget);
            }
        }

        /**
         * 超长代码块：保留首行围栏（含语言标识）和尾行围栏，只对内部代码按 token 切分，
         * 给每个子片段重新包上完整围栏，保证每个 chunk 都是合法 Markdown 代码块。
         */
        private void splitCodeBlock(String text, String headingPath, int bodyBudget) {
            String[] lines = text.split("\n", -1);
            String opening = lines[0];
            Matcher matcher = FENCE_OPEN_PATTERN.matcher(opening);
            String marker = matcher.matches() ? matcher.group(1) : "```";
            boolean hasClosing = lines.length > 1 && isFenceClose(lines[lines.length - 1], marker);
            int innerEnd = hasClosing ? lines.length - 1 : lines.length;
            String closing = hasClosing ? lines[lines.length - 1] : marker;

            List<String> innerLines = new ArrayList<>();
            for (int i = 1; i < innerEnd; i++) {
                innerLines.add(lines[i]);
            }
            String inner = String.join("\n", innerLines);
            int fenceTokens = estimate(opening + "\n") + estimate("\n" + closing);
            int innerBudget = bodyBudget - fenceTokens;
            if (innerBudget <= 1 || inner.isBlank()) {
                // 预算过小或代码块没有正文：退化为普通 token 切分，避免死循环/空结果
                emitSplitPieces(text, headingPath, BlockType.CODE, bodyBudget);
                return;
            }
            List<TextSegment> pieces = splitWithBudget(inner, innerBudget);
            for (TextSegment piece : pieces) {
                if (piece == null || piece.text() == null || piece.text().isBlank()) {
                    continue;
                }
                addSegment(headingPath, BlockType.CODE.name(),
                        opening + "\n" + piece.text() + "\n" + closing);
            }
        }

        /**
         * 超长表格：保留表头 + 分隔行，按行分组；每组都重复表头，避免列语义错位。
         * 单行仍超过预算时再按 token 拆分该行，并为每片补全表头。
         */
        private void splitTableBlock(String text, String headingPath, int bodyBudget) {
            String[] lines = text.split("\n", -1);
            if (lines.length < 2 || !isTableSeparator(lines[1])) {
                emitSplitPieces(text, headingPath, BlockType.TABLE, bodyBudget);
                return;
            }
            String header = lines[0] + "\n" + lines[1];
            int headerTokens = estimate(header + "\n");
            int rowBudget = bodyBudget - headerTokens;
            if (rowBudget <= 1) {
                emitSplitPieces(text, headingPath, BlockType.TABLE, bodyBudget);
                return;
            }
            List<String> rows = new ArrayList<>();
            for (int i = 2; i < lines.length; i++) {
                if (!lines[i].isBlank()) {
                    rows.add(lines[i]);
                }
            }
            if (rows.isEmpty()) {
                addSegment(headingPath, BlockType.TABLE.name(), header);
                return;
            }

            StringBuilder group = new StringBuilder();
            for (String row : rows) {
                String candidate = group.length() == 0 ? row : group + "\n" + row;
                if (estimate(header + "\n" + candidate) <= bodyBudget) {
                    group.setLength(0);
                    group.append(candidate);
                    continue;
                }
                if (group.length() > 0) {
                    addSegment(headingPath, BlockType.TABLE.name(), header + "\n" + group);
                    group.setLength(0);
                }
                if (estimate(header + "\n" + row) > bodyBudget) {
                    List<TextSegment> rowPieces = splitWithBudget(row, rowBudget);
                    for (TextSegment piece : rowPieces) {
                        if (piece == null || piece.text() == null || piece.text().isBlank()) {
                            continue;
                        }
                        String body = header + "\n" + piece.text();
                        if (estimate(body) <= bodyBudget) {
                            addSegment(headingPath, BlockType.TABLE.name(), body);
                        }
                    }
                } else {
                    group.append(row);
                }
            }
            if (group.length() > 0) {
                addSegment(headingPath, BlockType.TABLE.name(), header + "\n" + group);
            }
        }

        private void emitSplitPieces(String text, String headingPath, BlockType blockType,
                                     int bodyBudget) {
            List<TextSegment> pieces = splitWithBudget(text, bodyBudget);
            for (TextSegment piece : pieces) {
                if (piece != null && piece.text() != null && !piece.text().isBlank()) {
                    addSegment(headingPath, blockType.name(), piece.text());
                }
            }
        }

        private List<TextSegment> splitWithBudget(String text, int bodyBudget) {
            if (text == null || text.isBlank() || bodyBudget <= 0) {
                return List.of();
            }
            int overlap = Math.min(chunkOverlap, Math.max(0, bodyBudget - 1));
            return dynamicTokenSplitter(bodyBudget, overlap).split(Document.from(text));
        }

        /** 组装单个 Markdown 片段：章节前缀 + 正文，并写入结构化 metadata。 */
        private void addSegment(String headingPath, String blockType, String body) {
            if (body == null || body.isBlank()) {
                return;
            }
            String prefix = buildHeadingPrefix(headingPath);
            Metadata metadata = document.metadata() == null
                    ? new Metadata() : document.metadata().copy();
            metadata.put("index", String.valueOf(segments.size()));
            metadata.put("heading_path", headingPath == null ? "" : headingPath);
            metadata.put("block_type", blockType == null ? "TEXT" : blockType);
            metadata.put("chunk_strategy", STRATEGY_MARKDOWN);
            metadata.put("tokenizer_model", tokenizerModel);
            metadata.put("source_format", sourceFormat);
            segments.add(TextSegment.from(prefix + body, metadata));
        }

        private String separatorFor(String currentType, BlockType nextType) {
            if (currentType == null) {
                return "";
            }
            if (BlockType.LIST.name().equals(currentType) && nextType == BlockType.LIST) {
                return "\n";
            }
            return "\n\n";
        }

        private String mergeBlockType(String currentType, String nextType) {
            if (currentType == null || currentType.isBlank()) {
                return nextType;
            }
            if (currentType.equals(nextType) || "MIXED".equals(currentType)) {
                return currentType;
            }
            return "MIXED";
        }

        private String overlapTail(String previousHeadingPath, String currentHeadingPath,
                                   String previousBody, String nextBlockText, int bodyBudget) {
            if (chunkOverlap <= 0 || previousBody == null || previousBody.isBlank()
                    || !Objects.equals(previousHeadingPath, currentHeadingPath)) {
                return "";
            }
            int maxOverlap = Math.min(chunkOverlap, Math.max(0, bodyBudget - 1));
            if (maxOverlap <= 0) {
                return "";
            }
            String tail = tailWithinTokens(previousBody, maxOverlap);
            if (tail.isBlank()) {
                return "";
            }
            if (estimate(tail + "\n\n" + nextBlockText) > bodyBudget) {
                return "";
            }
            return tail;
        }
    }

    // ==================== token / 前缀 / 预算工具 ====================

    /**
     * 生成章节前缀。超长标题前缀会按 token 预算截断，保证正文仍有可用预算；
     * 返回空串表示不添加前缀（例如根章节没有标题）。
     */
    private String buildHeadingPrefix(String headingPath) {
        if (headingPath == null || headingPath.isBlank()) {
            return "";
        }
        String rawPath = headingPath.trim();
        String candidate = "章节: " + rawPath + "\n";
        int maxPrefixTokens = Math.max(1, chunkSize / 4);
        if (estimate(candidate) <= maxPrefixTokens && estimate(candidate) < chunkSize) {
            return candidate;
        }
        String trimmedPath = truncateToTokens(rawPath, Math.max(1, maxPrefixTokens - 3));
        if (trimmedPath.isBlank()) {
            return "";
        }
        String prefix = "章节: " + trimmedPath + "\n";
        if (estimate(prefix) > maxPrefixTokens) {
            prefix = truncateToTokens(prefix, maxPrefixTokens);
            if (!prefix.isBlank() && !prefix.endsWith("\n")) {
                prefix += "\n";
            }
        }
        return estimate(prefix) < chunkSize ? prefix : "";
    }

    private int estimate(String text) {
        if (text == null || text.isEmpty()) {
            return 0;
        }
        return tokenCountEstimator.estimateTokenCountInText(text);
    }

    private DocumentSplitter dynamicTokenSplitter(int maxTokens, int overlap) {
        if (maxTokens <= 0) {
            throw new BusinessException(500, "切分 token 预算必须大于 0");
        }
        int safeOverlap = Math.min(Math.max(0, overlap), Math.max(0, maxTokens - 1));
        return DocumentSplitters.recursive(maxTokens, safeOverlap, tokenCountEstimator);
    }

    /** 保留字符串开头不超过 maxTokens 的最长前缀（二分字符位置）。 */
    private String truncateToTokens(String text, int maxTokens) {
        if (text == null || text.isEmpty() || maxTokens <= 0) {
            return "";
        }
        if (estimate(text) <= maxTokens) {
            return text;
        }
        int low = 0;
        int high = text.length();
        while (low < high) {
            int mid = (low + high + 1) >>> 1;
            if (estimate(text.substring(0, mid)) <= maxTokens) {
                low = mid;
            } else {
                high = mid - 1;
            }
        }
        return text.substring(0, low);
    }

    /** 保留字符串结尾不超过 maxTokens 的最长后缀（用于 Markdown 同章节 overlap）。 */
    private String tailWithinTokens(String text, int maxTokens) {
        if (text == null || text.isEmpty() || maxTokens <= 0) {
            return "";
        }
        if (estimate(text) <= maxTokens) {
            return text;
        }
        int low = 0;
        int high = text.length();
        while (low < high) {
            int mid = (low + high) >>> 1;
            if (estimate(text.substring(mid)) <= maxTokens) {
                high = mid;
            } else {
                low = mid + 1;
            }
        }
        String suffix = text.substring(low);
        return suffix.isBlank() ? "" : suffix;
    }

    private static String normalizeConfiguredStrategy(String chunkStrategy) {
        if (chunkStrategy == null || chunkStrategy.isBlank()) {
            return STRATEGY_AUTO;
        }
        String normalized = chunkStrategy.trim().toUpperCase(Locale.ROOT);
        return switch (normalized) {
            case STRATEGY_AUTO, STRATEGY_CHAR, STRATEGY_TOKEN, STRATEGY_MARKDOWN -> normalized;
            default -> throw new IllegalArgumentException(
                    "chat.rag.ingest.chunk-strategy must be one of AUTO/CHAR/TOKEN/MARKDOWN: " + chunkStrategy);
        };
    }
}
