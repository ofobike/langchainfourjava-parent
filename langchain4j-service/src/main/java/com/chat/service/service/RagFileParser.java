package com.chat.service.service;

import com.chat.common.exception.BusinessException;
import dev.langchain4j.data.document.BlankDocumentException;
import dev.langchain4j.data.document.parser.apache.tika.ApacheTikaDocumentParser;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;
import org.springframework.web.multipart.MultipartFile;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.util.Locale;

/**
 * 上传文档解析器：支持 Markdown/TXT 直读文本，PDF/Word（doc/docx）通过 Apache Tika 提取纯文本。
 *
 * <p>设计约定：
 * <ul>
 *   <li>格式按文件扩展名严格判断（.md/.markdown → MARKDOWN，.txt → TEXT，.pdf → PDF，
 *       .doc → DOC，.docx → DOCX），未知扩展名返回 400，避免把不支持的文件交给 Tika；</li>
 *   <li>Markdown 文件保留原始 Markdown 语法（标题/代码块/表格），后续由 {@link RagDocumentChunker}
 *       做结构化切分；PDF/Word 只提取正文文本，后续按 token 切分；</li>
 *   <li>Tika 解析失败、空文件、无文本统一转为 400 业务错误，不暴露内部路径/堆栈；</li>
 *   <li>文本统一 UTF-8、去除 BOM、CRLF 归一化为 LF，保证同一文件重复上传得到稳定的 content hash。</li>
 * </ul>
 */
@Component
public class RagFileParser {

    private static final Logger log = LoggerFactory.getLogger(RagFileParser.class);

    private static final int MAX_FILE_NAME_LENGTH = 255;
    private static final int MAX_TITLE_LENGTH = 255;

    /** 解析后文本的最大字符数，与 JSON 正文共用 chat.rag.ingest.max-content-chars。 */
    private final int maxContentChars;

    /**
     * LangChain4j 的 Tika 解析器内部每次 parse 都从 Supplier 创建新的 Parser/ContentHandler，
     * 本身不保存单次解析状态，可安全复用。
     */
    private final ApacheTikaDocumentParser tikaParser = new ApacheTikaDocumentParser();

    public RagFileParser(@Value("${chat.rag.ingest.max-content-chars:200000}") int maxContentChars) {
        if (maxContentChars <= 0) {
            throw new IllegalArgumentException("chat.rag.ingest.max-content-chars must be positive");
        }
        this.maxContentChars = maxContentChars;
    }

    /** 上传文件的准备结果：规范化文件名、识别出的来源格式和原始字节。 */
    public record PreparedFile(String fileName, String sourceFormat, byte[] bytes) {
    }

    /**
     * 校验并读取上传文件：非空校验、文件名规范化、扩展名识别。
     */
    public PreparedFile prepare(MultipartFile file) {
        if (file == null || file.isEmpty()) {
            throw new BusinessException(400, "上传文件不能为空");
        }
        String fileName = normalizeFileName(file.getOriginalFilename());
        String sourceFormat = detectSourceFormat(fileName);
        byte[] bytes;
        try {
            bytes = file.getBytes();
        } catch (IOException e) {
            log.warn("RAG upload read file failed: fileName={}, reason={}", fileName, e.getMessage(), e);
            throw new BusinessException(400, "读取上传文件失败: " + fileName);
        }
        if (bytes.length == 0) {
            throw new BusinessException(400, "上传文件内容为空: " + fileName);
        }
        return new PreparedFile(fileName, sourceFormat, bytes);
    }

    /**
     * 把文件字节解析为用于入库的纯文本：
     * Markdown/TXT 直接 UTF-8 读取并保留原语法；PDF/DOC/DOCX 通过 Tika 提取文本。
     */
    public String extractText(byte[] bytes, String fileName, String sourceFormat) {
        if (bytes == null || bytes.length == 0) {
            throw new BusinessException(400, "文件内容为空: " + fileName);
        }
        String normalizedFormat = sourceFormat == null ? "" : sourceFormat.trim().toUpperCase(Locale.ROOT);
        String text;
        if (RagDocumentChunker.FORMAT_MARKDOWN.equals(normalizedFormat)
                || RagDocumentChunker.FORMAT_TEXT.equals(normalizedFormat)) {
            text = decodeUtf8(bytes);
        } else if (RagDocumentChunker.FORMAT_PDF.equals(normalizedFormat)
                || RagDocumentChunker.FORMAT_DOC.equals(normalizedFormat)
                || RagDocumentChunker.FORMAT_DOCX.equals(normalizedFormat)) {
            text = parseWithTika(bytes, fileName, normalizedFormat);
        } else {
            throw new BusinessException(400, "不支持的文件格式: " + sourceFormat);
        }
        String normalized = normalizeText(text, fileName);
        if (normalized.length() > maxContentChars) {
            log.warn("RAG parsed text too large: fileName={}, sourceFormat={}, textChars={}, maxContentChars={}",
                    fileName, normalizedFormat, normalized.length(), maxContentChars);
            throw new BusinessException(400,
                    "解析后的文档正文超过最大长度限制: " + maxContentChars + " 字符（当前 " + normalized.length() + " 字符）");
        }
        return normalized;
    }

    /**
     * 根据文件扩展名识别来源格式；只接受明确支持的格式，其他类型返回 400。
     */
    public String detectSourceFormat(String fileName) {
        String extension = extensionOf(fileName);
        return switch (extension) {
            case "md", "markdown" -> RagDocumentChunker.FORMAT_MARKDOWN;
            case "txt" -> RagDocumentChunker.FORMAT_TEXT;
            case "pdf" -> RagDocumentChunker.FORMAT_PDF;
            case "doc" -> RagDocumentChunker.FORMAT_DOC;
            case "docx" -> RagDocumentChunker.FORMAT_DOCX;
            default -> throw new BusinessException(400,
                    "不支持的文件类型，仅支持 .md/.markdown/.txt/.pdf/.doc/.docx: " + fileName);
        };
    }

    /**
     * 未传 title 时默认使用文件名（去掉扩展名），超长截断到 255；空文件名兜底「未命名文档」。
     */
    public String defaultTitle(String fileName) {
        String base = fileName == null ? "" : fileName.trim();
        int slash = Math.max(base.lastIndexOf('/'), base.lastIndexOf('\\'));
        if (slash >= 0) {
            base = base.substring(slash + 1);
        }
        int dot = base.lastIndexOf('.');
        if (dot > 0) {
            base = base.substring(0, dot);
        }
        if (base.isBlank()) {
            return "未命名文档";
        }
        return base.length() <= MAX_TITLE_LENGTH ? base : base.substring(0, MAX_TITLE_LENGTH);
    }

    private String parseWithTika(byte[] bytes, String fileName, String sourceFormat) {
        try (InputStream inputStream = new ByteArrayInputStream(bytes)) {
            String text = tikaParser.parse(inputStream).text();
            log.info("RAG file parsed by Tika: fileName={}, sourceFormat={}, fileBytes={}, textChars={}",
                    fileName, sourceFormat, bytes.length, text == null ? 0 : text.length());
            return text == null ? "" : text;
        } catch (BlankDocumentException e) {
            throw new BusinessException(400,
                    "文件没有可提取的文本（可能是扫描件或空文档）: " + fileName);
        } catch (RuntimeException e) {
            log.warn("RAG file parse failed: fileName={}, sourceFormat={}, fileBytes={}, reason={}",
                    fileName, sourceFormat, bytes.length, e.getMessage(), e);
            throw new BusinessException(400, "文件解析失败: " + fileName);
        } catch (IOException e) {
            log.warn("RAG file parse IO failed: fileName={}, reason={}", fileName, e.getMessage(), e);
            throw new BusinessException(400, "读取文件失败: " + fileName);
        }
    }

    private static String decodeUtf8(byte[] bytes) {
        return new String(bytes, StandardCharsets.UTF_8);
    }

    /** 去掉 BOM、CRLF 归一化为 LF；解析结果全空白时返回 400。 */
    private static String normalizeText(String text, String fileName) {
        if (text == null) {
            throw new BusinessException(400, "文件没有可提取的文本: " + fileName);
        }
        String normalized = text;
        if (!normalized.isEmpty() && normalized.charAt(0) == '\uFEFF') {
            normalized = normalized.substring(1);
        }
        normalized = normalized.replace("\r\n", "\n").replace('\r', '\n');
        if (normalized.isBlank()) {
            throw new BusinessException(400, "文件没有可提取的文本: " + fileName);
        }
        return normalized;
    }

    private static String normalizeFileName(String originalFileName) {
        String name = originalFileName == null ? "" : originalFileName.trim();
        int slash = Math.max(name.lastIndexOf('/'), name.lastIndexOf('\\'));
        if (slash >= 0) {
            name = name.substring(slash + 1);
        }
        if (name.isBlank()) {
            throw new BusinessException(400, "上传文件名不能为空");
        }
        if (name.length() > MAX_FILE_NAME_LENGTH) {
            throw new BusinessException(400, "上传文件名长度不能超过 255");
        }
        return name;
    }

    private static String extensionOf(String fileName) {
        String name = fileName == null ? "" : fileName.trim();
        int dot = name.lastIndexOf('.');
        if (dot < 0 || dot == name.length() - 1) {
            return "";
        }
        return name.substring(dot + 1).toLowerCase(Locale.ROOT);
    }
}
