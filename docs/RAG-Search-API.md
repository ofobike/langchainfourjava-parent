# RAG 向量检索接口文档

## 1. 基本信息

- 基础地址：`http://localhost:18080`
- 接口路径：`POST /api/rag/search`
- 请求类型：`application/json`
- 鉴权：当前项目未启用接口鉴权
- 返回风格：统一 `Result<T>` 结构，业务错误也返回 HTTP 200 + 非 0 的 `code`

```json
{
  "code": 0,
  "message": "ok",
  "data": {}
}
```

## 2. 检索接口

### 2.1 请求

```http
POST /api/rag/search
Content-Type: application/json
```

请求体字段：

| 字段 | 类型 | 必填 | 默认值 | 说明 |
|---|---|---:|---:|---|
| `query` | string | 是 | - | 用户问题，不能为空，去首尾空白后最长 2000 字符 |
| `maxResults` | integer | 否 | `5` | 返回片段数量，范围 `1~20` |
| `minScore` | number | 否 | `0.5` | 归一化余弦分数阈值，范围 `0~1`；越大要求越严格 |
| `docKey` | string | 否 | - | 只在该逻辑文档的当前 ACTIVE 版本中检索；最长 128 字符；不传表示检索所有文档 |

请求示例：

```json
{
  "query": "年假怎么计算",
  "maxResults": 5,
  "minScore": 0.5,
  "docKey": "faq-leave"
}
```

不限定文档检索全部 ACTIVE 文档：

```json
{
  "query": "年假怎么计算",
  "maxResults": 5,
  "minScore": 0.5
}
```

### 2.2 成功响应

HTTP 200：

```json
{
  "code": 0,
  "message": "ok",
  "data": [
    {
      "docKey": "cache-demo-001",
      "version": 2,
      "text": "员工年假按工龄计算……",
      "score": 0.8256811715410753,
      "chunkIndex": 3,
      "chunkHash": "a3f5c1e0d2b4a7f8c9e1b2d3a4f5c6e7d8b9a0c1d2e3f4a5b6c7d8e9f0a1b2c3",
      "headingPath": "员工制度 > 考勤管理 > 年假规则"
    }
  ]
}
```

`data` 字段说明：

| 字段 | 类型 | 说明 |
|---|---|---|
| `docKey` | string | 来源逻辑文档 `doc_key` |
| `version` | integer | 命中的 ACTIVE 版本号 |
| `text` | string | 命中切片的正文 |
| `score` | number | PgVector 返回的归一化余弦分数，范围 `0~1`，越大越相似 |
| `chunkIndex` | integer | 当前 ACTIVE 版本内的切片序号，从 `0` 开始；metadata 缺失时为 `-1` |
| `chunkHash` | string | 切片文本 UTF-8 的 SHA-256 十六进制值，用于 chunk 级评测和内容标识 |
| `headingPath` | string | Markdown 章节路径，如 `员工制度 > 考勤管理 > 年假规则`；非 Markdown 或未识别章节时为空字符串 |

说明：

1. 返回结果按 `score` 从高到低排列，最多 `maxResults` 条。
2. 后端会先查询 `rag_document.active_version`，只检索当前 ACTIVE 版本，不会返回历史归档版本。
3. `data=[]` 表示没有命中，不是接口错误。
4. 当前接口只返回检索片段，**不会调用大模型生成最终回答**。

### 2.3 `score` 与余弦相似度

pgvector 使用余弦距离操作符 `<=>`，LangChain4j 返回的是归一化分数：

```text
score = (1 + 原始余弦相似度) / 2
原始余弦相似度 = 2 * score - 1
```

对应关系：

| 原始余弦相似度 | `score` | `minScore` 使用示例 |
|---:|---:|---|
| `1.0` | `1.0` | 最相似 |
| `0.8` | `0.9` | 要求余弦相似度 ≥ 0.8 时传 `0.9` |
| `0.6` | `0.8` | 要求余弦相似度 ≥ 0.6 时传 `0.8` |
| `0.0` | `0.5` | 要求余弦相似度 ≥ 0 时传 `0.5` |
| `-0.2` | `0.4` | 低于默认阈值 |

注意：`minScore` 比较的是 `score`，不是原始余弦相似度。前端如果展示“原始余弦相似度”，可以按：

```ts
const cosineSimilarity = 2 * score - 1;
```

### 2.4 错误响应

当前项目统一异常处理返回 HTTP 200，通过 `code` 区分业务错误：

```json
{
  "code": 400,
  "message": "maxResults 必须在 1 到 20 之间",
  "data": null
}
```

常见错误：

| `code` | `message` 示例 | 原因 |
|---:|---|---|
| `400` | `query: query 不能为空` | `query` 为空或空白 |
| `400` | `maxResults 必须在 1 到 20 之间` | 返回条数不合法 |
| `400` | `minScore 必须在 0 到 1 之间` | 阈值不合法 |
| `400` | `docKey 长度不能超过 128` | `docKey` 超长 |
| `500` | `向量检索失败: 问题向量化失败` | embedding 服务失败 |
| `500` | `向量检索失败: 查询向量维度与向量库不一致` | 查询维度与索引维度不一致 |
| `500` | `向量检索失败` | 向量库查询失败 |

没有 ACTIVE 文档或没有命中的情况不报错：

```json
{
  "code": 0,
  "message": "ok",
  "data": []
}
```

## 3. 前端 TypeScript 类型与调用示例

```ts
export interface Result<T> {
  code: number;
  message: string;
  data: T | null;
}

export interface RagSearchRequest {
  query: string;
  maxResults?: number;
  minScore?: number;
  docKey?: string;
}

export interface RagSearchHit {
  docKey: string;
  version: number;
  text: string;
  score: number;
  chunkIndex: number;
  chunkHash: string;
  headingPath: string;
}

export async function searchRag(
  request: RagSearchRequest,
  baseUrl = 'http://localhost:18080'
): Promise<RagSearchHit[]> {
  const response = await fetch(`${baseUrl}/api/rag/search`, {
    method: 'POST',
    headers: {
      'Content-Type': 'application/json'
    },
    body: JSON.stringify(request)
  });

  const result: Result<RagSearchHit[]> = await response.json();

  // 项目业务错误是 HTTP 200 + code != 0，不能只判断 response.ok
  if (result.code !== 0) {
    throw new Error(result.message || '检索失败');
  }

  return result.data ?? [];
}
```

前端页面状态建议：

```text
idle：未发起检索
loading：请求中，禁用按钮
success + data.length > 0：展示片段列表
success + data.length === 0：展示“没有找到相关内容”
error：展示后端 message
```

展示示例：

```ts
const hits = await searchRag({
  query: '年假怎么计算',
  maxResults: 5,
  minScore: 0.5,
  docKey: 'faq-leave'
});

hits.forEach((hit) => {
  console.log(hit.docKey, hit.version, hit.chunkIndex, hit.headingPath, hit.text, hit.score);
  // 如果页面需要展示原始余弦相似度：
  // const cosine = 2 * hit.score - 1;
});
```

## 4. 可选：文档列表接口（前端做文档筛选时用）

```http
GET /api/rag/documents?keyword=&page=1&size=10
```

响应：

```json
{
  "code": 0,
  "message": "ok",
  "data": {
    "items": [
      {
        "documentId": 55,
        "docKey": "cache-demo-001",
        "title": "切片缓存测试",
        "sourceType": "MARKDOWN",
        "activeVersion": 2,
        "chunkCount": 12,
        "embeddingModel": "qwen3.7-text-embedding-flash",
        "embeddingDimension": 1024,
        "activatedAt": "2026-12-27T22:34:51",
        "createdAt": "2026-12-27T22:33:30",
        "updatedAt": "2026-12-27T22:34:51"
      }
    ],
    "total": 1,
    "page": 1,
    "size": 10
  }
}
```

前端可以用返回的 `items[].docKey` 生成检索接口的 `docKey` 下拉选项；只展示 `activeVersion` 不为空的文档，避免选了没有生效版本的文档。

## 5. 当前接口边界

- 一次只返回匹配片段，不做 LLM 答案生成；
- 不做 rerank 重排；
- 不做混合检索（当前只有向量余弦检索）；
- 没有按文档标题返回；需要标题时前端可结合文档列表接口映射 `docKey → title`；
- 没有关键词高亮；
- 数据量继续增长后需要关注 `active_version` OR 过滤和 HNSW 索引执行计划；
- 查询改写当前只支持规则清洗 + 可选大模型单次改写，不做多查询拆分、结果融合（RRF）和多轮指代消解。

## 6. 查询改写配置

检索接口与问答接口共用同一套查询改写逻辑，响应结构不变；查询改写只改变送去 embedding 的查询，不影响 `/api/rag/ask` 最终提示词中的原始用户问题。

```yaml
chat:
  rag:
    query-rewrite:
      # 总开关；关闭时直接使用原始问题
      enabled: true
      # 是否调用大模型做单次改写；关闭时只做规则清洗（NFKC、去首尾标点、折叠空白）
      llm-enabled: true
      # 清洗后的问题长度小于该值时跳过大模型改写
      min-llm-query-chars: 8
      # 大模型改写结果最大字符数；为空或超长时自动回退原始问题
      max-rewritten-chars: 300
```

行为说明：

- 规则清洗：Unicode NFKC 规范化、空白折叠、去掉首尾标点，不改变语义；
- 大模型改写：把口语化长问题改写成一条简洁检索查询，只用于检索；
- 回退：大模型调用失败、返回空或输出超过 `max-rewritten-chars` 时自动回退原始问题，不影响检索可用性；
- 日志：查询改写日志使用中文文案，INFO 记录策略、长度、耗时和是否回退；完整改写文本需将 `RagQueryRewriter` 日志级别调到 `DEBUG` 查看。
