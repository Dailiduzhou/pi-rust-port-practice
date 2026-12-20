# Stage 02: OpenAI-compatible SSE 增量解析

> **Scaffolding Tier**: `early + API cheat-sheet`（原标注 `early-`，给出状态字段、分步骨架与 API 小抄） | **Primary Concept**: 字节流 → 帧边界的增量切分（跨分片状态、帧级 UTF-8 解码、绝不整体缓冲） | **Playbook Lens**: `reference-port + language-feature`

## 1. Why This Stage Exists & Learning Goal

- **当前缺口 / 失败模式**: Stage 01 已经建好“事件流”容器，但还没有真实协议字节流能驱动它。网络层吐给解析器的是任意边界切分的字节块：一帧 SSE 可能被切成十片，三帧也可能粘在同一片里，多字节 UTF-8 字符（如中文 `你好`）更可能被一刀劈在字节中间。直接按片解码会乱码，按行提前切会破坏帧完整性。
- **在整条路线中的位置**: 承接 Stage 01 的 `AssistantMessageEventStream`（直接复用，不改其代码），把裸网络字节变成逐帧 `ChatDelta` 与 `thinking_*`/`text_*` 事件；同时为 Stage 03（工具调用分片解析）、Stage 06（拉取式 `SseFrameStream` 保留 `event:` 字段）和 Stage 07（Anthropic SSE 适配器）打下增量切帧层。
- **跳过或绕过的代价**: 如果等 HTTP body 收完再整体 `split("\n\n")`，流式交互彻底退化为非流式；如果对每个 chunk 直接 `String::from_utf8`，遇到跨片中文就会出现乱码或解码失败；如果只在新 chunk 内找分隔符，分隔符被切开（如 `\r\n` + `\r\n` 分属两片）就会丢帧。
- **Learning Goal**: 在任意字节分片、`\n\n` / `\r\n\r\n` 混用、多字节 UTF-8 字符被切开、以及存在注释帧和非 `data:` 字段的情况下，你能独立实现 `SseDecoder::push`（增量切帧）与 `parse_chat_chunk`（JSON 帧 → `ChatDelta`），且第一批事件在 body 未收完前就已产出。
- **Revisited from earlier stages**: 直接复用 Stage 01 的 `AssistantMessageEventStream` 观察增量事件到达。

## 2. Background Knowledge & Core Concept

### Knowledge Calibration Note
- **Assumed solid（1 行衔接）**: Stage 01 的双通道事件流与增量消费模型。
- **Unpacked here**: SSE 线协议帧边界与多 `data:` 行合并规则、UTF-8 多字节跨分片截断原理、OpenAI Chat Completions chunk 的 JSON 形状，以及“参考实现由 npm `openai` SDK 隐藏切帧层而 Rust 必须显式实现”的边界差异。
- **校准结论（已归档）**: 本关已完成 Functional（31 passed）+ Transfer B（协议怪相 6 passed，总 37 passed）+ 惯用化重构（`c311b38`），核心心智已晋升至 `Verified / Solid`。

### Background Knowledge Supplement *(Calibrated to Learner Level — Zero-Spoiler)*
- **SSE 线协议极简语法**：SSE 是纯文本事件流，一帧由若干行字段组成，并以一个**空行**（`\n\n` 或 `\r\n\r\n`）作为帧结束标志。只有 `data:` 开头的行携带载荷（冒号后最多剥掉一个格式空格）；以 `:` 开头的行是心跳/注释，`event:`/`id:`/`retry:` 等在本关忽略；同一帧内若有多条 `data:` 行，按规范用 `\n` 拼接为一条载荷。
- **为什么 UTF-8 不能按片解码**：UTF-8 用 1–4 个字节编码一个字符（例如汉字占 3 字节）。TCP 分片可能在任意字节边界断开，导致前一片末尾残留半个字符、后一片开头是续字节。如果把缓冲区保留为原始字节 `Vec<u8>`，只在找到完整帧边界（ASCII 空行必然落在字符边界上）后才整帧转字符串，跨片 UTF-8 问题就天然消失。
- **为什么参考实现里找不到切帧代码**：TypeScript 版 `pi-ai` 直接调用官方 `openai` SDK 的 `for await (const chunk of openaiStream)`，切帧、`data:` 剥离、`[DONE]` 识别和 JSON 解析全在 SDK 内部；Rust 侧没有等价封装，因此必须把解码器与 delta 映射两层显式建出来。

### Core Concept & Invariants

增量解码的唯一难点是**分片边界不受你控制**，核心状态是跨 `push` 持久保存的原始字节缓冲区 `buffer: Vec<u8>`：

1. 新分片到达后先追加到 `buffer` 尾部；
2. 只要 `buffer` 中还存在帧分隔符（`\n\n` 或 `\r\n\r\n`，取**最早出现**的字节位置），就持续切出完整帧并移出正文与分隔符；
3. 对整帧文本提取 `data:` 载荷（帧内多条 `data:` 行按 `\n` 合并，无 `data:` 行则跳过）；
4. 未凑齐帧结束符的半帧留在 `buffer` 中，等待下一次 `push`。

关键不变量（也是抗绕过核心）：
- **按帧解码，绝不按片解码**：只在完整帧边界做 UTF-8 转换。
- **半帧滞留缓冲区**：不得按单行提前吐出半帧。
- **一次 `push` 可产出 0 帧或多帧**：必须是循环处理而非单次 `if`。
- **解码器语义无关**：`[DONE]` 作为普通 `data:` 载荷原样返回，由上层 `parse_chat_chunk` 判定其无业务 delta。

### Source vs. Target Lens

- **Reference Implementation**:
  - `packages/ai/src/api/openai-completions.ts`（delta 提取：`choice.delta.content`、`reasoningFields = ["reasoning_content","reasoning","reasoning_text"]`、`choice.finish_reason`）
  - 同文件（`for await (const chunk of openaiStream)`：`ensureTextBlock` / `ensureThinkingBlock` / `finishBlock` / `mapStopReason`）
  - `packages/ai/test/openai-completions-reasoning.test.ts`（分片注入与增量断言）
  - 注意：SSE 字节切帧位于 `openai` npm SDK 内部，参考源码中不可见。
- **How the source does it**（按 v1.7.0 核对）: 依赖 `openai` SDK 输出已解析的 JSON chunk，自身只负责把 `chunk.choices[0].delta` 映射成事件流。
- **与 `pi-ai` 的已知差异（本关刻意简化，后续对齐）**:
  - 正文：`delta.content` 非空才产事件（与脚手架一致）。
  - 思考：`pi-ai` 依次兜底 `reasoning_content` → `reasoning` → `reasoning_text`；本关只认 `reasoning_content`。
  - 收尾：`pi-ai` 在缺失 `finish_reason` 时抛错转 `error` 事件，并把 `content_filter`/未知值判为 error；本关脚手架先用 `end(None)` / 默认 `Stop`（留至 Stage 05 对齐）。
  - `responseId` / `responseModel` / `usage` 留至 Stage 05 补齐。
- **How the target language/runtime differs**:
  - Rust 标准库无有状态流式 UTF-8 解码器，通过“原始字节攒帧 + 帧级解码”优雅规避。
  - Rust 侧将“字节 → 帧载荷（`SseDecoder`）”与“单帧 JSON → `ChatDelta`（`parse_chat_chunk`）”解耦，便于 Stage 06 升级为保留 `event:` 的拉取式 `SseFrameStream` 并在 Stage 07 切换 Anthropic 协议时直接复用。

## 3. New Observable Behavior

- `cargo test -p pi-ai-core --test sse_decode` → `13 passed`（整段/逐字节/怪分片/全位置二段切/抽样三段切结果一致、半帧滞留、CRLF、注释与非 `data:` 字段、JSON 映射）。
- `cargo test -p pi-ai-core --test sse_events` → `3 passed`（事件序列 `start → thinking_* → text_* → thinking_end → text_end → done`、半截 body 即产出事件、无 `finish_reason` 不伪造结果）。
- 加上 Transfer B 后全套 `cargo test -p pi-ai-core` → `37 passed`（含 Stage 01 的 15 个）。

## 4. Code Entrypoints & Implementation Scope

### What You Implement (Learner Owns)

`crates/pi-ai-core/src/sse.rs` 中的 3 个入口：

| STEP | 函数 | 契约职责 |
| :--- | :--- | :--- |
| 1 | `SseDecoder::new()` | 构造空字节缓冲区 |
| 2 | `SseDecoder::push(&mut self, chunk) -> Vec<String>` | 增量缓冲、双分隔符取最早切帧、帧级提取并合并 `data:` 载荷 |
| 3 | `parse_chat_chunk(data: &str) -> Option<ChatDelta>` | `[DONE]` / 坏 JSON → `None`；非空 `content`/`reasoning_content` 与 `finish_reason` 映射 |

- **Design freedom**（Axis A：`early` 档）：`SseDecoder`、`ChatDelta`、`pending_bytes()` 及方法签名已固定（`src/openai_sse.rs` 依赖这三个入口），专注实现增量切帧与 JSON 映射逻辑。
- **Orthogonal API cheat-sheet**（Axis B）：文件头附有 `extend_from_slice`、`slice::windows`、`Vec::drain`、`String::from_utf8_lossy`、`str::strip_prefix`、`serde_json::Value` 索引等无关示例用法。

### What Is Prepared for You (Scaffold & Harness)

- `crates/pi-ai-core/fixtures/chat_completions_stream.sse`：7 帧真实形状响应（role 帧 + CRLF thinking 帧 + `: ping` 注释帧 + 含中文 text 帧 + `finish_reason:"stop"` + `[DONE]`）。
- `crates/pi-ai-core/src/openai_sse.rs`：`OpenAiSseAdapter` 与 `feed_in_chunks` 分片喂入工具。
- `crates/pi-ai-core/tests/sse_decode.rs`（13 个，含全位置二段切与抽样三段切差分守卫）、`tests/sse_events.rs`（3 个集成测试）、`tests/transfer_sse.rs`（6 个协议怪相测试）。

## 5. Acceptance Command & Anti-Bypass Criteria

- **Run command**:
  ```bash
  cargo test -p pi-ai-core --test sse_decode   # 13 passed
  cargo test -p pi-ai-core --test sse_events   # 3 passed
  cargo test -p pi-ai-core --test transfer_sse # 6 passed（Transfer B）
  ```
- **Suggested narrow focus**:
  ```bash
  cargo test -p pi-ai-core --test sse_decode first_frame_is_returned_before_the_rest_arrives
  ```
- **Expected result**: 上述测试全部通过，且 `cargo clippy -p pi-ai-core --all-targets` 零警告。
- **Anti-bypass invariant**:
  - **禁止整体缓冲**：只喂第 1 帧就必须返回载荷；只喂到第 2 帧就必须产出 `thinking_start`。
  - **禁止按片解码**：逐字节喂入（强制切开多字节 UTF-8）必须与整段喂入输出完全一致。
  - **禁止按行提前切**：未收到空行分隔符时必须返回空 Vec 且 `pending_bytes() > 0`。
  - **禁止硬编码 fixture**：`parse_chat_chunk` 须对任意同形 JSON 生效，坏 JSON 返回 `None`。
  - 禁止 `unsafe` / 全局可变状态绕过。

## 6. Transfer Challenge *(Unlocked after Functional Pass)*

- ~~**Variation A（边界扰动）**~~ → 已升级为常驻差分守卫：`every_two_way_split_is_identical`（全位置 `0..=len` 两段切）与 `sampled_three_way_splits_are_identical`（抽样三段切），并已做负向验证。
- **已选定并通过的 Variation B（协议怪相）**：`crates/pi-ai-core/tests/transfer_sse.rs`（6 个测试），覆盖 `data:{...}` 无格式空格、单帧内多条 `data:` 行按 `\n` 合并、`data:` 空值、CRLF 与 LF 混用以及跨多条 `data:` 行拆分 JSON。
- **口头机制题（延伸思考）**：为什么逐片 `String::from_utf8` 会失败而攒到帧边界不会？若把 `buffer` 换成 `String` 会发生什么？

## 7. Reference Pointers

- 参考实现（v1.7.0 核对）：`packages/ai/src/api/openai-completions.ts`（delta → 事件映射、`mapStopReason`）、`packages/ai/test/openai-completions-reasoning.test.ts`
- SSE 规范参考：WHATWG Server-Sent Events（帧分隔符与多 `data:` 字段拼接规则）
- Rust 文档：`Vec::drain`、`slice::windows`、`str::strip_prefix`、`String::from_utf8_lossy`
- 可选阅读：`tokio_util::codec::LinesCodec`（同样的“字节缓冲 + 边界切分 + 产出完整帧”模式）
