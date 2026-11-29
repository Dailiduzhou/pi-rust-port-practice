# Stage 02: OpenAI-compatible SSE 增量解析

> **Scaffolding Tier**: `early-`（与 Stage 01 同密度：状态字段已给出、STEP 1→3 编号提示、API 小抄、fixture + 适配器已备好） | **Primary Concept**: 字节流 → 帧边界的增量切分（跨片状态、帧级解码、绝不整体缓冲） | **Playbook Lens**: `reference-port + language-feature`

## 1. The Problem & Learning Goal

- **Why this stage exists now**: Stage 01 造好了"事件流"这个容器，但里面还没有事件从网络上流进来。真实 provider 交给你的是**任意切分**的字节：一帧可能被切成十片，也可能三帧挤在一片里；JSON 里的 `你好` 会被切在多字节 UTF-8 的中间。解码器必须跨 `push` 调用保存"半帧状态"，才能做到边收边产。
- **Learning Goal**: 在任意字节分片、`\n\n` / `\r\n\n` 混用、多字节字符被切开、以及出现注释帧和非 `data:` 字段的情况下，你能独立实现 `SseDecoder::push`（增量切帧）与 `parse_chat_chunk`（JSON 帧 → `ChatDelta`），且第一批事件在 body 还没收完时就已经产出。
- **Revisited from earlier stages**: Stage 01 的 `AssistantMessageEventStream` 直接复用（你的实现已经够用，本关不改它）。

## 2. Core Concept

SSE 的语法极小：**一帧 = 若干行 + 一个空行结尾**；`data: <payload>` 是载荷，其他字段（`event:` / `id:` / `retry:`）和以 `:` 开头的注释都忽略。

增量解码的唯一难点是**边界不在你手里**。所以核心状态就一个：

```
buffer: Vec<u8>   // 还没凑成完整帧的原始字节
```

每次 `push(chunk)`：

1. 追加到 `buffer` 尾部；
2. **找帧结束位置**（`\n\n` 或 `\r\n\r\n`，取更早出现的那个）；
3. 找到就 `drain` 出这一帧、`drain` 掉分隔符、解析出 `data:` 载荷；
4. 循环继续，直到 `buffer` 里再也没有完整帧；
5. 返回本次新产出的载荷列表（可能是空 Vec，也可能多条）。

关键不变量（也是抗绕过核心）：

- **按帧解码，不按片解码**：`String::from_utf8` 只在帧边界（必然是字符边界）上做，多字节字符被切开这件事自动消失。反过来，如果你对每个 `chunk` 先 `from_utf8`，遇到 `你好` 被切成两半就会得到乱码。
- **半帧留在 `buffer` 里**，不能为了"这次有输出"就按行提前切。
- **一次 `push` 可以产出多帧**，所以必须是循环而不是 `if`。
- 解码器**不认识语义**：`[DONE]` 原样作为载荷返回，由 `parse_chat_chunk` 决定它没意义。

### Source vs. Target Lens

- **Reference Implementation**:
  - `packages/ai/src/api/openai-completions.ts`（delta 提取：`choice.delta.content`、`reasoningFields = ["reasoning_content","reasoning","reasoning_text"]`、`choice.finish_reason`）
  - `packages/ai/src/api/openai-completions.ts`（`for await (const chunk of openaiStream)` 循环：`ensureTextBlock` / `ensureThinkingBlock` / `finishBlock` / `mapStopReason`）
  - `packages/ai/test/openai-completions-reasoning.test.ts`（分片注入与增量断言）
  - 注意：SSE 字节切帧在 `openai` SDK 内部，参考实现里看不到，只能靠"Rust 无等价 SDK"这一点来设计本关。
- **How the source does it**（**已核对真源码**）：参考实现**没有自己切帧**——它用官方 `openai` SDK 的 `client.chat.completions.create({ stream: true })`，然后用 `for await (const chunk of openaiStream)` 逐块消费；SSE 的按行/按空行切帧、`data:` 前缀剥离、`[DONE]` 处理、JSON 解析**全部在 SDK 内部**。参考实现这一层只做"chunk → delta → 事件"的映射。Rust 这边没有等价 SDK，所以本关把 SDK 内部那一层显式手写出来——这正是本关的学习点。
- **与 pi 的已知差异（本关刻意简化，后续对齐）**：
  - 取正文：pi 要求 `delta.content` 非 null 且 `length > 0`（空串不产事件）——**与脚手架一致**。
  - 取思考：pi 依次尝试 `reasoning_content` → `reasoning` → `reasoning_text`，取第一个非空。本关只认 `reasoning_content`（transfer 里可以补）。
  - 收尾：pi 在 `finish_reason` 缺失时**抛错**（变成 `error` 事件）；本关脚手架只是 `end(None)`（只关流、不伪造结果）——留到 Stage 05「故障、取消与终结」对齐。
  - `finish_reason` 映射：pi 把 `content_filter` / 未知值判成 `error` 并带 `errorMessage`；本关脚手架默认落到 `Stop`。同属 Stage 05。
  - pi 还顺带记录 `responseId` / `responseModel` / `usage`；本关不涉及（Stage 07 再补 usage/cost）。
- **How the target language/runtime differs**:
  - SSE 的字节流解码在 Rust 侧没有标准库支持（`String::from_utf8` 是无状态、无跨片尾巴的）；本关的解法是**不逐片解码**——先当字节攒到帧边界，再整帧转字符串，于是根本不需要流式 UTF-8 解码器。
  - TS 里 SDK 的 `for await (const chunk of openaiStream)` 直接给出已解析的 JSON 对象；Rust 里"字节 → 帧 → JSON"三层都得自己接（本关由你的 `SseDecoder::push` + `parse_chat_chunk` 承担，"谁来喂字节"由脚手架 `OpenAiSseAdapter::feed` 承担）。
  - 参考实现的 `done` 判定混在读取循环里；Rust 侧拆成"解码器不懂语义 / 映射层只看单帧"两层，方便后面 Stage 06 换 Anthropic 协议时复用解码器。

## 3. New Observable Behavior

- `cargo test -p pi-ai-core --test sse_decode` → 13 passed（整段/逐字节/怪分片/全位置二段切/抽样三段切结果一致、半帧滞留、CRLF、注释与非 data 字段、JSON 映射）。
- `cargo test -p pi-ai-core --test sse_events` → 3 passed（事件序列 `start → thinking_* → text_* → thinking_end → text_end → done`、半截 body 就有事件、没有 `finish_reason` 时只关流不伪造结果）。
- 整体：`cargo test -p pi-ai-core` → 31 passed（Stage 01 的 15 + 本关 16）。

## 4. Code Entrypoints & Implementation Scope

### What You Implement (Learner Owns)

`crates/pi-ai-core/src/sse.rs`，三个 STEP：

| STEP | 函数 | 要做的事 |
| :--- | :--- | :--- |
| 1 | `SseDecoder::new()` | 空缓冲区（一行） |
| 2 | `SseDecoder::push(&mut self, chunk) -> Vec<String>` | 追加 → 循环找帧边界（`\n\n` / `\r\n\r\n`，取更早）→ `drain` 出帧和分隔符 → 逐行取 `data:` → 返回载荷列表 |
| 3 | `parse_chat_chunk(data: &str) -> Option<ChatDelta>` | `[DONE]`/坏 JSON → `None`；`content` / `reasoning_content` 非空才取值；`finish_reason` 原样带出 |

- **已给出的形状**：`SseDecoder { buffer: Vec<u8> }`、`ChatDelta { text, thinking, finish_reason }`、`pending_bytes()`（测试用来确认半帧滞留）。
- **API 小抄**写在文件头：`extend_from_slice` / `windows(n).position` / `drain(..n)` / `from_utf8_lossy` / `strip_prefix` / `serde_json::from_str(...).ok()?` / `["a"]["b"][0].as_str()`。
- **不要改签名**：`src/openai_sse.rs` 适配器依赖这三个入口。

### What Is Prepared for You (Scaffold & Harness)

- `crates/pi-ai-core/fixtures/chat_completions_stream.sse`：7 帧真实形状响应（role 帧 + thinking 帧用 CRLF + `: ping` 注释帧 + 两个含中文的 text 帧 + `finish_reason:"stop"` + `[DONE]`）。
- `crates/pi-ai-core/src/openai_sse.rs`：`OpenAiSseAdapter`（维护 `partial` 快照、发 `*_start` / `*_delta` / `*_end` / `done`）+ `feed_in_chunks(adapter, body, chunk_sizes)`（复现网络分片）。
- `crates/pi-ai-core/tests/sse_decode.rs`（11 个，含逐字节与 8 种分片大小对照）、`tests/sse_events.rs`（3 个集成测试）。
- `crates/poll-playground/`：上一关的 poll/Waker 教学 crate 仍可随时跑。

## 5. Acceptance Command & Anti-Bypass Criteria

```bash
cargo test -p pi-ai-core --test sse_decode   # 13 passed
cargo test -p pi-ai-core --test sse_events   # 3 passed
```

- **Anti-bypass invariant**：
  - **不许整体缓冲**：`first_frame_is_returned_before_the_rest_arrives` 只喂第一帧就要求 `push` 立刻返回 1 条；`events_arrive_before_the_whole_body_is_fed` 只喂到第 2 帧就要求已产出 `thinking_start`。
  - **不许按片解码**：`one_byte_at_a_time_is_identical` 逐字节喂入（多字节 UTF-8 必然被切开），结果必须与整段喂入完全一致。
  - **不许按行提前切**：`incomplete_frame_stays_in_the_buffer` 少喂两个字节时必须返回空 Vec 且 `pending_bytes() > 0`。
  - 不许把 fixture 里的具体 JSON 文本硬编码进 `sse.rs`（`parse_chat_chunk` 必须对任意同形 JSON 成立；坏 JSON 返回 `None`）。
  - 禁止 `unsafe` / 全局可变状态 / `std::process` 之类绕开。

## 6. Transfer Challenge *(Unlocked after Functional Pass)*

- ~~**Variation A（边界扰动）**~~ → **已升级为常驻测试**：`every_two_way_split_is_identical`（`for split in 0..=BODY.len()` 全部两段切）与 `sampled_three_way_splits_are_identical`（抽样三段切）。已用"只在新的那一片里找帧边界"的典型 bug 验证过：这两个测试 + `one_byte_at_a_time` + `incomplete_frame_stays_in_the_buffer` 会同时变红。
- **Variation B（协议怪相）**：构造 `data:` 后**没有空格**的帧（`data:{"a":1}`）、一行里多个 `data:` 字段、以及帧末尾残留 `\r` 的混用情况，让它和 `\n\n` 帧共存。
- **口头机制题**：为什么"逐片 `String::from_utf8`"会炸，而"攒到帧边界再 `from_utf8`"不会？如果你把 `buffer` 换成 `String`（UTF-8 文本缓冲）会发生什么？
- 可以明确说"跳过 transfer"；跳过会单独记录并在后续 Stage（03 工具调用分片）自然复检。

## 7. Reference Pointers

- 参考实现：`packages/ai/src/api/openai-completions.ts`（delta → 事件映射、`mapStopReason`）、`packages/ai/test/openai-completions-reasoning.test.ts`
- 参考实现**不含** SSE 切帧代码：那部分在 `openai` npm SDK 里（可查 SDK 的 `Stream` 实现或 SSE 规范）
- Rust 文档：`Vec::drain`、`slice::windows`、`str::strip_prefix`、`String::from_utf8_lossy`
- 可选阅读：`tokio_util::codec::LinesCodec`（同样是"缓冲 + 找边界 + 吐出完整单元"的思路）
