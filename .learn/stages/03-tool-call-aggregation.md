# Stage 03: 工具调用流式聚合

> **Scaffolding Tier**: `early-`（与 01/02 同密度：状态字段已给出、3 个 STEP、API 小抄、fixture + 适配器已备好） | **Primary Concept**: 用**稳定键**（`index` / `id`）把乱序分片归并成实体对象 | **Playbook Lens**: `reference-port + language-feature`

## 1. The Problem & Learning Goal

- **Why this stage exists now**: Stage 02 把 SSE 帧变成了 JSON delta，但只处理了"正文/思考"这类**没有结构**的文本。工具调用是第一个**带结构**的东西：一个 `ToolCall`（id + name + JSON 参数）会横跨很多帧到达，分片键有时是 `index`、有时是 `id`，同一个 payload 里还可能挤着多个分片。归并错了，agent 就会拿半个 JSON 去调函数。
- **Learning Goal**: 在分片顺序混乱（`index` 交替、某个分片只带 `id`、`id` 晚几帧才出现、同一 payload 多个分片）的情况下，你能独立实现 `ToolCallBuilder`，产出 **id / name / 参数对象**都正确的 `ToolCall`，并让 `toolcall_start` / `toolcall_delta` / `toolcall_end` 事件与参考实现一致。
- **Revisited from earlier stages**: Stage 01 的事件流、Stage 02 的 `SseDecoder`（本关完全复用，不改）。

## 2. Core Concept

一个工具调用的分片流长这样（真实 provider 都会出现）：

```text
帧1  {"index":0,"id":"call_a","function":{"name":"read_file","arguments":""}}   index + id + name
帧2  {"index":0,"function":{"arguments":"{\"path\":"}}                         只有 index
帧3  {"id":"call_a","function":{"arguments":"\"a.txt\"}"}}                     只有 id（没有 index！）
帧4  {"index":1,...},{"index":1,...}                                           同一 payload 两个分片
```

所以核心不是"追加字符串"，而是**先回答"这一片属于哪个块"**。参考实现用两套索引：

```text
by_index: index -> block   // OpenAI 的主键，分片通常都带
by_id:    id    -> block   // 兜底：有些 provider 的后续分片只带 id
```

判定规则（这就是本关要你写出来的东西）：

1. 有 `index` → 先查 `by_index`；
2. 没命中（或没带 `index`）→ 再查 `by_id`；
3. 都没命中 → **新建块**（`started = true`），并把 `index` / 非空 `id` 登记进两个表；
4. 命中已有块 → 把分片里"块上还没有的" `id` / `name` **补写**进去；晚到的 `id` 还要登记进 `by_id`，否则下一片只带 id 时会误开新块；
5. 参数片段追加到该块的原始文本，`delta` 原样上报（**不解析**）。

关键不变量：

- **同一 payload 里的多个分片按数组顺序处理**（`entries` 顺序就是参数拼接顺序）。
- `delta` 必须是提供方给的**原始片段**，不允许提前解析或改写——增量 JSON 快照是 Stage 04 的事。
- 流式过程中参数只攒文本；`finish()` 才解析成 `JsonObject`。**空文本 = 空对象 + 无错误**（工具没参数是合法的）。
- 参数解析失败 / 解析出非对象（数组、字符串、数字）→ `arguments` 保持空对象，`arguments_error` 记原因。

### Source vs. Target Lens

- **Reference Implementation**:
  - `packages/ai/src/api/openai-completions.ts`（`StreamingToolCallBlock`、`toolCallBlocksByIndex`、`toolCallBlocksById`、`ensureToolCallBlock`）
  - 同文件（`finishBlock` 的 `toolCall` 分支：`Object.assign(block, input.arguments.finish())` 之后再发 `toolcall_end`）
  - `packages/ai/src/utils/json-parse.ts`（`parseToolCallArguments`：**收尾解析**，坏参数 → `arguments = {}` + `argumentsError`；另有 `parseStreamingJson`，Stage 04 才用）
  - `packages/ai/src/utils/streaming-json.ts`（`ToolCallArgumentsStream`：参考实现的**增量**参数解析器，Stage 04 才用）
- **How the source does it**（已按 v1.7.0 源码核对）: `ensureToolCallBlock` 先按 `streamIndex` 查 `toolCallBlocksByIndex`，查不到再按 `toolCall.id` 查 `toolCallBlocksById`；都查不到就新建块、登记两个 map、push `toolcall_start`，并返回 `{ block, state }`。命中后补写 `id` / `name`，把 `function.arguments` 交给 `state.input.arguments.append(delta)`（`ToolCallArgumentsStream`），让 `arguments` **每一帧都可用**（→ Stage 04 的主题）。收尾时 `input.arguments.finish()` 合并进块，再发 `toolcall_end`。
- **当前上游比本关多出来的东西（本关刻意忽略）**：`ToolCallInput` 还支持 grammar / custom 工具（`custom: { name, input }` 分支、`GrammarToolInputJsonBuffer`）、思考块的 replay 数据（`applyStreamedReplayData`）、OpenRouter 的 `native_finish_reason`。这些在 Rust 侧都不影响"双索引归并"这个核心。
- **How the target language/runtime differs**:
  - TS 里 `blocks` 是对象数组、map 存的是**对象引用**，所以"补写 id"是直接改对象；Rust 里必须存**下标**（`HashMap<u32, usize>`），否则撞借用检查器——本关脚手架已经给出这个形状。
  - 参考实现的 `partialArgs` 是块上的临时字段，`finishBlock` 里 `delete` 掉；Rust 里用并列的 `partial_args: Vec<String>` 承载，`finish(self)` 消费自己天然完成清理。
  - 参考实现每帧都用 `parseStreamingJson` 解析半截 JSON；本关**不做**这件事，`finish()` 一次性解析（Stage 04 再把"实时快照"补上，届时会替换掉这个简化）。

## 3. New Observable Behavior

- `cargo test -p pi-ai-core --test tool_calls` → 12 passed（分片解析、双索引归并、交错 index、只带 id、晚到 id、参数解析与错误）。
- `cargo test -p pi-ai-core --test tool_calls_events` → 4 passed（事件序列含 `toolcall_start/delta/end`、`delta` 是原始片段、最终消息含两个解析好的 `ToolCall`、`done.reason == ToolUse`）。
- 整体：`cargo test -p pi-ai-core` → 53 passed（Stage 01/02 的 37 + 本关 16）。

## 4. Code Entrypoints & Implementation Scope

### What You Implement (Learner Owns)

`crates/pi-ai-core/src/tool_calls.rs`，3 个 STEP（**建议实现顺序 3 → 1 → 2**）：

| STEP | 函数 | 要做的事 |
| :--- | :--- | :--- |
| 3 | `parse_tool_call_fragments(data) -> Vec<ToolCallFragment>` | `choices[0].delta.tool_calls[]` → 分片（`index` 收窄成 `u32`；`name`/`arguments` 来自 `function` 子对象）；坏 JSON / 无字段 → 空 Vec；四字段全 None 跳过 |
| 1 | `ToolCallBuilder::merge(fragment) -> MergeOutcome` | **本关核心**：`index`→`by_index`，查不到再 `id`→`by_id`；都没命中则新建并登记；命中则补写晚到的 `id`/`name`（`id` 补写后要登记）；参数追加到 `partial_args`，`delta` 原样返回 |
| 2 | `ToolCallBuilder::finish(self) -> Vec<ToolCall>` | 逐个把参数文本解析成 `JsonObject`；空文本 → 空对象且无错误；失败/非对象 → 空对象 + `arguments_error` |

- **已给出的形状**：`ToolCallFragment`、`MergeOutcome`、`ToolCallBuilder { blocks, partial_args, by_index, by_id }`、`new()`、`blocks()` / `len()` / `is_empty()`。
- **不要改签名**：`src/openai_sse.rs` 适配器依赖这三个入口。

### What Is Prepared for You (Scaffold & Harness)

- `crates/pi-ai-core/fixtures/chat_completions_tool_calls.sse`：6 帧真实形状响应（call_a 三片 + 一帧塞两个 call_b 分片 + `finish_reason:"tool_calls"` + `[DONE]`）。
- `crates/pi-ai-core/src/openai_sse.rs`：适配器已接好工具调用——`feed()` 里每条 payload 先走文本/思考，再走 `handle_tool_call_fragments`；`finish_with` 里先 `finish()` 解析参数再发 `toolcall_end`，最后发 `done`。**没有 `tool_calls` 的 payload 会被快速短路**，所以 Stage 02 的测试不依赖本关是否写完。
- `crates/pi-ai-core/tests/tool_calls.rs`（12 个）+ `tests/tool_calls_events.rs`（4 个）。

## 5. Acceptance Command & Anti-Bypass Criteria

```bash
cargo test -p pi-ai-core --test tool_calls          # 12 passed
cargo test -p pi-ai-core --test tool_calls_events   # 4 passed
```

- **Anti-bypass invariant**：
  - 不许"按到达顺序新建块"：`id_only_fragments_attach_to_the_existing_block` 与 `late_arriving_id_is_written_back_and_registered` 会抓到——只按顺序 push 就会得到 2/3 个块。
  - 不许只用一个索引：只用 `index` → 第三片（只带 id）变成新块；只用 `id` → 首片没 id 时无法归并。
  - `delta` 不许提前解析：`tool_call_deltas_carry_the_raw_argument_snippets` 逐条比对原始片段（含首片的空串）。
  - 不许把 fixture 里的 `call_a` / `read_file` / `{"path":"a.txt"}` 硬编码进实现。
  - 参数解析必须真的走 `serde_json`：`broken_arguments_text_records_an_error` 与 `non_object_arguments_is_an_error` 要求失败时 `arguments` 是空对象且 `arguments_error` 有值。

## 6. Transfer Challenge *(Unlocked after Functional Pass)*

- **Variation A（键冲突，推荐）**：构造"同一个 payload 里先出现一个没有 `index` 但带 `id` 的分片，再出现只带 `index` 的分片，最后又来了一个把这两者连起来的分片（同时带 `index` 和 `id`）"——要求最终仍然只有**一个**块。这会暴露"只登记了一边"的实现。
- **Variation B（id 复用与乱序）**：两个工具的 `index` 顺序与首次出现顺序相反（index 1 先于 index 0），且中途出现 `arguments` 空串分片；断言块的**顺序按首次出现**、参数各自正确。
- **口头机制题**：为什么 `by_id` 里必须存 `usize` 下标而不是 `&mut ToolCall`？如果存引用，第 4 条规则（补写晚到的 id）会遇到什么编译错误？
- 可以明确说"跳过 transfer"；跳过会单独记录并在 Stage 04（增量 JSON 参数快照）自然复检。

## 7. Reference Pointers

- 参考实现：`packages/ai/src/api/openai-completions.ts#ensureToolCallBlock`、`#finishBlock`
- Rust 文档：`HashMap::entry().or_insert()`、`Vec::push_str`（在 `String` 上）、`serde_json::Value::Object`、`u32::try_from`
- 可选阅读：`serde_json::from_str::<Value>` 与 `Value::as_object` 的区别（本关 `arguments` 的类型是 `Map<String, Value>`，不是 `Value`）
