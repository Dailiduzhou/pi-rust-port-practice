# Stage 03: 工具调用流式聚合

> **Scaffolding Tier**: `early-`（与 01/02 同密度：状态字段已给出、3 个 STEP、API 小抄、fixture + 适配器已备好） | **Primary Concept**: 用**稳定键**（`index` / `id`）把乱序分片归并成实体对象 | **Playbook Lens**: `reference-port + language-feature`

## 1. The Problem & Learning Goal

### 1.1 这一层在整条链上的位置

一个真实的 agent 回合长这样，你现在写的代码在第 ③ 步：

```text
①  请求：messages + tools（JSON Schema 列表）→ POST /chat/completions  (stream: true)
②  响应：SSE 字节流  ──Stage 02 的 SseDecoder──▶  data: {...} JSON 载荷
                                                        │
③  聚合：正文/思考 → 文本块；tool_calls 分片 → ToolCall 块   ← 本关
                                                        │
④  事件：text_delta / toolcall_delta / toolcall_end / done  (Stage 01 的流)
                                                        │
⑤  上层：agent 循环读完 done.reason == "toolUse"，把每个 ToolCall 拿去真的执行
                                                        │
⑥  回灌：role="tool", tool_call_id=<ToolCall.id>, content=<执行结果> → 下一轮请求
```

第 ⑤⑥ 步说明**为什么 id 不能错**：工具结果回灌时，`tool_call_id` 是唯一的匹配键。id 丢了或者串了，模型会看到"工具结果对不上任何一次调用"，整条对话就崩了。同理 name 错了会调错函数，arguments 错了会把参数喂给错误的函数。

### 1.2 为什么参数是"字符串分片"而不是结构化 JSON

LLM 是**逐 token 生成文本**的。它决定调用工具时，生成的其实是这段文本：

```text
{"path":"a.txt"}
```

服务端把这段文本当作**字符串**流式吐出来，而且切分点完全由 tokenizer 决定，跟 JSON 结构毫无关系。所以同一段参数可能这样到达：

```text
帧1  ""            ← 首帧声明工具和名字，参数还没开始
帧2  {"pat
帧3  h":"a.t
帧4  xt"}
```

拼起来才是 `{"path":"a.txt"}`。**任何一帧单独看都不是合法 JSON**——这就是为什么本关的 `delta` 必须原样上报，解析是收尾（Stage 04 才做"边流边给半成品快照"）。

### 1.3 报文结构：每一帧的 `tool_calls[]` 里有什么

SSE 每一帧的 `choices[0].delta` 可能带 `tool_calls` 数组，元素结构：

| 字段 | 谁带 | 说明 |
| :--- | :--- | :--- |
| `index` | 通常每片都带 | **流式下标**，标识"这是第几个工具调用"（并行调用时 0/1/2 交错到达） |
| `id` | 通常首片带 | 工具调用 id（`call_abc123`）。**也有晚几帧才给、或后续分片才给的 provider** |
| `type` | 通常首片带 | 恒为 `"function"`（部分 provider 省略） |
| `function.name` | 通常首片带 | 函数名。有的 provider 每片重复带 |
| `function.arguments` | 几乎每片都带 | **参数文本片段**，可能是 `""`，可能是半截 JSON |
| `custom` | 少数 provider | grammar / custom 工具输入（参考实现支持，本关忽略） |

一个 payload 里**可以有多个元素**（并行调用的不同 index 挤在同一帧），也可以同一个 `index` 出现两次（参数被切成两片塞进同一帧）。

### 1.4 归并错一步会发生什么（本关要防的四类 bug）

| 失败模式 | 后果 | 抓它的测试 |
| :--- | :--- | :--- |
| 每片都新建一个块（只按到达顺序 push） | 一次调用变成 3 个半截调用 | `arguments_snippets_are_concatenated_in_order` |
| 只按 `index` 查 | 只带 id 的分片变成新块 | `id_only_fragments_attach_to_the_existing_block` |
| 只按 `id` 查 | 首片没 id 时无法归并 | `late_arriving_id_is_written_back_and_registered` |
| 交错的两个 index 共用一个字符串 | 两个工具的参数互相污染，两个都变非法 JSON | `interleaved_indices_do_not_mix_arguments` |
| 收尾解析出错就 panic / 静默丢弃 | 上层拿到空参数去执行工具 | `broken_arguments_text_records_an_error` |

### 1.5 Learning Goal

在以下情况同时出现时，你能独立实现 `ToolCallBuilder`，产出 **id / name / 参数对象**都正确的 `ToolCall`：

- 分片顺序混乱：`index` 0/1 交错、同一 payload 多个分片；
- 键不完整：某个分片只带 `id`、`id` 晚几帧才出现、首片 `arguments` 是空串；
- 参数是半截 JSON，任何一片单独解析都会失败；
- 参数最终非法（模型写坏了）或不是对象（模型给了数组）。

并且让 `toolcall_start` / `toolcall_delta` / `toolcall_end` 事件与参考实现一致。

- **Revisited from earlier stages**: Stage 01 的事件流、Stage 02 的 `SseDecoder`（本关完全复用，不改）。
- **本关刻意不做**：增量 JSON 快照（每帧让 `partial.arguments` 可用）→ Stage 04；参数修复（`repairJson`）、错误事件与 `finish_reason` 缺失 → Stage 05；真正的工具执行与回灌 → 不在移植范围内。

## 2. Core Concept

### 2.1 问题本质：分片 → 实体，需要一把"稳定键"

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

### 2.2 判定规则（你要写出来的东西）

1. 有 `index` → 先查 `by_index`；
2. 没命中（或没带 `index`）→ 再查 `by_id`；
3. 都没命中 → **新建块**（`started = true`），并把 `index` / 非空 `id` 登记进两个表；
4. 命中已有块 → 把分片里"块上还没有的" `id` / `name` **补写**进去；晚到的 `id` 还要登记进 `by_id`，否则下一片只带 id 时会误开新块；
5. 参数片段追加到该块的原始文本，`delta` 原样上报（**不解析**）。

一句话记法：**"查两次 → 要么新建并登记，要么补写再追加"**。

### 2.3 Rust 侧的关键设计选择：map 里存下标，不存引用

参考实现（TS）里 `toolCallBlocksByIndex: Map<number, ToolCall>` 存的是**对象引用**，所以"补写晚到的 id"就是在原对象上赋值。Rust 里如果照抄成 `HashMap<u32, &mut ToolCall>`：

- 借用检查器不允许同时持有多个 `&mut`（`by_index` 和 `by_id` 指向同一个块）；
- 往 `Vec<ToolCall>` 里 push 新元素会让已有引用失效（reallocation）。

所以脚手架给的是 `HashMap<u32, usize>`（下标）。**这是本关唯一真正的"语言差异"**：所有权把"对象图"压平成"数组 + 下标表"，而这也正是 `Vec` + `HashMap` 组合在 Rust 里最惯用的形态。

### 2.4 三个不变量

- **同一 payload 里的多个分片按数组顺序处理**（数组顺序就是参数拼接顺序）。
- `delta` 必须是提供方给的**原始片段**，不允许提前解析或改写——增量 JSON 快照是 Stage 04 的事。
- 流式过程中参数只攒文本；`finish()` 才解析。**空文本 = 空对象 + 无错误**（工具没参数是合法的）；解析失败 / 非对象 → 空对象 + `arguments_error`。

### 2.5 真实世界的坑（上游 issue，说明"为什么规则要这么绕"）

- `duplicate tool-call stream index silently concatenates two tool calls' arguments`：某些 provider **复用同一个 `index`** 给两个不同 id 的调用，结果两段参数被拼到一起。上游的处理方式是"新 id 出现时以 id 为准另开一块"——正是判定规则第 3、4 条的动机。
- `streamed tool-call arguments are discarded when the provider echoes an empty custom: {}`：provider 在普通 function 调用里塞一个空 `custom: {}`，如果实现只看 `custom` 就丢参数。本关直接忽略 `custom` 分支，规避了这个坑（也意味着 grammar 工具不在本关范围内）。

### 2.6 Source vs. Target Lens

- **Reference Implementation**:
  - `packages/ai/src/api/openai-completions.ts`（`StreamingToolCallDelta`、`toolCallBlocksByIndex`、`toolCallBlocksById`、`ToolCallState`、`ensureToolCallBlock`）
  - 同文件（`finishBlock` 的 `toolCall` 分支：`Object.assign(block, input.arguments.finish())` 之后再发 `toolcall_end`）
  - `packages/ai/src/utils/json-parse.ts`（`parseToolCallArguments`：**收尾解析**，坏参数 → `arguments = {}` + `argumentsError`；另有 `parseStreamingJson`，Stage 04 才用）
  - `packages/ai/src/utils/streaming-json.ts`（`ToolCallArgumentsStream`：参考实现的**增量**参数解析器，Stage 04 才用）
- **How the source does it**（已按 v1.7.0 源码核对）: `ensureToolCallBlock` 先按 `streamIndex` 查 `toolCallBlocksByIndex`，查不到再按 `toolCall.id` 查 `toolCallBlocksById`；都查不到就新建块、登记两个 map、push `toolcall_start`，并返回 `{ block, state }`。命中后补写 `id` / `name`，把 `function.arguments` 交给 `state.input.arguments.append(delta)`（`ToolCallArgumentsStream`），让 `arguments` **每一帧都可用**（→ Stage 04 的主题）。收尾时 `input.arguments.finish()` 合并进块，再发 `toolcall_end`。
- **当前上游比本关多出来的东西（本关刻意忽略）**：`ToolCallInput` 还支持 grammar / custom 工具（`custom: { name, input }` 分支、`GrammarToolInputJsonBuffer`）、思考块的 replay 数据（`applyStreamedReplayData`）、OpenRouter 的 `native_finish_reason`。这些在 Rust 侧都不影响"双索引归并"这个核心。
- **How the target language/runtime differs**：
  - TS 里 `blocks` 是对象数组、map 存的是**对象引用**，所以"补写 id"是直接改对象；Rust 里必须存**下标**（`HashMap<u32, usize>`），否则撞借用检查器——本关脚手架已经给出这个形状（见 2.3）。
  - 参考实现的流式中间态是块上的临时字段 / side map（`ToolCallState`），`finishBlock` 里 `delete` / `states.delete` 掉；Rust 里用并列的 `partial_args: Vec<String>` 承载，`finish(self)` 消费自己天然完成清理。
  - 参考实现每帧都用 `ToolCallArgumentsStream` 解析半截 JSON；本关**不做**这件事，`finish()` 一次性解析（Stage 04 再把"实时快照"补上，届时会替换掉这个简化）。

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
- **Variation C（真实世界的坑，来自上游 issue）**：同一帧里两个元素**复用同一个 `index`**、但 `id` 不同（`{index:0,id:"call_x"}`,`{index:0,id:"call_y"}`），随后各自来参数分片。要求最终是**两个**块而不是一个被拼坏。参考实现靠"以 id 为准另开一块"处理——你的判定规则能天然覆盖吗？不能的话说明第 3、4 条你只实现了一半。
- **口头机制题**：为什么 `by_id` 里必须存 `usize` 下标而不是 `&mut ToolCall`？如果存引用，第 4 条规则（补写晚到的 id）会遇到什么编译错误？
- 可以明确说"跳过 transfer"；跳过会单独记录并在 Stage 04（增量 JSON 参数快照）自然复检。

## 7. Reference Pointers

- 参考实现：`packages/ai/src/api/openai-completions.ts#ensureToolCallBlock`、`#finishBlock`
- Rust 文档：`HashMap::entry().or_insert()`、`Vec::push_str`（在 `String` 上）、`serde_json::Value::Object`、`u32::try_from`
- 可选阅读：`serde_json::from_str::<Value>` 与 `Value::as_object` 的区别（本关 `arguments` 的类型是 `Map<String, Value>`，不是 `Value`）
