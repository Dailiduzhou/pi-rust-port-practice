# Stage 03: 工具调用流式聚合

> **Scaffolding Tier**: `early + API cheat-sheet`（Axis A 保持本关已提交的 `early` 骨架，Axis B 保留正交 Rust API 小抄；从 Stage 04 起按约定淡出至 `mid + API cheat-sheet`） | **Primary Concept**: 用**稳定键**（`index` / `id` 双索引）把乱序、不完整分片归并成实体对象 | **Playbook Lens**: `reference-port + language-feature`

## 1. Why This Stage Exists & Learning Goal

- **当前缺口 / 失败模式**: 目前 `OpenAiSseAdapter` 只能把 SSE 载荷变成正文（`text`）和思考（`thinking`）事件。一旦模型决定调用工具，OpenAI 流会吐出一连串零碎的 `tool_calls[]` 分片——参数是逐 token 切开的半截 JSON，且并行调用会交错、`id` 可能晚到、部分后续分片甚至不带 `index`。没有双索引实体归并层，工具调用要么完全缺失，要么拼成损坏的 JSON。
- **在整条路线中的位置**: 承接 Stage 01 的 `AssistantMessageEventStream` 与 Stage 02 的 `SseDecoder`（两层直接复用，不改动），补齐 OpenAI 流中“工具调用块”的核心能力；它直接解锁 Stage 04（实时未闭合 JSON 参数快照）和 Stage 05（工具流异常与断流终结）。
- **跳过或绕过的代价**: 下表列出了真实生产中最常见的五类归并缺陷——每一种都会让上层 agent 回合崩溃，也分别对应本关的验收测试：

  | 失败模式 | 真实后果 | 抓它的测试 |
  | :--- | :--- | :--- |
  | 每片都新建一个块（只按到达顺序 push） | 一次调用碎成 3 个半截调用 | `arguments_snippets_are_concatenated_in_order` |
  | 只按 `index` 查找 | 后续只带 `id` 的分片被错建成新块 | `id_only_fragments_attach_to_the_existing_block` |
  | 只按 `id` 查找 | 首片未带 `id` 时后续分片无法归并 | `late_arriving_id_is_written_back_and_registered` |
  | 交错的两个 `index` 共用参数缓冲 | 两个工具的参数互相污染，全变非法 JSON | `interleaved_indices_do_not_mix_arguments` |
  | 收尾解析出错就 panic 或静默吞错 | 进程崩溃，或上层拿着空参数误执行工具 | `broken_arguments_text_records_an_error` |

- **Learning Goal**: 在分片交错（`index` 0/1 穿插、同帧多元素）、键不完整（只带 `id`、`id` 晚到、首片参数为空串）、参数为半截或非法 JSON（含非对象 JSON）同时出现时，你能独立实现 `parse_tool_call_fragments` 与 `ToolCallBuilder`，产出 `id` / `name` / `arguments` 与 `toolcall_start` / `toolcall_delta` / `toolcall_end` 事件均与参考实现一致的结果。
- **Revisited from earlier stages**: Stage 01 事件流与 Stage 02 `SseDecoder` 全程复用，验证增量分片透传链路。
- **本关刻意不做**: 实时增量 JSON 快照（让每帧 `partial.arguments` 可用）→ Stage 04；参数修复（`repairJson`）、错误事件与缺失 `finish_reason` 终结 → Stage 05；实际工具执行与回灌 → 不在移植范围内。

## 2. Background Knowledge & Core Concept

### Knowledge Calibration Note *(2026-11-29 已重校准)*
- **Assumed solid（1 行衔接）**: Stage 01 共享事件流与 Waker 唤醒、Stage 02 增量 SSE 切帧与基础 `serde_json::Value` 索引。
- **Focused Refresher（自述有基础，待本关实证）**: Rust 所有权下用 `Vec` + `HashMap<Key, usize>`（下标表）替代多路 `&mut` 引用；关注“晚到 `id` 回填并登记”时的借用与索引一致性。
- **Unpacked here（已确认较陌生，零剧透完整入门）**: OpenAI `tool_calls[]` 在 Agent 回合中的位置、参数为何是字符串分片、字段携带矩阵与真实上游多键冲突案例。
- *(动手过程中若对任意协议字段或 Rust 借用边界仍有疑惑，随时停下来展开讨论，不必硬扛。)*

### Background Knowledge Supplement *(Calibrated to Learner Level — Zero-Spoiler)*

#### 1-Line Bridge（衔接前两关）
Stage 02 已经把任意字节分片切成了完整的 `data:` JSON 字符串，Stage 01 提供了异步事件流出口；本关夹在两者之间，专门把单帧里的 `choices[0].delta.tool_calls[]` 聚合成 `ToolCall` 实体。

#### Compact Primer：OpenAI `tool_calls` 流式协议与领域规则

**1. 这一层在 Agent 回合里的位置**（你正在写第 ③ 步）：

```text
①  请求：messages + tools（JSON Schema 列表）→ POST /chat/completions  (stream: true)
②  响应：SSE 字节流  ──Stage 02 的 SseDecoder──▶  data: {...} JSON 载荷
                                                        │
③  聚合：正文/思考 → 文本块；tool_calls 分片 → ToolCall 块   ← 本关
                                                        │
④  事件：text_delta / toolcall_delta / toolcall_end / done  (Stage 01 的流)
                                                        │
⑤  上层：agent 循环读完 done.reason == "toolUse"，把每个 ToolCall 拿去真正执行
                                                        │
⑥  回灌：role="tool", tool_call_id=<ToolCall.id>, content=<执行结果> → 下一轮请求
```

第 ⑤⑥ 步解释了**为什么 `id` / `name` / `arguments` 绝不能串**：工具结果回灌时，`tool_call_id` 是模型识别“这份输出对应哪次调用”的唯一匹配键；`id` 丢了或串了，整轮对话协议直接报错。

**2. 为什么参数是“字符串分片”而不是结构化 JSON**：
LLM 本质上是逐 token 生成文本的。当模型要输出 `{"path":"a.txt"}` 时，服务端按 tokenizer 边界把这段**字符串**流式吐出，切分点与 JSON 语法毫无关系：

```text
帧1  ""            ← 首帧通常先宣告工具 id 与 name，参数尚未开始
帧2  {"pat
帧3  h":"a.t
帧4  xt"}
```

任意单片都不是合法 JSON。因此流式过程中 `toolcall_delta` 必须把原始文本片段原样上报，待收尾（`finish()`）再统一解析成 JSON 对象（Stage 04 才会引入“半截 JSON 实时快照”）。

**3. 报文结构：`choices[0].delta.tool_calls[]` 字段携带矩阵**：

| 字段 | 常见携带时机 | 说明 |
| :--- | :--- | :--- |
| `index` | 通常每片都带 | **流式下标**，区分并行调用的第 0/1/2 个工具（可能交错到达） |
| `id` | 通常首片带 | 工具调用唯一标识（如 `call_abc123`）；**部分 provider 会晚几帧才给，或后续分片仅带 `id`** |
| `type` | 通常首片带 | 恒为 `"function"`（部分 provider 省略） |
| `function.name` | 通常首片带 | 函数名；部分 provider 会在后续分片重复携带 |
| `function.arguments` | 几乎每片都带 | **参数原始文本片段**，可能为空串 `""`，可能是半截 JSON |
| `custom` | 少数 provider | grammar / custom 工具输入（参考实现支持，本关刻意忽略） |

注意：单个 SSE payload 的 `tool_calls` 数组中**可以包含多个元素**——既可能是不同 `index` 的并行调用，也可能是同一个 `index` 的两段参数挤在同一帧里，必须按数组顺序逐个处理。

**4. 真实世界的坑（上游 issue，解释为什么规则不能只看 `index`）**：
- *复用 `index` 拼坏参数*：部分兼容接口会把同一个 `index` 复用给两个不同 `id` 的调用；若盲目只按 `index` 合并，两段参数会拼成非法 JSON（本关 Transfer Variation C 会专门检验这个边界）。
- *空 `custom: {}` 丢参数*：部分接口会在普通 function 调用中额外附带空 `custom: {}`；本关忽略 `custom` 分支，天然避开该坑。

#### Focused Refresher：Rust 所有权视角（为什么 map 存下标而不存引用）
参考实现（TS）里 `toolCallBlocksByIndex: Map<number, ToolCall>` 存的是**对象引用**，`by_index` 和 `by_id` 可以同时指向同一个对象并直接原地修改。在 Rust 中，若尝试把两张表写成 `HashMap<u32, &mut ToolCall>` 与 `HashMap<String, &mut ToolCall>`，会撞上两条核心规则：
1. **别名可变性限制**：两个 map 无法同时持有指向同一块的 `&mut` 引用；
2. **容器扩容失效**：`blocks: Vec<ToolCall>` 在 `push` 新元素时可能重新分配内存，使已有元素引用全部悬垂。

因此 Rust 最惯用的形态是把“对象图”压平为**数组（`Vec`）+ 下标表（`HashMap<Key, usize>`）**：两张 map 只存 `usize` 位置，真正读写时再通过 `blocks[i]` 和 `partial_args[i]` 各自独立借用。

#### `MergeOutcome`：单次归并的结果，不是最终工具调用

`ToolCallFragment` 是输入，描述**提供方这次送来了什么**；`MergeOutcome` 是 `merge` 更新归并器后交给适配器的返回值，描述**这片落到哪一块、是不是新块、这次追加了什么**。完整 `ToolCall` 的最终参数等 `finish()` 才会解析。

| 字段 | 含义 | 适配器拿它做什么 |
| :--- | :--- | :--- |
| `index: usize` | 归并器内部 `blocks` 的下标，不是报文的 `ToolCallFragment.index` | 加上第一个工具块在 `partial.content` 中的起始下标，得到事件的 `content_index` |
| `started: bool` | **本次**是否新建了块，而不是有没有收到 `id` 或参数 | 只有 `true` 才先发 `toolcall_start` |
| `delta: String` | **本次**追加的参数文本，不是累积文本，也不是解析后的对象。没带参数或参数为空串时，这里都是空串 | 每次归并都发 `toolcall_delta`，空串也照发 |

例如，归并器起初为空，消息里已有一个文本块。第一个工具分片带报文 `index = 7`、`id = "call_x"`、空参数；它的内部下标是 `0`，事件下标是 `1`，所以先发 `start` 再发空的 `delta`。下一片只带同一 `id` 和参数文本 `{}`，仍对应内部下标 `0` 和事件下标 `1`，但只发 `delta`，不再发 `start`。这层分工让 `merge` 只负责归并，不必知道 SSE 事件怎么发。

### Core Concept & Invariants

核心问题不是“拼字符串”，而是**先判定“当前分片归属哪一个实体块”**。面对四种真实分片形态：

```text
帧1  {"index":0,"id":"call_a","function":{"name":"read_file","arguments":""}}   index + id + name
帧2  {"index":0,"function":{"arguments":"{\"path\":"}}                         只有 index
帧3  {"id":"call_a","function":{"arguments":"\"a.txt\"}"}}                     只有 id（无 index）
帧4  {"index":1,...},{"index":1,...}                                           同帧多个分片
```

**双索引归并契约（协议不变量）**：
1. **主键优先 + 兜底键回查**：`index` 是 OpenAI 分片的主键，先通过 `by_index` 定位；未命中（或分片未带 `index`）时，再通过非空 `id` 回查 `by_id`。
2. **首次创建 vs 已有回填**：双键都未命中时才新建块（首次创建标记 `started = true`）并把分片携带的 `index` 与非空 `id` 登记入表；若命中已有块，需把块上尚缺失（为空串）的 `id` / `name` 回填进去，且**晚到的 `id` 必须同步登记进 `by_id`**，否则后续只带 `id` 的分片会误开新块。
3. **原始分片透传**：同一 payload 的分片严格按数组顺序归并；`arguments` 片段原样追加到对应块的原始文本缓冲区，`MergeOutcome::delta` 返回本次原始片段（即使为空串也不丢弃、不提前解析）。
4. **收尾解析语义**：`finish(self)` 消费 builder 并将原始文本解析为 JSON 对象（`Map<String, Value>`）。空文本表示“无参工具”，是合法的（空对象且 `arguments_error: None`）；JSON 语法错误或解析结果不是 JSON 对象（如数组/字符串/数字）时，保留空对象并在 `arguments_error` 中记录原因。

### Source vs. Target Lens

- **Reference Implementation**（v1.7.0 核对）:
  - `packages/ai/src/api/openai-completions.ts`（`StreamingToolCallDelta`、`toolCallBlocksByIndex`、`toolCallBlocksById`、`ToolCallState`、`ensureToolCallBlock`）
  - 同文件（`finishBlock` 的 `toolCall` 分支：`Object.assign(block, input.arguments.finish())` 后再发 `toolcall_end`）
  - `packages/ai/src/utils/json-parse.ts`（`parseToolCallArguments`：收尾解析，坏参数 → `arguments = {}` + `argumentsError`；另有 `parseStreamingJson` 留待 Stage 04）
  - `packages/ai/src/utils/streaming-json.ts`（`ToolCallArgumentsStream`：增量解析器，Stage 04 主题）
- **How the source does it**: `ensureToolCallBlock` 先查 `toolCallBlocksByIndex`，未命中再查 `toolCallBlocksById`，均未命中则新建块并同时登记两个 Map、发出 `toolcall_start`；命中后回填缺失的 `id`/`name`，再把参数片段交给 `ToolCallArgumentsStream` 实时刷新 `arguments`；收尾时 `finish()` 写回最终结果并发 `toolcall_end`。
- **上游比本关多出且刻意忽略的部分**: grammar / custom 工具分支（`custom: { name, input }`）、思考块 replay 数据、OpenRouter `native_finish_reason`。
- **How the target language/runtime differs**:
  - TS 用对象引用 Map 直接就地改属性；Rust 用 `Vec` + `HashMap<Key, usize>` 规避借用冲突与悬垂引用。
  - TS 把流式中间状态存在 side map 里并在 `finishBlock` 中手动 `delete`；Rust 用并列的 `partial_args: Vec<String>` 承载，`finish(self)` 按值消费自身天然完成生命周期清理。
  - 参考实现每帧解析半截 JSON，本关先在 `finish()` 一次性解析，Stage 04 再替换为增量快照。

## 3. New Observable Behavior

- `cargo test -p pi-ai-core --test tool_calls` → `12 passed`（分片解析、双索引归并、交错 `index`、只带 `id`、晚到 `id`、合法空参、坏 JSON 与非对象参数报错）。
- `cargo test -p pi-ai-core --test tool_calls_events` → `4 passed`（事件序列 `start → toolcall_start/delta/... → toolcall_end → done`、`delta` 原始透传、最终消息含两个解析好的 `ToolCall`、`done.reason == ToolUse`）。
- 全量：`cargo test -p pi-ai-core` → `53 passed`（前两关 37 + 本关 16）。

## 4. Code Entrypoints & Implementation Scope

### What You Implement (Learner Owns)

`crates/pi-ai-core/src/tool_calls.rs`，3 个入口（**建议实现顺序：STEP 3 → STEP 1 → STEP 2**）：

| STEP | 函数 | 契约职责 |
| :--- | :--- | :--- |
| 3 | `parse_tool_call_fragments(data) -> Vec<ToolCallFragment>` | 从 `choices[0].delta.tool_calls[]` 提取分片（`index` 收窄为 `u32`，`name`/`arguments` 取自 `function` 子对象）；坏 JSON / 无字段返回空 Vec；四字段全 `None` 跳过；保留 `arguments: Some("")` |
| 1 | `ToolCallBuilder::merge(&mut self, fragment) -> MergeOutcome` | **本关核心**：按 `by_index` → `by_id` 双索引查找；未命中新建并登记，命中回填缺失的 `id`/`name`（晚到 `id` 同步登记 `by_id`）；追加原始参数文本并返回 `MergeOutcome` |
| 2 | `ToolCallBuilder::finish(self) -> Vec<ToolCall>` | 逐块解析累积参数文本为 `JsonObject`（`Map<String, Value>`）；空串合法，解析失败或非对象记 `arguments_error` 并保持空对象 |

- **Design freedom**（Axis A：`early` 档）：`ToolCallFragment`、`MergeOutcome`、`ToolCallBuilder { blocks, partial_args, by_index, by_id }`、`new()`、`blocks()`/`len()`/`is_empty()` 与三个函数签名均已就位，专注实现核心归并、提取与解析逻辑，不要改动公开签名（`src/openai_sse.rs` 依赖它们）。*(注：从 Stage 04 起 Axis A 将淡出至 `mid` 档，由你自主设计内部结构。)*
- **Orthogonal API cheat-sheet**（Axis B — 无关玩具示例，防正交 API 查文档卡顿）:
  ```rust
  // 1. 窄化整数转换（u64 -> Option<u32>）
  let small: Option<u32> = big_u64.and_then(|n| u32::try_from(n).ok());

  // 2. HashMap 查询复制下标（Copy 类型可用 .copied()）
  let idx: Option<usize> = map.get(&key).copied();
  map.insert(key, idx_val);

  // 3. 解析 JSON 并区分是否为 Object（Map<String, Value>）
  match serde_json::from_str::<serde_json::Value>(raw_text) {
      Ok(serde_json::Value::Object(obj)) => { /* obj: Map<String, Value> */ }
      Ok(_) => { /* 是数组/数字/字符串，不是对象 */ }
      Err(err) => { /* 语法错误: err.to_string() */ }
  }

  // 4. 按值配对消耗两个等长 Vec
  let pairs: Vec<_> = vec_a.into_iter().zip(vec_b).collect();
  ```

### What Is Prepared for You (Scaffold & Harness)

- `crates/pi-ai-core/fixtures/chat_completions_tool_calls.sse`：6 帧真实形状响应（`call_a` 三片 + 同帧塞两个 `call_b` 分片 + `finish_reason:"tool_calls"` + `[DONE]`）。
- `crates/pi-ai-core/src/openai_sse.rs`：适配器已接入工具调用分支（不含 `tool_calls` 的 payload 快速短路，确保 Stage 02 测试不受本关 `todo!()` 影响）。
- `crates/pi-ai-core/tests/tool_calls.rs`（12 个单元测试）+ `crates/pi-ai-core/tests/tool_calls_events.rs`（4 个事件流集成测试）。

## 5. Acceptance Command & Anti-Bypass Criteria

- **Run command**:
  ```bash
  cargo test -p pi-ai-core --test tool_calls          # 12 passed
  cargo test -p pi-ai-core --test tool_calls_events   # 4 passed
  cargo test -p pi-ai-core                            # 53 passed（全量回归）
  ```
- **Suggested narrow focus**（先拿小窗口绿灯）:
  ```bash
  # 1) 先只跑 STEP 3 的 3 个分片解析测试
  cargo test -p pi-ai-core --test tool_calls parse_fragments
  # 2) 再拿第一条归并 + 收尾绿灯
  cargo test -p pi-ai-core --test tool_calls arguments_snippets_are_concatenated_in_order
  ```
- **Expected result**: `tool_calls` 12 passed、`tool_calls_events` 4 passed、全量 53 passed，且 `cargo clippy -p pi-ai-core --all-targets` 零警告。
- **Anti-bypass invariant**:
  - 禁止“按到达顺序新建块”：`id_only_fragments_attach_to_the_existing_block` 与 `late_arriving_id_is_written_back_and_registered` 要求准确命中已有块而非新增块。
  - 禁止只维护单索引：只靠 `index` 会让纯 `id` 分片分裂；只靠 `id` 会让首片缺 `id` 时归并失败。
  - 禁止提前解析或改写 `delta`：`tool_call_deltas_carry_the_raw_argument_snippets` 逐条校验原始片段（含首片空串）。
  - 禁止硬编码 fixture 里的 `call_a` / `read_file` / `{"path":"a.txt"}`。
  - 收尾参数必须真正走 `serde_json` 解析：坏 JSON 与非对象 JSON 均须得到空对象且记录 `arguments_error`。

## 6. Transfer Challenge *(Unlocked after Functional Pass)*

验收通过且 diff 审查确认无绕过后，从以下变体中选 1 个（约 10–15 分钟）+ 回答口头机制题：

- **Variation A（键桥接，推荐）**：先来一个只有 `id` 无 `index` 的分片，再来一个只有 `index` 无 `id` 的分片，或首片只带 `id`、后续带 `index` + 同 `id`——验证双表同步登记（若命中 `by_id` 时忘了把新出现的 `index` 补登进 `by_index`，再后续只带 `index` 的分片就会分裂成新块）。
- **Variation B（`index` 乱序与空参数穿插）**：`index: 1` 先于 `index: 0` 首次出现，且中途穿插 `arguments: Some("")` 分片；验证 `blocks` 按首次出现顺序排列且参数各自完整。
- **Variation C（真实上游坑：同 `index` 不同 `id` 复用）**：同一帧或先后出现 `{index: 0, id: "call_x"}` 与 `{index: 0, id: "call_y"}` 两个不同 `id` 但复用同一 `index` 的调用，要求拆成两个独立块而非互相污染参数。
- **口头机制题**：为什么 `by_index` / `by_id` 里必须存 `usize` 下标而不是 `&mut ToolCall`？若尝试存 `&mut ToolCall`，在“命中后回填晚到 `id`”或“新建块 `push` 进 `Vec`”时会触发哪两条 Rust 借用/所有权规则？
- *(你可以明确选择跳过 transfer；跳过会单独记录，并在 Stage 04 增量 JSON 快照中自然复检。)*

## 7. Reference Pointers

- 参考实现（v1.7.0 核对）：`packages/ai/src/api/openai-completions.ts`（`ensureToolCallBlock`、`finishBlock`）、`packages/ai/src/utils/json-parse.ts`（`parseToolCallArguments`）
- Rust 文档：`HashMap::get` / `HashMap::insert` / `HashMap::entry`、`String::push_str`、`u32::try_from`、`serde_json::Value::Object`、`serde_json::Map`
- 可选对比：`serde_json::from_str::<Value>` 与 `Value::as_object` / 模式匹配 `Value::Object(map)` 的所有权差异（本关 `ToolCall::arguments` 类型是 `Map<String, Value>`，匹配移出可避免多一次 `clone`）
