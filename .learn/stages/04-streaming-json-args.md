# Stage 04: 增量 JSON 参数快照

> **Scaffolding Tier**: `mid + API cheat-sheet`（**首次淡出至 `mid` 档**：Axis A 只固定公开入口与黑盒契约测试，内部数据结构与状态机由你自主设计；Axis B 保留无关示例的正交 Rust API 小抄） | **Primary Concept**: 面向未闭合、转义截断与嵌套容错的**增量/半截 JSON 状态机建模** | **Playbook Lens**: `reference-port + language-feature`

## 1. Why This Stage Exists & Learning Goal

- **当前缺口 / 失败模式**: Stage 03 已经把零碎的 `tool_calls` 分片稳稳归并成 `ToolCall`，但参数文本一直躺在 `partial_args` 里，直到流结束调用 `finish()` 才解析。这意味着当模型调用 `write_file` / `edit_file` 生成几百行代码参数时，整整几十秒流式输出期间，每条 `toolcall_delta` 事件携带的 `partial.arguments` 都是空对象 `{}`——上层 UI 没法实时展示“正在写哪个文件、已经生成到哪一行”，也没法提前做参数预览或早停校验。
- **在整条路线中的位置**: 直接建立在 Stage 03 的 `ToolCallBuilder` 与 `OpenAiSseAdapter::sync_tool_call_blocks()` 之上（适配器每帧其实已经把 `builder.blocks()` 同步进 `partial` 了，只差 `blocks[i].arguments` 实时刷新）；同时它会被 **Stage 07（Anthropic `input_json_delta`）直接复用**，也是全路线第一次在纯同步问题上把设计脚手架降到 `mid` 档——让你专心练自主状态机建模，而不用同时撞异步/`Pin` 墙。
- **跳过或绕过的代价**: 下表是流式参数快照最常见的五类失效模式——每一种在真实 coding agent 里都会直接把 UI 预览打空甚至让进程 panic：

  | 失败模式 | 真实后果 | 抓它的测试 |
  | :--- | :--- | :--- |
  | 只调标准 `serde_json::from_str`，失败就返回 `{}` | 整段生成过程中 `partial.arguments` 永远是 `{}`，只在最后一帧突然跳出 | `unclosed_string_value_is_closed_and_visible`、`tool_call_delta_events_expose_live_partial_arguments_before_end` |
  | 暴力在末尾拼 `"}` 而不跟踪字符串/转义状态 | 代码参数里的 `\"`、`\\`、`fn f() { [1] }` 或末尾悬空 `\` 直接把 JSON 拼炸 | `escaped_quotes_and_backslashes_inside_strings`、`trailing_dangling_backslash_does_not_break_string`、`brackets_inside_strings_do_not_corrupt_nesting` |
  | 按字节下标直接截断或回退 | 中文、emoji 处切在 UTF-8 多字节中间，直接 runtime panic | `multibyte_utf8_in_unclosed_string_is_preserved`、`every_char_prefix_is_panic_free_and_preserves_completed_fields` |
  | 遇到尾随逗号、半截键名或半截数字/字面量就整段放弃 | 前面已经完整收到的 `"path": "src/main.rs"` 频繁闪烁消失变回 `{}` | `trailing_comma_incomplete_key_or_missing_value_keeps_prior_fields`、`every_char_prefix_is_panic_free_and_preserves_completed_fields` |
  | `finish()` 失败时忘记清空流式期留下的部分快照 | 坏 JSON 参数把半截旧快照当成合法结果交给了上层工具执行 | `broken_final_arguments_clears_earlier_partial_snapshot` |

- **Learning Goal**: 在参数文本于任意 UTF-8 字符边界、未闭合字符串、转义符、嵌套对象/数组、尾随逗号、半截字面量或非法根处截断/出错时，你能独立设计内部状态模型并实现 `parse_streaming_json` 与 `ToolCallBuilder` 的实时快照集成，让每条 `toolcall_delta` 的 `partial.arguments` 实时可读、不 panic，且收尾失败时绝不残留脏快照。
- **本关刻意不做**: 截断的 `\uXXXX` Unicode 转义修复与增量缓存优化留给本关 Transfer Challenge；非标准 JSON5/单引号/未加引号键的通用 `repairJson` 不在核心目标内；异步流驱动、取消安全与错误终结 → Stage 05；`Pin` 投影 → Stage 06。

## 2. Background Knowledge & Core Concept

### Knowledge Calibration Note
- **Assumed solid（1 行衔接）**: Stage 01 事件流、Stage 02 增量 SSE 切帧、Stage 03 `ToolCallBuilder` 双索引归并与 `serde_json::Map<String, Value>` 移出。
- **Unpacked here（首次接触，零剧透入门）**: 半截 JSON 在哪些位置会被 token 边界切开、为什么“词法状态（字符串/转义）+ 结构状态（容器栈）”缺一不可、以及“修补可闭合前缀” vs “直接写手写递归下降容错解析器”两条主流建模思路的权衡。
- **Quick Readiness Check（开工前可随时告诉我你的把握度）**:
  - 这是第一关 **`mid` 档**（没有预设内部 struct 字段），你对“自己先画状态转移/数据表示，再拆分小函数写解析”节奏感觉如何？（很顺手 / 先聊一下设计方案再写 / 希望加一个拆解提醒？）

### Background Knowledge Supplement *(Calibrated to Learner Level — Zero-Spoiler)*

#### 1-Line Bridge（衔接 Stage 03）
Stage 03 已经让 `OpenAiSseAdapter` 在每次 `tool_calls.merge(fragment)` 后调用 `sync_tool_call_blocks()` 把 `builder.blocks()` 拷贝进事件快照 `partial`；现在 `blocks[i].arguments` 一直停在空对象，本关要让它在每次 `merge` 时都实时反映当前已收到的半截 JSON。

#### Compact Primer：半截 JSON 会在哪些切点卡住标准解析器？

标准 JSON 解析器（如 `serde_json::from_str`）要求**完整闭合**的语法树。而 LLM 逐 token 输出一个工具调用对象时，前缀会依次经过所有“半成品状态”。拿下面这个真实调用举例：

```text
完整 JSON: {"path":"src/a.rs","lines":[1,2],"ok":true}
```

按时间推进，前缀会依次撞上 **6 类截断位置**：

| 阶段 | 前缀示例 | 标准 `serde_json` 为何报错 | 期望的实时快照 |
| :--- | :--- | :--- | :--- |
| ① 根刚开 / 半截键 / 缺冒号 / 缺值 | `{`、`{"pa`、`{"path"`、`{"path":` | 键值对没写完 | `{}`（若前面已有完成字段如 `{"a":1,"b":`，必须保住 `{"a": 1}`！） |
| ② 未闭合字符串值 | `{"path":"src/a.` | 缺闭合 `"` 与 `}` | `{"path": "src/a."}` |
| ③ 字符串内转义与悬空反斜杠 | `{"s":"a\"b`、`{"s":"a\` | `\"` 不是结束符；末尾单个 `\` 后面缺转义目标字符 | `{"s": "a\"b"}`、`{"s": "a"}`（丢掉末尾悬空 `\`） |
| ④ 字符串内出现括号 | `{"code":"fn f() { [1]` | `{` `[` 在引号里只是普通字符，绝不能当嵌套容器 | `{"code": "fn f() { [1]"}` |
| ⑤ 嵌套容器 + 尾随逗号 | `{"items":[{"k":"v"},` | 合法 JSON 不允许尾随逗号，且 `]` 与 `}` 都未闭合 | `{"items": [{"k": "v"}]}` |
| ⑥ 半截数字或字面量 | `{"a":1,"n":-`、`{"a":1,"n":1.`、`{"a":1,"ok":tr` | `-`、`1.`、`tr` 都不是合法 JSON token | `{"a": 1}`（不臆造 `true`，丢弃未完成项并保住已完成字段） |

注意 **“已合法数字前缀”** 与 **“非法半截数字”** 的差别：
- `{"a":1,"n":42` 补上 `}` 后 `42` 本身就是合法 JSON 数字 → `{"a": 1, "n": 42}`；
- `{"a":1,"n":1.` 或 `{"a":1,"n":-` 补上 `}` 后依然是非法 JSON → 不应让整段退化为 `{}`，而应丢弃这个未完成的键值对，保住 `{"a": 1}`。

### Core Concept & Invariants

解决半截 JSON 解析，业界通常有两条正交的设计路线（你可以自由选其一，提前看清两者的工程权衡再落笔）：

1. **路线 A：状态扫描 + 补齐/回退修剪 → 交给 `serde_json::from_str`**
   - 一次字符扫描维护两个正交状态：
     - **词法态**：当前是否在字符串内？前一个字符是不是未配对的转义反斜杠 `\`？
     - **结构态**：当前未闭合的容器栈（`Object` / `Array`）。
   - 依据扫描结束时的状态，先处理未闭合字符串（含末尾悬空 `\`），再清理掉尾部无法独立闭合的半截尾巴（尾随逗号、半截键、无值冒号、半截数字/字面量），最后按容器栈逆序补齐 `}` / `]`，交给 `serde_json::from_str::<Value>` 解析并提取 `Value::Object`。
   - **权衡提醒**：本关全字符前缀测试包含**嵌套对象内的半截截断**（如 `{"path":"...","meta":{"dry_run":f`）。选路线 A 时，尾部修剪必须能作用于**最内层容器**而不仅是顶层；否则修补串传给 `serde_json::from_str` 会整段失败退回 `{}`，把前面已完成的 `"path"` 也弄丢。
2. **路线 B：手写容错递归下降解析器（Partial JSON Parser，与上游 `partial-json` 同源）**
   - 直接按 JSON 文法写 `parse_object` / `parse_array` / `parse_string` / `parse_value`，在遇到 EOF 时优雅终止当前字符串/容器，遇到不完整键值对或半截数字/字面量时放弃该未完成项并保留已解析字段。
   - **权衡提醒**：代码约 100–150 行、逻辑自洽、天然支持任意深度嵌套且无需二次序列化/解析；但需显式确认根对象闭合后没有多余非空白垃圾字符（见下方不变量 3）。

两条路线都能 100% 满足本关契约，**真正的关键不变量只有四条**：
1. **词法与结构严格分层**：处于字符串内部时，一切 `{` `}` `[` `]` `,` `:` 都是普通数据字符，唯一能改变词法态的是未被转义的 `"` 与 `\`。
2. **UTF-8 字符边界安全**：所有扫描和切片都必须基于 Rust 的 `char` / `char_indices()`（或合法字符边界），绝不对任意 `byte_len - 1` 盲切。
3. **非对象根与不可恢复坏输入永不 panic**：工具参数根必须是 `Value::Object`，其它类型（数组/数字/字符串）、非法结构，以及**根对象闭合后仍残留非空白垃圾字符**（如 `{"a":1}}}`，它不是截断前缀而是坏 JSON）一律安全返回空 `JsonObject`。
4. **流式快照与收尾校验职责分离**：
   - `merge()` 期追求“尽早可读”（容错解析，更新 `blocks[i].arguments`）；
   - `finish()` 期追求“严格把关”（对完整原始文本跑严格 `serde_json::from_str`，一旦失败或非对象，必须**清空**流式期留下的 `block.arguments` 并写入 `arguments_error`）。

### Source vs. Target Lens

- **Reference Implementation**（v1.7.0 核对）:
  - `packages/ai/src/utils/json-parse.ts`（`parseStreamingJson`：先快路径 `JSON.parse`，失败再走 `partial-json` 库；任何异常回退 `{}`）
  - `packages/ai/src/utils/streaming-json.ts`（`ToolCallArgumentsStream`：包装增量参数缓冲与快照更新，并在 `finish()` 做严格最终解析）
  - `packages/ai/src/api/openai-completions.ts`（每收到工具参数分片即更新实时 `arguments` 并发 `toolcall_delta`）
- **How the source does it**: TS 直接调用 npm 社区包 `partial-json`（底层是容错递归下降解析器），遇到 `JSON.parse` 失败时回退到 `parse(partialJson)`，并确保非对象返回 `{}`。
- **How the target language/runtime differs**:
  - 本项目刻意不引入第三方 partial-json crate，而是用纯标准库 + `serde_json` 实现——这能让你直接掌握 JSON 词法/结构状态机建模，并用 Rust 的 `enum`、借用切片和 `char_indices` 写出无 panic、内存安全、可读性极高的容错解析器。
  - Rust 的 `&str` 强制 UTF-8 合法性，切片越界或切在多字节中间会直接 panic，因此扫描器天然逼你区分“字符视图（`chars`）”与“字节偏移（`char_indices`）”。

## 3. New Observable Behavior

- `cargo test -p pi-ai-core --test streaming_json` → `12 passed`（空串、完整对象、未闭合字符串、转义引号/反斜杠、末尾悬空反斜杠、多字节 UTF-8、嵌套对象/数组、字符串内括号、尾随逗号/半截键/无值冒号、半截数字与字面量、非对象/坏根、以及全字符前缀单调不丢字段压测）。
- `cargo test -p pi-ai-core --test streaming_json_events` → `3 passed`（`ToolCallBuilder::merge` 实时更新 `blocks()[i].arguments`；收尾坏 JSON 清空旧快照；端到端 `ToolCallDelta` 事件在 `ToolCallEnd` 之前即可读到递增的 `partial.arguments` 且 `delta` 保持原片）。
- 全量回归：`cargo test -p pi-ai-core` → `72 passed`（前三关 57 + 本关 15），且 `cargo clippy -p pi-ai-core --all-targets` 零警告。

## 4. Code Entrypoints & Implementation Scope

### What You Implement (Learner Owns)

1. `crates/pi-ai-core/src/streaming_json.rs`：实现 `pub fn parse_streaming_json(partial_json: &str) -> JsonObject`（以及你自主设计的内部类型、枚举或辅助函数）。
2. `crates/pi-ai-core/src/tool_calls.rs`：
   - 在 `ToolCallBuilder::merge` 中追加 `partial_args[index]` 后，刷新 `self.blocks[index].arguments` 的实时快照；
   - 检查 `ToolCallBuilder::finish`：当最终严格解析失败或根不是对象时，确保清空流式期留下的 `block.arguments`（不能把脏快照留给调用方）。

- **Design freedom**（Axis A：**`mid` 档**）：
  - 本关只固定 `parse_streaming_json(&str) -> JsonObject` 这一个公开函数签名与黑盒测试契约。
  - 选“状态扫描修补 + `serde_json`”还是“手写容错递归下降解析器”，内部要定义什么 `enum`/`struct`、拆几个私有函数，**完全由你自主设计**。
  - **开工前 4 个设计自问（防空页卡顿，非步骤脚本）**：
    1. 我选路线 A 还是路线 B？核心内部状态（游标/切片/容器栈）如何表示才最干净？
    2. 字符串里遇到 `\"`、`\\`、普通转义（`\n`/`\t`）以及末尾悬空 `\` 时，各自产生什么结果？
    3. 当最内层对象或数组末尾出现尾随逗号、半截键、无值冒号、半截数字（`-` / `1.`）或半截字面量（`tr`）时，怎么只丢弃这一项而不丢弃前面的字段？
    4. 接入 `ToolCallBuilder` 时：`merge()` 每次刷新快照，`finish()` 失败或非对象时怎么保证绝不残留旧快照？
- **Orthogonal API cheat-sheet**（Axis B — 无关玩具示例，防查文档打断思路）:
  ```rust
  // 1. 按 UTF-8 字符遍历，同时拿到精确字节下标（切片绝不切裂多字节字符）
  for (byte_idx, ch) in text.char_indices() {
      let prefix = &text[..byte_idx];
  }

  // 2. 用 Peekable 字符迭代器做前瞻（递归下降常用）
  let mut chars = text.chars().peekable();
  while let Some(&ch) = chars.peek() {
      chars.next();
  }

  // 3. Vec 当栈使用
  let mut stack: Vec<char> = Vec::new();
  stack.push('(');
  let top: Option<&char> = stack.last();
  let popped: Option<char> = stack.pop();

  // 4. 构造 serde_json::Value 与校验合法 JSON 数字切片
  let mut obj = serde_json::Map::new();
  obj.insert("k".to_string(), serde_json::Value::String("v".into()));
  let num_val: Option<serde_json::Value> = serde_json::from_str("42").ok();

  // 5. 清空已有 Map（保留容量，避免脏字段残留）
  map.clear();

  // 6. 字符串按字符安全弹出末尾（不会在多字节 UTF-8 中间 panic）
  let last_ch: Option<char> = buf.pop();
  ```

### What Is Prepared for You (Scaffold & Harness)

- `crates/pi-ai-core/src/streaming_json.rs`：仅含公开函数签名与契约注释的 `mid` 档入口 stub（已由 `src/lib.rs` 重导出）。
- `crates/pi-ai-core/tests/streaming_json.rs`：12 个黑盒契约测试（含全字符前缀单调不丢字段压测）。
- `crates/pi-ai-core/tests/streaming_json_events.rs`：3 个集成契约测试（覆盖 `ToolCallBuilder` 快照刷新、坏收尾清空旧快照、以及 `OpenAiSseAdapter` 端到端 `ToolCallDelta` 实时 `partial.arguments`）。

## 5. Acceptance Command & Anti-Bypass Criteria

- **Run command**:
  ```bash
  cargo test -p pi-ai-core --test streaming_json         # 12 passed
  cargo test -p pi-ai-core --test streaming_json_events  # 3 passed
  cargo test -p pi-ai-core                               # 72 passed（全量回归）
  cargo clippy -p pi-ai-core --all-targets               # 零警告
  ```
- **Suggested narrow focus**（先拿小窗口绿灯再逐步补齐边界）:
  ```bash
  # 1) 先跑通最简单的完整对象 + 未闭合字符串
  cargo test -p pi-ai-core --test streaming_json unclosed_string_value_is_closed_and_visible
  # 2) 再啃转义、嵌套与尾随截断
  cargo test -p pi-ai-core --test streaming_json --no-fail-fast
  # 3) 最后接进 ToolCallBuilder 跑通事件流
  cargo test -p pi-ai-core --test streaming_json_events
  ```
- **Expected result**: `streaming_json` 12 passed、`streaming_json_events` 3 passed、全量 72 passed，`clippy` 零警告。
- **Anti-bypass invariant**:
  - 禁止只在 `from_str` 失败时直接返回空对象（`unclosed_string_value_is_closed_and_visible` 与 `every_char_prefix_is_panic_free_and_preserves_completed_fields` 会直接暴露）。
  - 禁止硬编码测试里的字段名或固定字符串。
  - 禁止在未闭合字符串/嵌套中用盲目 `byte_len - 1` 切片（多字节 UTF-8 必崩）。
  - `ToolCallDelta.delta` 必须继续透传原始参数片段，不得因为引入了快照解析而改写 `delta`。
  - `finish()` 解析失败时必须清空 `arguments`，不得保留流式阶段的半截快照。

## 6. Transfer Challenge *(Unlocked after Functional Pass)*

验收通过且 diff 审查确认无绕过后，从以下变体中选 1 个（约 10–15 分钟）+ 回答口头机制题：

- **Variation A（截断 Unicode 转义 `\uXXXX` 与复杂转义序列，推荐）**：参数字符串末尾截断在 `\u`、`\u4`、`\u4e`、`\u4e2` 或高代理项 `\uD83D`（尚未收到低代理项 `\uDE80`）处，要求不 panic 且至少保留转义前已完整的文本内容。
- **Variation B（真实代码写入流压测与坏瞬态回退）**：把一整段带注释、引号、大括号、换行转义和中文的 Rust 源码包装在 `{"path":"...","content":"..."}` 中，按随机/奇葩分块大小喂进 `OpenAiSseAdapter`，验证整个流中 `partial.arguments["content"]` 随帧单调增长且绝不回退为空。
- **口头机制题**：对比你最终选择的设计路线（“状态扫描修补 + `serde_json`” vs “手写容错递归下降”）：它在时间复杂度、代码维护成本和遇到嵌套半截值（如 `{"a":1,"nested":{"x":tr`）时的表现上分别有什么取舍？如果把整个大文件参数逐字节喂入，每次 `merge` 都重头扫描会带来什么复杂度问题，后续（参考 `ToolCallArgumentsStream`）可以怎么演进？
- *(你可以明确选择跳过 transfer；跳过会单独记录，并在后续关卡或收官总结中保留复检项。)*

## 7. Reference Pointers

- 参考实现（v1.7.0 核对）：`packages/ai/src/utils/json-parse.ts`（`parseStreamingJson`）、`packages/ai/src/utils/streaming-json.ts`（`ToolCallArgumentsStream`）
- JSON 语法规范：RFC 8259（Object / Array / String escapes / Number grammar）
- Rust 标准库文档：`str::chars`、`str::char_indices`、`std::iter::Peekable`、`String::pop`、`serde_json::Map::clear`
