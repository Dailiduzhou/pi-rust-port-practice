# Learning Progress: pi-ai 流处理层 Rust 移植

## Overview
- **End Goal**: 在 Rust 项目中，独立完成 `pi-ai` 流处理层的移植：统一事件流内核 + OpenAI-compatible / Anthropic 适配器，具备增量 SSE、工具参数流式解析、取消与错误终结、重试与离线 parity 测试。
- **Playbooks**: Primary: `reference-port` | Secondary: `language-feature`
- **Learner Background**: Rust 基础与 tokio 常见并发原语扎实（给 `tokio-rs/mini-redis` 做过贡献），熟悉基本 task / channel / `timeout`；对 `Stream` / `Pin` 投影、取消安全、以及下游 LLM 流式协议细节尚需通过本路线系统练熟。
- **Skipped Prerequisites**: tokio 入门（`spawn`、`mpsc`、`timeout` 基本用法）——由 `mini-redis` 贡献经历跳过基础关；**注意**：取消安全（`Drop` 清理 + `tokio::select!` 中途取消）与 `Pin` 投影经重新校准后**不再跳过**，将在 Stage 05/06 展开补背景并实证。
- **Reference Source**: `packages/ai`（参考仓库内的 `@earendil-works/pi-ai` **v1.7.0**，已按 commit `b9aae3596` 核对；本文档中所有参考源码路径均相对参考仓库根目录）
- **Repo Mode**: `standalone learning repo`（当前 `pi-rust-port-practice`）

## Learner Knowledge Profile
*(动态校准记录：按证据置信度区分 Rust 语言心智模型、正交 API 熟练度与上游协议/参考实现理解度；每次代码验收、提示升级、转移挑战或校准对话后更新。)*

- **Verified / Solid（已验证 / 扎实）**:
  - **[Rust 核心心智] 双通道事件流状态机与 `Waker` 唤醒契约**：Stage 01 Functional（13 passed）+ Transfer（双等待者 `WakeCounter` 2 passed + 口述确认：`take()+wake()` 与"空槽 = 无人等待"语义、入队不丢事件）已实证。
  - **[Rust 核心心智] 增量字节流帧切分与跨分片 UTF-8 边界安全**：Stage 02 Functional（31 passed，含全位置二段切/抽样三段切/逐字节差分守卫）+ Transfer B（协议怪相 6 passed：帧级多条 `data:` 行 `join("\n")`、CRLF、无格式空格）+ 零绕过 diff 审查 + `clippy` 零警告已实证。
  - **[Rust 基础实操] 常用容器、切片与 `serde_json::Value` 索引**：Stage 01/02 代码与重构（`c311b38`）实证，能用 `VecDeque`、`Vec::drain`、`slice::windows`、迭代器链、`String::from_utf8_lossy`、`Value` 借用索引完成零警告实现。
  - **[参考项目工程意识] 源/目标职责边界识别**：Stage 02 主动质疑并核查参考实现（区分 TS `openai` SDK 封装的切帧层与 Rust 侧需显式实现的解码层）。
- **Self-Reported / Unverified（自述 / 待代码验证）**:
  - **[Rust 并发] Tokio 基础原语（`spawn` / `mpsc` / `timeout`）**：基于 `mini-redis` 贡献经历，尚未在本项目复杂并发场景复核。
  - **[Rust 所有权] `Vec` + `HashMap<Key, usize>` 下标表替代共享 `&mut` 引用**：学习者自评有基础，将在 **Stage 03** 首次通过双索引归并与口头机制题实证。
  - **[Rust 抽象] Trait 对象 / 枚举分发做多 Provider 抽象**：学习者自评有基础，将在 **Stage 06/07** 实证。
  - **[架构自由度] `mid` 档自主设计内部结构**：前两关均在 `early` 骨架下完成；已约定从 **Stage 04** 起将 Axis A 淡出至 `mid`（保留 Axis B 正交 API 小抄）以实证自主建模能力。
- **Observed Gaps / Shaky（已观察到的薄弱点 / 需重点铺垫）**:
  - **[正交 API 生疏 — 非核心概念缺口] Rust 标准库 / Crate API 记忆生疏**：Stage 01 启动时反馈久未写 Rust，Stage 02 初版在 `parse_chat_chunk` 中多用了两次 `Value::clone()` 与手写 4 路 `match`（随后在 `c311b38` 已整理为惯用借用 + 迭代器链）；Stage 03 STEP 3 反馈对 `serde_json::Value` 的访问与取值方法不熟；首版把 JSON 节点直接当作 `Option<String>`，并把 `Option` 的迭代误当成数组元素的迭代。*处置*：双轴脚手架保留 **Axis B（无关示例的 API 小抄）**，不因此压低 **Axis A（设计脚手架衰减）**。
  - **[Rust 所有权 — 待复核] 索引借用与按值移出**：Stage 03 STEP 3 已在代码中改成借用，但追问为何容器之后不用仍不能从索引移出；用 `Vec<String>` 区分移动整个容器与从 `Index::index` 返回的借用中移动元素。
  - **[Rust 进阶心智 — 自评陌生/未实战] `Pin` 投影与手写非 `Unpin` 异步状态机**：学习者明确反馈陌生；Stage 05/06 引入复合流/自定义状态机时需零剧透从底层展开（必要时可拆分前置微关卡）。
  - **[Rust 进阶心智 — 自评陌生/未实战] 取消安全（`Drop` 清理 + `tokio::select!` 中途取消）**：学习者明确反馈陌生（修正此前对 mini-redis 经历的过度推断）；Stage 05 必须补齐心智模型与故障注入验证。
  - **[协议 / 参考实现理解 — 自评陌生] 下游 4 块协议与领域规则**：① OpenAI `tool_calls` 流式分片多键归并（Stage 03）；② 增量/容错 JSON 参数快照解析（Stage 04）；③ Anthropic Messages SSE 事件协议（Stage 06）；④ 429/5xx 退避重试与 context overflow 识别（Stage 07）。每关进入前均需提供零剧透的**紧凑背景入门（Compact Primer）**。
  - **[历史已修复，轻度留意] `poll` 内禁止 `.await`**：Stage 01 初次编写曾触发 E0728，经 `poll-playground` 与 Transfer 口述确认已掌握；Stage 05/06 再涉底层 `poll` 时自然复核。
- **Uncertain / To Check Next（接下来 1–2 关待验证前置）**:
  - **Stage 03**：① OpenAI `tool_calls[]` 双键（`index`/`id`）归并及晚到 `id` 回填登记能否零绕过通过；② `Vec + HashMap<Key, usize>` 借用分离的实战掌握度与口头机制解释；③ `serde_json::Map<String, Value>` 与 `Value::Object` 区分；④ `MergeOutcome` 与最终 `ToolCall` 的职责、报文 `index` / 内部下标 / 事件 `content_index` 的区分（应学习者请求，已补入关卡背景）。
  - **Stage 04**：① 首次切入 `mid + API cheat-sheet`（无预设内部字段）时的自主状态机拆解节奏；② 未闭合 JSON 字符串/对象容错解析的边界处理。

## Current Pointer
- **Current Stage**: `03` — `工具调用流式聚合` ([03-tool-call-aggregation.md](stages/03-tool-call-aggregation.md))
- **Status**: `in_progress`
- **Scaffolding Tier**: `early + API cheat-sheet`（本关骨架已于 `27ae637` 就位，Axis A 保持 `early`，Axis B 附正交 API 小抄；已约定从 Stage 04 起淡出至 `mid + API cheat-sheet`）
- **Diff Anchor**: `27ae637`（`chore(stage-03): scaffold tool call aggregation`）
- **Next Concrete Action**: 打开 `crates/pi-ai-core/src/tool_calls.rs`，建议按 STEP 3（分片解析）→ STEP 1（`merge` 双索引归并）→ STEP 2（`finish` 解析参数）推进，先拿首个小窗口绿灯再跑全量：
  ```bash
  cargo test -p pi-ai-core --test tool_calls parse_fragments   # 先跑通 STEP 3（3 passed）
  cargo test -p pi-ai-core --test tool_calls                   # 12 passed
  cargo test -p pi-ai-core --test tool_calls_events            # 4 passed
  ```

## Roadmap & Mastery Log

> 未来 Stage 只列标题、存在理由、目标能力与依赖；详细关卡在前一关关闭后按需生成（不提前创建 `04-*.md` 及后续文件）。

| Stage | Title | Why This Stage Exists | Target Capability ("In X, independently Y") | Dependencies | Functional | Transfer | Evidence / Card |
| :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- |
| 01 | 事件流内核与终止语义（v2 简化） | 所有 provider 适配器都依赖统一的“事件拉取 + 独立最终结果”双通道容器；不先把共享状态与唤醒立住，后续所有流式解析都会建在流沙上 | 在生产者与消费者并发运行时，独立实现可缓冲、可唤醒、`result()` 独立的 `AssistantMessageEventStream` | 无 | `pass` | `pass` | [01-event-stream-kernel.md](stages/01-event-stream-kernel.md) |
| 02 | OpenAI-compatible SSE 增量解析 | 事件流容器里还没有网络字节流入；Rust 侧无等价 `openai` SDK 切帧层，必须手写跨分片字节缓冲与帧级 UTF-8 解码，否则无法做到边收边吐且必然在多字节字符切分处乱码 | 在任意字节分块与 UTF-8 截断下，独立把 Chat Completions SSE 流转成 text/thinking 事件，且不整体缓冲 | 01 | `pass` | `pass` | [02-sse-incremental-parsing.md](stages/02-sse-incremental-parsing.md) |
| 03 | 工具调用流式聚合 | 当前适配器只能吐正文/思考，遇工具调用直接失效；LLM 逐 token 吐出的 `tool_calls` 分片会交错且 `index`/`id` 不全，必须先建立双索引实体归并，才能解锁 agent 工具执行回灌与 Stage 04 实时参数快照 | 在参数分片、`index`/`id` 交错与晚到补写时，独立归并 `toolcall_*` 事件并产出完整 `ToolCall` | 02 | `pending` | `pending` | [03-tool-call-aggregation.md](stages/03-tool-call-aggregation.md) |
| 04 | 增量 JSON 参数快照 | Stage 03 只在收尾 `finish()` 时解析参数，长参数生成期间 UI/上层只能看到空对象；必须支持对未闭合/半截 JSON 容错解析，才能对齐 `pi-ai` 的 `toolcall_delta` 实时 `partial.arguments` 语义（同时首次淡出至 `mid` 档脚手架） | 在参数文本未闭合、转义截断或格式错误时，独立让 `toolcall_delta` 的 `partial.arguments` 实时可用且不 panic | 03 | — | — | *(planned)* |
| 05 | 故障、取消与终结 | 当前对断流、缺失 `finish_reason`、HTTP 错误与中途取消都未按 `pi-ai` 语义处理（只静默 `end(None)`）；不补齐取消安全（`Drop`/`select!`）与错误终结，上层会永久挂起或误把截断输出当成功结果 | 在 abort、HTTP 错误、缺失 `finish_reason` 与消费者提前 drop 时，独立完成 error 事件、stop reason、取消清理与 usage 终结语义 | 03 | — | — | *(planned)* |
| 06 | Anthropic 适配器与统一抽象 | 单一 OpenAI 协议容易把具体报文假设写死进主流程；引入事件模型与 SSE 帧结构迥异的 Anthropic Messages 协议，才能倒逼出真正可复用的 Provider/Adapter 抽象并验证非 `Unpin`/状态机组合 | 在第二种协议（Anthropic Messages SSE）下，独立复用事件流内核并引入统一 adapter 抽象，处理 `message_start`/`content_block_*`/`message_stop` 校验与不同解码规则 | 05 | — | — | *(planned)* |
| 07 | Provider 注册表、重试与溢出 | 真实多模型运行会遇到 429/5xx 瞬时故障与上下文超窗；没有统一注册表、可区分可重试/不可重试的退避策略和 context overflow 识别，流处理层无法真正接入生产级 agent 循环 | 在多 provider 场景下，独立实现适配器注册与路由、429/5xx 退避重试与 context overflow 识别，并通过离线 parity 终验 | 06 | — | — | *(planned)* |

### Verified Evidence Log

- **Stage 01 — 事件流内核与终止语义（v2 简化）**
  - **Diff Anchor**: `b88fd07`（`chore(stage-01): simplify scaffold to step-by-step v2`）
  - **Functional**: `pass` — `cargo test -p pi-ai-core` → `tests/queue.rs` 5 passed、`tests/wake_result.rs` 8 passed、doc-test 1 ignored（共 13 passed / 0 failed）。diff 审查（`git diff b88fd07 -- crates/pi-ai-core/src/event_stream.rs`）确认无绕过：`poll_next` 真增量拉取（`pop_front` → `terminated` → 登记 `consumer_waker` → `Pending`）；`push`/`end` 在锁内更新并 `take()+wake()`；终止事件先借用解析 `result` 再入队；`result()` 用 `poll_fn` 独立于消费速率；`Send + Sync + 'static` 编译期测试通过。
  - **Transfer**: `pass` — Variation 1（双睡眠者同时在场，`tests/transfer.rs` 手动 poll + 双 `WakeCounter`）+ 机制口述确认。
  - **Transfer Attempts**:
    - `cargo test -p pi-ai-core --test transfer` → `one_terminal_event_wakes_both_waiters`、`waiters_receive_their_own_channel_value` 均 ok（全套 15 passed / 0 failed）。口述确认通过：① `push` 将 `consumer_waker` `take()+wake()` 后不回填，因为"槽有值 = 有人在睡"，唤醒后由下次 `poll_next` 重新登记；② 空槽只入队不丢事件，下次 `poll_next` 会从 `queue` 取出。
  - **Assisted Points**: 无（`crates/poll-playground` 作为无关玩具沙箱用于理解 `poll`/`Waker`，未代写目标实现）。
  - **工程备忘（非绕过）**: `push` 当前对每条事件都会唤醒 `result_waker`，结果未就绪时会引起多余重轮询；可在后续演进中收紧为仅在 `result.is_some()` 时唤醒。

- **Stage 02 — OpenAI-compatible SSE 增量解析**
  - **Diff Anchor**: `011b227`（`chore(stage-02): add differential split guards`；初版骨架 `5a64eb5` 增补了全位置二段切与抽样三段切差分守卫，经负向注入验证 5 个测试同步变红）
  - **Functional**: `pass` — `cargo test -p pi-ai-core` → queue 5 + sse_decode 13 + sse_events 3 + transfer 2 + wake_result 8 = **31 passed / 0 failed**；`cargo clippy -p pi-ai-core --all-targets` 零警告。diff 审查（`git diff 011b227..f8cca0d -- crates/pi-ai-core/src/sse.rs`）确认无绕过：真正增量循环切帧、按帧 `from_utf8_lossy` 避免多字节 UTF-8 截断乱码、数字比较分隔符位置避开 `Option` 的 `Ord` 坑、`serde_json` 正常解析坏 JSON/`[DONE]`/空 delta。
  - **Transfer**: `pass` — Variation B（协议怪相：`tests/transfer_sse.rs`，覆盖帧内多条 `data:` 行 `join("\n")`、`data:{...}` 无格式空格、`data:` 空值、CRLF 与 LF 混用）。
  - **Transfer Attempts**:
    - 激活测试首跑：`cargo test -p pi-ai-core --test transfer_sse` → `2 passed / 4 failed`（暴露初版未在帧级 `join("\n")` 合并多条 `data:` 行）。
    - 修复后复跑：`cargo test -p pi-ai-core` → **37 passed / 0 failed**；`cargo clippy -p pi-ai-core --all-targets` 零警告。diff 审查确认采用通用帧级 `data_lines.join("\n")`，无硬编码。
  - **Assisted Points**: 无。
  - **工程与核对记录**:
    - 过关后重构 `c311b38`：将 `find_frame_end` / `frame_payload` 抽为独立函数与迭代器链、去掉中间 `Vec<u8>` 与两次 `Value::clone()`，37 passed + clippy 零警告。
    - 参考实现复核：修正了此前关于参考实现自己切帧及路径的误述（实际在 `packages/ai/src/api/openai-completions.ts`，切帧由 `openai` SDK 完成），并记录 Stage 05/07 待对齐差异（`finish_reason` 缺失抛错、`content_filter`/未知值、`reasoning`/`reasoning_text` 兜底、`responseId`/`usage`）。

- **Stage 03 — 工具调用流式聚合**
  - **Diff Anchor**: `27ae637`（`chore(stage-03): scaffold tool call aggregation`）
  - **Functional**: `pending` — 脚手架已自检（参考实现在独立临时副本中跑通 53/53；当前仓库仅因 `crates/pi-ai-core/src/tool_calls.rs` 的 3 个 `todo!()` 失败；适配器已对不含 `tool_calls` 的 payload 快速短路以保护 Stage 02 绿灯）。
    - STEP 3 首次验证：`cargo test -p pi-ai-core --test tool_calls parse_fragments` 编译未通过（`E0308`：字符串字段类型不匹配；`E0277`：迭代项是 `Vec<ToolCallFragment>` 而非单个分片）。
    - STEP 3 复查同一命令：上述两处报错消失；新的 `E0308` 来自 `index` 的 `match` 两臂分别返回 `Result` 和 `Option`，已提示 `Result::ok()`。
    - STEP 3 再次复查：补上 `.ok()` 和节点借用后已编译，`1 passed / 2 failed`；两个失败均是报文含 `function` 字段但产出的 `name` / `arguments` 为 `None`。
  - **Transfer**: `pending` — *(待 Functional 通过后解锁 Variation A / B / C + 口头机制题)*
  - **Transfer Attempts**: None
  - **Assisted Points**: None
  - **工程与核对记录**:
    - 参考源码全量核对（v1.7.0 / `b9aae3596`，commit `48bedb9`）：修正 `packages/ai/src/api/openai-completions.ts` 路径、`test/` 真实文件名、`types.ts` 位置；核对通过 `event-stream.ts`、`faux.ts`、`json-parse.ts`、`streaming-json.ts`。
    - 2026-11-29 知识画像重校准：确认学习者对 `Vec + HashMap` 下标表与 Trait/枚举分发有基础，对 OpenAI `tool_calls` 协议及 Stage 04–07 下游协议较陌生，对 `Pin` 投影与取消安全较陌生；约定 Stage 04 起切入 `mid + API cheat-sheet`。

## Stuck Points & Deferred Re-checks
- **Active Stuck Points**:
  - **正交 Rust 标准库 / Crate API 生疏** *(已纳入 Axis B 常规支持，非核心概念卡点)*：偶发遗忘容器/转换/`serde_json` 方法签名或初版偏保守写法（如多 `clone`）。应对：各关维持无关示例的 API 小抄；功能通过后可通过轻量惯用化 review 持续拉齐手感。
  - **Neovim 编辑器诊断工具链备忘（可选）** *(Stage 02 工具链问题)*：`rust-analyzer 1.99.1` 的 pull-diagnostics 在遇到未闭合字节串字面量时会因越界 range panic（`-32603` 导致 0 条诊断）；修好语法即恢复，学习者可按需在 `rustaceanvim` 中关闭 pull diagnostics 兜底。
- **Resolved Stuck Points**:
  - ~~**`poll` / `Waker` 机制卡点**（Stage 01）~~ → 已解决：曾在 `poll_next` 内写 `.await`（E0728），经 `crates/poll-playground` 与 `tests/transfer.rs` 双 `WakeCounter` + 口述机制题验证通过。
- **Deferred Re-checks**:
  - *(暂无)*
