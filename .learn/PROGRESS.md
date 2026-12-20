# Learning Progress: pi-ai 流处理层 Rust 移植

## Overview
- **End Goal**: 在 Rust 项目中，独立完成 `pi-ai` 流处理层的移植：统一事件流内核、增量 SSE 与 `Pin` 投影拉取式帧流、工具参数流式快照、异步取消安全与错误终结、OpenAI-compatible / Anthropic 双协议统一 Provider 抽象，以及退避重试、上下文溢出识别与离线 parity 终验。
- **Playbooks**: Primary: `reference-port` | Secondary: `language-feature`
- **Learner Background**: Rust 基础与 tokio 常见并发原语扎实（给 `tokio-rs/mini-redis` 做过贡献），熟悉基本 task / channel / `timeout`；对 `Stream` / `Pin` 投影、取消安全、以及下游 LLM 流式协议细节尚需通过本路线系统练熟。
- **Skipped Prerequisites**: tokio 入门（`spawn`、`mpsc`、`timeout` 基本用法）——由 `mini-redis` 贡献经历跳过基础关；**注意**：取消安全（`Drop` 清理 + `tokio::select!` 中途取消）与 `Pin` 投影经重新校准后**不再跳过**，分别在 **Stage 05** 与 **Stage 06** 独立成关展开补背景并实证。
- **Reference Source**: `packages/ai`（参考仓库内的 `@earendil-works/pi-ai` **v1.7.0**，已按 commit `b9aae3596` 核对；本文档中所有参考源码路径均相对参考仓库根目录）
- **Repo Mode**: `standalone learning repo`（当前 `pi-rust-port-practice`）

## Learner Knowledge Profile
*(动态校准记录：按证据置信度区分 Rust 语言心智模型、正交 API 熟练度与上游协议/参考实现理解度；每次代码验收、提示升级、转移挑战或校准对话后更新。)*

- **Verified / Solid（已验证 / 扎实）**:
  - **[Rust 核心心智] 双通道事件流状态机与 `Waker` 唤醒契约**：Stage 01 Functional（13 passed）+ Transfer（双等待者 `WakeCounter` 2 passed + 口述确认：`take()+wake()` 与"空槽 = 无人等待"语义、入队不丢事件）已实证。
  - **[Rust 核心心智] 增量字节流帧切分与跨分片 UTF-8 边界安全**：Stage 02 Functional（31 passed，含全位置二段切/抽样三段切/逐字节差分守卫）+ Transfer B（协议怪相 6 passed：帧级多条 `data:` 行 `join("\n")`、CRLF、无格式空格）+ 零绕过 diff 审查 + `clippy` 零警告已实证。
  - **[Rust 核心心智 / 所有权] `Vec` + `HashMap<Key, usize>` 下标表与借用分离**：Stage 03 Functional（53 passed）+ Transfer A（双表对称键桥接 4 passed，全套 57 passed + `clippy` 零警告）+ 口头机制题确认（别名可变性约束不允许双表同时持 `&mut ToolCall`；`Vec::push` 扩容会导致元素引用悬垂）已实证；并已掌握 `into_iter().zip(...)` 按值消费与 `Value::Object(arg)` 零克隆移出。
  - **[协议实操] OpenAI `tool_calls[]` 双键流式归并与收尾参数解析**：Stage 03 全套 57 passed + 零绕过审查，覆盖 `index` 主查 / `id` 兜底、晚到 `id`/`index` 双向桥接回填、原始 `delta` 透传、合法空参、坏 JSON 与非对象错误记录。
  - **[Rust 基础实操] 常用容器、切片与 `serde_json::Value` 索引**：Stage 01–03 代码与惯用化重构实证，能用 `VecDeque`、`Vec::drain`、`slice::windows`、迭代器链、`Option::and_then`/`filter`、`let ... else`、`String::from_utf8_lossy`、`Value` 借用索引完成零警告实现。
  - **[参考项目工程意识] 源/目标职责边界识别**：Stage 02 主动质疑并核查参考实现（区分 TS `openai` SDK 封装的切帧层与 Rust 侧需显式实现的解码层）。
- **Self-Reported / Unverified（自述 / 待代码验证）**:
  - **[Rust 并发] Tokio 基础原语（`spawn` / `mpsc` / `timeout`）**：基于 `mini-redis` 贡献经历，将在 **Stage 05** 异步流驱动中复核。
  - **[Rust 抽象] Trait 对象 / 枚举分发做多 Provider 抽象**：学习者自评有基础，将在 **Stage 07** 统一双协议与注册路由时实证。
  - **[架构自由度] `mid` 档自主设计内部结构**：前三关均在 `early` 骨架下完成；已约定从 **Stage 04** 起将 Axis A 淡出至 `mid`（保留 Axis B 正交 API 小抄）以实证自主建模能力。
- **Observed Gaps / Shaky（已观察到的薄弱点 / 需重点铺垫）**:
  - **[正交 API 生疏 — 非核心概念缺口] Rust 标准库 / Crate API 记忆生疏**：偶发遗忘容器/转换/`serde_json` 方法签名，但重构吸收极快（Stage 02 `c311b38` 与 Stage 03 惯用化重构均一次性收紧到位）。*处置*：双轴脚手架保留 **Axis B（无关示例的 API 小抄）**，Stage 04 正常淡出 **Axis A 至 `mid`**。
  - **[Rust 进阶心智 — 自评陌生/未实战] 取消安全（`Drop` 清理 + `tokio::select!` 中途取消）**：学习者明确反馈陌生（修正此前对 mini-redis 经历的过度推断）；**Stage 05** 独立聚焦补齐心智模型与故障注入验证。
  - **[Rust 进阶心智 — 自评陌生/未实战] `Pin` 投影与手写 `!Unpin` 异步流组合器**：学习者明确反馈陌生；已从原 Stage 06 拆出为独立 **Stage 06**（零剧透从底层展开结构化投影，并顺势升级 SSE 解码以保留 `event:` 字段），避免与 Anthropic 协议叠加超载。
  - **[协议 / 参考实现理解 — 自评陌生] 下游 3 块协议与领域规则**：① 增量/容错 JSON 参数快照解析（Stage 04）；② Anthropic Messages SSE 事件协议（Stage 07）；③ 429/5xx 退避重试与 context overflow 识别（Stage 08）。每关进入前均提供零剧透的**紧凑背景入门（Compact Primer）**。
  - **[历史已修复，轻度留意] `poll` 内禁止 `.await`**：Stage 01 初次编写曾触发 E0728，经 `poll-playground` 与 Transfer 口述确认已掌握；Stage 06 手写 `!Unpin` `Stream::poll_next` 时自然复核。
- **Uncertain / To Check Next（接下来 1–2 关待验证前置）**:
  - **Stage 04**：① 首次切入 `mid + API cheat-sheet`（无预设内部字段）时的自主状态机/模块拆解节奏；② 未闭合 JSON 字符串、转义截断、嵌套容器回退与根闭合后多余字符边界。
  - **Stage 05**：① `tokio::select!` 取消安全与 `Drop` 清理的心智模型；② 上游传输/HTTP 错误、缺失 `finish_reason` 与 `usage` 终结语义。

## Current Pointer
- **Current Stage**: `04` — `增量 JSON 参数快照` ([04-streaming-json-args.md](stages/04-streaming-json-args.md))
- **Status**: `in_progress`
- **Scaffolding Tier**: `mid + API cheat-sheet`（**首次淡出至 `mid` 档**：Axis A 只固定公开签名与黑盒契约测试，内部数据结构与状态机自主设计；Axis B 保留无关示例的正交 API 小抄）
- **Diff Anchor**: `2158f77`（`chore(stage-04): scaffold streaming json args`）
- **Next Concrete Action**: 先通读 [04-streaming-json-args.md](stages/04-streaming-json-args.md)（可先选定内部建模路线，或随时聊设计方案），在 `crates/pi-ai-core/src/streaming_json.rs` 实现 `parse_streaming_json` 并在 `crates/pi-ai-core/src/tool_calls.rs` 接入实时快照更新与失败清空逻辑，先拿小窗口绿灯再跑全量：
  ```bash
  cargo test -p pi-ai-core --test streaming_json unclosed_string_value_is_closed_and_visible
  cargo test -p pi-ai-core --test streaming_json --test streaming_json_events --no-fail-fast
  ```

## Roadmap & Mastery Log

> 未来 Stage 只列标题、存在理由、目标能力与依赖；详细关卡在前一关关闭后按需生成（不提前创建 `05-*.md` 及后续文件）。

| Stage | Title | Why This Stage Exists | Target Capability ("In X, independently Y") | Dependencies | Functional | Transfer | Evidence / Card |
| :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- |
| 01 | 事件流内核与终止语义（v2 简化） | 所有 provider 适配器都依赖统一的“事件拉取 + 独立最终结果”双通道容器；不先把共享状态与唤醒立住，后续所有流式解析都会建在流沙上 | 在生产者与消费者并发运行时，独立实现可缓冲、可唤醒、`result()` 独立的 `AssistantMessageEventStream` | 无 | `pass` | `pass` | [01-event-stream-kernel.md](stages/01-event-stream-kernel.md) |
| 02 | OpenAI-compatible SSE 增量解析 | 事件流容器里还没有网络字节流入；Rust 侧无等价 `openai` SDK 切帧层，必须手写跨分片字节缓冲与帧级 UTF-8 解码，否则无法做到边收边吐且必然在多字节字符切分处乱码 | 在任意字节分块与 UTF-8 截断下，独立把 Chat Completions SSE 流转成 text/thinking 事件，且不整体缓冲 | 01 | `pass` | `pass` | [02-sse-incremental-parsing.md](stages/02-sse-incremental-parsing.md) |
| 03 | 工具调用流式聚合 | 当前适配器只能吐正文/思考，遇工具调用直接失效；LLM 逐 token 吐出的 `tool_calls` 分片会交错且 `index`/`id` 不全，必须先建立双索引实体归并，才能解锁 agent 工具执行回灌与 Stage 04 实时参数快照 | 在参数分片、`index`/`id` 交错与晚到补写时，独立归并 `toolcall_*` 事件并产出完整 `ToolCall` | 02 | `pass` | `pass` | [03-tool-call-aggregation.md](stages/03-tool-call-aggregation.md) |
| 04 | 增量 JSON 参数快照 | Stage 03 只在收尾 `finish()` 时解析参数，长参数生成期间 UI/上层只能看到空对象；必须支持对未闭合/半截 JSON 容错解析，才能对齐 `pi-ai` 的 `toolcall_delta` 实时 `partial.arguments` 语义（同时作为纯同步状态机承担首次 `mid` 档自主建模，并为后续 Anthropic `input_json_delta` 复用） | 在参数文本未闭合、转义截断、嵌套截断或根格式错误时，独立设计内部状态机让 `toolcall_delta` 的 `partial.arguments` 实时可用且不 panic | 03 | `pending` | `pending` | [04-streaming-json-args.md](stages/04-streaming-json-args.md) |
| 05 | 异步流驱动、取消安全与错误终结 | 当前适配器只有同步 `feed()`，且对断流、缺失 `finish_reason`、HTTP/传输错误、外部 abort 与消费者提前 `drop` 均未按 `pi-ai` 语义终结；必须建立异步驱动循环并补齐 `tokio::select!` 取消安全与 `Drop` 清理，否则上层会永久挂起或误把截断输出当成功结果 | 在异步字节流遭遇 abort、消费者提前 drop、HTTP/传输错误或缺失 `finish_reason` 时，独立完成取消安全清理、`Error`/`Aborted` 终结与 `usage`/元数据收尾 | 04 | — | — | *(planned)* |
| 06 | `Pin` 投影与拉取式 SSE 帧流 | 前五关靠后台任务 + `Arc<Mutex>` 隐藏了 `!Unpin` 流组合，且 Stage 02 解码器丢弃了 `event:` 字段；要以零额外任务开销包装任意 `!Unpin` 上游字节流并向 Anthropic 暴露具名 SSE 事件，必须真正掌握 `Pin<&mut Self>` 结构化投影 | 在上游字节流为 `!Unpin` 时，独立实现保留 `event:`/`data:` 字段的拉取式 `SseFrameStream<S>`，正确处理结构化 `Pin` 投影、背压与 drop 取消 | 05 | — | — | *(planned)* |
| 07 | Anthropic 适配器与统一 Provider 抽象 | 单一 OpenAI 协议容易把特定报文假设写死进主流程；引入以具名 `event:` 和显式内容块驱动的 Anthropic Messages 协议，才能复用 `SseFrameStream` + `parse_streaming_json` 并倒逼出真正可复用的多 Provider 统一抽象与注册路由 | 在 OpenAI-compatible 与 Anthropic Messages 双协议下，独立实现 Anthropic 内容块状态机与统一 `Provider` 抽象及注册表路由（复用事件流内核与增量 JSON 解析） | 06 | — | — | *(planned)* |
| 08 | 退避重试、上下文溢出与离线 Parity 终验 | 真实多模型运行会遇到 429/5xx 瞬时故障与上下文超窗；没有可区分“可重试退避（支持取消与 `Retry-After`）”与“不可重试 Context Overflow”的故障策略层和全链路离线 parity 终验，流处理层无法可靠接入生产级 agent 循环 | 在统一 Provider 抽象之上，独立实现可取消的 429/5xx 退避重试、跨 Provider Context Overflow 识别，并通过全链路离线 parity 终验 | 07 | — | — | *(planned)* |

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
  - **Functional**: `pass` — `cargo test -p pi-ai-core` → queue 5 + sse_decode 13 + sse_events 3 + tool_calls 12 + tool_calls_events 4 + transfer 2 + transfer_sse 6 + wake_result 8 = **53 passed / 0 failed**（doc-test 1 ignored）；`cargo clippy -p pi-ai-core --all-targets` 零警告。diff 审查（`git diff 27ae637 -- crates/`，且 `git status --short --untracked-files=all` 确认仅修改 `crates/pi-ai-core/src/tool_calls.rs`，测试夹具与适配器零改动）确认无绕过：`parse_tool_call_fragments` 走 `serde_json` 与 `u32::try_from` 并保留 `Some("")`；`merge` 真正用 `by_index` 主查、`by_id` 兜底，维护平行 `partial_args` 缓冲并透传原始 `delta`；`finish` 用 `into_iter().zip(partial_args)` + `serde_json::from_str::<Value>` 解析，空串合法、`Value::Object(arg)` 零克隆移出、坏 JSON 与非对象记录 `arguments_error`。
    - 过程记录：STEP 3 经历类型/借用修正后 3 passed → STEP 1 补齐平行 `partial_args` 与晚到 `id` 回填 → STEP 2 实现 `finish()` 一次性全绿（53/53）。
    - **惯用化重构已验**：学习者重构 `crates/pi-ai-core/src/tool_calls.rs`（`mut block` 就地更新、`Option::and_then` / `.filter(|s| !s.is_empty())`、`let Some(calls) = ... else` 早退、`block.id.is_empty()` 守卫、移除 `#[allow(dead_code)]`），`cargo test -p pi-ai-core` 53 passed + `clippy` 零警告。
  - **Transfer**: `pass` — Variation A（双表对称键桥接，`crates/pi-ai-core/tests/transfer_tool_calls.rs`，4 passed）+ 口头机制题通过。
  - **Transfer Attempts**:
    - 激活测试首跑：`cargo test -p pi-ai-core --test transfer_tool_calls --no-fail-fast` → `0 passed / 4 failed`（暴露 `by_id` 命中已有块时未将晚到 `index` 补登进 `by_index`）。
    - 修复后复跑：`cargo test -p pi-ai-core --test transfer_tool_calls` → `4 passed / 0 failed`；`cargo test -p pi-ai-core` → **57 passed / 0 failed**；`cargo clippy -p pi-ai-core --all-targets` 零警告。diff 审查确认使用通用的 `by_index.entry(index).or_insert(idx)` 对称桥接，无硬编码。口头机制题确认通过：① borrow checker 禁止两张表同时持有指向同一元素的 `&mut` 借用；② `Vec::push` 触发扩容重分配会使既有元素引用悬垂。
  - **Assisted Points**: None
  - **工程与核对记录**:
    - Stage 03 检查点提交：`93abef6`（`feat(stage-03): implement tool call streaming aggregation`）。
    - 参考源码全量核对（v1.7.0 / `b9aae3596`，commit `48bedb9`）：修正 `packages/ai/src/api/openai-completions.ts` 路径、`test/` 真实文件名、`types.ts` 位置；核对通过 `event-stream.ts`、`faux.ts`、`json-parse.ts`、`streaming-json.ts`。
    - 2026-11-29 知识画像重校准：确认学习者对 `Vec + HashMap` 下标表与 Trait/枚举分发有基础，对 OpenAI `tool_calls` 协议及 Stage 04–07 下游协议较陌生，对 `Pin` 投影与取消安全较陌生；约定 Stage 04 起切入 `mid + API cheat-sheet`。

- **Stage 04 — 增量 JSON 参数快照**
  - **Diff Anchor**: `2158f77`（`chore(stage-04): scaffold streaming json args`）
  - **Functional**: `pending` — `mid + API cheat-sheet` 脚手架已自检：前三关 57/57 保持全绿，`clippy` 零警告；`tests/streaming_json.rs`（12 tests）严格因 `todo!()` 失败，`tests/streaming_json_events.rs`（3 tests）严格因 `ToolCallBuilder::merge` 尚未刷新 `arguments` 失败。
  - **Transfer**: `pending` — *(待 Functional 通过后解锁 Variation A / B + 口头机制题)*
  - **Transfer Attempts**: None
  - **Assisted Points**: None

## Stuck Points & Deferred Re-checks
- **Active Stuck Points**:
  - **正交 Rust 标准库 / Crate API 生疏** *(已纳入 Axis B 常规支持，非核心概念卡点)*：偶发遗忘容器/转换/`serde_json` 方法签名或初版偏保守写法（如多 `clone`）。应对：各关维持无关示例的 API 小抄；功能通过后可通过轻量惯用化 review 持续拉齐手感。
  - **Neovim 编辑器诊断工具链备忘（可选）** *(Stage 02 工具链问题)*：`rust-analyzer 1.99.1` 的 pull-diagnostics 在遇到未闭合字节串字面量时会因越界 range panic（`-32603` 导致 0 条诊断）；修好语法即恢复，学习者可按需在 `rustaceanvim` 中关闭 pull diagnostics 兜底。
- **Resolved Stuck Points**:
  - ~~**`poll` / `Waker` 机制卡点**（Stage 01）~~ → 已解决：曾在 `poll_next` 内写 `.await`（E0728），经 `crates/poll-playground` 与 `tests/transfer.rs` 双 `WakeCounter` + 口述机制题验证通过。
- **Deferred Re-checks**:
  - *(暂无)*
