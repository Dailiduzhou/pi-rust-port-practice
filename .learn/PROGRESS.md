# Learning Progress: pi-ai 流处理层 Rust 移植

## Overview
- **End Goal**: 在 Rust 项目中，独立完成 `pi-ai` 流处理层的移植：统一事件流内核 + OpenAI-compatible / Anthropic 适配器，具备增量 SSE、工具参数流式解析、取消与错误终结、重试与离线 parity 测试。
- **Playbooks**: Primary: `reference-port` | Secondary: `language-feature`
- **Learner Background**: Rust 异步基础扎实，给 `tokio-rs/mini-redis` 做过贡献，熟悉 task / channel / 取消与背压；`Stream`、`Pin`、手写 `poll_next` 处于“会用但想练熟”的阶段。
- **Skipped Prerequisites**: tokio 基础（spawn、mpsc、select、timeout）——由 mini-redis 贡献经历证明，不再单独设关。
- **Reference Source**: `packages/ai`（参考仓库内的 `@earendil-works/pi-ai` **v1.7.0**，已按 commit `b9aae3596` 核对；本文档路径均相对参考仓库根目录）
- **Repo Mode**: `standalone learning repo`（当前 `pi-rust-port-practice`）

## Current Pointer
- **Current Stage**: `03` — `工具调用流式聚合` ([03-tool-call-aggregation.md](stages/03-tool-call-aggregation.md))
- **Status**: `in_progress`
- **Scaffolding Tier**: `early-`（与 01/02 同密度：`ToolCallBuilder` 四个字段已给出、3 个 STEP、fixture + 适配器齐备）
- **Diff Anchor**: `27ae637`（`chore(stage-03): scaffold tool call aggregation`）
- **Next Concrete Action**: 打开 `crates/pi-ai-core/src/tool_calls.rs`，建议顺序 STEP 3（分片解析）→ STEP 1（`merge` 双索引归并）→ STEP 2（`finish` 解析参数），然后：
  ```bash
  cargo test -p pi-ai-core --test tool_calls          # 12 passed
  cargo test -p pi-ai-core --test tool_calls_events   # 4 passed
  ```

## Roadmap & Mastery Log

> 未来 Stage 只列标题、目标能力与依赖；详细关卡在前一关关闭后按需生成。

| Stage | Title | Target Capability ("In X, independently Y") | Dependencies | Functional | Transfer | Evidence / Card |
| :--- | :--- | :--- | :--- | :--- | :--- | :--- |
| 01 | 事件流内核与终止语义（v2 简化） | 在生产者与消费者并发运行时，独立实现可缓冲、可唤醒、`result()` 独立的 `AssistantMessageEventStream` | 无 | `pass` | `pass` | [01-event-stream-kernel.md](stages/01-event-stream-kernel.md) |
| 02 | OpenAI-compatible SSE 增量解析 | 在任意字节分块与 UTF-8 截断下，独立把 Chat Completions SSE 流转成 text/thinking 事件，且不整体缓冲 | 01 | `pass` | `pass` | [02-sse-incremental-parsing.md](stages/02-sse-incremental-parsing.md) |
| 03 | 工具调用流式聚合 | 在参数分片、index/id 交错时，独立归并 `toolcall_*` 事件并产出完整 `ToolCall` | 02 | `pending` | `pending` | [03-tool-call-aggregation.md](stages/03-tool-call-aggregation.md) |
| 04 | 增量 JSON 参数快照 | 在参数文本未闭合/格式错误时，独立让 `toolcall_delta` 的 `partial.arguments` 实时可用 | 03 | — | — | *(planned)* |
| 05 | 故障、取消与终结 | 在 abort、HTTP 错误、缺失 `finish_reason` 时，独立完成 error 事件、stop reason 与 usage 终结语义 | 03 | — | — | *(planned)* |
| 06 | Anthropic 适配器与统一抽象 | 在第二种协议下，独立复用内核并引入 adapter 抽象，处理 `message_start/message_stop` 校验与不同 SSE 解码规则 | 05 | — | — | *(planned)* |
| 07 | Provider 注册表、重试与溢出 | 在多 provider 场景下，独立做适配器注册、429/5xx 重试与 context overflow 识别 | 06 | — | — | *(planned)* |

### Verified Evidence Log
- **Stage 01 · Functional — pass**
  - 命令：`cargo test -p pi-ai-core` → `tests/queue.rs` 5 passed、`tests/wake_result.rs` 8 passed、doc-test 1 ignored，共 13 passed / 0 failed。
  - diff 审查（`git diff b88fd07 -- crates/pi-ai-core/src/event_stream.rs`）：无绕过。
    - `poll_next` 是真增量拉取：`queue.pop_front()` → `terminated` → 登记 `consumer_waker` → `Pending`，无 spawn/collect/block_on。
    - `push` 与 `end` 都在 `Mutex` 内改状态并 `take()` + `wake()` 两个 waker；终止事件先解析 `result` 再入队，事件不丢。
    - `result()` 用 `poll_fn` + 结果槽，独立于消费速率；`end(None)` 后保持 `Pending`。
    - 状态全部在 `Arc<Mutex<SharedState>>` 内，`Send + Sync + 'static` 约束由编译期测试守住。
- **Stage 01 · Transfer — pass**（Variation 1：两个睡眠者同时在场）
  - 命令：`cargo test -p pi-ai-core --test transfer` → `one_terminal_event_wakes_both_waiters`、`waiters_receive_their_own_channel_value` 均 ok（全部 15 passed）。
  - 机制确认（学习者口述，判定正确）：
    1. `push` 内部把 `consumer_waker` `take()` 出来并 `wake()`；**不需要存回去**，因为被叫醒的一方下次进入 `poll_next` 会登记一个新的 waker，且"槽有值"的语义就是"有人在睡"，叫醒后必须变回空槽。
    2. 槽为空时只入队不算丢事件：事件已在 `state.queue` 里，下次 `poll_next` 会 `pop_front` 取出。
- **Stage 02 · 参考实现核对（学习者提问后复查）**：逐条比对参考实现（路径后经复查修正为 `packages/ai/src/api/openai-completions.ts`），修正了关卡文档里"参考实现自己按 `\n\n` 切帧"的错误说法——切帧实际在官方 `openai` SDK 内部；并新增"与 pi 的已知差异（刻意简化，Stage 05 对齐）"清单（`finish_reason` 缺失时 pi 抛错→error 事件、`content_filter`/未知值判 error、`reasoning`/`reasoning_text` 兜底字段、`responseId`/`usage`）。
- **Stage 02 · 差分守卫已加**（学习者要求）：`tests/sse_decode.rs` 新增 `every_two_way_split_is_identical`（全部 `0..=len` 两段切）与 `sampled_three_way_splits_are_identical`（抽样三段切）。负向验证：把参考实现改成"只在最新一片里找帧边界"的经典 bug 后，这两个 + `one_byte_at_a_time_is_identical` + `incomplete_frame_stays_in_the_buffer` 一起变红（5 个失败），证明守卫有效。参考实现仍在 `/tmp` 副本中验证（16/16 绿），未写入学习仓库。
- **Stage 02 · Functional — pass**
  - 命令：`cargo test -p pi-ai-core` → queue 5 / sse_decode 13 / sse_events 3 / transfer 2 / wake_result 8 = **31 passed, 0 failed**；`cargo clippy -p pi-ai-core --all-targets` 零警告。
  - diff 审查（`git diff 011b227 -- crates/pi-ai-core/src/sse.rs`，+62/-2）：无绕过。
    - 真正增量：`while let Some((frame_end, sep_len)) = find_frame_end(&self.buffer)` + 两次 `drain`，每轮至少推进 2 字节；无整体缓冲、无 spawn。
    - **按帧解码**：`from_utf8_lossy(&frame)` 作用在帧字节上而非分片字节上，所以 UTF-8 被切开也不会乱码（`one_byte_at_a_time_is_identical` 证明）。
    - 边界合并比的是**数字**（`a < b`），没有踩 `Option` 的 `Ord`（`None < Some`）坑。
    - 载荷提取只认 `data:` 前缀 + 去一个格式空格，注释/其它字段忽略；未硬编码 fixture 文本。
    - `parse_chat_chunk` 走 `serde_json`，坏 JSON / `[DONE]` / 全空 delta 都返回 `None`。
  - 与 pi 语义的残留差异（不改，进 transfer/后续关卡）：一帧内多条 `data:` 行未按规范 `join("\n")` 合并（fixture 每帧仅一条，transfer B 会考）。
  - **Transfer scaffold 已激活**：`cargo test -p pi-ai-core --test transfer_sse` → 当前 `2 passed / 4 failed`，4 个红全部指向同一件事："一帧 = 一条载荷"（帧内多条 `data:` 需要先 `join("\n")`）。已通过的两条是 `data:{...}`（无格式空格）与 `data:`（空值）。
- **Stage 02 · Transfer — pass**（Variation B：协议怪相）
  - 命令：`cargo test -p pi-ai-core` → **37 passed / 0 failed**（queue 5 + sse_decode 13 + sse_events 3 + transfer 2 + transfer_sse 6 + wake_result 8）；`cargo clippy -p pi-ai-core --all-targets` 零警告。
  - diff 审查（`git diff 011b227 -- crates/pi-ai-core/src/sse.rs`，+67/−2）：帧级改成"收集 `data_lines` → 非空才 `join("\n")` 出一条载荷"，是通用实现，未硬编码任何 fixture 文本；`text.lines()` 让 CRLF 行尾 `\r` 自动不进入载荷。
- **参考源码核对（学习者质疑后全量复查）**：逐条比对本地检出（v1.7.0 / commit `b9aae3596`），修正了三处错误引用：
  - ~~`packages/ai/src/providers/openai-completions.ts`~~ → 实际在 `packages/ai/src/api/openai-completions.ts`（`src/providers/` 下没有这个文件）。
  - ~~`packages/ai/test/openai-completions.test.ts`~~ → **该文件不存在**；真实测试形如 `openai-completions-reasoning.test.ts` / `openai-completions-provider-stream-event.test.ts`。
  - ~~`packages/ai/src/types.ts#L833-L849`~~ → `AssistantMessageEvent` 从 L852 起（改为不写行号）。
  - 核对通过：`packages/ai/src/utils/event-stream.ts`（`FifoQueue` / `waiting` / `finalResultPromise`，L26-L95 与 L97-L135 范围正确）、`packages/ai/test/event-stream.test.ts`、`packages/ai/src/providers/faux.ts`、`packages/ai/src/utils/json-parse.ts`（`parseToolCallArguments` / `parseStreamingJson`）、`packages/ai/src/utils/streaming-json.ts`（`ToolCallArgumentsStream`）。
  - 版本号：v1.6.0 → **v1.7.0**。教训：凡引用参考实现，先在本地检出里 `test -e` 确认文件存在，再谈行号。
- **Stage 03 · 关卡背景已细化**：补了"这一层在 agent 回合里的位置（①请求→②SSE→③聚合→④事件→⑤执行→⑥toolResult 回灌）"、"为什么参数是字符串分片（LLM 逐 token 生成）"、`tool_calls[]` 字段携带矩阵（谁带何时带）、四类归并 bug 与抓它们的测试、Rust 侧"map 存下标不存引用"的所有权推导、以及两条上游 issue（复用 index 拼参数 / 空 custom 丢参数）作为"规则为何绕"的动机。transfer 增补 Variation C。
- **Stage 03 · Scaffold 已就绪**（脚手架自检：参考实现在 `/tmp` 副本中跑通 **53/53**（含前两关 37 个），未写入学习仓库；当前仓库失败原因只有 `tool_calls.rs` 的 3 个 `todo!()`。另修掉一个脚手架缺陷：适配器对不含 `tool_calls` 的 payload 快速短路，避免 Stage 02 的测试被本关的 `todo!()` 拖红。）
- **Stage 02 · Scaffold 已就绪**（脚手架自检：参考实现在 `/tmp` 副本中跑通 14/14，未写入学习仓库；当前仓库失败原因只有 `sse.rs` 的 `todo!()`）
- **Stage 01 · 遗留可改进（非绕过）**：`push` 对**每条**事件都唤醒 `result_waker`，结果未就绪时会造成无意义的 result 重轮询；可在 `result.is_some()` 时才唤醒。

## Stuck Points & Deferred Re-checks
- **Active Stuck Points**:
  - **Rust 原生 API 生疏**（2025-xx，Stage 01 开始时反馈）：对 `VecDeque`、`Arc<Mutex<>>`、`Waker`、手写 `Future` 完全没印象。
    - 已处置：Stage 01 降级为 `early-`（v2）——给出 `SharedState` 字段、STEP 1→5 编号提示、文件头 API 小抄、`result()` 改用 `poll_fn` 不用手写 Future、验收测试拆成 `tests/queue.rs` 与 `tests/wake_result.rs` 两个可分别变绿的窗口。
    - 后续观察：若 STEP 1/2 仍然卡壳，下一步只保留 `push/end/poll_next`，把 `result()` 挪到 `01b` 微关卡。
  - **编辑器诊断不可见（工具链卡点）**（Stage 02 进行中）：Neovim 里看不到任何 rust-analyzer 诊断。
    - 根因：`rust-analyzer 1.99.1` 的 pull-diagnostics 在"未闭合字节串字面量"导致的越界 range 上 panic（`line-index: invalid offset` @ `lsp::to_proto::range`），整个 `textDocument/diagnostic` 请求返回 `-32603`，于是 0 条诊断。最小 LSP 客户端已复现；把字面量修好后 panic 消失、诊断立刻恢复。改用 push 模式（不声明 pull 能力）时，即使文件是坏的也能收到诊断。
    - 待学习者操作：① 修掉 `sse.rs` 里的未闭合字面量（根因）；② 可选兜底：rustaceanvim 关掉 pull diagnostics。
  - ~~**`poll` / `Waker` 机制卡点**~~ → **已解决**（Stage 01 transfer 阶段通过口述机制确认）：
    - 卡点现象：在 `poll_next` 里写了 `self.result().await`（E0728），并困惑两个 waker 槽的作用。
    - 处置：新增独立 crate `crates/poll-playground`（最小执行器 + `ToyDelay` 存 waker + 无 waker 的 `Stream` + 丢失唤醒演示），按 tokio tutorial *Async in depth* 讲解"poll 里不能再 await"；再用 `tests/transfer.rs` 的两个 `WakeCounter` 把"两个睡眠者"变成可观测计数器。
    - 复检结论：能正确说明 `take()`+`wake()` 与"空槽 = 没人在睡"；能说明"入队 = 不丢事件"。
- **Deferred Re-checks**:
  - *(暂无)*
