# Learning Progress: pi-ai 流处理层 Rust 移植

## Overview
- **End Goal**: 在 Rust 项目中，独立完成 `pi-ai` 流处理层的移植：统一事件流内核 + OpenAI-compatible / Anthropic 适配器，具备增量 SSE、工具参数流式解析、取消与错误终结、重试与离线 parity 测试。
- **Playbooks**: Primary: `reference-port` | Secondary: `language-feature`
- **Learner Background**: Rust 异步基础扎实，给 `tokio-rs/mini-redis` 做过贡献，熟悉 task / channel / 取消与背压；`Stream`、`Pin`、手写 `poll_next` 处于“会用但想练熟”的阶段。
- **Skipped Prerequisites**: tokio 基础（spawn、mpsc、select、timeout）——由 mini-redis 贡献经历证明，不再单独设关。
- **Reference Source**: `packages/ai`（参考仓库内的 `@earendil-works/pi-ai` v1.6.0；本文档路径均相对参考仓库根目录）
- **Repo Mode**: `standalone learning repo`（当前 `pi-rust-port-practice`）

## Current Pointer
- **Current Stage**: `01` — `事件流内核与终止语义` ([01-event-stream-kernel.md](stages/01-event-stream-kernel.md))
- **Status**: `in_progress`
- **Scaffolding Tier**: `early`
- **Diff Anchor**: `initial scaffold files: Cargo.toml, crates/pi-ai-core/{Cargo.toml,src/types.rs,src/event_stream.rs,src/faux.rs,src/lib.rs,tests/event_stream.rs,examples/stream_demo.rs}`（尚未提交）
- **Next Concrete Action**: 阅读 `crates/pi-ai-core/src/event_stream.rs`，实现内部状态与 `new/push/end/result/poll_next`，然后运行：
  ```bash
  cargo test -p pi-ai-core --test event_stream
  ```

## Roadmap & Mastery Log

> 未来 Stage 只列标题、目标能力与依赖；详细关卡在前一关关闭后按需生成。

| Stage | Title | Target Capability ("In X, independently Y") | Dependencies | Functional | Transfer | Evidence / Card |
| :--- | :--- | :--- | :--- | :--- | :--- | :--- |
| 01 | 事件流内核与终止语义 | 在生产者与消费者并发运行时，独立实现可缓冲、可唤醒、`result()` 独立的 `AssistantMessageEventStream` | 无 | `pending` | `pending` | [01-event-stream-kernel.md](stages/01-event-stream-kernel.md) |
| 02 | OpenAI-compatible SSE 增量解析 | 在任意字节分块与 UTF-8 截断下，独立把 Chat Completions SSE 流转成 text/thinking 事件，且不整体缓冲 | 01 | — | — | *(planned)* |
| 03 | 工具调用流式聚合 | 在参数分片、index/id 交错时，独立归并 `toolcall_*` 事件并产出完整 `ToolCall` | 02 | — | — | *(planned)* |
| 04 | 增量 JSON 参数快照 | 在参数文本未闭合/格式错误时，独立让 `toolcall_delta` 的 `partial.arguments` 实时可用 | 03 | — | — | *(planned)* |
| 05 | 故障、取消与终结 | 在 abort、HTTP 错误、缺失 `finish_reason` 时，独立完成 error 事件、stop reason 与 usage 终结语义 | 03 | — | — | *(planned)* |
| 06 | Anthropic 适配器与统一抽象 | 在第二种协议下，独立复用内核并引入 adapter 抽象，处理 `message_start/message_stop` 校验与不同 SSE 解码规则 | 05 | — | — | *(planned)* |
| 07 | Provider 注册表、重试与溢出 | 在多 provider 场景下，独立做适配器注册、429/5xx 重试与 context overflow 识别 | 06 | — | — | *(planned)* |

### Verified Evidence Log
*(每关完成后追加一条；Stage 01 尚未完成。)*

## Stuck Points & Deferred Re-checks
- **Active Stuck Points**:
  - *(暂无)*
- **Deferred Re-checks**:
  - *(暂无)*
