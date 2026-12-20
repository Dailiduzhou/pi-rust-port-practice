# Stage 01: 事件流内核与终止语义（简化版 v2）

> **Scaffolding Tier**: `early + API cheat-sheet`（历史注：v2 简化版，原标注 `early-`，已给出状态字段、分步骨架与 API 小抄） | **Primary Concept**: 双通道事件流的共享状态机（事件队列 + 终止结果 + `Waker` 唤醒） | **Playbook Lens**: `reference-port + language-feature`

## 1. Why This Stage Exists & Learning Goal

- **当前缺口 / 失败模式**: 项目启动时还没有承载流式输出的统一容器。所有 provider 适配器最终都必须产出同一种东西：一条可被 agent 循环边收边处理的助手消息事件流，同时调用方还需要一个与消费节奏解耦的最终 `AssistantMessage` 结果。如果不先解决“异步生产 + 顺序缓冲 + 唤醒 + 终止语义”，后续 SSE 与工具调用解析都会无处落脚。
- **在整条路线中的位置**: 这是整条移植路线的最小可运行垂直切片（Anchor Slice），直接对应参考实现的核心基础设施 `EventStream` / `AssistantMessageEventStream`。它为 Stage 02（OpenAI SSE 解码）、Stage 03（工具调用聚合）、Stage 05（异步取消与终结）直至 Stage 07（Anthropic 适配器复用）提供统一出口。
- **跳过或绕过的代价**: 若用一次性 `Vec` 收集整条响应再返回，会破坏增量流式不变量（首 token 延迟退化为整句延迟）；若忽略 `Waker` 登记或混淆两条通道的唤醒槽，消费者或 `result()` 会在并发任务中永久挂起或丢失终止事件。
- **Learning Goal**: 在生产者与消费者处于不同任务、事件可能先于消费到达的情况下，你能独立实现 `AssistantMessageEventStream`：事件不丢不乱、等待者被正确唤醒、`done`/`error`/`end` 三种终止路径语义与参考实现一致、`result()` 与事件消费互不依赖。
- **本关刻意不考**: 自己设计内部状态布局、手写 `Future` 类型、`Pin` 投影（留至 Stage 06）、取消语义（留至 Stage 05）。

## 2. Background Knowledge & Core Concept

### Knowledge Calibration Note
- **Assumed solid**: Tokio 多任务并发与基础 channel 概念（来自 `mini-redis` 贡献经历）。
- **Unpacked here**: Rust `Stream::poll_next` 与 `Waker` 底层契约、为什么 `poll` 内部不能 `.await`、以及用 `poll_fn` 表达独立结果通道的方式；正交标准库 API（`VecDeque` / `Arc<Mutex<_>>` / `Waker`）通过 Axis B 小抄支持。
- **校准结论（已归档）**: 本关已完成 Functional + Transfer（双 `WakeCounter`）+ 机制口述复检，核心心智已晋升至 `Verified / Solid`。

### Background Knowledge Supplement *(Calibrated to Learner Level — Zero-Spoiler)*
- **为什么 `poll` 里不能 `.await`**：`Stream::poll_next` 是同步函数，由执行器主动驱动。当数据尚未到达时，状态机必须把当前任务的 `Waker` 存下来并立刻返回 `Poll::Pending`，把线程控制权还给执行器；等生产者放入新数据时调用 `waker.wake()`，执行器才会再次调用 `poll_next`。
- **为什么需要两个独立的唤醒槽**：事件流消费方（`poll_next`）和结果等待方（`result()`）可能运行在两个不同任务里并同时进入 `Pending`。如果共用一个槽，后登记的 waker 会覆盖前一个，导致另一方永久睡死。
- **为什么本类型天然满足 `Unpin`**：结构体里只持有一个 `Arc<Mutex<SharedState>>`，不含自引用字段，因此 `Pin<&mut Self>` 可以安全地通过 `self.get_mut()` 拿到 `&mut Self`，无需手写 `Pin` 投影。

### Core Concept & Invariants

把事件流看成一个只有两种观察者的小型状态机：

1. **事件通道（pull）**：消费者通过 `Stream::poll_next` 拉取。队列非空就交付；队列为空且已终止就返回 `None`；队列为空且未终止就登记 `consumer_waker` 并返回 `Pending`。
2. **结果通道（push → await）**：`result()` 是独立的 future。最终结果可能来自 `done`/`error` 事件，也可能来自 `end(Some(msg))`。结果未就绪时登记 `result_waker`；就绪后可重复等待。

关键不变量：
- `push(&self)` 是同步的，内部状态需跨任务共享可变 → `Arc<Mutex<SharedState>>`。
- 终止事件（`done`/`error`）既要把事件本身交给消费者，又要解析结果并唤醒等待者。
- 终止之后到达的 `push` 一律忽略；已经入队的事件仍须被排空。
- `end(None)` 只关闭事件通道，不伪造结果；若此前没有终止事件，`result()` 保持 `Pending`。
- `poll_next` 中禁止阻塞、禁止 `block_on`、禁止为获取结果而先消费整条流。

### Source vs. Target Lens

- **Reference Implementation**:
  - `packages/ai/src/utils/event-stream.ts#L26-L95`（`EventStream`：`FifoQueue`、`waiting` 队列、`push`/`end`/`result`）
  - `packages/ai/src/utils/event-stream.ts#L97-L135`（`AssistantMessageEventStream`：终止事件判定与 `durationMs`）
  - `packages/ai/src/types.ts`（`AssistantMessageEvent` 联合类型，文件内 L852 起）
  - `packages/ai/test/event-stream.test.ts#L6-L95`（缓冲、顺序、结束唤醒、显式结果）
- **How the source does it**: TS 的 `EventStream` 同时实现 `AsyncIterable` 并提供 `result(): Promise<R>`。`push` 时若有等待中的 iterator 就直接交付，否则入队；`end()` 唤醒所有等待者；`done`/`error` 由构造函数传入的闭包识别。
- **How the target language/runtime differs**:
  - TS 是拉取协议且等待者可多个、`push` 能“直接交付”；Rust 的 `Stream` 是单消费者拉取，用**队列 + `Waker` 唤醒**保证顺序与解耦。
  - TS 的 Promise 天然可任意次 `await`；Rust 的 `result()` 需显式做“结果缓存 + 可重复等待”（`poll_fn` + 结果槽位）。
  - TS 闭包 `isComplete`/`extractResult` 在 Rust 侧由脚手架方法 `is_terminal()` / `terminal_message_ref()`（借用版，避免按值移走事件）承担。
  - `AbortSignal`/`try-finally` 清理在 Rust 由 `Drop` 承担，本关暂不涉及取消。

## 3. New Observable Behavior

- `cargo test -p pi-ai-core --test queue` → `5 passed`（队列 / 顺序 / 终止后忽略 / pending / `Clone` 共享）。
- `cargo test -p pi-ai-core --test wake_result` → `8 passed`（`done`/`error`/`end` 结果、重复等待、双向唤醒、`Send + Sync + 'static`）。
- `cargo run -p pi-ai-core --example stream_demo` 逐条打印 `start → thinking_* → text_* → done`，最后打印最终消息文本；事件边生成边到达，而非收齐后统一打印。

## 4. Code Entrypoints & Implementation Scope

### What You Implement (Learner Owns)

`crates/pi-ai-core/src/event_stream.rs` 里的 5 个入口：

| STEP | 函数 | 契约职责 |
| :--- | :--- | :--- |
| 1 | `new()` | 初始化空的共享状态并用 `Arc<Mutex<SharedState>>` 封装 |
| 2 | `push()` | 加锁 → 终止后忽略 → 终止事件借用解析 `result` → 事件入队 → 唤醒等待者 |
| 3 | `end()` | 加锁 → 标记终止 → 可选写入 `result` → 唤醒等待者 |
| 4 | `result()` | 用 `futures_util::future::poll_fn` 实现可重复等待的结果查询与 `result_waker` 登记 |
| 5 | `poll_next()` | 按“队列非空 → 已终止 → 登记 `consumer_waker` 返回 `Pending`”三段契约推进 |

- **Design freedom**（Axis A：`early` 档）：`SharedState` 5 个字段与方法签名已由脚手架提供，专注正确实现状态迁移与唤醒契约；你可以调整内部细节，但不得改动公开签名。
- **Orthogonal API cheat-sheet**（Axis B）：文件头附有 `VecDeque`、`Arc`/`Mutex`、`Option::take`、`Waker::wake`、`Pin::get_mut`、`poll_fn` 的无关示例小抄。

### What Is Prepared for You (Scaffold & Harness)

- `crates/pi-ai-core/src/types.rs`：归一化 `AssistantMessage` / `ContentBlock` / `Usage` / `StopReason` / `AssistantMessageEvent`，含 `kind()`、`is_terminal()`、`terminal_message_ref()`。
- `crates/pi-ai-core/src/faux.rs`：脚本化 provider，通过 `push` 产生完整流；`spawn_scripted()` 与消费者并发运行。
- `crates/pi-ai-core/tests/queue.rs`（5 个测试）+ `tests/wake_result.rs`（8 个测试）。
- `crates/pi-ai-core/examples/stream_demo.rs`：可观察行为 demo。
- `crates/poll-playground/`（独立无关教学沙箱，可运行 `cargo run -p poll-playground`）：最小执行器、`ToyDelay` 存 waker、无 waker 的 `Stream` 以及“忘记 wake 导致挂起”演示。
- 依赖已配置：`futures-core`、`futures-util`、`tokio`、`serde_json`。

## 5. Acceptance Command & Anti-Bypass Criteria

- **Run command**:
  ```bash
  cargo test -p pi-ai-core            # 期望 15 passed（13 验收 + 2 transfer）
  cargo run -p pi-ai-core --example stream_demo
  ```
- **Suggested narrow focus**:
  ```bash
  cargo test -p pi-ai-core --test queue        # 先验证队列与终止语义（5 passed）
  cargo test -p pi-ai-core --test wake_result  # 再验证 result() 与双向唤醒（8 passed）
  ```
- **Expected result**: `queue` 5 passed、`wake_result` 8 passed、`transfer` 2 passed；`stream_demo` 逐条增量输出事件。
- **Anti-bypass invariant**:
  - `poll_next` 必须为真增量拉取：禁止 `spawn` 收进 `Vec` 再用 `stream::iter` 伪装，禁止 `block_on` 或 sleep 等待生产结束。
  - `push` / `end` 必须真正唤醒等待者（只入队不唤醒会使唤醒测试超时）。
  - `result()` 必须独立于消费速率，不能依赖“消费完事件流再解析”。
  - `done`/`error` 事件本身必须被消费者看到，不能因终止而丢弃。
  - 禁止 `Rc`/`RefCell`/`unsafe`/`static mut` 绕开并发安全约束（`stream_handle_is_send_sync_static` 编译期守卫）。
  - 禁止将固定事件序列硬编码进 `event_stream.rs`。

## 6. Transfer Challenge *(Unlocked after Functional Pass)*

- **已选定并通过的 Variation 1**：`crates/pi-ai-core/tests/transfer.rs`（手动 poll + 两个 `WakeCounter`，零 sleep 零 spawn，完全确定性）。
  - `one_terminal_event_wakes_both_waiters`：两个睡眠者同时在场，计数各自唤醒次数，专抓“双槽合并”或“只唤醒一边”。
  - `waiters_receive_their_own_channel_value`：非终止事件只推进事件通道，`result()` 必须保持 `Pending`。
- **其他备选 Variation（归档记录）**：
  1. 慢消费者积压 20 条 `TextDelta` 后再 `end(Some(final_message))`，验证有序不丢事件。
  2. 消费者提前 drop 后生产者继续 `push`/`end(None)`，验证不 panic 不死锁。
- **口头机制题（已通过）**：解释 `push` 里对 `consumer_waker` `take()+wake()` 后为何不回填，以及空槽只入队为何不丢事件。

## 7. Reference Pointers

- 参考实现（v1.7.0 核对）：`packages/ai/src/utils/event-stream.ts`（`EventStream` L26-L95、`AssistantMessageEventStream` L97-L135）、`packages/ai/src/types.ts`（`AssistantMessageEvent` L852 起）、`packages/ai/test/event-stream.test.ts`
- Rust 文档：`std::collections::VecDeque`、`std::task::Waker`、`std::sync::Mutex`、`futures_core::Stream::poll_next`、`futures_util::future::poll_fn`、`Pin::get_mut`
- Tokio 延伸：`tokio` tutorial *Async in depth*；`tokio::sync::mpsc::Receiver::poll_recv`
