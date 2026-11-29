# Stage 01: 事件流内核与终止语义（简化版 v2）

> **Scaffolding Tier**: `early-`（超轻脚手架：状态字段与推进步骤已给出） | **Primary Concept**: 双通道事件流的共享状态机（事件队列 + 终止结果 + Waker） | **Playbook Lens**: `reference-port + language-feature`
>
> **v2 简化说明**：学习者反馈“太久没写 Rust，对队列和原生 API 没印象”。本版把原本“自己设计内部状态 + 手写 Future”降级为：**状态结构已给出、`result()` 用 `poll_fn` 不用手写 Future、按 STEP 1→5 推进、附 API 小抄、测试拆成两个可分别变绿的文件**。

## 1. The Problem & Learning Goal

- **Why this stage exists now**: 所有 provider 适配器最终都产出同一种东西：一条可被 agent 循环边收边处理的助手消息事件流；同时调用方还需要一个与消费节奏解耦的最终结果。参考实现用 TS 的 `AsyncIterable` + Promise 同时提供这两个通道。Rust 没有 GC 堆上的 generator frame，必须显式设计共享状态、唤醒与终止规则。这一层不牢，后面所有 SSE / 工具调用逻辑都会建在流沙上。
- **Learning Goal**: 在生产者与消费者处于不同任务、事件可能先于消费到达的情况下，你能独立实现 `AssistantMessageEventStream`：事件不丢不乱、等待者被正确唤醒、`done/error/end` 三种终止路径语义与参考实现一致、`result()` 与事件消费互不依赖。
- **本关刻意不考**：自己设计状态布局、手写 `Future` 实现、`Pin` 投影、取消语义（Stage 05）。

## 2. Core Concept

把事件流看成一个只有两种观察者的小型状态机：

1. **事件通道（pull）**：消费者通过 `Stream::poll_next` 拉取。队列非空就交付；队列为空且已终止就返回 `None`；队列为空且未终止就登记 `Waker` 并返回 `Pending`。
2. **结果通道（push→await）**：`result()` 是独立的 future。最终结果可能来自 `done`/`error` 事件，也可能来自 `end(Some(msg))`。结果未就绪时同样登记 `Waker`；就绪后应可重复等待。

关键不变量：

- `push(&self)` 是同步的，而内部状态要能共享可变 → `Arc<Mutex<SharedState>>`（脚手架已给出这个形状）。
- 终止事件（`done`/`error`）既要把自己交给消费者，又要解析结果并同时唤醒两条通道上的等待者。
- 终止之后到达的 `push` 一律忽略；已经入队的事件仍要能被排空。
- `end(None)` 只关闭事件通道，不伪造结果；若此前没有终止事件，`result()` 永远 pending。
- `poll_next` 里不能阻塞、不能 `block_on`、不能为了拿到结果而先消费整条流。

### Source vs. Target Lens

- **Reference Implementation**:
  - `packages/ai/src/utils/event-stream.ts#L26-L95`（`EventStream`：`FifoQueue`、`waiting` 队列、`push/end/result`）
  - `packages/ai/src/utils/event-stream.ts#L97-L135`（`AssistantMessageEventStream`：终止事件判定与 `durationMs`）
  - `packages/ai/src/types.ts`（`AssistantMessageEvent` 联合类型，文件内 L852 起）
  - `packages/ai/test/event-stream.test.ts#L6-L95`（缓冲、顺序、结束唤醒、显式结果）
- **How the source does it**: TS 的 `EventStream` 同时实现 `AsyncIterable` 并提供 `result(): Promise<R>`。`push` 时如果有等待中的 iterator 就直接交付，否则入队。`end()` 唤醒所有等待者。`done`/`error` 由构造函数传入的闭包识别。
- **How the target language/runtime differs**:
  - TS 是拉取协议且等待者可多个、`push` 能“直接交付”；Rust 的 `Stream` 是单消费者拉取，用**队列 + 唤醒**保证顺序。
  - TS 的 Promise 可任意次 `await`；Rust 的 `result()` 要自己做“结果缓存 + 可重复等待”（`poll_fn` + 结果槽位即可）。
  - TS 闭包 `isComplete`/`extractResult` 在 Rust 里已由脚手架的 `is_terminal()` / `terminal_message_ref()` 提供（借用版，不抢走事件）。
  - `AbortSignal`/`try-finally` 清理在 Rust 由 `Drop` 承担，本关不涉及取消。

## 3. New Observable Behavior

- `cargo test -p pi-ai-core --test queue` → `5 passed`（队列 / 顺序 / 终止后忽略 / pending / Clone 共享）。
- `cargo test -p pi-ai-core --test wake_result` → `8 passed`（done/error/end 结果、重复等待、双向唤醒、`Send + Sync + 'static`）。
- `cargo run -p pi-ai-core --example stream_demo` 逐条打印 `start → thinking_* → text_* → done`，最后打印最终消息文本；事件不是等全部生成完才出现。

## 4. Code Entrypoints & Implementation Scope

### What You Implement (Learner Owns)

`crates/pi-ai-core/src/event_stream.rs` 里的 5 个 STEP（每个函数体内都有带编号的提示注释）：

| STEP | 函数 | 要做的事 |
| :--- | :--- | :--- |
| 1 | `new()` | 构造空的 `SharedState` 并用 `Arc::new(Mutex::new(..))` 包起来 |
| 2 | `push()` | 取锁 → 已终止则 return → 终止事件解析 result → 入队 → take+wake 两个 waker |
| 3 | `end()` | 取锁 → `terminated = true` → 可选解析 result → take+wake 两个 waker |
| 4 | `result()` | 用 `futures_util::future::poll_fn` 写“一次轮询”：有结果就 Ready，否则登记 waker + Pending |
| 5 | `poll_next()` | `self.get_mut()` → 队列 → 终止 → 登记 consumer waker 的三段式 |

- **已知的脚手架**：`SharedState` 的 5 个字段（`queue: VecDeque<_>`、`terminated: bool`、`result: Option<_>`、`consumer_waker`、`result_waker`）与 `AssistantMessageEventStream { state: Arc<Mutex<SharedState>> }` 已给出。你可以改字段，但改之前想清楚四个问题：事件放哪、是否终止、结果放哪、谁在等。
- **Rust API 小抄**已写在 `event_stream.rs` 文件头注释里（`VecDeque::push_back/pop_front`、`Arc::clone`、`Mutex::lock().unwrap()`、`Option::take`、`Waker::wake`、`Pin::get_mut`、`poll_fn`）。
- **注意点**：想“既解析结果、又把事件交给消费者”，用借用版 `event.terminal_message_ref()` 再 `.clone()` 一次 payload；不要先把 `event` 按值消费掉。

### What Is Prepared for You (Scaffold & Harness)

- `crates/pi-ai-core/src/types.rs`：归一化 `AssistantMessage` / `ContentBlock` / `Usage` / `StopReason` / `AssistantMessageEvent`，含 `kind()`、`is_terminal()`、`terminal_message_ref()`。
- `crates/pi-ai-core/src/faux.rs`：脚本化 provider，用你的 `push` 产生一条完整流；`spawn_scripted()` 与消费者并发运行。
- `crates/pi-ai-core/tests/queue.rs`（5 个测试，STEP 1/2/3/5，不含 `result()`）+ `tests/wake_result.rs`（8 个测试，STEP 4 与唤醒）。
- `crates/pi-ai-core/examples/stream_demo.rs`：可观察行为 demo。
- `crates/poll-playground/`（独立 crate，不依赖 `pi-ai-core`，随便改随便删）：手写 `poll`/`Waker` 的可运行教学示例 —— 最小执行器、`ToyDelay`（存 waker + 交线程 + `wake()`）、不需要 waker 的 `Stream`、以及"忘记 wake 就永久挂住"的演示：
  ```bash
  cargo run -p poll-playground
  ```
- 依赖已接好：`futures-core`、`futures-util`、`tokio`（rt-multi-thread/macros/sync/time）、`serde_json`。

## 5. Acceptance Command & Anti-Bypass Criteria

```bash
cargo test -p pi-ai-core            # 期望 15 passed（13 验收 + 2 transfer）
cargo run -p pi-ai-core --example stream_demo
```

- **Anti-bypass invariant**（测试绿不等于过关，diff 必须满足）：
  - `poll_next` 必须是真正的增量拉取：不能先 `spawn` 一个任务把事件收进 `Vec` 再用 `stream::iter` 伪装；不能 `block_on` 或 sleep 等生产完成。
  - `push` / `end` 必须真的唤醒等待者：`wakes_waiting_consumer_as_events_arrive`、`wakes_waiting_result_future` 只入队不唤醒会超时。
  - `result()` 必须独立于消费速率；不能靠“消费完再解析”。
  - `done`/`error` 事件本身必须出现在消费序列里，不能收到就关闭丢事件。
  - 禁止 `Rc`/`RefCell`/`unsafe`/`static mut` 绕开共享状态；`stream_handle_is_send_sync_static` 是编译期约束。
  - 禁止把测试里的固定事件序列硬编码进 `event_stream.rs`。

## 6. Transfer Challenge *(Unlocked after Functional Pass)*

- **已选定 Variation 1**，脚手架已就位：`crates/pi-ai-core/tests/transfer.rs`（2 个测试，手动 poll + 两个 `WakeCounter`，零 sleep 零 spawn，完全确定性）。
  - `one_terminal_event_wakes_both_waiters`：两个睡眠者同时在场，数"各被唤醒几次"，专门暴露"两个槽合并成一个"或"只唤醒一边"。
  - `waiters_receive_their_own_channel_value`：非终止事件只改变事件通道，`result()` 必须仍 `Pending`。
- **其它备选 Variation**（选 1 个即可，10 分钟内）：
  1. **慢消费者**：消费者取出前几条后 sleep，生产者一次性连续 `push` 20 条 `TextDelta` 再 `end(Some(final_message))`；断言 20 条顺序正确、一条不丢、`result()` 为最终消息。
  2. **消费者提前 drop**：只取 3 条后 drop 消费者，生产者继续 `push` 并 `end(None)`；要求不 panic、不死锁。
- **口头机制题**：消费者 drop 之后，你的 `push` 是继续入队还是直接丢弃？和 TS `EventStream` 的 `waiting` 队列相比差在哪，为什么在 Rust 单消费者 `Stream` 下可以接受？
- 可以明确说“跳过 transfer”；跳过会单独记录，并在后续 Stage 自然复检。

## 7. Reference Pointers

- 参考实现（已在本地检出 v1.7.0 核对）：`packages/ai/src/utils/event-stream.ts`（`EventStream` L26-L95、`AssistantMessageEventStream` L97-L135）、`packages/ai/src/types.ts`（`AssistantMessageEvent` L852 起）、`packages/ai/test/event-stream.test.ts`
- Rust 文档（只查需要的部分）：`std::collections::VecDeque`、`std::task::Waker`、`std::sync::Mutex`、`futures_core::Stream::poll_next`、`futures_util::future::poll_fn`、`Pin::get_mut`
- tokio tutorial *Async in depth*：`Future` 与 `Poll` 契约、Task wake ups with `Waker`（`Delay` 例子）、执行器循环
- tokio 源码里同一形状的"标准答案"：`tokio::sync::mpsc::Receiver::poll_recv`（内部就是"队列 → 终态 → 登记 waker"）
