# Stage 01: 事件流内核与终止语义

> **Scaffolding Tier**: `early` | **Primary Concept**: 双通道事件流的共享状态机（事件队列 + 终止结果 + Waker） | **Playbook Lens**: `reference-port + language-feature`

## 1. The Problem & Learning Goal

- **Why this stage exists now**: 所有 provider 适配器最终都产出同一种东西：一条可被 agent 循环边收边处理的助手消息事件流；同时调用方还需要一个与消费节奏解耦的最终结果。参考实现用 TS 的 `AsyncIterable` + Promise 同时提供这两个通道。Rust 没有 GC 堆上的 generator frame，也没有“同一个对象既被 async iterator 消费、又被 `await result()` 共享”的天然语义，必须显式设计共享状态、唤醒与终止规则。这一层不牢，后面所有 SSE / 工具调用逻辑都会建在流沙上。
- **Learning Goal**: 在生产者与消费者处于不同任务、事件可能先于消费到达的情况下，你能独立实现 `AssistantMessageEventStream`，做到：事件不丢不乱、等待者被正确唤醒、`done/error/end` 三种终止路径语义与参考实现一致、`result()` 与事件消费互不依赖。
- **Revisited from earlier stages**: 无（首关）。

## 2. Core Concept

把事件流看成一个只有两种观察者的小型状态机：

1. **事件通道（pull）**：消费者通过 `Stream::poll_next` 拉取。队列非空就交付；队列为空且已终止就返回 `None`；队列为空且未终止就注册 `Waker` 并返回 `Pending`。
2. **结果通道（push→await）**：`result()` 是独立的 future。最终结果可能来自 `done`/`error` 事件，也可能来自 `end(Some(msg))`。结果未就绪时同样注册 `Waker`；就绪后应可重复等待。

关键不变量：

- `push(&self)` 是同步的，因此内部状态需要**共享可变性**（`Clone` 出来的句柄必须指向同一份状态）。这是 TS 对象引用语义在 Rust 中的显式化。
- 终止事件（`done`/`error`）既要把自己交给消费者，又要解析结果并同时唤醒两条通道上的等待者。
- 终止之后到达的 `push` 一律忽略；已经入队的事件仍要能被排空。
- `end(None)` 只关闭事件通道，不伪造结果；若此前没有终止事件，`result()` 永远 pending。
- 消费者先于生产者启动、生产者先于消费者结束，两种时序都必须成立。
- `poll_next` 里不能阻塞、不能 `block_on`、不能为了拿到结果而先消费整条流。

Rust 侧要做的设计选择（不规定实现）：共享状态放在哪里、如何避免在 `poll_next` 中跨 `await` 持锁、消费者与结果等待者是否需要各自的唤醒槽、`Clone` 如何共享底层状态。`Arc<Mutex<State>>` + `Waker`、`tokio::sync` 原语、或自定义 future 都是可行方向；验收测试只约束外部行为与 `Send + Sync + 'static`。

### Source vs. Target Lens

- **Reference Implementation**:
  - `packages/ai/src/utils/event-stream.ts#L26-L95`（`EventStream`：`FifoQueue`、`waiting` 队列、`push/end/result`）
  - `packages/ai/src/utils/event-stream.ts#L97-L135`（`AssistantMessageEventStream`：终止事件判定与 `durationMs`）
  - `packages/ai/src/types.ts#L833-L849`（`AssistantMessageEvent` 联合类型）
  - `packages/ai/test/event-stream.test.ts#L6-L95`（缓冲、顺序、结束唤醒、显式结果）
- **How the source does it**: TS 的 `EventStream` 同时实现 `AsyncIterable` 并提供 `result(): Promise<R>`。`push` 时如果有等待中的 iterator，就直接把事件交给它；否则入队。`end()` 唤醒所有等待者。多个 `Symbol.asyncIterator()` 可以各自注册等待者，事件按等待者注册顺序分发。`done`/`error` 事件由构造函数传入的 `isComplete`/`extractResult` 闭包识别。
- **How the target language/runtime differs**:
  - TS 的 `AsyncIterable` 是拉取协议，但等待者可以是多个、且 `push` 能“直接交付”；Rust 的 `Stream` 是单消费者拉取，通常用**队列 + 唤醒**而不是直接交付，因此顺序保证来自队列，而不是等待者注册顺序。
  - TS 的 Promise 可以被任意多次 `await`；Rust 的 `result()` future 需要自己实现“结果缓存 + 可重复等待”。
  - TS 闭包捕获的 `isComplete`/`extractResult` 在 Rust 里更适合变成 `AssistantMessageEvent` 上的方法（已由脚手架提供），把学习焦点留给状态机与并发正确性。
  - `AbortSignal`/`try/finally` 的资源清理在 Rust 里由 `Drop` 承担；本关先不处理取消，Stage 05 再引入。

## 3. New Observable Behavior

- `cargo test -p pi-ai-core --test event_stream` 从“8 个测试因 `todo!()` 失败”变为全部通过（含增量唤醒与并发 `result()`）。
- `cargo run -p pi-ai-core --example stream_demo` 会逐条打印 `start → thinking_start → thinking_delta → … → text_* → done`，最后打印最终消息文本；事件不是等全部生成完才出现。
- 在第一条事件被 `push` 后，等待中的消费者立即被唤醒；生产者不需要等消费者消费完才继续。

## 4. Code Entrypoints & Implementation Scope

### What You Implement (Learner Owns)

- `crates/pi-ai-core/src/event_stream.rs`
  - `AssistantMessageEventStream` 的内部字段与 `Clone` 实现（可保留 `#[derive(Clone)]`，也可手写）。
  - `new()`：初始化队列、终止标记、结果槽位、唤醒槽位。
  - `push(&self, event)`：入队；终止事件解析结果；唤醒消费者与结果等待者；终止后忽略。
  - `end(&self, result)`：关闭事件通道；可选解析结果；唤醒等待者。
  - `result(&self)`：结果已就绪立即返回；否则注册唤醒并等待；可重复等待。
  - `Stream::poll_next`：队列 → 终止 → `Pending` 的三段式；正确注册 `Waker`。
- **设计自由度**：脚手架只固定方法签名与 `Clone + Send + Sync + 'static` 契约；内部同步原语、状态布局、是否额外拆分类型全部由你决定。

### What Is Prepared for You (Scaffold & Harness)

- `crates/pi-ai-core/src/types.rs`：归一化 `AssistantMessage`、`ContentBlock`、`Usage`、`StopReason` 与 `AssistantMessageEvent`，以及 `is_terminal()` / `terminal_message()`。
- `crates/pi-ai-core/src/faux.rs`：脚本化 provider，使用你的 `push` 产生一条完整流；`spawn_scripted()` 会与消费者并发运行。
- `crates/pi-ai-core/tests/event_stream.rs`：9 个验收测试（缓冲、终止忽略、done/error/end 结果、pending 语义、重复等待、消费者唤醒、结果唤醒、`Send + Sync + 'static`）。
- `crates/pi-ai-core/examples/stream_demo.rs`：可观察行为 demo。
- Cargo workspace、tokio / futures-core / serde_json 依赖已接好。

## 5. Acceptance Command & Anti-Bypass Criteria

- **Run command**:
  ```bash
  cargo test -p pi-ai-core --test event_stream
  ```
- **Expected result**: `test result: ok. 9 passed`；随后 `cargo run -p pi-ai-core --example stream_demo` 能逐条打印事件并输出最终消息。
- **Anti-bypass invariant**（测试绿不等于过关，diff 必须满足）：
  - `poll_next` 必须是真正的增量拉取：不能在内部先 `spawn` 一个任务把事件收进 `Vec`，再用 `stream::iter` 伪装；也不能 `block_on` 或 sleep 等待生产完成。
  - `push` 必须唤醒等待中的消费者。`wakes_waiting_consumer_as_events_arrive` 会在两条事件之间等待消费者确认；只入队不唤醒会超时。
  - `result()` 必须独立于消费速率。`wakes_waiting_result_future` 在消费尚未开始时等待结果；若 `result()` 依赖“消费完再解析”会超时。
  - 终止语义不能被简化成“收到 done 就直接关闭、丢掉事件”：`done`/`error` 事件本身必须出现在消费序列里。
  - 禁止用 `Rc`/`RefCell`/`unsafe`/全局 `static mut` 绕开共享状态设计；`stream_handle_is_send_sync_static` 是编译期约束。
  - 禁止把测试里的固定事件序列硬编码进 `event_stream.rs`；实现必须对任意事件序列成立。

## 6. Transfer Challenge *(Unlocked after Functional Pass)*

Once the acceptance command passes and diff review confirms the invariant:

- **Variation**:
  1. 慢消费者：消费者每取一条事件 sleep 5ms；生产者一次性连续 `push` 100 条 `TextDelta`，最后 `end(Some(final_message))`。断言 100 条顺序正确、一条不丢、`result()` 为最终消息。
  2. 消费者提前 drop：只取 3 条事件后 drop 消费者；生产者继续 `push` 10 条并 `end(None)`，要求不 panic、不死锁、不无限增长（可在 drop 后检查生产者侧是否仍能完成）。
- **How it verifies transfer**: 新增/激活一个慢消费者集成测试并运行 `cargo test -p pi-ai-core --test event_stream`（或独立 `tests/transfer_slow_consumer.rs`）。同时用一句话回答：消费者 drop 后，你的 `push` 是继续入队还是直接丢弃？这与 TS `EventStream` 的 `waiting` 队列行为有什么差异，为什么在 Rust 单消费者 `Stream` 下可以接受？
- 你可以完成它来获得完整掌握，也可以明确说“跳过 transfer”；跳过会单独记录，并在后续 Stage 自然复检。

## 7. Reference Pointers

- 参考实现：`packages/ai/src/utils/event-stream.ts`、`src/types.ts#L833-L849`、`test/event-stream.test.ts`
- Rust 文档：`std::task::Waker`、`futures_core::Stream::poll_next`、`std::pin::Pin`
- 可选阅读：`tokio::sync::mpsc` 的 `poll_recv`、`tokio::sync::Notify`、`std::sync::Mutex` 的锁范围
