//! 助手消息事件流：本 Stage 的学习者实现文件。
//!
//! 对照参考实现：`packages/ai/src/utils/event-stream.ts`。
//!
//! 对外契约（不要改方法签名）：
//!
//! - [`AssistantMessageEventStream::new`] 创建一个空流。
//! - [`AssistantMessageEventStream::push`] 由生产者同步调用；事件按调用顺序进入队列。
//! - [`AssistantMessageEventStream::end`] 结束流；`Some(message)` 额外解析 `result()`。
//! - [`AssistantMessageEventStream::result`] 与事件消费相互独立，可在事件被消费前/后等待。
//! - [`Stream`] 实现让消费者用 `next().await` 逐条拉取事件。
//!
//! 终止语义（与参考实现一致）：
//!
//! - `done` / `error` 事件本身仍会被消费者看到，同时把 `result()` 解析为事件里的消息。
//! - `end(Some(message))` 直接解析 `result()`，但不会伪造终止事件。
//! - `end(None)` 只关闭事件流；若此前没有终止事件，`result()` 永远保持 pending。
//! - 流终止后（`done`/`error`/`end` 任一发生），后续 `push` 必须被忽略。
//! - 消费者尚未轮询时 push 的事件必须被缓冲，不能丢失。
//! - 等待中的消费者必须被唤醒；等待中的 `result()` 也必须被唤醒。
//!
//! 约束：该类型必须是 `Clone + Send + Sync + 'static`，生产者与消费者可以各持一份句柄
//! 并发运行（`tokio::spawn` 是验收测试的一部分）。
//!
//! # 建议的推进顺序（每步跑一个测试文件）
//!
//! 1. `new` + `push` + `end` + `poll_next` → `cargo test -p pi-ai-core --test queue`
//! 2. `result()` + 两个方向的唤醒 → `cargo test -p pi-ai-core --test wake_result`
//! 3. 全部通过后 → `cargo run -p pi-ai-core --example stream_demo`
//!
//! # Rust 原生 API 小抄（忘了就查这里）
//!
//! ```text
//! // 队列：std::collections::VecDeque
//! let mut q: VecDeque<T> = VecDeque::new();   // 或 VecDeque::from(vec![..])
//! q.push_back(item);                          // 尾部入队
//! q.pop_front()  -> Option<T>                 // 头部出队，空则 None
//! q.is_empty()   -> bool
//!
//! // 共享可变性：std::sync::{Arc, Mutex}
//! let shared = Arc::new(Mutex::new(state));
//! let clone  = Arc::clone(&shared);           // 只加引用计数，指向同一份数据
//! let mut guard = shared.lock().unwrap();     // MutexGuard，离开作用域自动解锁
//!                                             // （锁中毒时 unwrap 会 panic，本关够用）
//!
//! // 唤醒句柄：std::task::Waker
//! state.waker = Some(cx.waker().clone());     // 登记"我睡着时叫醒我"
//! let w = state.waker.take();                 // Option::take 取出并置空
//! if let Some(w) = w { w.wake(); }            // 唤醒（wake 消费 w）
//!
//! // Stream 的 poll_next 里拿 &mut Self
//! let this = self.get_mut();                  // 需要 Self: Unpin（只含 Arc 时自动成立）
//!
//! // 把"一次轮询"变成 async 函数（不用手写 Future 类型）
//! futures_util::future::poll_fn(|cx| { ... Poll::Ready(x) / Poll::Pending }).await
//! ```

use std::collections::VecDeque;
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, Waker};

use futures_core::Stream;

use crate::types::{AssistantMessage, AssistantMessageEvent};

/// 生产者与消费者共享的底层状态。
///
/// 脚手架给出的“推荐布局”（字段可以改，但下面四个问题必须有答案：
/// 事件放哪、是否终止、结果放哪、谁在等）。
#[allow(dead_code)]
pub(crate) struct SharedState {
    /// 已 push 但尚未被消费者取走的事件（FIFO，保证顺序）。
    pub queue: VecDeque<AssistantMessageEvent>,
    /// 流是否已终止（`done` / `error` / `end` 任一发生）。
    pub terminated: bool,
    /// 最终结果；`None` 表示还没有。
    pub result: Option<AssistantMessage>,
    /// 正在 `poll_next` 里等待的消费者。
    pub consumer_waker: Option<Waker>,
    /// 正在 `result()` 里等待的调用方。
    pub result_waker: Option<Waker>,
}

/// 一条助手响应的事件流。生产者与消费者共享同一份内部状态。
#[derive(Clone)]
#[allow(dead_code)] // 骨架期字段还没被读取时不刷警告
pub struct AssistantMessageEventStream {
    /// `Clone` 只复制 `Arc`，两个句柄指向同一份 `SharedState`。
    pub(crate) state: Arc<Mutex<SharedState>>,
}

impl AssistantMessageEventStream {
    /// 创建一个空流。
    pub fn new() -> Self {
        // STEP 1
        // - 队列用 `VecDeque::new()`
        // - `terminated: false`、`result: None`、两个 waker 都是 `None`
        // - 外层用 `Arc::new(Mutex::new(SharedState { .. }))`
        AssistantMessageEventStream {
            state: Arc::new(Mutex::new(SharedState {
                queue: VecDeque::new(),
                terminated: false,
                result: None,
                consumer_waker: None,
                result_waker: None,
            })),
        }
    }

    /// 生产者推送一条事件。若流已终止，静默忽略。
    #[allow(unused_variables)] // 骨架期参数还没被用到
    pub fn push(&self, event: AssistantMessageEvent) {
        // STEP 2
        // 1) `let mut state = self.state.lock().unwrap();`
        // 2) 若 `state.terminated` → 直接 `return`（终止后的事件一律丢弃）
        // 3) 若 `event.is_terminal()` → 解析结果。推荐用借用版：
        //    `if let Some(message) = event.terminal_message_ref() { state.result = Some(message.clone()); }`
        //    它只借 payload，所以 event 之后仍可入队。
        // 4) `state.queue.push_back(event);`
        // 5) 把两个 waker `take()` 出来并 `wake()`。
        //    小技巧：先 take 再唤醒，可以避免"唤醒时的回调又去 lock 同一把锁"。
        //    如果想让锁尽早释放，可以在唤醒前先 `drop(state);`。
        let mut state = self.state.lock().unwrap();
        if state.terminated {
            return;
        }
        if event.is_terminal() {
            state.terminated = true;
            if let Some(msg) = event.terminal_message_ref() {
                state.result = Some(msg.clone())
            }
        }
        // 入队
        state.queue.push_back(event);

        let w = state.consumer_waker.take();
        if let Some(w) = w {
            w.wake();
        }
        let w = state.result_waker.take();
        if let Some(w) = w {
            w.wake();
        }
    }

    /// 结束事件流。`Some(message)` 同时解析 `result()`。
    #[allow(unused_variables)]
    pub fn end(&self, result: Option<AssistantMessage>) {
        // STEP 3
        // 1) 取锁
        // 2) `state.terminated = true;`
        // 3) `if let Some(message) = result { state.result = Some(message); }`
        // 4) 唤醒两个 waker（同 STEP 2 的做法）
        let mut state = self.state.lock().unwrap();
        state.terminated = true;
        if let Some(msg) = result {
            state.result = Some(msg)
        }

        let w = state.consumer_waker.take();
        if let Some(w) = w {
            w.wake();
        }
        let w = state.result_waker.take();
        if let Some(w) = w {
            w.wake();
        }
    }

    /// 等待最终结果。与事件消费相互独立。
    pub async fn result(&self) -> AssistantMessage {
        // STEP 4：用 `poll_fn` 把"一次轮询"变成 async 函数。
        // 模板（把 `___` 换成你的逻辑）：
        //
        // futures_util::future::poll_fn(|cx| {
        //     let mut state = self.state.lock().unwrap();
        //     if let Some(message) = &state.result {
        //         return Poll::Ready(___.clone());
        //     }
        //     state.result_waker = Some(cx.waker().clone());
        //     Poll::___
        // })
        // .await
        //
        // 要点：结果没就绪时必须登记 waker，否则 push/end 没有人可唤醒 → 测试超时。
        futures_util::future::poll_fn(|cx| {
            let mut state = self.state.lock().unwrap();
            if let Some(message) = &state.result {
                return Poll::Ready(message.clone());
            }
            state.result_waker = Some(cx.waker().clone());
            Poll::Pending
        })
        .await
    }
}

impl Default for AssistantMessageEventStream {
    fn default() -> Self {
        Self::new()
    }
}

impl Stream for AssistantMessageEventStream {
    type Item = AssistantMessageEvent;

    #[allow(unused_variables)]
    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        // STEP 5
        // `let this = self.get_mut();`（本类型只有 Arc，天然 Unpin）
        // 1) 取锁
        // 2) 队列非空 → `return Poll::Ready(Some(event))`
        // 3) 已终止 → `return Poll::Ready(None)`
        // 4) 否则登记 `consumer_waker` 并 `Poll::Pending`
        let this = self.get_mut();
        let mut state = this.state.lock().unwrap();

        if let Some(e) = state.queue.pop_front() {
            return Poll::Ready(Some(e));
        }
        if state.terminated {
            return Poll::Ready(None);
        }
        state.consumer_waker = Some(cx.waker().clone());
        Poll::Pending
    }
}
