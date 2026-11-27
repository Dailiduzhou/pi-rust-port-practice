//! 助手消息事件流：本 Stage 的学习者实现文件。
//!
//! 对照参考实现：`packages/ai/src/utils/event-stream.ts`。
//!
//! 对外契约（不要改方法签名，内部状态与同步原语由你设计）：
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

use std::pin::Pin;
use std::task::{Context, Poll};

use futures_core::Stream;

use crate::types::{AssistantMessage, AssistantMessageEvent};

/// 一条助手响应的事件流。生产者与消费者共享同一份内部状态。
#[derive(Clone)]
pub struct AssistantMessageEventStream {
    // TODO(stage-01): 设计内部状态。提示：需要同时容纳
    // - 待消费事件队列
    // - 流是否已终止
    // - 最终结果（可能尚未产生）
    // - 消费者与 result() 等待者的唤醒句柄
    _private: (),
}

impl AssistantMessageEventStream {
    /// 创建一个空流。
    pub fn new() -> Self {
        todo!("stage-01: 初始化事件队列、终止标记与最终结果槽位")
    }

    /// 生产者推送一条事件。若流已终止，静默忽略。
    pub fn push(&self, event: AssistantMessageEvent) {
        let _ = event;
        todo!("stage-01: 入队事件；终止事件还要解析 result 并唤醒等待者")
    }

    /// 结束事件流。`Some(message)` 同时解析 `result()`。
    pub fn end(&self, result: Option<AssistantMessage>) {
        let _ = result;
        todo!("stage-01: 标记终止、可选解析结果，并唤醒消费者与 result() 等待者")
    }

    /// 等待最终结果。与事件消费相互独立。
    pub async fn result(&self) -> AssistantMessage {
        todo!("stage-01: 若结果已就绪立即返回；否则注册唤醒句柄并等待")
    }
}

impl Default for AssistantMessageEventStream {
    fn default() -> Self {
        Self::new()
    }
}

impl Stream for AssistantMessageEventStream {
    type Item = AssistantMessageEvent;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let _ = cx;
        todo!("stage-01: 从队列取事件；队列空且已终止则返回 None；否则注册 waker")
    }
}
