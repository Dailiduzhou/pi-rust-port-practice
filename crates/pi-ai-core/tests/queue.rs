//! STEP 1 验收测试：队列缓冲、顺序、终止后忽略、`Clone` 共享状态。
//!
//! 这个文件**不需要** `result()` 就能跑通，先让它变绿再去 `tests/wake_result.rs`。
//!
//! 学习者只实现 `src/event_stream.rs`；本文件与 `src/faux.rs` 都是脚手架。

use std::time::Duration;

use futures_util::StreamExt;
use pi_ai_core::{
    AssistantMessage, AssistantMessageEvent, AssistantMessageEventStream, ContentBlock, DoneReason,
    StopReason,
};
use tokio::time::timeout;

fn pending() -> AssistantMessage {
    AssistantMessage::pending("faux", "faux", "faux-1")
}

fn start_event() -> AssistantMessageEvent {
    AssistantMessageEvent::Start { partial: pending() }
}

fn delta_event(delta: &str) -> AssistantMessageEvent {
    let mut partial = pending();
    partial.content = vec![ContentBlock::text("hello")];
    AssistantMessageEvent::TextDelta {
        content_index: 0,
        delta: delta.to_string(),
        partial,
    }
}

fn final_message() -> AssistantMessage {
    let mut message = pending();
    message.content = vec![ContentBlock::text("hello")];
    message.stop_reason = StopReason::Stop;
    message
}

fn done_event() -> AssistantMessageEvent {
    AssistantMessageEvent::Done {
        reason: DoneReason::Stop,
        message: final_message(),
    }
}

#[tokio::test]
async fn buffers_events_in_order_and_drains_after_end() {
    let stream = AssistantMessageEventStream::new();
    // 消费者还没开始拉取，事件必须被缓冲而不是丢弃。
    stream.push(start_event());
    stream.push(delta_event("he"));
    stream.push(delta_event("llo"));
    stream.end(None);

    let events: Vec<AssistantMessageEvent> = stream.collect().await;
    assert_eq!(
        events,
        vec![start_event(), delta_event("he"), delta_event("llo")],
        "事件顺序或数量不对：先到的事件必须按 FIFO 顺序被排空"
    );
}

#[tokio::test]
async fn ignores_push_after_terminal_event_and_keeps_terminal_in_queue() {
    let stream = AssistantMessageEventStream::new();
    stream.push(start_event());
    stream.push(done_event());
    // done 之后再来事件：必须被忽略，但 done 本身不能从队列里消失。
    stream.push(delta_event("ignored"));
    stream.end(None);

    let events: Vec<AssistantMessageEvent> = stream.collect().await;
    assert_eq!(
        events,
        vec![start_event(), done_event()],
        "终止后 push 应被忽略，同时 done 事件本身仍要交给消费者"
    );
}

#[tokio::test]
async fn ignores_push_after_end() {
    let stream = AssistantMessageEventStream::new();
    stream.push(start_event());
    stream.end(None);
    stream.push(delta_event("ignored"));

    let events: Vec<AssistantMessageEvent> = stream.collect().await;
    assert_eq!(events, vec![start_event()]);
}

#[tokio::test]
async fn pending_stream_returns_nothing_until_end() {
    let stream = AssistantMessageEventStream::new();
    let mut consumer = stream.clone();

    assert!(
        timeout(Duration::from_millis(50), consumer.next())
            .await
            .is_err(),
        "空队列 + 未终止时 poll_next 必须返回 Pending（不能提前返回 None，也不能忙等）"
    );

    stream.end(None);
    assert!(consumer.next().await.is_none(), "end(None) 后应返回 None");
}

#[tokio::test]
async fn clones_share_the_same_queue() {
    let stream = AssistantMessageEventStream::new();
    let producer = stream.clone();
    let mut consumer = stream.clone();

    // 通过克隆出来的句柄 push，必须能被另一个句柄消费到。
    producer.push(start_event());
    producer.end(None);

    assert_eq!(consumer.next().await, Some(start_event()));
    assert!(consumer.next().await.is_none());
}
