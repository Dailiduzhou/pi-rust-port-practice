//! Stage 1 验收测试：事件流内核的缓冲、唤醒、终止与结果解析语义。
//!
//! 学习者只实现 `src/event_stream.rs`；本文件与 `src/faux.rs` 都是脚手架。

use std::time::Duration;

use futures_util::StreamExt;
use pi_ai_core::{
    AssistantMessage, AssistantMessageEvent, AssistantMessageEventStream, ContentBlock, DoneReason,
    ErrorReason, StopReason,
};
use tokio::sync::oneshot;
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
async fn buffers_events_and_ignores_pushes_after_terminal() {
    let stream = AssistantMessageEventStream::new();
    stream.push(start_event());
    stream.push(delta_event("hello"));
    stream.push(done_event());
    stream.push(delta_event("ignored"));
    stream.end(None);

    let events: Vec<AssistantMessageEvent> = stream.collect().await;
    assert_eq!(
        events,
        vec![start_event(), delta_event("hello"), done_event()]
    );
}

#[tokio::test]
async fn done_event_resolves_result_independently_of_consumption() {
    let stream = AssistantMessageEventStream::new();
    let consumer = stream.clone();
    let result_fut = stream.result();

    stream.push(start_event());
    stream.push(done_event());
    stream.end(None);

    let events: Vec<AssistantMessageEvent> = consumer.collect().await;
    assert_eq!(events.len(), 2);
    assert_eq!(result_fut.await, final_message());
}

#[tokio::test]
async fn error_event_resolves_result_to_error_message() {
    let stream = AssistantMessageEventStream::new();
    let mut error = pending();
    error.stop_reason = StopReason::Error;
    error.error_message = Some("boom".to_string());

    stream.push(AssistantMessageEvent::Error {
        reason: ErrorReason::Error,
        error: error.clone(),
    });
    stream.end(None);

    assert_eq!(stream.result().await, error);
}

#[tokio::test]
async fn end_with_result_resolves_without_a_terminal_event() {
    let stream = AssistantMessageEventStream::new();
    stream.push(start_event());
    stream.end(Some(final_message()));

    let consumer = stream.clone();
    let events: Vec<AssistantMessageEvent> = consumer.collect().await;
    assert_eq!(events, vec![start_event()]);
    assert_eq!(stream.result().await, final_message());
}

#[tokio::test]
async fn end_without_result_leaves_result_pending() {
    let stream = AssistantMessageEventStream::new();
    stream.push(start_event());
    stream.end(None);

    assert!(
        timeout(Duration::from_millis(50), stream.result())
            .await
            .is_err(),
        "end(None) 且没有终止事件时，result() 不应被解析"
    );
}

#[tokio::test]
async fn result_can_be_awaited_more_than_once() {
    let stream = AssistantMessageEventStream::new();
    stream.push(done_event());
    stream.end(None);

    assert_eq!(stream.result().await, final_message());
    assert_eq!(stream.result().await, final_message());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn wakes_waiting_consumer_as_events_arrive() {
    let stream = AssistantMessageEventStream::new();
    let mut consumer = stream.clone();
    let producer = stream.clone();

    let (observed_tx, observed_rx) = oneshot::channel();
    tokio::spawn(async move {
        producer.push(start_event());
        // 只有消费者真正观察到第一条事件后，生产方才继续推下一条。
        observed_rx
            .await
            .expect("consumer observed the first event");
        producer.push(delta_event("hello"));
        producer.end(None);
    });

    let first = timeout(Duration::from_secs(1), consumer.next())
        .await
        .expect("消费者没有被唤醒：第一条事件超时")
        .expect("流提前结束");
    assert_eq!(first, start_event());

    observed_tx.send(()).expect("producer still waiting");

    let second = timeout(Duration::from_secs(1), consumer.next())
        .await
        .expect("消费者没有被唤醒：第二条事件超时")
        .expect("流提前结束");
    assert_eq!(second, delta_event("hello"));

    assert!(consumer.next().await.is_none());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn wakes_waiting_result_future() {
    let stream = AssistantMessageEventStream::new();
    let producer = stream.clone();
    let result_fut = stream.result();

    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(10)).await;
        producer.push(done_event());
        producer.end(None);
    });

    let message = timeout(Duration::from_secs(1), result_fut)
        .await
        .expect("result() 没有被唤醒：等待最终结果超时");
    assert_eq!(message, final_message());
}

#[test]
fn stream_handle_is_send_sync_static() {
    fn assert_send_sync<T: Send + Sync + 'static>() {}
    assert_send_sync::<AssistantMessageEventStream>();
}
