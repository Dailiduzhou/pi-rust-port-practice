//! Stage 02 · 集成验收：SSE 解码接进 Stage 01 的事件流。
//!
//! 学习者只实现 `src/sse.rs`；`src/openai_sse.rs` 是脚手架适配器。
//!
//! ```bash
//! cargo test -p pi-ai-core --test sse_events
//! ```

use std::time::Duration;

use futures_util::StreamExt;
use pi_ai_core::{
    feed_in_chunks, AssistantMessageEvent, OpenAiSseAdapter, StopReason,
    AssistantMessageEventStream,
};
use tokio::time::timeout;

const BODY: &[u8] = include_bytes!("../fixtures/chat_completions_stream.sse");

fn kind_sequence(events: &[AssistantMessageEvent]) -> Vec<&'static str> {
    events.iter().map(|event| event.kind()).collect()
}

#[tokio::test]
async fn text_and_thinking_become_incremental_events() {
    let stream = AssistantMessageEventStream::new();
    let mut consumer = stream.clone();
    let mut adapter = OpenAiSseAdapter::new(stream.clone());

    feed_in_chunks(&mut adapter, BODY, &[1, 2, 3, 5, 8, 13, 21, 34]);
    adapter.finish();

    let events: Vec<AssistantMessageEvent> = consumer.by_ref().collect().await;
    assert_eq!(
        kind_sequence(&events),
        vec![
            "start",
            "thinking_start",
            "thinking_delta",
            "text_start",
            "text_delta",
            "text_delta",
            "thinking_end",
            "text_end",
            "done",
        ],
        "事件序列不对: {events:#?}"
    );

    let message = stream.result().await;
    assert_eq!(message.text(), "你好，世界");
    let thinking = message
        .content
        .iter()
        .find_map(|block| block.as_thinking())
        .map(|thinking| thinking.thinking.clone());
    assert_eq!(thinking.as_deref(), Some("Let me think."));
    assert_eq!(message.stop_reason, StopReason::Stop);
}

#[tokio::test]
async fn events_arrive_before_the_whole_body_is_fed() {
    let stream = AssistantMessageEventStream::new();
    let mut consumer = stream.clone();
    let mut adapter = OpenAiSseAdapter::new(stream.clone());

    // 只喂到第 2 帧（thinking 帧）结束为止：thinking_start 这时就该产出。
    let split = BODY
        .windows(4)
        .position(|w| w == b"\r\n\r\n")
        .expect("fixture 的第 2 帧用 CRLF 分隔")
        + 4;
    adapter.feed(&BODY[..split]);

    let first = timeout(Duration::from_millis(300), consumer.next())
        .await
        .expect("半截 body 喂进去后没有立刻产出事件：说明在整体缓冲")
        .expect("流提前结束");
    assert_eq!(
        first.kind(),
        "start",
        "start 事件由适配器在 new() 时发出，这里用来确认事件通道已经在工作"
    );

    let thinking_start = timeout(Duration::from_millis(300), consumer.next())
        .await
        .expect("thinking_start 没有在半截 body 后到达")
        .expect("流提前结束");
    assert_eq!(thinking_start.kind(), "thinking_start");

    // 剩下的字节继续喂完。
    adapter.feed(&BODY[split..]);
    adapter.finish();

    let rest: Vec<AssistantMessageEvent> = consumer.collect().await;
    assert!(
        rest.iter().any(|event| event.kind() == "done"),
        "喂完剩余字节后应该收到 done 事件"
    );
    assert_eq!(stream.result().await.text(), "你好，世界");
}

#[tokio::test]
async fn body_without_finish_reason_closes_without_a_result() {
    let stream = AssistantMessageEventStream::new();
    let mut adapter = OpenAiSseAdapter::new(stream.clone());

    // 只有一帧正文，没有 finish_reason，也没有 [DONE]：流只是关闭，result() 不该被解析。
    adapter.feed(b"data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\"hi\"},\"finish_reason\":null}]}\n\n");
    adapter.finish();

    let events: Vec<AssistantMessageEvent> = stream.clone().collect().await;
    assert_eq!(kind_sequence(&events), vec!["start", "text_start", "text_delta"]);
    assert!(
        timeout(Duration::from_millis(100), stream.result())
            .await
            .is_err(),
        "没有终止事件时 result() 应保持 pending"
    );
}
