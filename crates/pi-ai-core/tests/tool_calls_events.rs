//! Stage 03 · 集成验收：工具调用分片接进事件流。
//!
//! 学习者只实现 `src/tool_calls.rs`；`src/openai_sse.rs` 是脚手架适配器。
//!
//! ```bash
//! cargo test -p pi-ai-core --test tool_calls_events
//! ```

use futures_util::StreamExt;
use pi_ai_core::{
    feed_in_chunks, AssistantMessageEvent, AssistantMessageEventStream, DoneReason,
    OpenAiSseAdapter, StopReason,
};
use serde_json::{json, Map, Value};
use tokio::time::{timeout, Duration};

const BODY: &[u8] = include_bytes!("../fixtures/chat_completions_tool_calls.sse");

fn kinds(events: &[AssistantMessageEvent]) -> Vec<&'static str> {
    events.iter().map(|event| event.kind()).collect()
}

/// `ToolCall::arguments` 的类型是 `Map<String, Value>`。
fn object(value: Value) -> Map<String, Value> {
    value.as_object().cloned().unwrap_or_default()
}

#[tokio::test]
async fn tool_call_fragments_become_streamed_events() {
    let stream = AssistantMessageEventStream::new();
    let mut consumer = stream.clone();
    let mut adapter = OpenAiSseAdapter::new(stream.clone());

    feed_in_chunks(&mut adapter, BODY, &[1, 3, 7, 11, 29]);
    adapter.finish();

    let events: Vec<AssistantMessageEvent> = consumer.by_ref().collect().await;
    assert_eq!(
        kinds(&events),
        vec![
            "start",
            // 帧1：call_a 首片（name + 空参数）
            "toolcall_start",
            "toolcall_delta",
            // 帧2、帧3：call_a 的参数分片
            "toolcall_delta",
            "toolcall_delta",
            // 帧4：一个 payload 里两个分片 —— call_b 首片 + 参数续片
            "toolcall_start",
            "toolcall_delta",
            "toolcall_delta",
            // 收尾：两个 toolcall_end，然后 done
            "toolcall_end",
            "toolcall_end",
            "done",
        ],
        "事件序列不对: {events:#?}"
    );

    // 事件的 content_index 必须是 0 和 1（没有 text/thinking 块，偏移为 0）
    let started: Vec<usize> = events
        .iter()
        .filter_map(|event| match event {
            AssistantMessageEvent::ToolCallStart { content_index, .. } => Some(*content_index),
            _ => None,
        })
        .collect();
    assert_eq!(started, vec![0, 1], "两个工具调用应该分别落在 content_index 0 / 1");
}

#[tokio::test]
async fn tool_call_deltas_carry_the_raw_argument_snippets() {
    let stream = AssistantMessageEventStream::new();
    let consumer = stream.clone();
    let mut adapter = OpenAiSseAdapter::new(stream.clone());

    adapter.feed(BODY);
    adapter.finish();

    let events: Vec<AssistantMessageEvent> = consumer.collect().await;
    let deltas: Vec<(usize, String)> = events
        .iter()
        .filter_map(|event| match event {
            AssistantMessageEvent::ToolCallDelta {
                content_index,
                delta,
                ..
            } => Some((*content_index, delta.clone())),
            _ => None,
        })
        .collect();

    assert_eq!(
        deltas,
        vec![
            (0, String::new()),
            (0, "{\"path\":".to_string()),
            (0, "\"a.txt\"}".to_string()),
            (1, "{\"pat".to_string()),
            (1, "tern\":\"*.rs\"}".to_string()),
        ],
        "delta 必须是提供方给的原始参数片段，不允许提前解析或改写"
    );
}

#[tokio::test]
async fn final_result_contains_parsed_tool_calls() {
    let stream = AssistantMessageEventStream::new();
    let mut adapter = OpenAiSseAdapter::new(stream.clone());

    adapter.feed(BODY);
    adapter.finish();

    let message = timeout(Duration::from_secs(1), stream.result())
        .await
        .expect("result() 超时");

    assert_eq!(message.stop_reason, StopReason::ToolUse);
    assert_eq!(message.content.len(), 2, "应该有两个工具调用块: {:#?}", message.content);

    let first = message.content[0].as_tool_call().expect("第 1 块应是 toolCall");
    assert_eq!(first.id, "call_a");
    assert_eq!(first.name, "read_file");
    assert_eq!(first.arguments, object(json!({"path": "a.txt"})));

    let second = message.content[1].as_tool_call().expect("第 2 块应是 toolCall");
    assert_eq!(second.id, "call_b");
    assert_eq!(second.name, "glob");
    assert_eq!(second.arguments, object(json!({"pattern": "*.rs"})));
}

#[tokio::test]
async fn done_event_reason_is_tool_use() {
    let stream = AssistantMessageEventStream::new();
    let mut adapter = OpenAiSseAdapter::new(stream.clone());
    adapter.feed(BODY);
    adapter.finish();

    let events: Vec<AssistantMessageEvent> = stream.clone().collect().await;
    let done = events
        .iter()
        .find_map(|event| match event {
            AssistantMessageEvent::Done { reason, .. } => Some(*reason),
            _ => None,
        })
        .expect("应该有 done 事件");
    assert_eq!(done, DoneReason::ToolUse);
}
