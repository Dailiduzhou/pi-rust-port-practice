//! Stage 04 · 端到端契约测试：实时 `partial.arguments` 接入 `ToolCallBuilder` 与事件流。
//!
//! ```bash
//! cargo test -p pi-ai-core --test streaming_json_events
//! ```

use std::time::Duration;

use futures_util::StreamExt;
use pi_ai_core::{
    feed_in_chunks, AssistantMessageEvent, AssistantMessageEventStream, OpenAiSseAdapter,
    ToolCallBuilder, ToolCallFragment,
};
use serde_json::{json, Map, Value};
use tokio::time::timeout;

fn object(value: Value) -> Map<String, Value> {
    value.as_object().cloned().unwrap_or_default()
}

fn fragment(
    index: Option<u32>,
    id: Option<&str>,
    name: Option<&str>,
    arguments: Option<&str>,
) -> ToolCallFragment {
    ToolCallFragment {
        index,
        id: id.map(str::to_string),
        name: name.map(str::to_string),
        arguments: arguments.map(str::to_string),
    }
}

#[test]
fn builder_updates_partial_arguments_on_each_merge() {
    let mut builder = ToolCallBuilder::new();

    builder.merge(fragment(
        Some(0),
        Some("call_a"),
        Some("write_file"),
        Some(r#"{"path":"a."#),
    ));
    assert_eq!(
        builder.blocks()[0].arguments,
        object(json!({"path": "a."})),
        "第一片未闭合字符串到达后，`blocks()[0].arguments` 应立刻可读"
    );

    builder.merge(fragment(
        Some(0),
        None,
        None,
        Some(r#"txt","content":"hel"#),
    ));
    assert_eq!(
        builder.blocks()[0].arguments,
        object(json!({"path": "a.txt", "content": "hel"})),
        "第二片到达后，两个字段都应实时反映在快照里"
    );

    builder.merge(fragment(Some(0), None, None, Some(r#"lo"}"#)));
    assert_eq!(
        builder.blocks()[0].arguments,
        object(json!({"path": "a.txt", "content": "hello"}))
    );

    let finished = builder.finish();
    assert_eq!(
        finished[0].arguments,
        object(json!({"path": "a.txt", "content": "hello"}))
    );
    assert_eq!(finished[0].arguments_error, None);
}

#[test]
fn broken_final_arguments_clears_earlier_partial_snapshot() {
    let mut builder = ToolCallBuilder::new();

    // 第一片形成合法的部分快照
    builder.merge(fragment(
        Some(0),
        Some("call_bad"),
        Some("read_file"),
        Some(r#"{"path":"a.txt""#),
    ));
    assert_eq!(
        builder.blocks()[0].arguments,
        object(json!({"path": "a.txt"})),
        "流式中间态先能看到有效快照"
    );

    // 第二片把整段 JSON 搞坏
    builder.merge(fragment(Some(0), None, None, Some("}trailing_garbage")));

    let finished = builder.finish();
    assert_eq!(
        finished[0].arguments,
        Map::new(),
        "收尾解析失败时必须清空之前残留的部分快照，不能把半截/坏参数当成功结果返回"
    );
    assert!(
        finished[0].arguments_error.is_some(),
        "收尾解析失败必须记录 arguments_error"
    );
}

const STREAMING_ARGS_SSE: &[u8] = b"\
data: {\"id\":\"c4\",\"choices\":[{\"index\":0,\"delta\":{\"tool_calls\":[{\"index\":0,\"id\":\"call_s4\",\"type\":\"function\",\"function\":{\"name\":\"write_file\",\"arguments\":\"{\\\"path\\\":\\\"src/a.\"}}]},\"finish_reason\":null}]}\n\n\
data: {\"id\":\"c4\",\"choices\":[{\"index\":0,\"delta\":{\"tool_calls\":[{\"index\":0,\"function\":{\"arguments\":\"rs\\\",\\\"body\\\":\\\"fn f() { }\"}}]},\"finish_reason\":null}]}\n\n\
data: {\"id\":\"c4\",\"choices\":[{\"index\":0,\"delta\":{\"tool_calls\":[{\"index\":0,\"function\":{\"arguments\":\"\\\"}\"}}]},\"finish_reason\":null}]}\n\n\
data: {\"id\":\"c4\",\"choices\":[{\"index\":0,\"delta\":{},\"finish_reason\":\"tool_calls\"}]}\n\n\
data: [DONE]\n\n";

#[tokio::test]
async fn tool_call_delta_events_expose_live_partial_arguments_before_end() {
    let stream = AssistantMessageEventStream::new();
    let mut consumer = stream.clone();
    let mut adapter = OpenAiSseAdapter::new(stream.clone());

    feed_in_chunks(&mut adapter, STREAMING_ARGS_SSE, &[5, 9, 17, 23]);
    adapter.finish();

    let events: Vec<AssistantMessageEvent> = consumer.by_ref().collect().await;

    let delta_snapshots: Vec<(String, Map<String, Value>)> = events
        .iter()
        .filter_map(|event| match event {
            AssistantMessageEvent::ToolCallDelta {
                content_index,
                delta,
                partial,
            } => {
                let args = partial.content[*content_index]
                    .as_tool_call()
                    .expect("ToolCallDelta 的 content_index 应指向 toolCall")
                    .arguments
                    .clone();
                Some((delta.clone(), args))
            }
            _ => None,
        })
        .collect();

    assert_eq!(
        delta_snapshots,
        vec![
            (
                r#"{"path":"src/a."#.to_string(),
                object(json!({"path": "src/a."})),
            ),
            (
                r#"rs","body":"fn f() { }"#.to_string(),
                object(json!({"path": "src/a.rs", "body": "fn f() { }"})),
            ),
            (
                r#""}"#.to_string(),
                object(json!({"path": "src/a.rs", "body": "fn f() { }"})),
            ),
        ],
        "每条 toolcall_delta 的 delta 仍保持原始分片，同时 partial.arguments 实时递增"
    );

    let message = timeout(Duration::from_secs(1), stream.result())
        .await
        .expect("result() 超时");
    let call = message.content[0]
        .as_tool_call()
        .expect("最终消息第 1 块应是 toolCall");
    assert_eq!(call.id, "call_s4");
    assert_eq!(call.name, "write_file");
    assert_eq!(
        call.arguments,
        object(json!({"path": "src/a.rs", "body": "fn f() { }"}))
    );
    assert_eq!(call.arguments_error, None);
}
