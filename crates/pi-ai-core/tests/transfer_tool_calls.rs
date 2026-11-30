//! Stage 03 · Transfer Challenge（Variation A：双表对称键桥接）。
//!
//! 现有 Functional 测试覆盖了：
//!   - 首片带 `index` + 晚到 `id` → 登记进 `by_id`，后续纯 `id` 分片命中。
//!
//! 真实世界里对称的方向也会出现：
//!   - 首片**只带 `id`**（没有 `index`）→ 新建块并登记进 `by_id`；
//!   - 中间某片同时带 `index` + 同一个 `id` → 通过 `by_id` 命中已有块，
//!     此时必须把新出现的 `index` **桥接登记进 `by_index`**；
//!   - 后续分片**只带 `index`**（不再带 `id`）→ 必须继续命中同一个块，不能分裂成新块。
//!
//! ```bash
//! cargo test -p pi-ai-core --test transfer_tool_calls
//! ```
//!
//! 学习者只改 `src/tool_calls.rs`；本文件是 Transfer 测试夹具。

use std::time::Duration;

use futures_util::StreamExt;
use pi_ai_core::{
    feed_in_chunks, AssistantMessageEventStream, OpenAiSseAdapter, ToolCallBuilder,
    ToolCallFragment,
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
fn late_arriving_index_bridges_to_subsequent_index_only_fragment() {
    let mut builder = ToolCallBuilder::new();

    let first = builder.merge(fragment(
        None,
        Some("call_a"),
        Some("read_file"),
        Some("{\"path\":"),
    ));
    let second = builder.merge(fragment(Some(0), Some("call_a"), None, Some("\"a.txt\"")));
    let third = builder.merge(fragment(Some(0), None, None, Some("}")));

    assert!(first.started, "首片应新建块");
    assert!(!second.started, "第二片应通过 id 命中已有块");
    assert!(
        !third.started,
        "第三片只带 index，应通过第二片桥接登记的 by_index 命中已有块，不能分裂成新块"
    );
    assert_eq!(
        (first.index, second.index, third.index),
        (0, 0, 0),
        "三片必须落在同一个内部块下标"
    );
    assert_eq!(builder.len(), 1, "只应有一个工具调用块");

    let blocks = builder.finish();
    assert_eq!(blocks.len(), 1);
    assert_eq!(blocks[0].id, "call_a");
    assert_eq!(blocks[0].name, "read_file");
    assert_eq!(blocks[0].arguments, object(json!({"path": "a.txt"})));
    assert_eq!(blocks[0].arguments_error, None);
}

#[test]
fn bridged_indices_route_interleaved_calls_to_the_right_blocks() {
    // 故意使用非零、非连续的报文 index（2 和 5），避免与内部下标（0 和 1）混淆。
    let mut builder = ToolCallBuilder::new();

    let a1 = builder.merge(fragment(None, Some("call_first"), Some("f"), Some("{\"a\":")));
    let b1 = builder.merge(fragment(
        None,
        Some("call_second"),
        Some("g"),
        Some("{\"b\":"),
    ));
    let b2 = builder.merge(fragment(Some(5), Some("call_second"), None, Some("2")));
    let a2 = builder.merge(fragment(Some(2), Some("call_first"), None, Some("1")));
    let b3 = builder.merge(fragment(Some(5), None, None, Some("}")));
    let a3 = builder.merge(fragment(Some(2), None, None, Some("}")));

    assert_eq!((a1.index, a2.index, a3.index), (0, 0, 0));
    assert_eq!((b1.index, b2.index, b3.index), (1, 1, 1));
    assert!(!a3.started && !b3.started);
    assert_eq!(builder.len(), 2, "两条并行调用经键桥接后仍应恰好是 2 个块");

    let blocks = builder.finish();
    assert_eq!(blocks[0].id, "call_first");
    assert_eq!(blocks[0].arguments, object(json!({"a": 1})));
    assert_eq!(blocks[1].id, "call_second");
    assert_eq!(blocks[1].arguments, object(json!({"b": 2})));
}

#[test]
fn late_index_bridge_also_backfills_missing_name_without_overwriting() {
    let mut builder = ToolCallBuilder::new();

    builder.merge(fragment(None, Some("call_n"), None, Some("{")));
    builder.merge(fragment(
        Some(4),
        Some("call_n"),
        Some("ping"),
        Some("\"x\":"),
    ));
    builder.merge(fragment(
        Some(4),
        None,
        Some("should_not_overwrite"),
        Some("1}"),
    ));

    assert_eq!(builder.len(), 1);
    let blocks = builder.finish();
    assert_eq!(blocks[0].id, "call_n");
    assert_eq!(blocks[0].name, "ping", "晚到的 name 应补写，且后续重复/新值不得覆盖");
    assert_eq!(blocks[0].arguments, object(json!({"x": 1})));
    assert_eq!(blocks[0].arguments_error, None);
}

const BRIDGED_TOOL_CALL_SSE: &[u8] = b"\
data: {\"id\":\"c3\",\"choices\":[{\"index\":0,\"delta\":{\"tool_calls\":[{\"id\":\"call_bridge\",\"type\":\"function\",\"function\":{\"name\":\"lookup\",\"arguments\":\"{\\\"key\\\":\"}}]},\"finish_reason\":null}]}\n\n\
data: {\"id\":\"c3\",\"choices\":[{\"index\":0,\"delta\":{\"tool_calls\":[{\"index\":3,\"id\":\"call_bridge\",\"function\":{\"arguments\":\"\\\"ok\\\"\"}}]},\"finish_reason\":null}]}\n\n\
data: {\"id\":\"c3\",\"choices\":[{\"index\":0,\"delta\":{\"tool_calls\":[{\"index\":3,\"function\":{\"arguments\":\"}\"}}]},\"finish_reason\":null}]}\n\n\
data: {\"id\":\"c3\",\"choices\":[{\"index\":0,\"delta\":{},\"finish_reason\":\"tool_calls\"}]}\n\n\
data: [DONE]\n\n";

#[tokio::test]
async fn late_index_bridge_works_end_to_end_through_sse_adapter() {
    let stream = AssistantMessageEventStream::new();
    let mut consumer = stream.clone();
    let mut adapter = OpenAiSseAdapter::new(stream.clone());

    feed_in_chunks(&mut adapter, BRIDGED_TOOL_CALL_SSE, &[7, 11, 13, 19]);
    adapter.finish();

    let events: Vec<_> = consumer.by_ref().collect().await;
    let kinds: Vec<_> = events.iter().map(|event| event.kind()).collect();
    assert_eq!(
        kinds,
        vec![
            "start",
            "toolcall_start",
            "toolcall_delta",
            "toolcall_delta",
            "toolcall_delta",
            "toolcall_end",
            "done",
        ],
        "整条键桥接链路只能发出 1 次 toolcall_start 和 1 次 toolcall_end: {events:#?}"
    );

    let message = timeout(Duration::from_secs(1), stream.result())
        .await
        .expect("result() 超时");
    assert_eq!(
        message.content.len(),
        1,
        "最终消息应只有 1 个工具调用块: {:#?}",
        message.content
    );
    let call = message.content[0]
        .as_tool_call()
        .expect("第 1 块应是 toolCall");
    assert_eq!(call.id, "call_bridge");
    assert_eq!(call.name, "lookup");
    assert_eq!(call.arguments, object(json!({"key": "ok"})));
    assert_eq!(call.arguments_error, None);
}
