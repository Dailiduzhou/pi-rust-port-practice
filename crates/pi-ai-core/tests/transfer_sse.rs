//! Stage 02 · Transfer Challenge（Variation B：协议怪相）。
//!
//! 现有 13 个验收测试都建立在"每帧只有一条 `data:` 行、`data:` 后面有一个空格"这个舒适假设上。
//! 真实世界里 SSE 允许：
//!   - 一帧里出现**多条** `data:` 行，规范要求用 `\n` 把它们**拼成一条**载荷；
//!   - `data:` 后面**没有**格式空格（`data:{"a":1}`）；
//!   - CRLF 帧的**每一行**都可能以 `\r\n` 结尾（正文里残留 `\r`）。
//!
//! ```bash
//! cargo test -p pi-ai-core --test transfer_sse
//! ```
//!
//! 学习者只改 `src/sse.rs`；本文件是脚手架。

use std::time::Duration;

use futures_util::StreamExt;
use pi_ai_core::{
    feed_in_chunks, parse_chat_chunk, OpenAiSseAdapter, SseDecoder,
    AssistantMessageEventStream,
};
use tokio::time::timeout;

// ─────────────────────────────────────────────────────────────────────────────
// 1. 解码器层：三条协议怪相
// ─────────────────────────────────────────────────────────────────────────────

#[test]
fn multi_line_data_fields_join_into_one_payload() {
    let mut decoder = SseDecoder::new();
    let payloads = decoder.push(b"data: {\"a\":\ndata: 1}\n\n");

    assert_eq!(
        payloads,
        vec!["{\"a\":\n1}".to_string()],
        "一帧里的多条 data: 行必须用 `\\n` 拼成**一条**载荷（SSE 规范）"
    );
}

#[test]
fn multi_line_data_with_crlf_has_no_stray_carriage_returns() {
    let mut decoder = SseDecoder::new();
    let payloads = decoder.push(b"data: a\r\ndata: b\r\n\r\n");

    assert_eq!(
        payloads,
        vec!["a\nb".to_string()],
        "CRLF 帧的正文里行尾带 \\r，拼接结果不能把它带进载荷"
    );
}

#[test]
fn data_field_without_a_format_space() {
    let mut decoder = SseDecoder::new();
    let payloads = decoder.push(b"data:{\"a\":1}\n\ndata:  two spaces\n\n");

    assert_eq!(
        payloads,
        vec!["{\"a\":1}".to_string(), " two spaces".to_string()],
        "`data:` 后没有空格时直接取冒号后内容；有两个空格时只去掉**第一个**（第二个属于值）"
    );
}

#[test]
fn empty_data_field_still_produces_an_empty_payload() {
    let mut decoder = SseDecoder::new();
    let payloads = decoder.push(b"data:\n\n");

    assert_eq!(
        payloads,
        vec![String::new()],
        "`data:` 后面什么都没有时，载荷是空串（下游 parse_chat_chunk 会把它当坏 JSON）"
    );
}

// ─────────────────────────────────────────────────────────────────────────────
// 2. 端到端：JSON 被拆在两条 data: 行里
// ─────────────────────────────────────────────────────────────────────────────

const SPLIT_JSON_BODY: &[u8] = b"data: {\"id\":\"c2\",\"choices\":[{\"index\":0,
data: \"delta\":{\"content\":\"hi\"},\"finish_reason\":null}]}\n\n\
data: {\"id\":\"c2\",\"choices\":[{\"index\":0,\"delta\":{},\"finish_reason\":\"stop\"}]}\n\n\
data: [DONE]\n\n";

#[test]
fn split_json_payload_is_reassembled_before_parsing() {
    let mut decoder = SseDecoder::new();
    let payloads = decoder.push(SPLIT_JSON_BODY);

    assert_eq!(payloads.len(), 3, "载荷条数不对: {payloads:#?}");
    assert!(
        serde_json::from_str::<serde_json::Value>(&payloads[0]).is_ok(),
        "第一条载荷必须是被拼回来的**完整 JSON**，实际是 {:?}",
        payloads[0]
    );
    assert_eq!(
        parse_chat_chunk(&payloads[0]).and_then(|delta| delta.text),
        Some("hi".to_string())
    );
}

#[tokio::test]
async fn split_json_body_still_produces_text_events() {
    let stream = AssistantMessageEventStream::new();
    let mut consumer = stream.clone();
    let mut adapter = OpenAiSseAdapter::new(stream.clone());

    // 故意用奇怪的切片大小，顺便复查多行 data 在任意切分下也成立
    feed_in_chunks(&mut adapter, SPLIT_JSON_BODY, &[1, 3, 5, 8, 13, 21]);
    adapter.finish();

    let events: Vec<_> = consumer.by_ref().collect().await;
    let kinds: Vec<_> = events.iter().map(|event| event.kind()).collect();
    assert_eq!(
        kinds,
        vec!["start", "text_start", "text_delta", "text_end", "done"],
        "事件序列不对: {events:#?}"
    );

    let message = timeout(Duration::from_secs(1), stream.result())
        .await
        .expect("result() 超时");
    assert_eq!(message.text(), "hi");
}
