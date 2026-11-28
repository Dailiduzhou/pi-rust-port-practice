//! Stage 02 · STEP 1/2/3 验收测试：增量切帧 + JSON 帧映射。
//!
//! 学习者只实现 `src/sse.rs`；本文件、`src/openai_sse.rs` 与 fixture 都是脚手架。
//!
//! ```bash
//! cargo test -p pi-ai-core --test sse_decode
//! ```

use pi_ai_core::{parse_chat_chunk, ChatDelta, SseDecoder};

/// 一段真实形状的 Chat Completions SSE 响应（含 CRLF、注释帧、多字节 UTF-8、`[DONE]`）。
const BODY: &[u8] = include_bytes!("../fixtures/chat_completions_stream.sse");

/// fixture 里可用的 `data:` 载荷，共 6 条（注释帧 `: ping` 不产生载荷）。
const PAYLOAD_COUNT: usize = 6;

fn decode_all(chunk_size: usize) -> Vec<String> {
    let mut decoder = SseDecoder::new();
    let mut out = Vec::new();
    for chunk in BODY.chunks(chunk_size.max(1)) {
        out.extend(decoder.push(chunk));
    }
    out
}

#[test]
fn whole_body_in_one_push() {
    let mut decoder = SseDecoder::new();
    let payloads = decoder.push(BODY);

    assert_eq!(payloads.len(), PAYLOAD_COUNT, "载荷数量不对: {payloads:#?}");
    assert!(
        payloads[0].contains(r#""role":"assistant""#),
        "第一条载荷应该是 role 帧，实际是 {:?}",
        payloads[0]
    );
    assert_eq!(payloads.last().unwrap(), "[DONE]");
    assert_eq!(decoder.pending_bytes(), 0, "整段喂完后缓冲区应该排空");
}

#[test]
fn one_byte_at_a_time_is_identical() {
    let whole = decode_all(BODY.len());
    let trickle = decode_all(1);
    assert_eq!(
        trickle, whole,
        "逐字节喂入（会把多字节 UTF-8 字符切开）必须得到完全相同的载荷序列"
    );
}

#[test]
fn awkward_chunk_sizes_are_identical() {
    let whole = decode_all(BODY.len());
    for size in [2, 3, 5, 7, 11, 13, 17, 64] {
        assert_eq!(decode_all(size), whole, "分片大小 {size} 时结果不一致");
    }
}

/// 差分守卫：把 body 在**每一个**字节位置切成两段（以及切成三段），
/// 结果都必须和整段喂入完全一致。
///
/// 这是对“增量解码”最强的一条约束：任何依赖“某帧恰好没被切开”的实现都会在这里露馅。
#[test]
fn every_two_way_split_is_identical() {
    let whole = decode_all(BODY.len());
    let mut mismatches: Vec<usize> = Vec::new();

    for split in 0..=BODY.len() {
        let mut decoder = SseDecoder::new();
        let mut out = Vec::new();
        out.extend(decoder.push(&BODY[..split]));
        out.extend(decoder.push(&BODY[split..]));
        if out != whole {
            mismatches.push(split);
        }
    }

    assert!(
        mismatches.is_empty(),
        "在切分位置 {mismatches:?} 处结果与整段喂入不一致（共 {} 个位置）",
        mismatches.len()
    );
}

/// 差分守卫之二：切成三段（两个切分点），只抽样，避免 O(n²) 太慢。
#[test]
fn sampled_three_way_splits_are_identical() {
    let whole = decode_all(BODY.len());
    let step = 7; // 与 506 字节的 fixture 互质，覆盖各种偏移

    for first in (0..=BODY.len()).step_by(step) {
        for second in (first..=BODY.len()).step_by(step) {
            let mut decoder = SseDecoder::new();
            let mut out = Vec::new();
            out.extend(decoder.push(&BODY[..first]));
            out.extend(decoder.push(&BODY[first..second]));
            out.extend(decoder.push(&BODY[second..]));
            assert_eq!(
                out, whole,
                "切分点 ({first}, {second}) 处结果与整段喂入不一致"
            );
        }
    }
}

#[test]
fn first_frame_is_returned_before_the_rest_arrives() {
    let mut decoder = SseDecoder::new();

    // 只喂到第一帧的结束符（含 `\n\n`）。
    let first_frame_end = BODY
        .windows(2)
        .position(|w| w == b"\n\n")
        .expect("fixture 里应该有 `\\n\\n`")
        + 2;
    let payloads = decoder.push(&BODY[..first_frame_end]);

    assert_eq!(
        payloads.len(),
        1,
        "第一帧已经完整到达，push 必须立刻把它交出来（不能等输入结束才给）"
    );
    assert_eq!(decoder.pending_bytes(), 0, "第一帧应该被完整消费掉");
}

#[test]
fn incomplete_frame_stays_in_the_buffer() {
    let mut decoder = SseDecoder::new();

    // 少喂最后两个字节：这一帧还不完整，不允许提前交出来。
    let first_frame_end = BODY.windows(2).position(|w| w == b"\n\n").unwrap() + 2;
    let payloads = decoder.push(&BODY[..first_frame_end - 2]);

    assert!(
        payloads.is_empty(),
        "帧还没结束就交出来了：{payloads:#?}（说明在按行/按片提前切，而不是等空行）"
    );
    assert!(
        decoder.pending_bytes() > 0,
        "半帧字节必须留在缓冲区里等下一片"
    );

    // 补齐剩余两字节，这一帧就应该出来。
    let payloads = decoder.push(&BODY[first_frame_end - 2..first_frame_end]);
    assert_eq!(payloads.len(), 1, "补齐分隔符后应立刻产出该帧");
}

#[test]
fn crlf_frames_are_supported() {
    let mut decoder = SseDecoder::new();
    let payloads = decoder.push(b"data: {\"a\":1}\r\n\r\ndata: {\"b\":2}\r\n\r\n");
    assert_eq!(
        payloads,
        vec!["{\"a\":1}".to_string(), "{\"b\":2}".to_string()],
        "`\\r\\n\\r\\n` 分隔的帧也要能切开"
    );
}

#[test]
fn non_data_fields_and_comments_are_ignored() {
    let mut decoder = SseDecoder::new();
    let payloads = decoder.push(b": ping\n\nevent: message\nid: 7\nretry: 100\n\ndata: [DONE]\n\n");
    assert_eq!(
        payloads,
        vec!["[DONE]".to_string()],
        "注释帧与非 data 字段不应产生载荷"
    );
}

#[test]
fn parse_text_delta() {
    let delta = parse_chat_chunk(
        r#"{"choices":[{"index":0,"delta":{"content":"你好"},"finish_reason":null}]}"#,
    );
    assert_eq!(
        delta,
        Some(ChatDelta {
            text: Some("你好".to_string()),
            thinking: None,
            finish_reason: None,
        })
    );
}

#[test]
fn parse_thinking_delta() {
    let delta = parse_chat_chunk(
        r#"{"choices":[{"index":0,"delta":{"reasoning_content":"Let me think."},"finish_reason":null}]}"#,
    );
    assert_eq!(
        delta,
        Some(ChatDelta {
            text: None,
            thinking: Some("Let me think.".to_string()),
            finish_reason: None,
        })
    );
}

#[test]
fn parse_finish_reason() {
    let delta = parse_chat_chunk(
        r#"{"choices":[{"index":0,"delta":{},"finish_reason":"stop"}]}"#,
    );
    assert_eq!(
        delta,
        Some(ChatDelta {
            text: None,
            thinking: None,
            finish_reason: Some("stop".to_string()),
        })
    );
}

#[test]
fn parse_ignores_done_empty_delta_and_garbage() {
    assert_eq!(parse_chat_chunk("[DONE]"), None, "`[DONE]` 不是 JSON");
    assert_eq!(
        parse_chat_chunk(
            r#"{"choices":[{"index":0,"delta":{"role":"assistant","content":""},"finish_reason":null}]}"#
        ),
        None,
        "空字符串 content 按\"没有\"处理"
    );
    assert_eq!(
        parse_chat_chunk(r#"{"choices":[{"index":0,"delta":{},"finish_reason":null}]}"#),
        None,
        "空 delta 帧不产生信息"
    );
    assert_eq!(parse_chat_chunk("{not json"), None, "坏 JSON 返回 None");
}
