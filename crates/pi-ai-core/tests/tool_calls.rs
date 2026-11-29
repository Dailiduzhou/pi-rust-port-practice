//! Stage 03 · 验收测试：`tool_calls` 分片解析与归并。
//!
//! 学习者只实现 `src/tool_calls.rs`；本文件与 `src/openai_sse.rs` 都是脚手架。
//!
//! ```bash
//! cargo test -p pi-ai-core --test tool_calls
//! ```

use serde_json::{json, Map, Value};
use pi_ai_core::{parse_tool_call_fragments, ToolCallBuilder, ToolCallFragment};

/// `ToolCall::arguments` 的类型是 `Map<String, Value>`；这个 helper 让断言读起来像 JSON。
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

fn builder_with(blocks: &[ToolCallFragment]) -> ToolCallBuilder {
    let mut builder = ToolCallBuilder::new();
    for fragment in blocks {
        builder.merge(fragment.clone());
    }
    builder
}

// ─────────────────────────────────────────────────────────────────────────────
// STEP 4：分片解析
// ─────────────────────────────────────────────────────────────────────────────

#[test]
fn parse_fragments_from_one_payload() {
    let payload = r#"{"choices":[{"index":0,"delta":{"tool_calls":[{"index":0,"id":"call_a","type":"function","function":{"name":"read_file","arguments":"{\"path\":"}},{"index":1,"function":{"arguments":"tail"}}]},"finish_reason":null}]}"#;

    let fragments = parse_tool_call_fragments(payload);
    assert_eq!(
        fragments,
        vec![
            fragment(Some(0), Some("call_a"), Some("read_file"), Some("{\"path\":")),
            fragment(Some(1), None, None, Some("tail")),
        ],
        "一个 payload 里的多个分片要按顺序全部取出"
    );
}

#[test]
fn parse_fragments_handles_empty_and_missing_cases() {
    assert!(
        parse_tool_call_fragments(r#"{"choices":[{"index":0,"delta":{"content":"hi"}}]}"#).is_empty(),
        "没有 tool_calls 字段 → 空 Vec"
    );
    assert!(
        parse_tool_call_fragments(
            r#"{"choices":[{"index":0,"delta":{"tool_calls":[]}}]}"#
        )
        .is_empty(),
        "空数组 → 空 Vec"
    );
    assert!(
        parse_tool_call_fragments("{not json").is_empty(),
        "坏 JSON → 空 Vec"
    );
    assert!(
        parse_tool_call_fragments(r#"{"choices":[{"index":0,"delta":{"tool_calls":[{}]}}]}"#)
            .is_empty(),
        "四个字段全 None 的元素要跳过"
    );
    assert!(
        parse_tool_call_fragments("[DONE]").is_empty(),
        "`[DONE]` 不是 JSON → 空 Vec"
    );
}

#[test]
fn parse_fragments_keeps_empty_arguments_string() {
    let payload = r#"{"choices":[{"index":0,"delta":{"tool_calls":[{"index":0,"id":"call_a","function":{"name":"noop","arguments":""}}]}}]}"#;
    assert_eq!(
        parse_tool_call_fragments(payload),
        vec![fragment(Some(0), Some("call_a"), Some("noop"), Some(""))],
        "空串参数要保留成 Some(\"\")，表示这一片没有参数内容"
    );
}

// ─────────────────────────────────────────────────────────────────────────────
// STEP 1/2：归并
// ─────────────────────────────────────────────────────────────────────────────

#[test]
fn arguments_snippets_are_concatenated_in_order() {
    let builder = builder_with(&[
        fragment(Some(0), Some("call_a"), Some("read_file"), Some("")),
        fragment(Some(0), None, None, Some("{\"path\":")),
        fragment(Some(0), None, None, Some("\"a.txt\"}")),
    ]);

    assert_eq!(builder.len(), 1, "同一个 index 的分片必须归并到一个块");
    let blocks = builder.finish();
    assert_eq!(blocks.len(), 1);
    assert_eq!(blocks[0].id, "call_a");
    assert_eq!(blocks[0].name, "read_file");
    assert_eq!(blocks[0].arguments, object(json!({"path": "a.txt"})));
    assert_eq!(blocks[0].arguments_error, None);
}

#[test]
fn started_is_only_true_for_the_first_fragment_of_a_block() {
    let mut builder = ToolCallBuilder::new();

    let first = builder.merge(fragment(Some(0), Some("call_a"), Some("f"), Some("")));
    assert!(first.started, "首个分片必须报告 started");
    assert_eq!(first.index, 0);

    let second = builder.merge(fragment(Some(0), None, None, Some("{}")));
    assert!(!second.started, "后续分片不能再报 started");
    assert_eq!(second.index, 0, "后续分片必须落在同一个块上");
    assert_eq!(second.delta, "{}", "delta 应该是本片新增的参数文本");
}

#[test]
fn interleaved_indices_do_not_mix_arguments() {
    let builder = builder_with(&[
        fragment(Some(0), Some("call_a"), Some("read_file"), Some("{\"path\":")),
        fragment(Some(1), Some("call_b"), Some("glob"), Some("{\"pat")),
        fragment(Some(0), None, None, Some("\"a.txt\"}")),
        fragment(Some(1), None, None, Some("tern\":\"*.rs\"}")),
    ]);

    assert_eq!(builder.len(), 2, "两个 index 应该是两个块");
    let blocks = builder.finish();
    assert_eq!(blocks[0].arguments, object(json!({"path": "a.txt"})));
    assert_eq!(blocks[1].arguments, object(json!({"pattern": "*.rs"})));
}

#[test]
fn id_only_fragments_attach_to_the_existing_block() {
    // 第三片只带 id，不带 index —— 必须还能找回原来的块。
    let builder = builder_with(&[
        fragment(Some(0), Some("call_a"), Some("read_file"), Some("{\"path\":")),
        fragment(None, Some("call_a"), None, Some("\"a.txt\"}")),
    ]);

    assert_eq!(builder.len(), 1, "只带 id 的分片被当成了新块");
    let blocks = builder.finish();
    assert_eq!(blocks[0].arguments, object(json!({"path": "a.txt"})));
}

#[test]
fn late_arriving_id_is_written_back_and_registered() {
    // 首片没有 id，第二片才给 id，第三片只带 id。
    let builder = builder_with(&[
        fragment(Some(0), None, Some("read_file"), Some("{\"path\":")),
        fragment(Some(0), Some("call_a"), None, Some("\"a.txt\"")),
        fragment(None, Some("call_a"), None, Some("}")),
    ]);

    assert_eq!(builder.len(), 1, "晚到的 id 必须回填到已有块，且后续只带 id 的分片要命中它");
    let blocks = builder.finish();
    assert_eq!(blocks[0].id, "call_a");
    assert_eq!(blocks[0].name, "read_file");
    assert_eq!(blocks[0].arguments, object(json!({"path": "a.txt"})));
}

#[test]
fn unknown_id_creates_a_new_block() {
    let builder = builder_with(&[
        fragment(Some(0), Some("call_a"), Some("f"), Some("{}")),
        fragment(None, Some("call_b"), Some("g"), Some("{}")),
    ]);

    assert_eq!(builder.len(), 2, "没见过的 id 必须开新块");
    let blocks = builder.finish();
    assert_eq!(blocks[0].id, "call_a");
    assert_eq!(blocks[1].id, "call_b");
}

#[test]
fn empty_arguments_text_is_not_an_error() {
    let builder = builder_with(&[fragment(Some(0), Some("call_a"), Some("noop"), Some(""))]);
    let blocks = builder.finish();

    assert_eq!(blocks[0].arguments, Map::new(), "空参数应得到空对象");
    assert_eq!(
        blocks[0].arguments_error, None,
        "工具没有参数是合法的，不是错误"
    );
}

#[test]
fn broken_arguments_text_records_an_error() {
    let builder = builder_with(&[
        fragment(Some(0), Some("call_a"), Some("f"), Some("{\"path\":")),
        fragment(Some(0), None, None, Some("}tail")),
    ]);
    let blocks = builder.finish();

    assert_eq!(blocks[0].arguments, Map::new(), "解析失败时参数保持空对象");
    assert!(
        blocks[0].arguments_error.is_some(),
        "解析失败必须记录 arguments_error"
    );
}

#[test]
fn non_object_arguments_is_an_error() {
    let builder = builder_with(&[fragment(Some(0), Some("call_a"), Some("f"), Some("[1,2]"))]);
    let blocks = builder.finish();

    assert_eq!(blocks[0].arguments, Map::new());
    assert!(
        blocks[0].arguments_error.is_some(),
        "参数不是 JSON 对象时要记录错误（工具参数必须是对象）"
    );
}
