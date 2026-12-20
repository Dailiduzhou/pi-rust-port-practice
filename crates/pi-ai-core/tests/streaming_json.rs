//! Stage 04 · 契约测试：`parse_streaming_json` 增量容错 JSON 对象快照解析。
//!
//! 本文件是黑盒契约测试（`mid` 档脚手架）；学习者在 `src/streaming_json.rs` 自主设计内部实现。
//!
//! ```bash
//! cargo test -p pi-ai-core --test streaming_json
//! ```

use pi_ai_core::parse_streaming_json;
use serde_json::{json, Map, Value};

fn object(value: Value) -> Map<String, Value> {
    value.as_object().cloned().unwrap_or_default()
}

#[test]
fn empty_and_whitespace_return_empty_object() {
    assert_eq!(parse_streaming_json(""), Map::new());
    assert_eq!(parse_streaming_json("   \n\t  "), Map::new());
}

#[test]
fn complete_json_object_parses_identically() {
    let raw = r#"  {"path":"a.txt","count":3,"ok":true,"tags":["a","b"],"empty":null}  "#;
    assert_eq!(
        parse_streaming_json(raw),
        object(json!({
            "path": "a.txt",
            "count": 3,
            "ok": true,
            "tags": ["a", "b"],
            "empty": null,
        }))
    );
}

#[test]
fn unclosed_string_value_is_closed_and_visible() {
    assert_eq!(
        parse_streaming_json(r#"{"path":"a.t"#),
        object(json!({"path": "a.t"})),
        "未闭合字符串值应补齐引号和右花括号并立即返回"
    );
    assert_eq!(
        parse_streaming_json(r#"{"a":"hello","b":"wor"#),
        object(json!({"a": "hello", "b": "wor"}))
    );
}

#[test]
fn escaped_quotes_and_backslashes_inside_strings() {
    assert_eq!(
        parse_streaming_json(r#"{"text":"say \"hi"#),
        object(json!({"text": "say \"hi"})),
        "字符串内的转义引号 `\\\"` 不能误判为字符串结束"
    );
    assert_eq!(
        parse_streaming_json(r#"{"dir":"C:\\tmp\\","next":"ok"#),
        object(json!({"dir": "C:\\tmp\\", "next": "ok"})),
        "双反斜杠 `\\\\` 后紧跟的引号是真正的字符串结束符"
    );
}

#[test]
fn trailing_dangling_backslash_does_not_break_string() {
    assert_eq!(
        parse_streaming_json(r#"{"text":"abc\"#),
        object(json!({"text": "abc"})),
        "末尾悬空的单个反斜杠应丢弃后再闭合字符串，而不是让整段解析失败"
    );
    assert_eq!(
        parse_streaming_json(r#"{"text":"line1\nline2\"#),
        object(json!({"text": "line1\nline2"}))
    );
}

#[test]
fn multibyte_utf8_in_unclosed_string_is_preserved() {
    assert_eq!(
        parse_streaming_json(r#"{"msg":"你好，世"#),
        object(json!({"msg": "你好，世"}))
    );
    assert_eq!(
        parse_streaming_json(r#"{"emoji":"🚀✨"#),
        object(json!({"emoji": "🚀✨"}))
    );
}

#[test]
fn nested_objects_and_arrays_are_auto_closed() {
    assert_eq!(
        parse_streaming_json(r#"{"outer":{"inner":"val"#),
        object(json!({"outer": {"inner": "val"}}))
    );
    assert_eq!(
        parse_streaming_json(r#"{"items":[1,2,"three"#),
        object(json!({"items": [1, 2, "three"]}))
    );
    assert_eq!(
        parse_streaming_json(r#"{"items":[{"k":"v"},"#),
        object(json!({"items": [{"k": "v"}]})),
        "数组里的尾随逗号应被清理后再闭合"
    );
}

#[test]
fn brackets_inside_strings_do_not_corrupt_nesting() {
    assert_eq!(
        parse_streaming_json(r#"{"code":"fn f() { let a = [1, 2]; }","ok":true"#),
        object(json!({"code": "fn f() { let a = [1, 2]; }", "ok": true})),
        "字符串字面量里的 `{{` `}}` `[` `]` 绝不能入栈干扰外层括号匹配"
    );
    assert_eq!(
        parse_streaming_json(r#"{"code":"if (x) { arr[0]"#),
        object(json!({"code": "if (x) { arr[0]"}))
    );
}

#[test]
fn trailing_comma_incomplete_key_or_missing_value_keeps_prior_fields() {
    assert_eq!(parse_streaming_json("{"), Map::new());
    assert_eq!(parse_streaming_json(r#"{"pat"#), Map::new());
    assert_eq!(parse_streaming_json(r#"{"path""#), Map::new());
    assert_eq!(parse_streaming_json(r#"{"path":"#), Map::new());

    let only_a = object(json!({"a": 1}));
    assert_eq!(parse_streaming_json(r#"{"a":1,"#), only_a);
    assert_eq!(parse_streaming_json(r#"{"a":1,"b"#), only_a);
    assert_eq!(parse_streaming_json(r#"{"a":1,"b""#), only_a);
    assert_eq!(parse_streaming_json(r#"{"a":1,"b":"#), only_a);
}

#[test]
fn incomplete_literal_or_number_keeps_prior_fields_without_panicking() {
    assert_eq!(
        parse_streaming_json(r#"{"a":1,"num":42"#),
        object(json!({"a": 1, "num": 42})),
        "已经合法的数字前缀可直接保留"
    );

    let only_a = object(json!({"a": 1}));
    assert_eq!(
        parse_streaming_json(r#"{"a":1,"num":-"#),
        only_a,
        "只有负号不是合法数字，应丢弃未完成项并保留已有字段"
    );
    assert_eq!(
        parse_streaming_json(r#"{"a":1,"num":1."#),
        only_a,
        "小数点后缺数字不是合法 JSON 数字，应丢弃未完成项并保留已有字段"
    );
    assert_eq!(
        parse_streaming_json(r#"{"a":1,"flag":tr"#),
        only_a,
        "半截字面量不应臆造值，应丢弃未完成项并保留已有字段"
    );
}

#[test]
fn non_object_or_malformed_root_returns_empty_object() {
    assert_eq!(parse_streaming_json("[1, 2, 3]"), Map::new());
    assert_eq!(parse_streaming_json("[1, 2"), Map::new());
    assert_eq!(parse_streaming_json("\"just a string\""), Map::new());
    assert_eq!(parse_streaming_json("123"), Map::new());
    assert_eq!(parse_streaming_json("not json at all"), Map::new());
    assert_eq!(parse_streaming_json(r#"{"a":1}}}"#), Map::new());
}

#[test]
fn every_char_prefix_is_panic_free_and_preserves_completed_fields() {
    let full = r#"{"path":"src/main.rs","content":"fn main() {\n    println!(\"你好 {x}\");\n}\n","lines":[1,2,3],"meta":{"dry_run":false}}"#;
    let expected: Map<String, Value> = serde_json::from_str(full).expect("fixture 应是合法 JSON");
    let path_completed_at = full
        .find(",\"content\"")
        .expect("fixture 包含 content 字段");

    let mut boundaries: Vec<usize> = full.char_indices().map(|(i, _)| i).collect();
    boundaries.push(full.len());

    for end in boundaries {
        let prefix = &full[..end];
        let parsed = parse_streaming_json(prefix);
        if end >= path_completed_at {
            assert_eq!(
                parsed.get("path"),
                Some(&json!("src/main.rs")),
                "已完成字段 `path` 不得在后续任意字符前缀处丢失；当前前缀 = {prefix:?}，解析结果 = {parsed:?}"
            );
        }
    }

    assert_eq!(parse_streaming_json(full), expected);
}
