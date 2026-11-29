//! OpenAI-compatible SSE 解码 + Chat Completions delta 映射：本 Stage 的学习者实现文件。
//!
//! 对照参考实现：`packages/ai/src/providers/openai-completions.ts`（SSE 解析与 delta 提取部分）。
//!
//! 目标（两件事，都在这个文件里）：
//!
//! 1. [`SseDecoder::push`]：把**任意切分**的字节片段增量还原成完整的 SSE `data:` 载荷。
//!    必须支持：一次到达多帧、一帧被切成多片、`\n\n` 与 `\r\n\r\n` 两种帧分隔符、
//!    多字节 UTF-8 字符被切开、`:` 注释与 `event:`/`id:` 等非 data 字段。
//! 2. [`parse_chat_chunk`]：把一帧 JSON 载荷映射成 [`ChatDelta`]。
//!
//! **不要整体缓冲**：`push` 返回的是"这一次新凑出来的帧"，而不是"等输入结束才给"。
//!
//! # Rust 原生 API 小抄
//!
//! ```text
//! // 字节缓冲区
//! self.buffer.extend_from_slice(chunk);        // 追加
//! self.buffer.windows(4).position(|w| w == b"\r\n\r\n")  -> Option<usize>
//! self.buffer.drain(..n);                      // 丢掉前 n 字节（Drain 离开作用域即生效）
//! self.buffer.len()
//!
//! // 字节 → 文本（帧边界一定落在字符边界之外，所以不会截断多字节字符）
//! String::from_utf8_lossy(&bytes)              // Cow<str>
//! std::str::from_utf8(&bytes)                  -> Result<&str, _>
//!
//! // 字符串
//! "data: xxx".strip_prefix("data:")            -> Option<&str>
//! " hi".strip_prefix(' ')                      -> Some("hi")
//! s.split('\n'), s.lines()
//!
//! // JSON
//! let v: serde_json::Value = serde_json::from_str(data).ok()?;
//! v["choices"][0]["delta"]["content"].as_str()  -> Option<&str>
//! ```
//!
//! # 推进顺序
//!
//! ```bash
//! cargo test -p pi-ai-core --test sse_decode   # STEP 1/2/3
//! cargo test -p pi-ai-core --test sse_events   # 接进 Stage 01 的事件流
//! ```

use serde_json::Value;

/// 一帧 Chat Completions delta 里我们关心的字段。
///
/// 三个字段都为 `None` 时，这一帧没有需要上报的信息（例如 `role` 帧、空 delta 帧、`[DONE]`）。
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ChatDelta {
    /// `choices[0].delta.content`：正文增量。
    pub text: Option<String>,
    /// `choices[0].delta.reasoning_content`：思考增量。
    pub thinking: Option<String>,
    /// `choices[0].finish_reason`：本帧是否宣告结束（`"stop"` / `"length"` / ...）。
    pub finish_reason: Option<String>,
}

/// 增量 SSE 解码器：字节进，完整帧载荷出。
///
/// 脚手架给出的形状：一个原始字节缓冲区。凑不齐一帧的字节就留在里面等下一片。
#[derive(Default)]
pub struct SseDecoder {
    /// 尚未凑成完整帧的原始字节。
    buffer: Vec<u8>,
}

impl SseDecoder {
    /// 创建一个空的解码器。
    pub fn new() -> Self {
        // STEP 1（一步就好）
        // 空缓冲区 = `Vec::new()`，也就是 `Default`。
        SseDecoder { buffer: Vec::new() }
    }

    /// 喂入一段任意边界的字节，返回**本次新凑出**的完整帧 `data:` 载荷（按到达顺序）。
    ///
    /// 可能返回 0 帧（半帧还在缓冲区里），也可能返回多帧（一次到达好几帧）。
    #[allow(unused_variables)] // 骨架期参数还没被用到
    pub fn push(&mut self, chunk: &[u8]) -> Vec<String> {
        // STEP 2（本关核心）
        // 1) `self.buffer.extend_from_slice(chunk);`
        // 2) 循环找帧边界。SSE 用"空行"结束一帧，两种写法都要支持：`\n\n` 与 `\r\n\r\n`。
        //    提示：分别用 `windows(2)` / `windows(4)` 找位置，取**更早**出现的那个；
        //    帧正文 = 分隔符之前的字节，分隔符本身要一起 `drain` 掉。
        // 3) `let frame = self.buffer.drain(..frame_end).collect::<Vec<u8>>();`
        //    分隔符也要丢掉：`self.buffer.drain(..sep_len);`（或一次性 drain 到正文末尾 + 分隔符长度）
        // 4) `let text = String::from_utf8_lossy(&frame);`
        // 5) 逐行看：以 `data:` 开头的行 → 取其后内容，再 `strip_prefix(' ')` 去掉一个可选空格。
        //    空行、`:` 开头的注释、`event:` / `id:` / `retry:` 一律忽略。
        // 6) 一帧里可以有多条 `data:` 行——按 SSE 规范要用 `\n` 拼接；本 fixture 里每帧只有一条，
        //    先按"逐行收集"实现即可。
        self.buffer.extend_from_slice(chunk);
        let mut payloads = Vec::new();
        let find_frame_end = |x: &[u8]| -> Option<(usize, usize)> {
            let lf = x.windows(2).position(|w| w == b"\n\n");
            let crlf = x.windows(4).position(|w| w == b"\r\n\r\n");
            match (lf, crlf) {
                (Some(a), Some(b)) => {
                    if a < b {
                        Some((a, 2_usize))
                    } else {
                        Some((b, 4_usize))
                    }
                }
                (Some(a), None) => Some((a, 2_usize)),
                (None, Some(b)) => Some((b, 4_usize)),
                (None, None) => None,
            }
        };

        while let Some((frame_end, sep_len)) = find_frame_end(&self.buffer) {
            let frame = self.buffer.drain(..frame_end).collect::<Vec<u8>>();
            self.buffer.drain(..sep_len);

            let text = String::from_utf8_lossy(&frame);
            let mut data_lines = Vec::new();
            for line in text.lines() {
                if line.starts_with(":") {
                    continue;
                }
                if let Some(rest) = line.strip_prefix("data:") {
                    let data_line = rest.strip_prefix(' ').unwrap_or(rest);
                    data_lines.push(data_line);
                }
            }

            if !data_lines.is_empty() {
                payloads.push(data_lines.join("\n"));
            }
        }

        payloads
    }

    /// 还没被凑成完整帧的字节数（测试用它确认"半帧确实留在缓冲区里"）。
    pub fn pending_bytes(&self) -> usize {
        self.buffer.len()
    }
}

/// 把一帧 `data:` 载荷映射成 [`ChatDelta`]。
///
/// 约定：
/// - `"[DONE]"` → `None`（它不是 JSON，只是结束标记）
/// - JSON 解析失败 → `None`
/// - `content` / `reasoning_content` **为空字符串时按"没有"处理**（OpenAI 首个 role 帧就是这样）
/// - 三个字段都没拿到 → `None`
#[allow(unused_variables)] // 骨架期参数还没被用到
pub fn parse_chat_chunk(data: &str) -> Option<ChatDelta> {
    // STEP 3
    // 1) 先把 `"[DONE]"` 挡掉
    // 2) `let value: Value = serde_json::from_str(data).ok()?;`
    // 3) 取 `value["choices"][0]["delta"]["content"].as_str()`，空串过滤掉：
    //    `.filter(|s| !s.is_empty()).map(str::to_string)`
    // 4) 同样取 `reasoning_content`
    // 5) 取 `value["choices"][0]["finish_reason"].as_str()`（可能为 null → `as_str()` 返回 None）
    // 6) 三个字段全 None 就返回 None，否则 `Some(ChatDelta { .. })`
    if data.starts_with("[DONE]") {
        return None;
    }
    let value: Value = serde_json::from_str(data).ok()?;
    let element = value["choices"][0].clone();
    let delta = element["delta"].clone();
    let content = delta["content"]
        .as_str()
        .filter(|s| !s.is_empty())
        .map(str::to_string);
    let reasoning_content = delta["reasoning_content"]
        .as_str()
        .filter(|s| !s.is_empty())
        .map(str::to_string);
    let finish_reason = element["finish_reason"].as_str().map(str::to_string);

    match (&content, &reasoning_content, &finish_reason) {
        (None, None, None) => None,
        (_, _, _) => Some(ChatDelta {
            text: content,
            thinking: reasoning_content,
            finish_reason,
        }),
    }
}
