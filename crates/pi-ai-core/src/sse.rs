//! OpenAI-compatible SSE 解码 + Chat Completions delta 映射。
//!
//! 对照参考实现：`packages/ai/src/providers/openai-completions.ts`（delta 提取部分）。
//! 注意：参考实现里的 SSE 切帧由 `openai` npm SDK 完成，Rust 侧没有等价 SDK，因此这里手写。
//!
//! 两层职责：
//!
//! 1. [`SseDecoder::push`]：把任意切分的字节片段增量还原成完整的 SSE `data:` 载荷。
//!    支持一次到达多帧、一帧被切成多片、`\n\n` 与 `\r\n\r\n` 两种帧分隔符、
//!    多字节 UTF-8 被切开、`:` 注释与 `event:`/`id:` 等非 data 字段。
//!    它是**增量**的：只返回"这一次新凑出来的帧"，不会整体缓冲。
//! 2. [`parse_chat_chunk`]：把一帧 JSON 载荷映射成 [`ChatDelta`]。
//!
//! 关键设计：`buffer` 存**原始字节**而不是 `String`。攒到帧边界才整帧转文本，
//! 于是"多字节字符被网络切在中间"这件事自动消失，不需要流式 UTF-8 解码器。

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
/// 内部只保存一件东西：还没凑成完整帧的原始**字节**。攒到帧边界再整帧转成文本，
/// 所以即使多字节 UTF-8 字符被网络切在中间也不会解码出错。
#[derive(Debug, Default)]
pub struct SseDecoder {
    /// 尚未凑成完整帧的原始字节。
    buffer: Vec<u8>,
}

/// 合法的帧分隔符（空行），值表示该分隔符的字节长度。
const FRAME_SEPARATORS: [&[u8]; 2] = [b"\n\n", b"\r\n\r\n"];

/// 在缓冲区里找最早出现的帧分隔符。
///
/// 返回 `(帧正文长度, 分隔符长度)`；没有完整帧时返回 `None`。
///
/// 注意两种分隔符是**正交**的（`\r\n\r\n` 里不会出现 `\n\n` 这对字节），所以直接取更早的下标即可。
fn find_frame_end(buffer: &[u8]) -> Option<(usize, usize)> {
    FRAME_SEPARATORS
        .iter()
        .filter_map(|separator| {
            buffer
                .windows(separator.len())
                .position(|window| window == *separator)
                .map(|start| (start, separator.len()))
        })
        .min_by_key(|(start, _)| *start)
}

/// 把一帧正文里的 `data:` 字段合并成一条载荷。
///
/// SSE 规范：一帧可以有多个 `data:` 字段，接收方用 `\n` 把它们拼成一个值（一帧 = 一个事件）。
/// 没有任何 `data:` 字段时（注释帧 / 空帧）返回 `None`。
fn frame_payload(frame: &str) -> Option<String> {
    let data_lines: Vec<&str> = frame
        .lines()
        .filter(|line| !line.starts_with(':')) // `:` 开头是注释行
        .filter_map(|line| line.strip_prefix("data:"))
        // `data:` 后最多去掉一个格式空格，第二个空格属于值本身
        .map(|rest| rest.strip_prefix(' ').unwrap_or(rest))
        .collect();

    (!data_lines.is_empty()).then(|| data_lines.join("\n"))
}

impl SseDecoder {
    /// 创建一个空的解码器。
    pub fn new() -> Self {
        Self::default()
    }

    /// 喂入一段任意边界的字节，返回**本次新凑出**的完整帧 `data:` 载荷（按到达顺序）。
    ///
    /// 可能返回 0 帧（半帧还在缓冲区里），也可能返回多帧（一次到达好几帧）。
    pub fn push(&mut self, chunk: &[u8]) -> Vec<String> {
        self.buffer.extend_from_slice(chunk);
        let mut payloads = Vec::new();

        // 每轮至少推进 `separator.len()`（≥2）字节，所以缓冲区必然在有限轮内耗尽。
        while let Some((frame_end, separator_len)) = find_frame_end(&self.buffer) {
            // 先借出帧文本（帧边界必然是字符边界），再一次性丢掉正文 + 分隔符。
            let text = String::from_utf8_lossy(&self.buffer[..frame_end]).into_owned();
            self.buffer.drain(..frame_end + separator_len);

            if let Some(payload) = frame_payload(&text) {
                payloads.push(payload);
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
pub fn parse_chat_chunk(data: &str) -> Option<ChatDelta> {
    if data.trim() == "[DONE]" {
        return None;
    }

    let value: Value = serde_json::from_str(data).ok()?;
    // `Value` 的 `Index` 对缺失字段 / 越界返回 `&Null`（不会 panic），所以这里可以放心借。
    let choice = &value["choices"][0];
    let delta = &choice["delta"];

    let pick = |field: &str| -> Option<String> {
        delta[field]
            .as_str()
            .filter(|text| !text.is_empty())
            .map(str::to_string)
    };

    let parsed = ChatDelta {
        text: pick("content"),
        thinking: pick("reasoning_content"),
        finish_reason: choice["finish_reason"].as_str().map(str::to_string),
    };

    let is_meaningful = parsed.text.is_some()
        || parsed.thinking.is_some()
        || parsed.finish_reason.is_some();
    is_meaningful.then_some(parsed)
}
