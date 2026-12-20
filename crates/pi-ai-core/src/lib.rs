//! Rust 版 pi-ai 核心：归一化消息 + 事件流 + 适配器。
//!
//! Stage 1 只包含事件流内核与一个纯内存脚本化 provider；Stage 2 增加 SSE 解码。

pub mod event_stream;
pub mod faux;
pub mod openai_sse;
pub mod sse;
pub mod streaming_json;
pub mod tool_calls;
pub mod types;

pub use event_stream::AssistantMessageEventStream;
pub use openai_sse::{feed_in_chunks, OpenAiSseAdapter};
pub use sse::{parse_chat_chunk, ChatDelta, SseDecoder};
pub use streaming_json::parse_streaming_json;
pub use tool_calls::{
    parse_tool_call_fragments, MergeOutcome, ToolCallBuilder, ToolCallFragment,
};
pub use types::*;
