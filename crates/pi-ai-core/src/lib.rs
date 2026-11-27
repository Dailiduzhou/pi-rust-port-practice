//! Rust 版 pi-ai 核心：归一化消息 + 事件流 + 适配器。
//!
//! Stage 1 只包含事件流内核与一个纯内存脚本化 provider。

pub mod event_stream;
pub mod faux;
pub mod types;

pub use event_stream::AssistantMessageEventStream;
pub use types::*;
