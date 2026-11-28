//! 脚手架：把 SSE 字节流翻译成 `AssistantMessageEvent` 并推进 Stage 01 的事件流。
//!
//! 对照参考实现：`packages/ai/src/providers/openai-completions.ts` 里 `parseChunk` 之后
//! "把 delta 累积成 partial message 并产出事件"的那一段。
//!
//! **这个文件不是你要写的**。它只依赖你在 `src/sse.rs` 里实现的两个东西：
//! `SseDecoder::push` 与 `parse_chat_chunk`。它负责所有"记流水账"的活：
//! 维护 `partial` 快照、决定何时发 `text_start` / `thinking_start`、何时收尾发 `done`。

use crate::event_stream::AssistantMessageEventStream;
use crate::sse::{parse_chat_chunk, SseDecoder};
use crate::types::{
    AssistantMessage, AssistantMessageEvent, ContentBlock, DoneReason, StopReason,
};

/// 把 `feed()` 进来的 SSE 字节转成事件，推给 Stage 01 的流。
pub struct OpenAiSseAdapter {
    stream: AssistantMessageEventStream,
    decoder: SseDecoder,
    /// 事件里携带的"到目前为止的完整消息"。
    partial: AssistantMessage,
    text_index: Option<usize>,
    thinking_index: Option<usize>,
    finished: bool,
}

impl OpenAiSseAdapter {
    pub fn new(stream: AssistantMessageEventStream) -> Self {
        let partial = AssistantMessage::pending("openai-completions", "openai", "fixture-model");
        stream.push(AssistantMessageEvent::Start {
            partial: partial.clone(),
        });
        Self {
            stream,
            decoder: SseDecoder::new(),
            partial,
            text_index: None,
            thinking_index: None,
            finished: false,
        }
    }

    /// 喂入任意边界的字节片段。内部会调用你的 `SseDecoder::push`，
    /// 每凑出一帧就尝试映射成事件推入流中。
    pub fn feed(&mut self, chunk: &[u8]) {
        if self.finished {
            return;
        }
        // ★ 这里就是"增量"的落点：push 只返回本次凑出的帧，不会等到输入结束。
        let payloads = self.decoder.push(chunk);
        for payload in payloads {
            self.handle_payload(&payload);
        }
    }

    /// 输入结束。若一直没有 `finish_reason`，就只关闭流（不伪造结果）。
    pub fn finish(&mut self) {
        if !self.finished {
            self.stream.end(None);
            self.finished = true;
        }
    }

    fn handle_payload(&mut self, payload: &str) {
        let Some(delta) = parse_chat_chunk(payload) else {
            return;
        };

        if let Some(thinking) = delta.thinking {
            let index = match self.thinking_index {
                Some(index) => index,
                None => {
                    let index = self.partial.content.len();
                    self.partial.content.push(ContentBlock::thinking(""));
                    self.thinking_index = Some(index);
                    self.stream.push(AssistantMessageEvent::ThinkingStart {
                        content_index: index,
                        partial: self.partial.clone(),
                    });
                    index
                }
            };
            if let Some(ContentBlock::Thinking(content)) = self.partial.content.get_mut(index) {
                content.thinking.push_str(&thinking);
            }
            self.stream.push(AssistantMessageEvent::ThinkingDelta {
                content_index: index,
                delta: thinking,
                partial: self.partial.clone(),
            });
        }

        if let Some(text) = delta.text {
            let index = match self.text_index {
                Some(index) => index,
                None => {
                    let index = self.partial.content.len();
                    self.partial.content.push(ContentBlock::text(""));
                    self.text_index = Some(index);
                    self.stream.push(AssistantMessageEvent::TextStart {
                        content_index: index,
                        partial: self.partial.clone(),
                    });
                    index
                }
            };
            if let Some(ContentBlock::Text(content)) = self.partial.content.get_mut(index) {
                content.text.push_str(&text);
            }
            self.stream.push(AssistantMessageEvent::TextDelta {
                content_index: index,
                delta: text,
                partial: self.partial.clone(),
            });
        }

        if let Some(reason) = delta.finish_reason {
            self.finish_with(&reason);
        }
    }

    fn finish_with(&mut self, reason: &str) {
        let (stop_reason, done_reason) = match reason {
            "length" => (StopReason::Length, DoneReason::Length),
            "tool_calls" | "tool_use" => (StopReason::ToolUse, DoneReason::ToolUse),
            _ => (StopReason::Stop, DoneReason::Stop),
        };
        self.partial.stop_reason = stop_reason;

        if let Some(index) = self.thinking_index {
            let content = self
                .partial
                .content
                .get(index)
                .and_then(|block| block.as_thinking())
                .map(|thinking| thinking.thinking.clone())
                .unwrap_or_default();
            self.stream.push(AssistantMessageEvent::ThinkingEnd {
                content_index: index,
                content,
                partial: self.partial.clone(),
            });
        }

        if let Some(index) = self.text_index {
            let content = self
                .partial
                .content
                .get(index)
                .and_then(|block| block.as_text())
                .map(|text| text.text.clone())
                .unwrap_or_default();
            self.stream.push(AssistantMessageEvent::TextEnd {
                content_index: index,
                content,
                partial: self.partial.clone(),
            });
        }

        self.stream.push(AssistantMessageEvent::Done {
            reason: done_reason,
            message: self.partial.clone(),
        });
        self.stream.end(None);
        self.finished = true;
    }
}

/// 便利函数：把整段 body 按 `chunk_sizes` 切片后全部喂进去（最后不足一片就喂剩下的）。
///
/// 测试里用它复现"网络把一帧切成任意几段"的场景。
pub fn feed_in_chunks(adapter: &mut OpenAiSseAdapter, body: &[u8], chunk_sizes: &[usize]) {
    let mut offset = 0;
    for &size in chunk_sizes {
        if offset >= body.len() {
            break;
        }
        let end = (offset + size.max(1)).min(body.len());
        adapter.feed(&body[offset..end]);
        offset = end;
    }
    if offset < body.len() {
        adapter.feed(&body[offset..]);
    }
}
