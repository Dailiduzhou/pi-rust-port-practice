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
use crate::tool_calls::{parse_tool_call_fragments, ToolCallBuilder};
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
    /// Stage 03：`tool_calls` 分片的归并器（学习者实现）。
    tool_calls: ToolCallBuilder,
    /// 工具调用块在 `partial.content` 里的起始下标（在第一个工具调用出现时确定）。
    tool_call_offset: Option<usize>,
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
            tool_calls: ToolCallBuilder::new(),
            tool_call_offset: None,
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
            self.handle_tool_call_fragments(&payload);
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

    /// 处理一条 payload 里的 `tool_calls` 分片（Stage 03）。
    ///
    /// 注意它和 `parse_chat_chunk` 各自解析一遍 JSON：分层换来的是"文本/思考"和"工具调用"
    /// 两条逻辑互不干扰，代价是同一条 payload 被解析两次（本关刻意接受）。
    fn handle_tool_call_fragments(&mut self, payload: &str) {
        // 快速短路：没有 tool_calls 的 payload 完全不会进入学习者实现的代码，
        // 所以 Stage 02 的测试（纯文本/思考响应）不依赖本关是否写完。
        if !payload.contains("\"tool_calls\"") {
            return;
        }
        let fragments = parse_tool_call_fragments(payload);
        if fragments.is_empty() {
            return;
        }

        if self.tool_call_offset.is_none() {
            self.tool_call_offset = Some(self.partial.content.len());
        }
        let offset = self.tool_call_offset.unwrap_or_default();

        for fragment in fragments {
            let outcome = self.tool_calls.merge(fragment);
            self.sync_tool_call_blocks();
            let content_index = offset + outcome.index;

            if outcome.started {
                self.stream.push(AssistantMessageEvent::ToolCallStart {
                    content_index,
                    partial: self.partial.clone(),
                });
            }
            self.stream.push(AssistantMessageEvent::ToolCallDelta {
                content_index,
                delta: outcome.delta,
                partial: self.partial.clone(),
            });
        }
    }

    /// 把归并器当前的状态同步进 `partial` 快照（脚手架逻辑，学习者不用管）。
    fn sync_tool_call_blocks(&mut self) {
        let Some(offset) = self.tool_call_offset else {
            return;
        };
        let snapshots: Vec<_> = self.tool_calls.blocks().to_vec();
        for (position, block) in snapshots.into_iter().enumerate() {
            let content_index = offset + position;
            if content_index < self.partial.content.len() {
                self.partial.content[content_index] = ContentBlock::ToolCall(block);
            } else {
                self.partial.content.push(ContentBlock::ToolCall(block));
            }
        }
    }

    fn finish_with(&mut self, reason: &str) {
        let (stop_reason, done_reason) = match reason {
            "length" => (StopReason::Length, DoneReason::Length),
            "tool_calls" | "tool_use" => (StopReason::ToolUse, DoneReason::ToolUse),
            _ => (StopReason::Stop, DoneReason::Stop),
        };
        self.partial.stop_reason = stop_reason;

        // Stage 03：先收尾工具调用（解析完整参数 + toolcall_end），再收尾思考/正文。
        if self.tool_call_offset.is_some() {
            let parsed = std::mem::take(&mut self.tool_calls).finish();
            let offset = self.tool_call_offset.unwrap_or_default();
            for (position, tool_call) in parsed.into_iter().enumerate() {
                let content_index = offset + position;
                let block = ContentBlock::ToolCall(tool_call.clone());
                if content_index < self.partial.content.len() {
                    self.partial.content[content_index] = block;
                } else {
                    self.partial.content.push(block);
                }
                self.stream.push(AssistantMessageEvent::ToolCallEnd {
                    content_index,
                    tool_call,
                    partial: self.partial.clone(),
                });
            }
        }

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
