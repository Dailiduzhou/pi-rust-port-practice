//! 纯内存脚本化 provider：Stage 1 的“上游”。
//!
//! 对照参考实现：`packages/ai/src/providers/faux.ts`。
//! 它不是学习者要实现的文件；它只负责按照一条预先写好的助手消息，
//! 通过 [`AssistantMessageEventStream`] 依次推送事件，用来验证流内核的语义。

use crate::event_stream::AssistantMessageEventStream;
use crate::types::{
    AssistantMessage, AssistantMessageEvent, ContentBlock, DoneReason, StopReason, TextContent,
    ThinkingContent, ToolCall,
};

/// 一条用于 demo / 测试的固定响应。
pub fn scripted_message() -> AssistantMessage {
    let mut message = AssistantMessage::pending("faux", "faux", "faux-1");
    message.content = vec![
        ContentBlock::thinking("I should greet the user."),
        ContentBlock::text("Hello from the faux provider. Streaming works."),
    ];
    message.stop_reason = StopReason::Stop;
    message
}

/// 在后台任务里把 `message` 拆成流式事件推入 `stream`。
///
/// 文本/思考按字符切成小块；工具调用参数按 JSON 文本切片，但 Stage 1 不解析部分参数。
pub fn spawn_scripted(stream: AssistantMessageEventStream, message: AssistantMessage) {
    tokio::spawn(async move {
        let mut partial = message.clone();
        partial.content.clear();
        partial.stop_reason = StopReason::Pending;

        stream.push(AssistantMessageEvent::Start {
            partial: partial.clone(),
        });

        for block in &message.content {
            let content_index = partial.content.len();
            match block {
                ContentBlock::Text(text) => {
                    partial
                        .content
                        .push(ContentBlock::Text(TextContent::default()));
                    stream.push(AssistantMessageEvent::TextStart {
                        content_index,
                        partial: partial.clone(),
                    });
                    for delta in split_chunks(&text.text, 6) {
                        if let ContentBlock::Text(current) = &mut partial.content[content_index] {
                            current.text.push_str(&delta);
                        }
                        stream.push(AssistantMessageEvent::TextDelta {
                            content_index,
                            delta,
                            partial: partial.clone(),
                        });
                        tokio::task::yield_now().await;
                    }
                    stream.push(AssistantMessageEvent::TextEnd {
                        content_index,
                        content: text.text.clone(),
                        partial: partial.clone(),
                    });
                }
                ContentBlock::Thinking(thinking) => {
                    partial
                        .content
                        .push(ContentBlock::Thinking(ThinkingContent::default()));
                    stream.push(AssistantMessageEvent::ThinkingStart {
                        content_index,
                        partial: partial.clone(),
                    });
                    for delta in split_chunks(&thinking.thinking, 6) {
                        if let ContentBlock::Thinking(current) = &mut partial.content[content_index]
                        {
                            current.thinking.push_str(&delta);
                        }
                        stream.push(AssistantMessageEvent::ThinkingDelta {
                            content_index,
                            delta,
                            partial: partial.clone(),
                        });
                        tokio::task::yield_now().await;
                    }
                    stream.push(AssistantMessageEvent::ThinkingEnd {
                        content_index,
                        content: thinking.thinking.clone(),
                        partial: partial.clone(),
                    });
                }
                ContentBlock::ToolCall(tool_call) => {
                    partial.content.push(ContentBlock::ToolCall(ToolCall {
                        id: tool_call.id.clone(),
                        name: tool_call.name.clone(),
                        arguments: Default::default(),
                        thought_signature: None,
                        arguments_error: None,
                    }));
                    stream.push(AssistantMessageEvent::ToolCallStart {
                        content_index,
                        partial: partial.clone(),
                    });
                    let raw = serde_json::to_string(&tool_call.arguments).unwrap_or_default();
                    for delta in split_chunks(&raw, 8) {
                        stream.push(AssistantMessageEvent::ToolCallDelta {
                            content_index,
                            delta,
                            partial: partial.clone(),
                        });
                        tokio::task::yield_now().await;
                    }
                    partial.content[content_index] = ContentBlock::ToolCall(tool_call.clone());
                    stream.push(AssistantMessageEvent::ToolCallEnd {
                        content_index,
                        tool_call: tool_call.clone(),
                        partial: partial.clone(),
                    });
                }
            }
        }

        stream.push(AssistantMessageEvent::Done {
            reason: DoneReason::Stop,
            message,
        });
        stream.end(None);
    });
}

fn split_chunks(text: &str, size: usize) -> Vec<String> {
    let chars: Vec<char> = text.chars().collect();
    chars
        .chunks(size.max(1))
        .map(|chunk| chunk.iter().collect())
        .collect()
}
