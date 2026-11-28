//! pi-ai 归一化消息类型与事件协议（Rust 版）。
//!
//! 对照参考实现：`packages/ai/src/types.ts`。
//! 这里只保留 Stage 1 需要的最小集合：内容块、用量、停止原因、助手消息与流事件。
//! 后续 Stage 会按需补充 tool call 的流式字段、诊断信息、deferred handle 等。

use serde_json::{Map, Value};

/// 工具参数对象。参考实现里的 `JsonObject`。
pub type JsonObject = Map<String, Value>;

/// 一条助手响应的终止原因。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StopReason {
    /// 响应尚未结束。
    Pending,
    /// 正常结束。
    Stop,
    /// 达到 max tokens。
    Length,
    /// 模型请求调用工具。
    ToolUse,
    /// 提供方返回错误。
    Error,
    /// 请求被取消。
    Aborted,
    /// 提供方返回了 deferred handle，结果稍后拉取。
    Deferred,
}

impl StopReason {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Pending => "pending",
            Self::Stop => "stop",
            Self::Length => "length",
            Self::ToolUse => "toolUse",
            Self::Error => "error",
            Self::Aborted => "aborted",
            Self::Deferred => "deferred",
        }
    }
}

/// `done` 事件允许携带的终止原因（参考实现的 `Extract<StopReason, ...>`）。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DoneReason {
    Stop,
    Length,
    ToolUse,
    Deferred,
}

impl DoneReason {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Stop => "stop",
            Self::Length => "length",
            Self::ToolUse => "toolUse",
            Self::Deferred => "deferred",
        }
    }
}

/// `error` 事件允许携带的终止原因（参考实现的 `Extract<StopReason, ...>`）。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ErrorReason {
    Aborted,
    Error,
}

impl ErrorReason {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Aborted => "aborted",
            Self::Error => "error",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct TextContent {
    pub text: String,
    /// 提供方特有的重放元数据（OpenAI Responses 的 message id 等）。
    pub text_signature: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct ThinkingContent {
    pub thinking: String,
    /// 提供方特有的 reasoning 重放数据。
    pub thinking_signature: Option<String>,
    /// 思考内容是否被安全过滤器打码。
    pub redacted: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct ToolCall {
    pub id: String,
    pub name: String,
    /// 完整参数。流式过程中这里是“目前已解析出的部分参数”。
    pub arguments: JsonObject,
    pub thought_signature: Option<String>,
    /// 完整参数文本无法解析为 JSON 对象时记录的原因。
    pub arguments_error: Option<String>,
}

/// 助手消息中的内容块。对应参考实现的 `TextContent | ThinkingContent | ToolCall` 联合类型。
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ContentBlock {
    Text(TextContent),
    Thinking(ThinkingContent),
    ToolCall(ToolCall),
}

impl ContentBlock {
    pub fn text(text: impl Into<String>) -> Self {
        Self::Text(TextContent {
            text: text.into(),
            text_signature: None,
        })
    }

    pub fn thinking(thinking: impl Into<String>) -> Self {
        Self::Thinking(ThinkingContent {
            thinking: thinking.into(),
            thinking_signature: None,
            redacted: false,
        })
    }

    pub fn as_text(&self) -> Option<&TextContent> {
        match self {
            Self::Text(text) => Some(text),
            _ => None,
        }
    }

    pub fn as_thinking(&self) -> Option<&ThinkingContent> {
        match self {
            Self::Thinking(thinking) => Some(thinking),
            _ => None,
        }
    }

    pub fn as_tool_call(&self) -> Option<&ToolCall> {
        match self {
            Self::ToolCall(tool_call) => Some(tool_call),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Default)]
pub struct UsageCost {
    pub input: f64,
    pub output: f64,
    pub cache_read: f64,
    pub cache_write: f64,
    pub total: f64,
}

#[derive(Debug, Clone, PartialEq, Default)]
pub struct Usage {
    pub input: u64,
    pub output: u64,
    pub cache_read: u64,
    pub cache_write: u64,
    pub reasoning: Option<u64>,
    pub total_tokens: u64,
    pub cost: UsageCost,
}

/// 一条助手消息。流式过程中会以 `partial` 快照的形式反复出现。
#[derive(Debug, Clone, PartialEq)]
pub struct AssistantMessage {
    pub content: Vec<ContentBlock>,
    pub api: String,
    pub provider: String,
    pub model: String,
    pub response_model: Option<String>,
    pub response_id: Option<String>,
    pub usage: Usage,
    pub stop_reason: StopReason,
    pub error_message: Option<String>,
    /// Unix 毫秒时间戳。
    pub timestamp: i64,
    /// 从请求开始到结束的毫秒数，由事件流在最终消息上补写。
    pub duration_ms: Option<u64>,
}

impl AssistantMessage {
    /// 构造一条 `stop_reason = Pending`、内容为空的消息，作为流式响应的起点。
    pub fn pending(
        api: impl Into<String>,
        provider: impl Into<String>,
        model: impl Into<String>,
    ) -> Self {
        Self {
            content: Vec::new(),
            api: api.into(),
            provider: provider.into(),
            model: model.into(),
            response_model: None,
            response_id: None,
            usage: Usage::default(),
            stop_reason: StopReason::Pending,
            error_message: None,
            timestamp: 0,
            duration_ms: None,
        }
    }

    /// 拼接所有文本块，方便测试与 demo 输出。
    pub fn text(&self) -> String {
        let mut out = String::new();
        for block in &self.content {
            if let ContentBlock::Text(text) = block {
                out.push_str(&text.text);
            }
        }
        out
    }
}

/// 统一事件协议。对应参考实现的 `AssistantMessageEvent` 联合类型（types.ts）。
///
/// 约定：每个 `*_delta` 事件都带上“事件发生后”的完整 `partial` 快照。
#[derive(Debug, Clone, PartialEq)]
pub enum AssistantMessageEvent {
    Start {
        partial: AssistantMessage,
    },
    TextStart {
        content_index: usize,
        partial: AssistantMessage,
    },
    TextDelta {
        content_index: usize,
        delta: String,
        partial: AssistantMessage,
    },
    TextEnd {
        content_index: usize,
        content: String,
        partial: AssistantMessage,
    },
    ThinkingStart {
        content_index: usize,
        partial: AssistantMessage,
    },
    ThinkingDelta {
        content_index: usize,
        delta: String,
        partial: AssistantMessage,
    },
    ThinkingEnd {
        content_index: usize,
        content: String,
        partial: AssistantMessage,
    },
    ToolCallStart {
        content_index: usize,
        partial: AssistantMessage,
    },
    ToolCallDelta {
        content_index: usize,
        delta: String,
        partial: AssistantMessage,
    },
    ToolCallEnd {
        content_index: usize,
        tool_call: ToolCall,
        partial: AssistantMessage,
    },
    Done {
        reason: DoneReason,
        message: AssistantMessage,
    },
    Error {
        reason: ErrorReason,
        error: AssistantMessage,
    },
}

impl AssistantMessageEvent {
    pub fn kind(&self) -> &'static str {
        match self {
            Self::Start { .. } => "start",
            Self::TextStart { .. } => "text_start",
            Self::TextDelta { .. } => "text_delta",
            Self::TextEnd { .. } => "text_end",
            Self::ThinkingStart { .. } => "thinking_start",
            Self::ThinkingDelta { .. } => "thinking_delta",
            Self::ThinkingEnd { .. } => "thinking_end",
            Self::ToolCallStart { .. } => "toolcall_start",
            Self::ToolCallDelta { .. } => "toolcall_delta",
            Self::ToolCallEnd { .. } => "toolcall_end",
            Self::Done { .. } => "done",
            Self::Error { .. } => "error",
        }
    }

    /// 是否是终止事件。终止事件既会被消费者观察到，也负责解析 `result()`。
    pub fn is_terminal(&self) -> bool {
        matches!(self, Self::Done { .. } | Self::Error { .. })
    }

    /// 借出终止事件携带的最终消息。非终止事件返回 `None`。
    ///
    /// 只借用 payload，所以事件本身之后仍可入队：
    ///
    /// ```ignore
    /// if let Some(message) = event.terminal_message_ref() {
    ///     state.result = Some(message.clone());
    /// }
    /// state.queue.push_back(event); // event 仍然可用
    /// ```
    pub fn terminal_message_ref(&self) -> Option<&AssistantMessage> {
        match self {
            Self::Done { message, .. } => Some(message),
            Self::Error { error, .. } => Some(error),
            _ => None,
        }
    }
}
