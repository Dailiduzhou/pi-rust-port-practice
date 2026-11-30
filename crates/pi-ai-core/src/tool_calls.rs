//! 工具调用的流式聚合：本 Stage 的学习者实现文件。
//!
//! 对照参考实现：`packages/ai/src/providers/openai-completions.ts` 里的
//! `ensureToolCallBlock` / `toolCallBlocksByIndex` / `toolCallBlocksById` / `finishBlock`。
//!
//! 要解决的两件事：
//!
//! 1. [`parse_tool_call_fragments`]：从一帧 `data:` 载荷里取出 `tool_calls` 分片数组。
//!    一个 payload 里可能有**多个**分片（同一个 `index` 出现两次是合法的，参数片段要按顺序拼）。
//! 2. [`ToolCallBuilder::merge`]：把分片归并成工具调用块。分片可能带 `index`、可能只带 `id`、
//!    也可能第一次不带 `id`（后面才补上），所以需要**两套索引**同时维护。
//!
//! 本关**不**做"增量 JSON 参数快照"（`partial.arguments` 实时可用）——那是 Stage 04。
//! 这里流式过程中参数只攒原始文本，到 [`ToolCallBuilder::finish`] 才解析成对象。
//!
//! # 分片的三种典型形态（真实 provider 都会出现）
//!
//! ```text
//! 帧1  {"index":0,"id":"call_a","function":{"name":"read_file","arguments":""}}   index + id + name
//! 帧2  {"index":0,"function":{"arguments":"{\"path\":"}}                         只有 index
//! 帧3  {"id":"call_a","function":{"arguments":"\"a.txt\"}"}}                     只有 id（没有 index！）
//! 帧4  {"index":1,"id":"call_b",...},{"index":1,"function":{"arguments":"..."}}   同一 payload 多个分片
//! ```
//!
//! # Rust API 小抄
//!
//! ```text
//! // 双索引
//! let mut by_index: HashMap<u32, usize> = HashMap::new();
//! by_index.insert(0, 3);  by_index.get(&0) -> Option<&usize>
//! by_id: HashMap<String, usize> —— 同理
//!
//! // 追加参数文本
//! partial_args[i].push_str(&fragment.arguments)
//!
//! // JSON 取值
//! v["choices"][0]["delta"]["tool_calls"].as_array()  -> Option<&Vec<Value>>
//! v["index"].as_u64()  -> Option<u64>   （要转 u32：u32::try_from(x).ok()）
//! v["id"].as_str()     -> Option<&str>
//!
//! // 字符串 → JSON 对象
//! serde_json::from_str::<Value>(&raw) -> Result<Value, _>
//! match value { Value::Object(map) => ..., _ => ... }
//! ```
//!
//! # 推进顺序
//!
//! 三个 STEP：1 = `merge`（本关核心）、2 = `finish`、3 = `parse_tool_call_fragments`。
//! 建议实现顺序 3 → 1 → 2：先把分片解析出来，才好在测试里手造分片验证归并。
//!
//! ```bash
//! cargo test -p pi-ai-core --test tool_calls          # STEP 1/2/3/4
//! cargo test -p pi-ai-core --test tool_calls_events   # 接进事件流
//! ```

use serde_json::Value;
use std::collections::HashMap;

use crate::types::ToolCall;

/// 一个 `tool_calls` 分片（`choices[0].delta.tool_calls[]` 的一个元素）。
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ToolCallFragment {
    /// 提供方的流式下标。同一工具调用的分片共享同一个 `index`。
    pub index: Option<u32>,
    /// 工具调用 id。可能首帧就有，也可能晚几帧才出现。
    pub id: Option<String>,
    /// 函数名。通常只在首帧出现。
    pub name: Option<String>,
    /// 参数文本的一个片段（**不是**完整 JSON，流式过程中可能是半截的）。
    pub arguments: Option<String>,
}

/// 一次归并的结果，适配器据此决定发什么事件。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MergeOutcome {
    /// 该工具调用在内部 `blocks` 里的下标（从 0 开始）。
    /// 事件里的 `content_index` 由适配器加上"前面的 text/thinking 块数量"偏移。
    pub index: usize,
    /// 本次是否**首次**创建了这个块（→ 需要发 `toolcall_start`）。
    pub started: bool,
    /// 本次新增的参数文本，可能就是空串（→ 仍然发一条 `toolcall_delta`）。
    pub delta: String,
}

/// 把 `tool_calls` 分片归并成完整的工具调用块。
#[derive(Debug, Default)]
pub struct ToolCallBuilder {
    /// 已归并出的工具调用（按首次出现顺序）。
    blocks: Vec<ToolCall>,
    /// 各自的参数原始文本，与 `blocks` 一一对应；`finish()` 时才解析。
    partial_args: Vec<String>,
    /// `index` → `blocks` 下标（OpenAI 的分片主键）。
    by_index: HashMap<u32, usize>,
    /// `id` → `blocks` 下标（部分 provider 后续分片只给 id）。
    by_id: HashMap<String, usize>,
}

impl ToolCallBuilder {
    /// 创建一个空的归并器。（脚手架已实现）
    pub fn new() -> Self {
        Self::default()
    }

    /// 归并一个分片，返回本次的归并结果。
    ///
    /// 判定顺序（这就是本关的核心，参考实现的 `ensureToolCallBlock`）：
    ///
    /// 1. 有 `index` 就先按 `index` 查 `by_index`；
    /// 2. 没命中（或分片没带 `index`）再按 `id` 查 `by_id`；
    /// 3. 都没命中 → **新建**块：`id` / `name` 用分片里的值（缺省为空串），
    ///    `arguments` 用 `JsonObject::default()`，`partial_args` push 空串，`started = true`；
    ///    然后把 `index` / 非空 `id` 登记进两个 map；
    /// 4. 命中已有块：把分片里"块上还没有的" `id` / `name` 补写进去
    ///    （晚到的 `id` 还要登记进 `by_id`，否则后续只带 id 的分片会变成新块）；
    /// 5. 最后把 `arguments` 片段追加到 `partial_args`，`delta` 就是这段文本。
    pub fn merge(&mut self, fragment: ToolCallFragment) -> MergeOutcome {
        // STEP 1（本关核心）
        // 提示：查找那一步最容易写歪成"index 和 id 都必须命中"。先把"用哪个键命中"想清楚，
        //      再考虑登记（`by_index.insert` / `by_id.insert`）。注意块内已有的 `id`
        //      可能是空串（首帧没给），所以"补写"的判断是 `block.id.is_empty()`。
        let mut block_idx = fragment
            .index
            .and_then(|idx| self.by_index.get(&idx).copied());

        if block_idx.is_none() {
            block_idx = fragment
                .id
                .as_ref()
                .and_then(|id| self.by_id.get(id).copied());
        }

        let (index, is_started) = if let Some(idx) = block_idx {
            let block = &mut self.blocks[idx];

            if block.id.is_empty() {
                if let Some(id) = fragment.id.as_deref().filter(|s| !s.is_empty()) {
                    self.by_id.insert(id.to_owned(), idx);
                    block.id = id.to_owned();
                }
            }

            fragment
                .index
                .map(|index| self.by_index.entry(index).or_insert(idx));

            if block.name.is_empty() {
                if let Some(name) = fragment.name {
                    block.name = name;
                }
            }
            (idx, false)
        } else {
            let new_idx = self.blocks.len();
            if let Some(idx) = &fragment.index {
                self.by_index.entry(*idx).or_insert(new_idx);
            }
            if let Some(id) = fragment.id.as_deref().filter(|s| !s.is_empty()) {
                self.by_id.insert(id.to_owned(), new_idx);
            }
            let block = ToolCall {
                id: fragment.id.unwrap_or_default(),
                name: fragment.name.unwrap_or_default(),
                ..Default::default()
            };
            self.blocks.push(block);
            let args = String::new();
            self.partial_args.push(args);
            (new_idx, true)
        };

        let delta = fragment.arguments.unwrap_or_default();
        self.partial_args[index].push_str(&delta);
        MergeOutcome {
            index,
            started: is_started,
            delta,
        }
    }

    /// 收尾：把攒下的参数原始文本解析成 JSON 对象。
    ///
    /// 约定：
    /// - 参数文本是空串 → `arguments` 保持空对象、`arguments_error` 为 `None`
    ///   （工具没参数是合法的，不是错误）。
    /// - 解析成 `Value::Object(_)` → 写入 `arguments`。
    /// - 解析失败、或解析出的不是对象（数组/字符串/数字） → `arguments` 保持空对象，
    ///   `arguments_error` 记下原因（`err.to_string()` 或自己写一句话都行）。
    ///
    /// `finish(self)` 消费自己，所以可以在内部 `into_iter` / `zip` 移动数据。
    pub fn finish(self) -> Vec<ToolCall> {
        // STEP 2
        // `self.blocks.into_iter().zip(self.partial_args)` 拿到 (块, 参数文本) 对，
        // 逐个解析后 `collect()` 回去。
        self.blocks
            .into_iter()
            .zip(self.partial_args)
            .map(|(mut block, raw_arg)| -> ToolCall {
                if !raw_arg.is_empty() {
                    match serde_json::from_str::<Value>(&raw_arg) {
                        Ok(Value::Object(arg)) => {
                            block.arguments = arg;
                        }
                        Ok(_) => {
                            block.arguments_error = Some("传入的参数不是对象".into());
                        }
                        Err(err) => {
                            block.arguments_error = Some(err.to_string());
                        }
                    }
                }
                block
            })
            .collect()
    }

    /// 只看不拿走：适配器用它把当前状态同步进 `partial` 快照。（脚手架已实现）
    pub fn blocks(&self) -> &[ToolCall] {
        &self.blocks
    }

    /// 当前已归并出的工具调用数量。（脚手架已实现，测试用）
    pub fn len(&self) -> usize {
        self.blocks.len()
    }

    /// 是否还没有任何工具调用。（脚手架已实现，测试用）
    pub fn is_empty(&self) -> bool {
        self.blocks.is_empty()
    }
}

/// 从一帧 `data:` 载荷里取出 `tool_calls` 分片。
///
/// 约定：
/// - 没有 `tool_calls` 字段 / 空数组 / 坏 JSON → 返回空 `Vec`
/// - 每个元素的 `index` 是 `u64`，需要收窄成 `u32`（`u32::try_from(..).ok()`）
/// - `id` 来自元素本身，`name`/`arguments` 来自 `function` 子对象
/// - 四个字段全是 `None` 的元素直接跳过
/// - `arguments` 是空串时仍然保留（`Some("")`），它表示"这一片没有参数内容"
pub fn parse_tool_call_fragments(data: &str) -> Vec<ToolCallFragment> {
    // STEP 3
    // 1) `let value = serde_json::from_str::<Value>(data).ok()?` 不行（返回类型是 Vec，不是 Option），
    //    用 `let Ok(value) = serde_json::from_str::<Value>(data) else { return Vec::new() };`
    // 2) `value["choices"][0]["delta"]["tool_calls"].as_array()`
    // 3) 逐个元素映射成 `ToolCallFragment`，用 `.filter(|f| f != &ToolCallFragment::default())` 或
    //    显式判断"四个字段全 None 就跳过"
    let Ok(value) = serde_json::from_str::<Value>(data) else {
        return Vec::new();
    };

    let calls = &value["choices"][0]["delta"]["tool_calls"];
    let Some(calls) = calls.as_array() else {
        return Vec::new();
    };
    calls
        .iter()
        .map(|call| -> ToolCallFragment {
            let index = call["index"]
                .as_u64()
                .and_then(|idx| u32::try_from(idx).ok());
            ToolCallFragment {
                index,
                id: call["id"].as_str().map(str::to_owned),
                name: call["function"]["name"].as_str().map(str::to_owned),
                arguments: call["function"]["arguments"].as_str().map(str::to_owned),
            }
        })
        .filter(|f| f != &ToolCallFragment::default())
        .collect()
}
