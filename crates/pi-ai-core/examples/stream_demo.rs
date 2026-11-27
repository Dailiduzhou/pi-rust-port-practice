//! 可观察行为演示：`cargo run -p pi-ai-core --example stream_demo`
//!
//! 预期：事件逐条打印（生产者每推一块就 yield），最后打印最终消息。

use futures_util::StreamExt;
use pi_ai_core::faux::{scripted_message, spawn_scripted};
use pi_ai_core::AssistantMessageEventStream;

#[tokio::main]
async fn main() {
    let stream = AssistantMessageEventStream::new();
    let consumer = stream.clone();
    let result_fut = stream.result();

    spawn_scripted(stream.clone(), scripted_message());

    let mut events = consumer;
    while let Some(event) = events.next().await {
        println!("event: {}", event.kind());
    }

    let message = result_fut.await;
    println!(
        "final: stop_reason={} text={:?}",
        message.stop_reason.as_str(),
        message.text()
    );
}
