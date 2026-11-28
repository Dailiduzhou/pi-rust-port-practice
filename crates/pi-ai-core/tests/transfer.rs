//! Stage 01 · Transfer Challenge 1：**两个睡眠者同时在场**。
//!
//! 现有 13 个验收测试里，任何时候最多只有一个 waker 槽有值，
//! 所以「把 `consumer_waker` 和 `result_waker` 合并成一个槽」也能骗过它们。
//!
//! 这个文件用**你自己控制的两个 Waker + 手动 poll**（没有 sleep、没有 spawn，
//! 完全确定性）把两个槽同时占住，然后验证一条终止事件是否**各自**叫醒一次。
//!
//! 跑：
//! ```bash
//! cargo test -p pi-ai-core --test transfer
//! ```
//!
//! 两个测试的分工：
//! - `one_terminal_event_wakes_both_waiters`：机制题 —— 数唤醒次数，暴露"共用一个槽"或"只唤醒一边"。
//! - `waiters_receive_their_own_channel_value`：语义题 —— 醒来后两边各自拿到的是**不同**的东西
//!   （消费者拿事件，`result()` 拿最终消息）。

use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::task::{Context, Poll, Wake, Waker};

use futures_util::Stream;
use pi_ai_core::{
    AssistantMessage, AssistantMessageEvent, AssistantMessageEventStream, ContentBlock, DoneReason,
    StopReason,
};

fn pending_message() -> AssistantMessage {
    AssistantMessage::pending("faux", "faux", "faux-1")
}

fn done_event() -> AssistantMessageEvent {
    let mut message = pending_message();
    message.content = vec![ContentBlock::text("hello")];
    message.stop_reason = StopReason::Stop;
    AssistantMessageEvent::Done {
        reason: DoneReason::Stop,
        message,
    }
}

fn final_message() -> AssistantMessage {
    match done_event() {
        AssistantMessageEvent::Done { message, .. } => message,
        _ => unreachable!(),
    }
}

/// 只负责数"我被叫醒了几次"的 Waker。
#[derive(Default)]
struct WakeCounter(AtomicUsize);

impl WakeCounter {
    fn count(&self) -> usize {
        self.0.load(Ordering::SeqCst)
    }
}

impl Wake for WakeCounter {
    fn wake(self: Arc<Self>) {
        self.wake_by_ref();
    }
    fn wake_by_ref(self: &Arc<Self>) {
        self.0.fetch_add(1, Ordering::SeqCst);
    }
}

/// 把 `result()` 的 future 手动 poll 一次所需的类型别名，仅为读起来清楚。
type BoxFuture<'a> = Pin<Box<dyn Future<Output = AssistantMessage> + 'a>>;

#[test]
fn one_terminal_event_wakes_both_waiters() {
    let stream = AssistantMessageEventStream::new();

    // 两个人、两个号码：谁睡在哪个槽，用两个独立的计数器看得很清楚。
    let consumer_flag = Arc::new(WakeCounter::default());
    let result_flag = Arc::new(WakeCounter::default());
    let consumer_waker = Waker::from(Arc::clone(&consumer_flag));
    let result_waker = Waker::from(Arc::clone(&result_flag));
    let mut cx_consumer = Context::from_waker(&consumer_waker);
    let mut cx_result = Context::from_waker(&result_waker);

    // ① 消费者先睡下：poll_next 一次 → 队列空 & 未终止 → 登记 waker → Pending
    let mut consumer = stream.clone();
    assert!(
        matches!(
            Pin::new(&mut consumer).poll_next(&mut cx_consumer),
            Poll::Pending
        ),
        "队列空且未终止时 poll_next 必须返回 Pending"
    );

    // ② result() 再睡下：手动 poll 一次 future 的 poll_fn 闭包 → 登记 waker → Pending
    let mut result_fut: BoxFuture<'_> = Box::pin(stream.result());
    assert!(
        matches!(result_fut.as_mut().poll(&mut cx_result), Poll::Pending),
        "结果未就绪时 result() 必须返回 Pending"
    );

    // ★ 到这里，两个槽都该被占住：consumer_waker = 主消费者，result_waker = 等结果的那位。
    //
    // 若你把两个槽合并成一个（或 push/end 里只唤醒其中一个），下面第一次断言就会失败：
    // 后登记的那个会把先登记的顶掉，被顶掉的那一方永远收不到 wake()。

    // ③ 一条终止事件，必须把两边**各自**叫醒一次
    stream.push(done_event());
    assert_eq!(
        consumer_flag.count(),
        1,
        "终止事件没有唤醒消费者：consumer_waker 槽被覆盖，或 push 只唤醒了 result_waker"
    );
    assert_eq!(
        result_flag.count(),
        1,
        "终止事件没有唤醒 result()：result_waker 槽被覆盖，或 push 只唤醒了 consumer_waker"
    );

    // ④ 被叫醒的两边继续跑，各自从自己的通道取到值
    let event = Pin::new(&mut consumer).poll_next(&mut cx_consumer);
    assert!(
        matches!(&event, Poll::Ready(Some(_))),
        "消费者醒来后应该拿到 done 事件，实际是 {event:?}"
    );
    assert!(
        matches!(result_fut.as_mut().poll(&mut cx_result), Poll::Ready(_)),
        "result() 醒来后应该直接拿到最终消息"
    );
}

#[test]
fn waiters_receive_their_own_channel_value() {
    let stream = AssistantMessageEventStream::new();

    let consumer_flag = Arc::new(WakeCounter::default());
    let result_flag = Arc::new(WakeCounter::default());
    let consumer_waker = Waker::from(Arc::clone(&consumer_flag));
    let result_waker = Waker::from(Arc::clone(&result_flag));
    let mut cx_consumer = Context::from_waker(&consumer_waker);
    let mut cx_result = Context::from_waker(&result_waker);

    let mut consumer = stream.clone();
    assert!(matches!(
        Pin::new(&mut consumer).poll_next(&mut cx_consumer),
        Poll::Pending
    ));
    let mut result_fut: BoxFuture<'_> = Box::pin(stream.result());
    assert!(matches!(
        result_fut.as_mut().poll(&mut cx_result),
        Poll::Pending
    ));

    // 先来一条非终止事件：它只改变**事件通道**，不该让 result() 拿到值。
    stream.push(AssistantMessageEvent::Start {
        partial: pending_message(),
    });

    let first = Pin::new(&mut consumer).poll_next(&mut cx_consumer);
    assert!(
        matches!(&first, Poll::Ready(Some(_))),
        "消费者应该拿到 start 事件，实际是 {first:?}"
    );
    assert!(
        matches!(result_fut.as_mut().poll(&mut cx_result), Poll::Pending),
        "只有非终止事件时，result() 必须仍然是 Pending"
    );

    // 再来终止事件 + end(None)：这次两边都该就绪。
    stream.push(done_event());
    stream.end(None);

    let second = Pin::new(&mut consumer).poll_next(&mut cx_consumer);
    assert!(
        matches!(&second, Poll::Ready(Some(_))),
        "消费者应该拿到 done 事件，实际是 {second:?}"
    );
    assert_eq!(
        result_fut.as_mut().poll(&mut cx_result),
        Poll::Ready(final_message()),
        "result() 应该拿到 done 事件里的最终消息"
    );

    // 排空后消费者才看到流结束（done 事件本身必须出现在序列里）。
    assert!(
        matches!(
            Pin::new(&mut consumer).poll_next(&mut cx_consumer),
            Poll::Ready(None)
        ),
        "队列排空 + 已终止后 poll_next 应返回 Ready(None)"
    );
}
