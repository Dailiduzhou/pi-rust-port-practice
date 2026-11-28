//! 手写 `poll` / `Waker` 的可运行教学示例（**不是你的实现文件**，随便改随便删）。
//!
//! 对照 tokio tutorial 的 *Async in depth* 章节：
//! - `Future` 与 `Poll` 契约
//! - "Task wake ups with `Waker`"（Delay 例子：起线程 → sleep → `waker.wake()`）
//! - 执行器循环
//!
//! 运行：
//! ```bash
//! cargo run -p pi-ai-core --example poll_playground
//! ```
//!
//! 看三件事：
//! 1. `poll` 会被**反复调用**，所以内部要有"已经安排过了"的状态位（否则起 100 个线程）。
//! 2. `Poll::Pending` 的代价是"执行器不会再理我"，唯一翻盘方式是有人调 `wake()`。
//! 3. `wake()` 只是把任务标记成"可以再 poll 一次"，不会当场重入调用 `poll`。

use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::task::{Context, Poll, Wake, Waker};
use std::time::Duration;

use futures_util::Stream;

// ─────────────────────────────────────────────────────────────────────────────
// 0. 一个最小执行器：这样你能亲眼看 "wake() 到底唤醒了谁"
// ─────────────────────────────────────────────────────────────────────────────

/// 最土的 `Waker`：被 `wake()` 时点亮一个布尔标志。
///
/// 真实执行器（tokio）里的实现是"把 `Arc<Task>` 重新塞回运行队列"，
/// 语义完全一样：**通知调度器"这个任务可以再 poll 了"**。
struct FlagWaker(AtomicBool);

impl Wake for FlagWaker {
    fn wake(self: Arc<Self>) {
        self.wake_by_ref();
    }
    fn wake_by_ref(self: &Arc<Self>) {
        self.0.store(true, Ordering::SeqCst);
    }
}

/// 手写执行器：`loop { poll; 没事就睡; 被叫醒就继续 poll }`。
///
/// tokio 的 `block_on` 做的就是这件事，只是"睡"用 park/unpark 而不是 sleep 轮询。
fn block_on_busy<F: Future>(fut: F) -> F::Output {
    let flag = Arc::new(FlagWaker(AtomicBool::new(false)));
    let waker = Waker::from(Arc::clone(&flag));
    let mut cx = Context::from_waker(&waker);
    let mut fut = Box::pin(fut); // pin 到堆上，才能反复拿 &mut F

    let mut polls = 0;
    loop {
        polls += 1;
        println!("[executor] 第 {polls} 次 poll");
        match fut.as_mut().poll(&mut cx) {
            Poll::Ready(value) => {
                println!("[executor] Ready，总共 poll 了 {polls} 次\n");
                return value;
            }
            Poll::Pending => {
                // 真实执行器：park 当前线程，直到某个 waker.wake()
                while !flag.0.swap(false, Ordering::SeqCst) {
                    std::thread::sleep(Duration::from_millis(1));
                }
                println!("[executor] 被 wake() 点亮，重新 poll →");
            }
        }
    }
}

// ─────────────────────────────────────────────────────────────────────────────
// 1. 手写一个 Future：poll 的两种返回 + 把 waker 交给别人
// ─────────────────────────────────────────────────────────────────────────────

/// 等价于 tokio tutorial 的 `Delay`：一个 `sleep` 之后返回 `"done"` 的 future。
struct ToyDelay {
    delay: Duration,
    /// 后台线程完成后置为 true —— 这是 future 真正关心的"数据是否就绪"。
    done: Arc<AtomicBool>,
    /// poll 可能被调用很多次，用这个标记保证后台线程只起一次。
    spawned: bool,
}

impl ToyDelay {
    fn new(delay: Duration) -> Self {
        Self {
            delay,
            done: Arc::new(AtomicBool::new(false)),
            spawned: false,
        }
    }
}

impl Future for ToyDelay {
    type Output = &'static str;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        // 本类型字段都是 Unpin 的，所以 Pin<&mut Self> 可以直接当 &mut Self 用。
        // （你的 Stream 用 self.get_mut() 是同一件事。）

        // ① 现在能直接产出结果吗？能就 Ready，一次 poll 结束。
        if self.done.load(Ordering::SeqCst) {
            println!("  [ToyDelay] 数据就绪 → Ready(\"done\")");
            return Poll::Ready("done");
        }

        // ② 还不能。那谁将来能让它就绪？→ 起一个线程干活，
        //    并把"叫醒我"的把手（Waker）一并交给它。
        if !self.spawned {
            self.spawned = true;
            let waker = cx.waker().clone(); // ★ 这就是"存 waker"
            let done = Arc::clone(&self.done);
            let delay = self.delay;
            println!("  [ToyDelay] 起后台线程，把 waker 交出去");
            std::thread::spawn(move || {
                std::thread::sleep(delay);
                done.store(true, Ordering::SeqCst);
                println!("  [后台线程] 干完了 → waker.wake()");
                waker.wake(); // ★ 这就是"唤醒"。wake() 消费掉 waker
            });
        } else {
            println!("  [ToyDelay] 已经安排过了，别重复起线程");
        }

        // ③ 现在没结果，回去睡。执行器在此之后不会主动再来问我 —— 除非被 wake。
        Poll::Pending
    }
}

// ─────────────────────────────────────────────────────────────────────────────
// 2. 一个"永远挂住"的 Future：这就是忘记存 waker / 忘记 wake 的后果
// ─────────────────────────────────────────────────────────────────────────────

struct LostWakeup;

impl Future for LostWakeup {
    type Output = ();
    fn poll(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<()> {
        // 返回 Pending 但没存 cx.waker()，也没人负责 wake → 永远不会再被 poll。
        Poll::Pending
    }
}

// ─────────────────────────────────────────────────────────────────────────────
// 3. Stream 的 poll_next：和 Future::poll 同一个形状，只是多了一个"还有没有下一条"
// ─────────────────────────────────────────────────────────────────────────────

/// 数据都在本地、立刻可取：**根本不需要 Waker**。
struct ArrayStream {
    items: Vec<&'static str>,
    idx: usize,
}

impl Stream for ArrayStream {
    type Item = &'static str;

    fn poll_next(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        // Stream 是 Unpin 的（只含 Vec/usize），所以能安全拿 &mut Self。
        let this = self.get_mut();
        if this.idx < this.items.len() {
            let item = this.items[this.idx];
            this.idx += 1;
            Poll::Ready(Some(item)) // ① 有货 → 给一条
        } else {
            Poll::Ready(None) // ② 没货且以后也不会有了 → 结束
        }
    }
}

// ─────────────────────────────────────────────────────────────────────────────

fn main() {
    println!("=== 1. 手写 Future + 手写执行器（看 poll 被反复调用）===");
    let msg = block_on_busy(ToyDelay::new(Duration::from_millis(30)));
    println!("拿到结果: {msg:?}\n");

    println!("=== 2. poll_fn 等价于手写 poll，只是不用定义类型 ===");
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    rt.block_on(async {
        let v = futures_util::future::poll_fn(|_cx| Poll::Ready(42)).await;
        println!("poll_fn 直接 Ready: {v}\n");

        println!("=== 3. 数据在本地 → Stream 不需要 Waker ===");
        let mut s = ArrayStream {
            items: vec!["a", "b", "c"],
            idx: 0,
        };
        let mut cx = Context::from_waker(futures_util::task::noop_waker_ref());
        loop {
            match Pin::new(&mut s).poll_next(&mut cx) {
                Poll::Ready(Some(item)) => println!("  Ready(Some({item:?}))"),
                Poll::Ready(None) => {
                    println!("  Ready(None) → 流结束");
                    break;
                }
                Poll::Pending => unreachable!(),
            }
        }

        println!("\n=== 4. 返回 Pending 却没人能 wake → 永久挂住（用 timeout 演示）===");
        let hung = tokio::time::timeout(Duration::from_millis(200), LostWakeup).await;
        println!(
            "  timeout 生效了吗？{}  ← true 就说明它永远等不到结果\n",
            hung.is_err()
        );
    });
}
