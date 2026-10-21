#![allow(dead_code)]

use std::{
    alloc::handle_alloc_error,
    ptr::{NonNull, drop_in_place},
    sync::{
        Arc,
        atomic::{
            AtomicBool, AtomicUsize,
            Ordering::{Acquire, Relaxed, Release},
        },
    },
    task::Poll,
};

use futures::{future::poll_fn, task::AtomicWaker};

pub fn channel<T>(cap: usize) -> (Sender<T>, Receiver<T>) {
    let q = Arc::new(SPSCQueue::new(cap));
    (Sender { queue: q.clone() }, Receiver { queue: q })
}

pub struct Receiver<T> {
    queue: Arc<SPSCQueue<T>>,
}

impl<T> Drop for Receiver<T> {
    fn drop(&mut self) {
        self.queue.closed.swap(true, Relaxed);
        self.queue.prod_waker.wake();
    }
}

impl<T> Receiver<T> {
    /// tries to pull a value of the channel, sleeps until a value becomes available
    ///
    /// returns error when the called on a closed channel
    async fn recv(&self) -> Result<T, SPSCErr> {
        self.queue.pop().await
    }
}

pub struct Sender<T> {
    queue: Arc<SPSCQueue<T>>,
}

impl<T> Drop for Sender<T> {
    fn drop(&mut self) {
        self.queue.closed.swap(true, Relaxed);
        self.queue.cons_waker.wake();
    }
}

impl<T> Sender<T> {
    /// tries to send a value into the channel, sleeps until a value becomes available
    ///
    /// if the channel gets closed, returns error with the passed value lost!
    async fn send(&self, value: T) -> Result<(), SPSCErr> {
        self.queue.push(value).await
    }
}

#[derive(Debug, PartialEq, PartialOrd)]
pub enum SPSCErr {
    ChannelClosed,
}

/// a single producer single consumer queue, using two pointer for reader and writer, head being the
/// "reserved" space and tail the committed space
struct SPSCQueue<T> {
    data: NonNull<T>,
    cap: usize,
    closed: AtomicBool,

    cons_tail: AtomicUsize,
    cons_head: AtomicUsize,
    cons_waker: AtomicWaker,

    prod_tail: AtomicUsize,
    prod_head: AtomicUsize,
    prod_waker: AtomicWaker,
}

impl<T> SPSCQueue<T> {
    pub fn new(cap: usize) -> Self {
        assert!(cap >= 2, "we leave an empty slot for the full state");
        assert!(
            cap.is_power_of_two(),
            "power of 2 capacity for faster modulo"
        );

        unsafe {
            let layout = std::alloc::Layout::array::<T>(cap).unwrap();
            let ptr = std::alloc::alloc(layout);
            let data = match NonNull::new(ptr as *mut T) {
                Some(ptr) => ptr,
                None => handle_alloc_error(layout),
            };

            SPSCQueue {
                data,
                cap,
                closed: false.into(),
                cons_tail: 0.into(),
                cons_head: 0.into(),
                cons_waker: AtomicWaker::new(),
                prod_tail: 0.into(),
                prod_head: 0.into(),
                prod_waker: AtomicWaker::new(),
            }
        }
    }

    fn is_empty(&self) -> bool {
        self.cons_head.load(Relaxed) == self.prod_head.load(Relaxed)
    }

    // async fn push_many(&self, values: Vec<T>) {
    //     let n_reserved = values.len();
    //     let mut v = Some(values);
    //     poll_fn(|cx| {
    //         self.prod_waker.register(cx.waker());
    //         if self.closed.load(Relaxed) {
    //             return Poll::Ready(Err(SPSCErr::ChannelClosed));
    //         }
    //
    //         let head = self.prod_head.load(Relaxed).wrapping_add(n_reserved);
    //         let cur_head_idx = self.idx(self.prod_head.load(Relaxed));
    //         let cons_tail_idx = self.idx(self.cons_tail.load(Acquire));
    //
    //         if cons_tail_idx == self.idx(head + 1) {
    //             return Poll::Pending;
    //         }
    //
    //         self.prod_head.fetch_add(1, Relaxed);
    //         self.write(cur_head_idx, v.take().unwrap());
    //         self.prod_tail.fetch_add(1, Release);
    //
    //         self.cons_waker.wake();
    //
    //         Poll::Ready(Ok(()))
    //     })
    //     .await
    // }

    async fn push(&self, value: T) -> Result<(), SPSCErr> {
        let mut v = Some(value);
        poll_fn(|cx| {
            self.prod_waker.register(cx.waker());
            if self.closed.load(Relaxed) {
                return Poll::Ready(Err(SPSCErr::ChannelClosed));
            }

            let head = self.prod_head.load(Relaxed);
            let cur_head_idx = self.idx(self.prod_head.load(Relaxed));
            let cons_tail_idx = self.idx(self.cons_tail.load(Acquire));

            if cons_tail_idx == self.idx(head + 1) {
                return Poll::Pending;
            }

            self.prod_head.fetch_add(1, Relaxed);
            self.write(cur_head_idx, v.take().unwrap());
            self.prod_tail.fetch_add(1, Release);

            self.cons_waker.wake();

            Poll::Ready(Ok(()))
        })
        .await
    }

    async fn pop(&self) -> Result<T, SPSCErr> {
        poll_fn(|cx| {
            self.cons_waker.register(cx.waker());
            let closed = self.closed.load(Relaxed);

            let cur_head_idx = self.idx(self.cons_head.load(Relaxed));
            let prod_tail_idx = self.idx(self.prod_tail.load(Acquire));

            if cur_head_idx == prod_tail_idx {
                return if closed {
                    Poll::Ready(Err(SPSCErr::ChannelClosed))
                } else {
                    Poll::Pending
                };
            }

            self.cons_head.fetch_add(1, Relaxed);
            let data = self.read(cur_head_idx);
            self.cons_tail.fetch_add(1, Release);

            self.prod_waker.wake();

            Poll::Ready(Ok(data))
        })
        .await
    }

    fn idx(&self, i: usize) -> usize {
        i & (self.cap - 1)
    }

    fn write(&self, i: usize, value: T) {
        unsafe {
            self.data.add(i).write(value);
        }
    }

    fn read(&self, i: usize) -> T {
        unsafe { self.data.add(i).read() }
    }
}

unsafe impl<T: Send> Send for SPSCQueue<T> {}
unsafe impl<T: Send> Sync for SPSCQueue<T> {}

impl<T> Drop for SPSCQueue<T> {
    fn drop(&mut self) {
        unsafe {
            let mut i = self.cons_tail.load(Relaxed);
            let end = self.prod_tail.load(Relaxed);
            while i != end {
                drop_in_place(self.data.add(self.idx(i)).as_ptr());
                i = i.wrapping_add(1);
            }
            let layout = std::alloc::Layout::array::<T>(self.cap).unwrap();
            std::alloc::dealloc(self.data.as_ptr().cast(), layout);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use futures::{FutureExt, executor::block_on, join};
    use std::{sync::Arc, thread, time::Duration};

    fn with_timeout<F: FnOnce() + Send + 'static>(f: F) {
        let (done_tx, done_rx) = std::sync::mpsc::channel();
        thread::spawn(move || {
            f();
            let _ = done_tx.send(());
        });
        done_rx
            .recv_timeout(Duration::from_secs(10))
            .expect("timed out (hang or deadlock)");
    }

    #[test]
    fn send_then_recv() {
        let (tx, rx) = channel::<u32>(4);
        block_on(tx.send(42)).unwrap();
        assert_eq!(block_on(rx.recv()).unwrap(), 42);
    }

    #[test]
    fn fifo_order() {
        let (tx, rx) = channel::<u32>(8);
        for i in 0..7 {
            block_on(tx.send(i)).unwrap();
        }
        for i in 0..7 {
            assert_eq!(block_on(rx.recv()).unwrap(), i);
        }
    }

    #[test]
    fn recv_pends_when_empty() {
        let (_tx, rx) = channel::<u32>(4);
        assert!(rx.recv().now_or_never().is_none());
    }

    #[test]
    fn send_pends_when_full() {
        let (tx, _rx) = channel::<u32>(4); // usable capacity is 3
        for i in 0..3 {
            tx.send(i).now_or_never().unwrap().unwrap();
        }
        assert!(tx.send(99).now_or_never().is_none());
    }

    #[test]
    fn wraparound_many_times() {
        let (tx, rx) = channel::<usize>(4);
        for i in 0..1000 {
            block_on(tx.send(i)).unwrap();
            assert_eq!(block_on(rx.recv()).unwrap(), i);
        }
    }

    #[test]
    fn single_thread_backpressure_wakers() {
        // Tiny queue forces constant pend/wake cycles on both sides.
        let (tx, rx) = channel::<usize>(2);
        block_on(async {
            join!(
                async {
                    for i in 0..1000 {
                        tx.send(i).await.unwrap();
                    }
                },
                async {
                    for i in 0..1000 {
                        assert_eq!(rx.recv().await.unwrap(), i);
                    }
                }
            );
        });
    }

    #[test]
    fn drops_remaining_items() {
        let item = Arc::new(());
        let (tx, rx) = channel::<Arc<()>>(8);
        for _ in 0..3 {
            block_on(tx.send(item.clone())).unwrap();
        }
        assert_eq!(Arc::strong_count(&item), 4);
        drop((tx, rx));
        assert_eq!(Arc::strong_count(&item), 1);
    }

    #[test]
    fn drops_remaining_items_after_wraparound() {
        let item = Arc::new(());
        let (tx, rx) = channel::<Arc<()>>(4);
        for _ in 0..10 {
            block_on(tx.send(item.clone())).unwrap();
            drop(block_on(rx.recv()).unwrap());
        }
        block_on(tx.send(item.clone())).unwrap();
        block_on(tx.send(item.clone())).unwrap();
        drop((tx, rx));
        assert_eq!(Arc::strong_count(&item), 1);
    }

    #[test]
    fn drop_empty_queue_of_strings() {
        // Would read uninitialized Strings with the current Drop impl.
        let (tx, rx) = channel::<String>(8);
        drop((tx, rx));
    }

    #[test]
    fn recv_drains_after_sender_dropped() {
        let (tx, rx) = channel::<u32>(8);
        block_on(tx.send(1)).unwrap();
        block_on(tx.send(2)).unwrap();
        drop(tx);
        assert_eq!(block_on(rx.recv()).unwrap(), 1);
        assert_eq!(block_on(rx.recv()).unwrap(), 2);
        assert_eq!(block_on(rx.recv()), Err(SPSCErr::ChannelClosed));
    }

    #[test]
    fn send_errors_after_receiver_dropped() {
        let (tx, rx) = channel::<u32>(4);
        drop(rx);
        assert_eq!(block_on(tx.send(1)), Err(SPSCErr::ChannelClosed));
    }

    #[test]
    fn pending_recv_wakes_when_sender_dropped() {
        let (tx, rx) = channel::<u32>(4);
        with_timeout(move || {
            let h = thread::spawn(move || block_on(rx.recv()));
            thread::sleep(Duration::from_millis(50));
            drop(tx);
            assert_eq!(h.join().unwrap(), Err(SPSCErr::ChannelClosed));
        });
    }

    #[test]
    fn pending_send_wakes_when_receiver_dropped() {
        let (tx, rx) = channel::<u32>(2); // usable capacity 1
        block_on(tx.send(0)).unwrap();
        with_timeout(move || {
            let h = thread::spawn(move || block_on(tx.send(1)));
            thread::sleep(Duration::from_millis(50));
            drop(rx);
            assert_eq!(h.join().unwrap(), Err(SPSCErr::ChannelClosed));
        });
    }

    #[test]
    fn cross_thread_stress() {
        const N: u64 = 200_000;
        let (tx, rx) = channel::<u64>(64);
        with_timeout(move || {
            let producer = thread::spawn(move || {
                block_on(async {
                    for i in 0..N {
                        tx.send(i).await.unwrap();
                    }
                })
            });
            let consumer = thread::spawn(move || {
                block_on(async {
                    for expected in 0..N {
                        assert_eq!(rx.recv().await.unwrap(), expected);
                    }
                })
            });
            producer.join().unwrap();
            consumer.join().unwrap();
        });
    }

    #[test]
    fn cross_thread_stress_tiny_queue() {
        const N: u64 = 50_000;
        let (tx, rx) = channel::<Box<u64>>(2);
        with_timeout(move || {
            let p = thread::spawn(move || {
                block_on(async {
                    for i in 0..N {
                        tx.send(Box::new(i)).await.unwrap();
                    }
                })
            });
            let c = thread::spawn(move || {
                block_on(async {
                    let mut sum = 0;
                    for _ in 0..N {
                        sum += *rx.recv().await.unwrap();
                    }
                    assert_eq!(sum, N * (N - 1) / 2);
                })
            });
            p.join().unwrap();
            c.join().unwrap();
        });
    }
}
