use std::{
    alloc::handle_alloc_error,
    future::poll_fn,
    ptr::{NonNull, drop_in_place},
    sync::atomic::Ordering::{Acquire, Relaxed, Release},
    task::Poll,
};

#[cfg(not(all(test, feature = "loom")))]
use atomic_waker::AtomicWaker;
#[cfg(not(all(test, feature = "loom")))]
use std::{
    cell::Cell,
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicUsize},
    },
};

#[cfg(all(test, feature = "loom"))]
use loom::{
    cell::Cell,
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicUsize},
    },
};
#[cfg(all(test, feature = "loom"))]
use loom_tests::AtomicWaker;

/// creates a new sender receiver pair, panics if passed capacity 0
///
/// capacity is rounded to nearest power of two
pub fn channel<T>(cap: usize) -> (Sender<T>, Receiver<T>) {
    let q = Arc::new(SPSCQueue::new(cap));
    (Sender { queue: q.clone() }, Receiver { queue: q })
}

/// the receiver end of a SPSC channel
pub struct Receiver<T> {
    queue: Arc<SPSCQueue<T>>,
}

impl<T> Drop for Receiver<T> {
    fn drop(&mut self) {
        self.queue.closed.swap(true, Relaxed);
        self.queue.consumer.waker.wake();
    }
}

impl<T> Receiver<T> {
    /// tries to pull a value of the channel, sleeps until a value becomes available
    ///
    /// returns an error when called on a closed channel without a value remaining
    pub async fn recv(&mut self) -> Result<T, RecvError> {
        self.queue.pop().await
    }

    /// tries to pull a value of the channel
    ///
    /// this function returns immediately either when the channel is empty or a a [recv()] would block
    pub fn try_recv(&mut self) -> Result<T, RecvError> {
        self.queue.try_pop()
    }

    /// checks if the channel is closed
    pub fn closed(&self) -> bool {
        self.queue.closed.load(Relaxed)
    }

    /// returns the number of items in the channel
    pub fn len(&self) -> usize {
        self.queue.len()
    }

    /// checks if the channel is empty
    pub fn is_empty(&self) -> bool {
        self.queue.is_empty()
    }
}

/// the sender end of a SPSC channel
pub struct Sender<T> {
    queue: Arc<SPSCQueue<T>>,
}

impl<T> Drop for Sender<T> {
    fn drop(&mut self) {
        // this release  is needed to make sure the receiver sees an up-to-date head
        // before checking the closed flag
        self.queue.closed.swap(true, Release);
        self.queue.producer.waker.wake();
    }
}

impl<T> Sender<T> {
    /// tries to send a value into the channel, sleeps until a value becomes available
    ///
    /// returns an error when called on a closed channel
    pub async fn send(&mut self, value: T) -> Result<(), SendError<T>> {
        self.queue.push(value).await
    }

    pub fn len(&self) -> usize {
        self.queue.len()
    }

    pub fn is_empty(&self) -> bool {
        self.queue.is_empty()
    }

    pub fn closed(&self) -> bool {
        self.queue.closed.load(Relaxed)
    }

    /// Attempts to send immediately, returning the value if the channel is full or closed.
    pub fn try_send(&mut self, value: T) -> Result<(), SendError<T>> {
        self.queue.try_push(value)
    }
}

/// A failed send, containing the original unsent value.
#[derive(Debug, PartialEq, PartialOrd)]
pub enum SendError<T> {
    /// The receiver has been dropped.
    ChannelClosed(T),
    /// The channel is full, returned by `try_send`.
    WouldBlock(T),
}

impl<T> SendError<T> {
    /// Returns the value that could not be sent.
    pub fn into_inner(self) -> T {
        match self {
            Self::ChannelClosed(value) | Self::WouldBlock(value) => value,
        }
    }
}

/// A failed receive.
#[derive(Debug, PartialEq, PartialOrd)]
pub enum RecvError {
    /// The sender has been dropped and no messages remain.
    ChannelClosed,
    /// The channel is empty, returned by `try_recv`.
    WouldBlock,
}

struct SPSCQueue<T> {
    #[cfg(all(test, feature = "loom"))]
    slots: Vec<Cell<()>>,

    data: NonNull<T>,
    cap: usize,
    closed: AtomicBool,

    producer: Producer,
    consumer: Consumer,
}

#[repr(align(64))]
struct Producer {
    head: AtomicUsize,
    tail_cache: Cell<usize>,
    waker: AtomicWaker,
}

#[repr(align(64))]
struct Consumer {
    tail: AtomicUsize,
    head_cache: Cell<usize>,
    waker: AtomicWaker,
}

impl<T> SPSCQueue<T> {
    pub fn new(mut cap: usize) -> Self {
        assert!(cap != 0, "cant create a SPSC channel with capacity 0");
        if cap == 1 {
            cap = 2;
        }
        cap = cap.next_power_of_two();

        unsafe {
            // skip allocation for ZSTs
            let data = if std::mem::size_of::<T>() != 0 {
                let layout = std::alloc::Layout::array::<T>(cap).unwrap();
                let ptr = std::alloc::alloc(layout);

                NonNull::new(ptr as *mut T).unwrap_or_else(|| handle_alloc_error(layout))
            } else {
                NonNull::dangling()
            };

            SPSCQueue {
                data,
                #[cfg(all(test, feature = "loom"))]
                slots: (0..cap).map(|_| Cell::new(())).collect(),
                cap,
                closed: false.into(),
                producer: Producer {
                    head: 0.into(),
                    tail_cache: 0.into(),
                    waker: AtomicWaker::new(),
                },
                consumer: Consumer {
                    tail: 0.into(),
                    head_cache: 0.into(),
                    waker: AtomicWaker::new(),
                },
            }
        }
    }

    fn is_empty(&self) -> bool {
        self.len() == 0
    }

    fn len(&self) -> usize {
        let head = self.producer.head.load(Relaxed);
        let tail = self.consumer.tail.load(Relaxed);
        head.wrapping_sub(tail)
    }

    fn get_head_n(&self, n: usize) -> Option<usize> {
        let fits = |head: usize, tail: usize| self.cap - (head.wrapping_sub(tail)) >= n;

        // fast path
        let head = self.producer.head.load(Relaxed);
        let mut tail = self.producer.tail_cache.get();

        if fits(head.wrapping_add(1), tail) {
            return Some(head);
        }

        // slow path
        tail = self.consumer.tail.load(Acquire);
        self.producer.tail_cache.set(tail); // update cached value

        if fits(head.wrapping_add(1), tail) {
            Some(head)
        } else {
            None
        }
    }

    fn get_head(&self) -> Option<usize> {
        let head = self.producer.head.load(Relaxed);
        let mut tail = self.producer.tail_cache.get();

        // fast path
        if self.idx(tail) != self.idx(head.wrapping_add(1)) {
            return Some(head);
        };

        // slow path
        tail = self.consumer.tail.load(Acquire);
        self.producer.tail_cache.set(tail); // update cached value

        if self.idx(tail) != self.idx(head.wrapping_add(1)) {
            Some(head)
        } else {
            None
        }
    }

    fn get_tail(&self) -> Option<usize> {
        let head = self.consumer.head_cache.get();
        let tail = self.consumer.tail.load(Relaxed);

        if self.idx(tail) == self.idx(head) {
            let head = self.producer.head.load(Acquire);
            self.consumer.head_cache.set(head); // update cached value
            if self.idx(tail) == self.idx(head) {
                None
            } else {
                Some(tail)
            }
        } else {
            Some(tail)
        }
    }

    fn try_push(&self, value: T) -> Result<(), SendError<T>> {
        if self.closed.load(Relaxed) {
            return Err(SendError::ChannelClosed(value));
        }

        let Some(head) = self.get_head() else {
            return Err(SendError::WouldBlock(value));
        };

        self.write(self.idx(head), value);
        self.producer.head.store(head.wrapping_add(1), Release);
        self.producer.waker.wake();

        Ok(())
    }

    async fn push(&self, value: T) -> Result<(), SendError<T>> {
        let Some(head) = poll_fn(|cx| {
            if self.closed.load(Relaxed) {
                return Poll::Ready(None);
            }
            if let Some(head) = self.get_head() {
                return Poll::Ready(Some(head));
            }

            self.consumer.waker.register(cx.waker());
            if self.closed.load(Relaxed) {
                return Poll::Ready(None);
            }

            let Some(head) = self.get_head() else {
                return Poll::Pending;
            };

            Poll::Ready(Some(head))
        })
        .await
        else {
            return Err(SendError::ChannelClosed(value));
        };

        self.write(self.idx(head), value);

        self.producer.head.store(head.wrapping_add(1), Release);
        self.producer.waker.wake();

        Ok(())
    }

    fn try_pop(&self) -> Result<T, RecvError> {
        let closed = self.closed.load(Acquire);
        let Some(tail) = self.get_tail() else {
            return if closed {
                Err(RecvError::ChannelClosed)
            } else {
                Err(RecvError::WouldBlock)
            };
        };

        let data = self.read(self.idx(tail));
        self.consumer.tail.store(tail.wrapping_add(1), Release);
        self.consumer.waker.wake();

        Ok(data)
    }

    async fn pop(&self) -> Result<T, RecvError> {
        let tail = poll_fn(|cx| {
            if let Some(tail) = self.get_tail() {
                return Poll::Ready(Ok(tail));
            }

            self.producer.waker.register(cx.waker());
            // this acquire is needed to no lose a value
            // should the sender drop after pushing a value
            let closed = self.closed.load(Acquire);

            let Some(tail) = self.get_tail() else {
                return if closed {
                    Poll::Ready(Err(RecvError::ChannelClosed))
                } else {
                    Poll::Pending
                };
            };

            Poll::Ready(Ok(tail))
        })
        .await?;

        let data = self.read(self.idx(tail));
        self.consumer.tail.store(tail.wrapping_add(1), Release);
        self.consumer.waker.wake();

        Ok(data)
    }

    #[inline(always)]
    fn idx(&self, i: usize) -> usize {
        debug_assert!(
            self.cap.is_power_of_two(),
            "fast modulo only works on power of two"
        );
        i & (self.cap - 1)
    }

    #[inline(always)]
    fn write(&self, i: usize, value: T) {
        #[cfg(all(test, feature = "loom"))]
        self.slots[i].set(());
        unsafe {
            self.data.add(i).write(value);
        }
    }

    #[inline(always)]
    fn read(&self, i: usize) -> T {
        #[cfg(all(test, feature = "loom"))]
        self.slots[i].get();
        unsafe { self.data.add(i).read() }
    }
}

unsafe impl<T: Send> Send for SPSCQueue<T> {}
unsafe impl<T: Send> Sync for SPSCQueue<T> {}

impl<T> Drop for SPSCQueue<T> {
    fn drop(&mut self) {
        unsafe {
            let mut i = self.consumer.tail.load(Relaxed);
            let end = self.producer.head.load(Relaxed);

            while i != end {
                drop_in_place(self.data.add(self.idx(i)).as_ptr());
                i = i.wrapping_add(1);
            }

            if std::mem::size_of::<T>() != 0 {
                let layout = std::alloc::Layout::array::<T>(self.cap).unwrap();
                std::alloc::dealloc(self.data.as_ptr().cast(), layout);
            }
        }
    }
}

#[cfg(all(test, not(feature = "loom")))]
mod tests {
    use super::*;
    use futures::FutureExt;
    use std::{
        future::Future,
        sync::Barrier,
        task::{Context, Wake, Waker},
        thread,
    };

    #[derive(Default)]
    struct WakeFlag(AtomicBool);

    impl Wake for WakeFlag {
        fn wake(self: Arc<Self>) {
            self.0.store(true, Relaxed);
        }

        fn wake_by_ref(self: &Arc<Self>) {
            self.0.store(true, Relaxed);
        }
    }

    #[test]
    fn fifo_and_wraparound() {
        let (mut tx, mut rx) = channel::<usize>(4);

        for batch in 0..100 {
            for value in batch * 3..(batch + 1) * 3 {
                assert_eq!(tx.send(value).now_or_never(), Some(Ok(())));
            }
            assert_eq!(tx.send(usize::MAX).now_or_never(), None);

            for value in batch * 3..(batch + 1) * 3 {
                assert_eq!(rx.recv().now_or_never(), Some(Ok(value)));
            }
            assert_eq!(rx.recv().now_or_never(), None);
        }
    }

    #[test]
    fn recv_after_sender_dropped() {
        let (tx, mut rx) = channel::<u32>(2);
        drop(tx);

        assert_eq!(
            rx.recv().now_or_never(),
            Some(Err(RecvError::ChannelClosed))
        );
    }

    #[test]
    fn send_after_receiver_dropped() {
        let (mut tx, rx) = channel::<String>(2);
        drop(rx);

        let value = String::from("unsent");
        let pointer = value.as_ptr();
        let err = tx.send(value).now_or_never().unwrap().unwrap_err();
        assert!(matches!(err, SendError::ChannelClosed(_)));
        let value = err.into_inner();
        assert_eq!(value, "unsent");
        assert_eq!(value.as_ptr(), pointer);
    }

    #[test]
    fn recv_drains_buffer_after_sender_dropped() {
        let (mut tx, mut rx) = channel::<u32>(4);
        for value in 0..3 {
            assert_eq!(tx.send(value).now_or_never(), Some(Ok(())));
        }
        drop(tx);

        for value in 0..3 {
            assert_eq!(rx.recv().now_or_never(), Some(Ok(value)));
        }
        assert_eq!(
            rx.recv().now_or_never(),
            Some(Err(RecvError::ChannelClosed))
        );
    }

    #[test]
    fn pending_recv_wakes_when_data_arrives() {
        let (mut tx, mut rx) = channel::<u32>(2);
        let flag = Arc::new(WakeFlag::default());
        let waker = Waker::from(flag.clone());
        let mut cx = Context::from_waker(&waker);
        let mut recv = std::pin::pin!(rx.recv());

        assert_eq!(recv.as_mut().poll(&mut cx), Poll::Pending);
        assert!(!flag.0.load(Relaxed));
        assert_eq!(tx.send(1).now_or_never(), Some(Ok(())));
        assert!(flag.0.load(Relaxed));
        assert_eq!(recv.as_mut().poll(&mut cx), Poll::Ready(Ok(1)));
    }

    #[test]
    fn pending_send_wakes_when_space_becomes_available() {
        let (mut tx, mut rx) = channel::<u32>(2);
        assert_eq!(tx.send(0).now_or_never(), Some(Ok(())));

        let flag = Arc::new(WakeFlag::default());
        let waker = Waker::from(flag.clone());
        let mut cx = Context::from_waker(&waker);
        let mut send = std::pin::pin!(tx.send(1));

        assert_eq!(send.as_mut().poll(&mut cx), Poll::Pending);
        assert!(!flag.0.load(Relaxed));
        assert_eq!(rx.recv().now_or_never(), Some(Ok(0)));
        assert!(flag.0.load(Relaxed));
        assert_eq!(send.as_mut().poll(&mut cx), Poll::Ready(Ok(())));
        assert_eq!(rx.recv().now_or_never(), Some(Ok(1)));
    }

    #[test]
    fn pending_recv_wakes_when_sender_dropped() {
        let (tx, mut rx) = channel::<u32>(2);
        let flag = Arc::new(WakeFlag::default());
        let waker = Waker::from(flag.clone());
        let mut cx = Context::from_waker(&waker);
        let mut recv = std::pin::pin!(rx.recv());

        assert_eq!(recv.as_mut().poll(&mut cx), Poll::Pending);
        assert!(!flag.0.load(Relaxed));
        drop(tx);
        assert!(flag.0.load(Relaxed));
        assert_eq!(
            recv.as_mut().poll(&mut cx),
            Poll::Ready(Err(RecvError::ChannelClosed))
        );
    }

    #[test]
    fn pending_send_wakes_when_receiver_dropped() {
        let (mut tx, rx) = channel::<u32>(2);
        assert_eq!(tx.send(0).now_or_never(), Some(Ok(())));

        let flag = Arc::new(WakeFlag::default());
        let waker = Waker::from(flag.clone());
        let mut cx = Context::from_waker(&waker);
        let mut send = std::pin::pin!(tx.send(1));

        assert_eq!(send.as_mut().poll(&mut cx), Poll::Pending);
        assert!(!flag.0.load(Relaxed));
        drop(rx);
        assert!(flag.0.load(Relaxed));
        assert_eq!(
            send.as_mut().poll(&mut cx),
            Poll::Ready(Err(SendError::ChannelClosed(1)))
        );
    }

    fn assert_close_race<T: std::fmt::Debug + PartialEq, E: std::fmt::Debug + PartialEq>(
        future: impl Future<Output = Result<T, E>>,
        close_peer: impl FnOnce() + Send,
        expected_error: E,
    ) {
        let flag = Arc::new(WakeFlag::default());
        let waker = Waker::from(flag.clone());
        let mut cx = Context::from_waker(&waker);
        let mut future = std::pin::pin!(future);
        let start = Barrier::new(2);

        let result = thread::scope(|scope| {
            scope.spawn(|| {
                start.wait();
                close_peer();
            });
            start.wait();
            future.as_mut().poll(&mut cx)
        });

        match result {
            Poll::Ready(result) => assert_eq!(result, Err(expected_error)),
            Poll::Pending => {
                assert!(flag.0.load(Relaxed), "close notification was lost");
                assert_eq!(
                    future.as_mut().poll(&mut cx),
                    Poll::Ready(Err(expected_error))
                );
            }
        }
    }

    #[test]
    fn sender_drop_races_with_recv_registration() {
        for _ in 0..100 {
            let (tx, mut rx) = channel::<u32>(2);
            assert_close_race(rx.recv(), move || drop(tx), RecvError::ChannelClosed);
        }
    }

    #[test]
    fn receiver_drop_races_with_send_registration() {
        for _ in 0..100 {
            let (mut tx, rx) = channel::<u32>(2);
            assert_eq!(tx.send(0).now_or_never(), Some(Ok(())));
            assert_close_race(tx.send(1), move || drop(rx), SendError::ChannelClosed(1));
        }
    }

    #[test]
    fn recv_races_with_final_send_and_close() {
        for value in 0..100 {
            let (mut tx, mut rx) = channel::<u32>(2);
            let flag = Arc::new(WakeFlag::default());
            let waker = Waker::from(flag.clone());
            let mut cx = Context::from_waker(&waker);
            let start = Barrier::new(2);

            {
                let mut recv = std::pin::pin!(rx.recv());
                let result = thread::scope(|scope| {
                    let start = &start;
                    scope.spawn(move || {
                        start.wait();
                        assert_eq!(tx.send(value).now_or_never(), Some(Ok(())));
                        drop(tx);
                    });
                    start.wait();
                    recv.as_mut().poll(&mut cx)
                });

                match result {
                    Poll::Ready(result) => assert_eq!(result, Ok(value)),
                    Poll::Pending => {
                        assert!(flag.0.load(Relaxed), "send/close notification was lost");
                        assert_eq!(recv.as_mut().poll(&mut cx), Poll::Ready(Ok(value)));
                    }
                }
            }

            assert_eq!(
                rx.recv().now_or_never(),
                Some(Err(RecvError::ChannelClosed))
            );
        }
    }

    #[test]
    fn try_send_returns_unsent_value() {
        let (mut tx, mut rx) = channel::<String>(2);
        assert_eq!(rx.try_recv(), Err(RecvError::WouldBlock));
        tx.try_send(String::from("first")).unwrap();

        let value = String::from("second");
        let pointer = value.as_ptr();
        let err = tx.try_send(value).unwrap_err();
        assert!(matches!(err, SendError::WouldBlock(_)));
        let value = err.into_inner();
        assert_eq!(value.as_ptr(), pointer);

        drop(rx);
        let err = tx.try_send(value).unwrap_err();
        assert!(matches!(err, SendError::ChannelClosed(_)));
        let value = err.into_inner();
        assert_eq!(value, "second");
        assert_eq!(value.as_ptr(), pointer);
    }

    #[test]
    fn len_test() {
        let (mut tx, mut rx) = channel::<u32>(8);

        for _ in 0..3 {
            tx.send(1).now_or_never();
        }

        assert_eq!(tx.len(), 3);

        _ = rx.recv().now_or_never().unwrap();
        _ = rx.recv().now_or_never().unwrap();
        _ = rx.recv().now_or_never().unwrap();

        for _ in 0..6 {
            tx.send(1).now_or_never();
        }
        assert_eq!(tx.len(), 6);
    }
}

#[cfg(all(test, feature = "loom"))]
mod loom_tests {
    use super::{RecvError, SendError, channel};
    use loom::{future::block_on, model, thread};

    // Adapt Loom's modeled waker to the borrowed register API in atomic-waker.
    pub(super) struct AtomicWaker(loom::future::AtomicWaker);

    impl AtomicWaker {
        pub(super) fn new() -> Self {
            Self(loom::future::AtomicWaker::new())
        }

        pub(super) fn register(&self, waker: &std::task::Waker) {
            self.0.register_by_ref(waker);
        }

        pub(super) fn wake(&self) {
            self.0.wake();
        }
    }

    #[test]
    fn recv_observes_sender_drop() {
        model(|| {
            let (tx, mut rx) = channel::<u32>(2);
            let closer = thread::spawn(move || drop(tx));
            assert_eq!(block_on(rx.recv()), Err(RecvError::ChannelClosed));
            closer.join().unwrap();
        });
    }

    #[test]
    fn full_send_recovers_value_on_receiver_drop() {
        model(|| {
            let (mut tx, rx) = channel(2);
            tx.try_send(1).unwrap();
            let closer = thread::spawn(move || drop(rx));
            assert_eq!(block_on(tx.send(2)), Err(SendError::ChannelClosed(2)));
            closer.join().unwrap();
        });
    }

    #[test]
    fn try_recv_drains_final_send_before_close() {
        model(|| {
            let (mut tx, mut rx) = channel(2);
            let receiver = thread::spawn(move || (rx.try_recv(), rx));
            tx.try_send(42).unwrap();
            drop(tx);
            let (first, mut rx) = receiver.join().unwrap();
            match first {
                Err(RecvError::WouldBlock) => assert_eq!(rx.try_recv(), Ok(42)),
                result => assert_eq!(result, Ok(42)),
            }
            assert_eq!(rx.try_recv(), Err(RecvError::ChannelClosed));
        });
    }

    #[test]
    fn recv_drains_final_send_before_close() {
        model(|| {
            let (mut tx, mut rx) = channel(2);
            let sender = thread::spawn(move || tx.try_send(42).unwrap());
            assert_eq!(block_on(rx.recv()), Ok(42));
            assert_eq!(block_on(rx.recv()), Err(RecvError::ChannelClosed));
            sender.join().unwrap();
        });
    }

    #[test]
    fn cancelled_send_is_replaced_when_space_opens() {
        use futures::FutureExt;

        model(|| {
            let (mut tx, mut rx) = channel(2);
            tx.try_send(1).unwrap();
            assert_eq!(tx.send(2).now_or_never(), None);
            let receiver = thread::spawn(move || {
                assert_eq!(rx.try_recv(), Ok(1));
                rx
            });
            block_on(tx.send(3)).unwrap();
            let mut rx = receiver.join().unwrap();
            assert_eq!(rx.try_recv(), Ok(3));
            assert_eq!(rx.try_recv(), Err(RecvError::WouldBlock));
        });
    }

    #[test]
    fn fifo_across_slot_reuse() {
        // Bound the longer scenario, which alternates between full and empty.
        let mut builder = loom::model::Builder::new();
        builder.preemption_bound = Some(2);
        builder.check(|| {
            let (mut tx, mut rx) = channel(2);
            let sender = thread::spawn(move || {
                block_on(async {
                    for value in 0..3 {
                        tx.send(value).await.unwrap();
                    }
                })
            });
            block_on(async {
                for expected in 0..3 {
                    assert_eq!(rx.recv().await, Ok(expected));
                }
            });
            sender.join().unwrap();
        });
    }
}
