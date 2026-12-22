use async_spsc::spsc;
use criterion::{BenchmarkId, Criterion, Throughput, criterion_group, criterion_main};
use futures::{executor::block_on, join};
use std::{
    future::Future,
    hint::black_box,
    sync::Barrier,
    thread,
    time::{Duration, Instant},
};
use tokio::sync::mpsc;

const MESSAGES_PER_ITERATION: u64 = 16_384;

fn time_transfer(
    producer: impl Future<Output = ()> + Send,
    consumer: impl Future<Output = ()> + Send,
    cross_thread: bool,
) -> Duration {
    if cross_thread {
        let start = Barrier::new(3);
        thread::scope(|scope| {
            let producer = scope.spawn(|| {
                start.wait();
                block_on(producer);
            });
            let consumer = scope.spawn(|| {
                start.wait();
                block_on(consumer);
            });

            let now = Instant::now();
            start.wait();
            producer.join().unwrap();
            consumer.join().unwrap();
            now.elapsed()
        })
    } else {
        let now = Instant::now();
        block_on(async {
            join!(producer, consumer);
        });
        now.elapsed()
    }
}

fn channels(c: &mut Criterion) {
    for (name, cross_thread) in [("single_thread", false), ("cross_thread", true)] {
        let mut group = c.benchmark_group(name);
        group.throughput(Throughput::Elements(MESSAGES_PER_ITERATION));

        for capacity in [1, 63, 1023] {
            group.bench_with_input(
                BenchmarkId::new("spsc", capacity),
                &capacity,
                |b, &capacity| {
                    b.iter_custom(|iterations| {
                        // The SPSC ring reserves one slot to distinguish full from empty.
                        let (mut tx, mut rx) = spsc::channel::<u64>(capacity + 1);
                        let messages = iterations * MESSAGES_PER_ITERATION;

                        time_transfer(
                            async move {
                                for value in 0..messages {
                                    tx.send(value).await.unwrap();
                                }
                            },
                            async move {
                                for _ in 0..messages {
                                    black_box(rx.recv().await.unwrap());
                                }
                            },
                            cross_thread,
                        )
                    });
                },
            );

            group.bench_with_input(
                BenchmarkId::new("tokio_mpsc", capacity),
                &capacity,
                |b, &capacity| {
                    b.iter_custom(|iterations| {
                        let (tx, mut rx) = mpsc::channel::<u64>(capacity);
                        let messages = iterations * MESSAGES_PER_ITERATION;

                        time_transfer(
                            async move {
                                for value in 0..messages {
                                    tx.send(value).await.unwrap();
                                }
                            },
                            async move {
                                for _ in 0..messages {
                                    black_box(rx.recv().await.unwrap());
                                }
                            },
                            cross_thread,
                        )
                    });
                },
            );
        }

        group.finish();
    }
}

criterion_group!(benches, channels);
criterion_main!(benches);
