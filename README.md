# SPSC channel for async Rust

A simple single-producer single-consumer channel for async Rust!

It works pretty much the same way as `tokio::mpsc`, just optimized for SPSC
using a lock-free design.

## Benchmark

<img src="./benchmarks.jpg" alt="Benchmark results" width="100%">
