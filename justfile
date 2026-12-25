[env("RUSTFLAGS", "--cfg loom")]
loom-test:
    cargo test --lib
