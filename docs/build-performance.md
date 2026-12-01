# Build performance

Use `cargo check` when you don't need a binary. Enable only the [features](../README.md#cargo-features) you use. Reuse Cargo's target directory for incremental work; use separate target directories when comparing cold builds.

```sh
cargo check --locked -p uigram --no-default-features
cargo build --locked --timings -p uigram --example preview
cargo tree --locked -p uigram --no-default-features --features bot-api,redb -e features
```

Use the [timings report](https://doc.rust-lang.org/cargo/reference/timings.html) to find the build's critical path. The dev profile keeps line tables; use `CARGO_PROFILE_DEV_DEBUG=2` when you need local variables in a debugger.

## Deployment builds

The repository and counter use ThinLTO for release builds. Cargo reads profiles from the final application's workspace root, so depending on Uigram does not inherit that setting.

Compare build time, binary size, and runtime separately. Hold the toolchain, features, and workload constant; change one setting at a time. Offline benchmarks help isolate CPU and allocation costs, but use the intended transport and store to measure deployment throughput and tail latency.
