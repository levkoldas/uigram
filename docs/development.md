# Development

Run from the repository root with [rustup](https://rustup.rs/). The checkout pins the contributor toolchain; the crate supports Rust 1.99. Workspace builds that include plotting may need system font packages (`libfontconfig1-dev` and `fonts-dejavu-core` on Debian or Ubuntu).

```sh
cargo fmt --all --check
cargo check --locked --workspace --all-features --all-targets
cargo clippy --locked --workspace --all-features --all-targets -- -D warnings
cargo doc --locked -p uigram --all-features --no-deps
```

The [counter](../examples-consumer/README.md) is a separate project with its own lockfile. The [feature list](../README.md#cargo-features) is in the root README.

## Contributor tools

`cargo run --locked -p uigram-tools -- --help` lists workload benchmarks, report plotting, and upstream schema checks. See [Build performance](build-performance.md) for measurement guidance.

## Loopback Bot API

Start the simulator and counter using the [counter quickstart](../examples-consumer/README.md#use-the-local-simulator). Don't expose the simulator through a proxy.

```sh
curl --fail-with-body http://127.0.0.1:8081/__sim/updates \
  -H 'Content-Type: application/json' \
  --data '{"update_id":1,"message":{"message_id":1,"date":0,"chat":{"id":42,"type":"private"},"from":{"id":42},"text":"/start","entities":[{"type":"bot_command","offset":0,"length":6}]}}'
curl --fail-with-body http://127.0.0.1:8081/__sim/state
```

Submit one update per request with increasing `update_id` values. Inspect state after the bot processes the update. The simulator resets on restart; start with a fresh counter database so offsets and message IDs align.
