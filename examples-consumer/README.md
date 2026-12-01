# Counter bot

This standalone Cargo project shows how to wire the HTTP Bot API adapter, persistent redb storage, and a Uigram `Runtime`. Send `/start` in a private chat to open the counter. Its inline button edits the existing message and the count survives restart. The handler checks that a callback refers to the active message before changing state.

## Use a bot on Telegram

From the repository root, provide a `TELEGRAM_BOT_TOKEN` from [BotFather](https://core.telegram.org/bots/features#botfather) through your environment and run:

```sh
cargo run --locked --manifest-path examples-consumer/Cargo.toml -- --db counter.redb
```

Use an account reserved for development. This example long-polls for updates: stop other pollers and disconnect any existing webhook first. Keep the token and `counter.redb` private.

For deployment, build with `--release`. This standalone manifest enables ThinLTO for release builds; see the [build performance guide](../docs/build-performance.md#deployment-builds) for tuning on your own workload.

## Use the local simulator

In one terminal, start the loopback service:

```sh
cargo run --locked -p uigram-bot-api-sim -- --listen 127.0.0.1:8081
```

In another terminal, start the counter with a separate database:

```sh
cargo run --locked --manifest-path examples-consumer/Cargo.toml -- --db counter-local.redb --sim-addr 127.0.0.1:8081
```

The simulator uses a fixed demo identity and never contacts Telegram. See its [control endpoints](../docs/development.md#loopback-bot-api) to submit local updates. Use Ctrl+C to stop polling and let the runtime drain admitted work before exit.
