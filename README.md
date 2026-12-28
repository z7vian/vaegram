<div align="center">

<h1>
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="https://raw.githubusercontent.com/rjriajul/vaegram/main/.github/readme/wordmark-white.svg">
    <img src="https://raw.githubusercontent.com/rjriajul/vaegram/main/.github/readme/wordmark-ink.svg" alt="vaegram" width="400">
  </picture>
</h1>

**Build anything on Telegram, in Rust. One library for bots and user accounts.**

[![Crates.io](https://img.shields.io/crates/v/vaegram)](https://crates.io/crates/vaegram)
[![Docs.rs](https://img.shields.io/docsrs/vaegram)](https://docs.rs/vaegram)
[![Rust](https://img.shields.io/badge/rust-1.85%2B-orange)](https://www.rust-lang.org)
[![License](https://img.shields.io/github/license/rjriajul/vaegram)](https://github.com/rjriajul/vaegram/blob/main/LICENSE)

[Documentation](https://docs.rs/vaegram) • [Examples](https://github.com/rjriajul/vaegram/tree/main/examples) • [Changelog](https://github.com/rjriajul/vaegram/blob/main/CHANGELOG.md)

<picture>
  <source media="(max-width: 600px) and (prefers-color-scheme: dark)" srcset="https://raw.githubusercontent.com/rjriajul/vaegram/main/.github/readme/demo-phone-dark.svg">
  <source media="(max-width: 600px)" srcset="https://raw.githubusercontent.com/rjriajul/vaegram/main/.github/readme/demo-phone-light.svg">
  <source media="(prefers-color-scheme: dark)" srcset="https://raw.githubusercontent.com/rjriajul/vaegram/main/.github/readme/demo-dark.svg">
  <img src="https://raw.githubusercontent.com/rjriajul/vaegram/main/.github/readme/demo-light.svg" alt="The /start handler in Rust, and the bot answering Hello from vaegram! in Telegram" width="880">
</picture>

</div>

## Get started

```bash
cargo add vaegram
cargo add tokio --features macros,rt-multi-thread
```

```rust
use vaegram::prelude::*;

#[tokio::main]
async fn main() -> Result<()> {
    let app = Client::builder("my_bot", 12345, "0123456789abcdef0123456789abcdef")
        .bot_token("123456:ABC-DEF")
        .start()
        .await?;

    app.on_message(filters::command("start") & filters::private(), |msg| async move {
        msg.answer("Hello from vaegram!").await?;
        Ok(())
    });

    app.run().await
}
```

Get the `api_id` and `api_hash` from [my.telegram.org](https://my.telegram.org), and the bot token from
[@BotFather](https://t.me/BotFather).

> A bot that ran on the cloud Bot API (`api.telegram.org`) first must call `logOut` there once. Until then Telegram
> keeps sending its updates to the Bot API and an MTProto login receives none.

## What makes it different

### Test the whole bot offline

`Client::recording()` gives you a client that never connects. Feed it a message, then check what your bot sent.

<picture>
  <source media="(max-width: 600px) and (prefers-color-scheme: dark)" srcset="https://raw.githubusercontent.com/rjriajul/vaegram/main/.github/readme/test-phone-dark.svg">
  <source media="(max-width: 600px)" srcset="https://raw.githubusercontent.com/rjriajul/vaegram/main/.github/readme/test-phone-light.svg">
  <source media="(prefers-color-scheme: dark)" srcset="https://raw.githubusercontent.com/rjriajul/vaegram/main/.github/readme/test-dark.svg">
  <img src="https://raw.githubusercontent.com/rjriajul/vaegram/main/.github/readme/test-light.svg" alt="A test feeds /start to the bot and checks that it answered Welcome!, with no token and no network" width="880">
</picture>

The whole test: [examples/test_kit.rs](https://github.com/rjriajul/vaegram/blob/main/examples/test_kit.rs).

### Record a real chat, replay it in every test

Record the bot once against Telegram. After that, the same handlers run against the file, with no token and no
network. A recording holds the chats and messages it saw, so treat it like the data itself.

<picture>
  <source media="(max-width: 600px) and (prefers-color-scheme: dark)" srcset="https://raw.githubusercontent.com/rjriajul/vaegram/main/.github/readme/replay-phone-dark.svg">
  <source media="(max-width: 600px)" srcset="https://raw.githubusercontent.com/rjriajul/vaegram/main/.github/readme/replay-phone-light.svg">
  <source media="(prefers-color-scheme: dark)" srcset="https://raw.githubusercontent.com/rjriajul/vaegram/main/.github/readme/replay-dark.svg">
  <img src="https://raw.githubusercontent.com/rjriajul/vaegram/main/.github/readme/replay-light.svg" alt="A bot is recorded once against Telegram, and the recording is replayed offline in later tests" width="880">
</picture>

The whole loop: [examples/replay_test.rs](https://github.com/rjriajul/vaegram/blob/main/examples/replay_test.rs).

### Write a conversation as one function

`wait_for` returns the user's next message, so a signup reads from top to bottom. A form turns the answer into a number
or one of your choices, and can ask again when it doesn't fit.

<picture>
  <source media="(max-width: 600px) and (prefers-color-scheme: dark)" srcset="https://raw.githubusercontent.com/rjriajul/vaegram/main/.github/readme/conversation-phone-dark.svg">
  <source media="(max-width: 600px)" srcset="https://raw.githubusercontent.com/rjriajul/vaegram/main/.github/readme/conversation-phone-light.svg">
  <source media="(prefers-color-scheme: dark)" srcset="https://raw.githubusercontent.com/rjriajul/vaegram/main/.github/readme/conversation-dark.svg">
  <img src="https://raw.githubusercontent.com/rjriajul/vaegram/main/.github/readme/conversation-light.svg" alt="A signup written as one function: the bot asks for a name and an age and waits for each answer" width="880">
</picture>

With buttons, a time limit and `/cancel`: [examples/conversation.rs](https://github.com/rjriajul/vaegram/blob/main/examples/conversation.rs).

### Wait and retry automatically

When Telegram answers FLOOD_WAIT, vaegram waits that long and sends the request again. By default it does this for
waits of up to a minute, five times per request. A longer wait comes back to you as an error.

<picture>
  <source media="(max-width: 600px) and (prefers-color-scheme: dark)" srcset="https://raw.githubusercontent.com/rjriajul/vaegram/main/.github/readme/wait-phone-dark.svg">
  <source media="(max-width: 600px)" srcset="https://raw.githubusercontent.com/rjriajul/vaegram/main/.github/readme/wait-phone-light.svg">
  <source media="(prefers-color-scheme: dark)" srcset="https://raw.githubusercontent.com/rjriajul/vaegram/main/.github/readme/wait-dark.svg">
  <img src="https://raw.githubusercontent.com/rjriajul/vaegram/main/.github/readme/wait-light.svg" alt="Telegram answers FLOOD_WAIT, vaegram waits 5 seconds and sends the message again" width="880">
</picture>

### See which button is wrong

A keyboard is checked before it is sent, and the error names the row and the button.

<picture>
  <source media="(max-width: 600px) and (prefers-color-scheme: dark)" srcset="https://raw.githubusercontent.com/rjriajul/vaegram/main/.github/readme/keyboard-phone-dark.svg">
  <source media="(max-width: 600px)" srcset="https://raw.githubusercontent.com/rjriajul/vaegram/main/.github/readme/keyboard-phone-light.svg">
  <source media="(prefers-color-scheme: dark)" srcset="https://raw.githubusercontent.com/rjriajul/vaegram/main/.github/readme/keyboard-dark.svg">
  <img src="https://raw.githubusercontent.com/rjriajul/vaegram/main/.github/readme/keyboard-light.svg" alt="A button with too much data is refused before sending, and the error names its row and its text" width="880">
</picture>

## Also included

- **Bots and user accounts.** Log in with a bot token, a phone code, a 2FA password or a QR code.
- **Telegram's own protocol.** vaegram uses [MTProto](https://core.telegram.org/mtproto), the protocol of the
  official apps. The transport, encryption and session are written from scratch in Rust, with crypto from
  [WarpCrypto](https://github.com/rjriajul/WarpCrypto).
- **All of layer 234.** Friendly methods for chats, media, stories, payments, gifts and business accounts, and `invoke`
  for any raw function.
- **Filters.** Combine them with `&`, `|` and `!`.
- **Large files.** Uploads and downloads continue after a dead connection, a server error or a FLOOD_WAIT. One bot
  measured about 20 MB/s each way.
- **Restarts.** The session file keeps the login and the update state, so a restart picks up the updates it missed.
- **HTML widgets.** Bots send them and answer their queries; user accounts read them.
- **JSON.** With the `serde` feature, the types you receive can be logged or stored as JSON.

## More examples

<details>
<summary><b>Buttons and callback queries</b></summary>

```rust
app.on_message(filters::command("menu"), |msg| async move {
    let keyboard = InlineKeyboardMarkup::default().callback("Yes", "yes").callback("No", "no");
    msg.answer("Pick one").reply_markup(keyboard).await?;
    Ok(())
});

app.on_callback_query(filters::all(), |query| async move {
    query.answer().text(format!("You pressed {}", query.data)).await?;
    Ok(())
});
```

The whole bot: [examples/demo_bot.rs](https://github.com/rjriajul/vaegram/blob/main/examples/demo_bot.rs).

</details>

<details>
<summary><b>Log in as a user</b></summary>

Leave out `.bot_token(..)` and `start()` asks for the phone number, the login code and the 2FA password:

```rust
let app = Client::builder("my_account", api_id, api_hash).start().await?;
let me = app.get_me().await?;
println!("Logged in as {}", me.first_name);
app.send_message("me", "Hello from vaegram").await?;
```

</details>

<details>
<summary><b>Raw API calls and Telegram errors</b></summary>

```rust
use vaegram::raw::functions;

let config = app.invoke(&functions::help::GetConfig {}).await?;

match app.send_message(chat_id, "hi").await {
    Err(e) if e.is("CHAT_WRITE_FORBIDDEN") => println!("no rights to write there"),
    Err(e) if e.flood_wait().is_some() => println!("rate limited"),
    other => { other?; }
}
```

Chat ids follow the Bot API: users are positive, groups negative, and channels start with `-100`. A method that takes
a chat also accepts `"me"`, `"@username"`, a `t.me` link, or a `&Chat`, `&User` or `&Message`.

</details>

<details>
<summary><b>The HTTP Bot API and webhooks (experimental)</b></summary>

With the `bot-api` feature a bot talks to Telegram over the HTTP Bot API instead of MTProto. It may change in any
0.4.x release. Swap `.bot_token(..)` for `.bot_api(..)`; methods, types, filters and handlers stay the same:

```rust
let app = Client::builder("my_bot", api_id, api_hash).bot_api(token).start().await?;
```

`app.run()` then polls for updates. For a webhook, turn on `webhook-server` and put it behind a reverse proxy that
terminates TLS:

```rust
let webhook = app.webhook(std::env::var("WEBHOOK_SECRET")?)?;
webhook.register("https://bot.example.com/telegram").await?;
webhook.serve("127.0.0.1:8080").await?; // runs the handlers until `app.stop()`
```

Telegram allows one of the two at a time: `run` ends with a 409 error while a webhook is set, and
`app.delete_webhook()` switches back. The server takes at most 256 connections at once, so keep it reachable only from
the proxy. With an HTTP server of your own, pass each request to `webhook.handle(&body, &headers)`, answer with the
status it returns, and run the handlers with `webhook.run()`. `app.get_webhook_info()` shows the last delivery error.

The whole program: [examples/webhook.rs](https://github.com/rjriajul/vaegram/blob/main/examples/webhook.rs).

</details>

## Sessions

The first run logs in and writes `my_bot.session`, and later runs reuse it. One client at a time can open a session
file. `.in_memory()` keeps nothing on disk, and `export_session_string()` puts the login in one line for an environment
variable. SQLite, redb, PostgreSQL, Redis, MongoDB, S3 and Vault storage come behind cargo features, and
`.storage_engine(..)` takes your own.

> A session file or string is the login itself. Anyone who has it is logged in as that account, so never commit or
> share it.

## Requirements

Rust 1.85 or newer. The `vae` crate is the same library under a shorter name: `cargo add vae`, then `use vae::Client;`.

## Development

```bash
cargo test --workspace                                         # offline tests
cargo test --features unstable-raw --test live -- --ignored    # live tests against Telegram
cargo bench --bench tl                                         # benchmarks
```

## License

[Apache-2.0](https://github.com/rjriajul/vaegram/blob/main/LICENSE). Every copy and fork must keep the
[NOTICE](https://github.com/rjriajul/vaegram/blob/main/NOTICE) file crediting vaegram and Riajul, and may not use the
vaegram or vae name to promote itself.
