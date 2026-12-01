//! Build stateful Telegram bots with a declarative message model and recoverable rendering.
//!
//! Start with [`model::Screen`] and [`engine::Engine`] for rendering. Use
//! [`inbox::Inbox`] and [`runtime::Runtime`] to process durable input. The
//! `telegram` and `bot-api` features enable the respective transport adapters.
//! See the [project guides](https://github.com/levkoldas/uigram/tree/main/docs)
//! for setup and deployment.

pub mod administration;
pub mod adoption;
pub mod album;
pub mod asset;
#[cfg(feature = "assets")]
pub mod assets;
pub mod boost;
#[cfg(feature = "bot-api")]
pub mod bot_api;
pub mod broadcast;
pub mod business;
pub mod callback_query;
pub mod callback_reply;
pub mod checklist;
mod codec;
pub mod command_menu;
pub mod deletion;
pub mod diagnostics;
pub mod draft;
pub mod effect;
pub mod engine;
pub mod ephemeral;
pub mod event;
pub mod form;
pub mod forum;
pub mod forwarding;
pub mod game;
pub mod gift;
pub mod guest;
pub mod inbox;
pub mod inline;
pub mod invoice;
pub mod keyboard;
pub mod lifecycle;
#[cfg(any(
    feature = "assets",
    feature = "bot-api",
    feature = "redb",
    feature = "telegram"
))]
mod local_file;
#[cfg(feature = "localization")]
pub mod localization;
pub mod location;
pub mod managed;
pub mod media_options;
pub mod mini_app;
pub mod model;
pub mod operation;
pub mod pagination;
pub mod paid_media;
pub mod paid_message;
pub mod payment;
pub mod plan;
pub mod poll;
pub mod prelude;
pub mod preview;
pub mod profile;
pub mod quota;
pub mod rate;
pub mod reaction;
pub mod receipt;
pub mod received_media;
pub mod rendering;
pub mod reply;
pub mod rich;
pub mod routing;
pub mod runtime;
pub mod scheduler;
#[cfg(feature = "security")]
pub mod security;
pub mod simulation;
pub mod stars;
pub mod sticker;
pub mod store;
pub mod story;
pub mod streaming;
pub mod suggested_post;
#[cfg(feature = "telegram")]
pub mod telegram;
pub mod text;
mod time;
pub mod transfer;
pub mod transport;
#[cfg(feature = "assets")]
pub mod upload_cache;
pub mod verification;
pub mod wallet;
pub mod widget;
pub mod workflow;
