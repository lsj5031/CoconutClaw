//! The one cloud piece: Telegram in, machine out.
pub mod commands;
pub mod protocol;
pub mod registry;

#[cfg(target_arch = "wasm32")]
mod worker_app;

#[cfg(target_arch = "wasm32")]
pub use worker_app::*;
