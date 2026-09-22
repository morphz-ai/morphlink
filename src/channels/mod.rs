//! Channel adapters. Each messaging platform lives in its own submodule and
//! exposes thin async entry points used by the CLI dispatcher in `main.rs`.
//!
//! Currently implemented: `dingtalk`, `discord`, `feishu`, `wechat`, `wecom`,
//! `telegram`. Static lifecycle and capability metadata, including honest
//! planned entries, lives in [`registry`]. See
//! `docs/multi-channel-architecture.md`.

pub mod dingtalk;
pub mod discord;
pub mod feishu;
pub mod registry;
pub mod telegram;
pub mod wechat;
pub mod wecom;
