//! Channel adapters. Each messaging platform lives in its own submodule and
//! exposes thin async entry points used by the CLI dispatcher in `main.rs`.
//!
//! Currently implemented: `dingtalk`, `discord`, `feishu`, `wechat`, `wecom`,
//! `telegram`. See `docs/multi-channel-architecture.md`.

pub mod dingtalk;
pub mod discord;
pub mod feishu;
pub mod telegram;
pub mod wechat;
pub mod wecom;
