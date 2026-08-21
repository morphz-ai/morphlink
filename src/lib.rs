//! MorphLink library crate.
//!
//! The `morphlink` binary is a thin CLI shell over [`sdk`]. Desktop or
//! third-party applications should depend on this library and go through the
//! SDK surface instead of shelling out to the CLI.

pub mod acp_bridge;
pub mod backend;
pub mod channels;
pub mod hotload;
pub mod morphz_bridge;
pub mod paths;
pub mod sdk;
