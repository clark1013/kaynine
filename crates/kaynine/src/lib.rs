//! Kaynine is a host-agnostic, single-agent framework for Rust applications.
//!
//! This facade crate re-exports every Kaynine crate so hosts depend on a
//! single package. See the README for a complete integration example.
//!
//! - [`core`] — agent loop, messages, events, policies, provider traits
//! - [`providers`] — OpenAI Responses, Anthropic Messages, OpenAI-compatible
//! - [`store`] — SQLite-backed session persistence
//! - [`tools`] — sandboxed file and subprocess tool packs
//! - [`runtime`] — actors, durable runs, approval flows, policy chains

pub use kaynine_core as core;
pub use kaynine_providers as providers;
pub use kaynine_runtime as runtime;
pub use kaynine_store as store;
pub use kaynine_tools as tools;
