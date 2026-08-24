//! Cross-platform tool packs for Kaynine hosts (SPEC §3.5, §8.2, §14.5):
//! sandboxed file read/write with atomic replace, and a subprocess tool with
//! timeout + cancellation propagation.

pub mod files;
pub mod process;
