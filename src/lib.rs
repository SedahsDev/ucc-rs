//! ucc-rs — Safe Rust bindings for the Unified Collective Communication (UCC) library.
//!
//! This crate provides idiomatic Rust wrappers around the UCC C API with:
//! * RAII resource management (auto-cleanup on drop)
//! * Type-safe enums for status codes, collectives, and datatypes
//! * Builder patterns for collective operations
//!
//! # Quick Start
//!
//! ```no_run
//! use ucc::lib_init::UccLib;
//!
//! let lib = UccLib::init().unwrap();
//! // lib is automatically finalized when dropped
//! ```
//!
//! # Module Overview
//!
//! * [`lib_init`] — Initialize and finalize the UCC library (`UccLib`).
//! * [`context`] — Create and manage communication contexts (`UccContext`).
//! * [`team`] — Create and manage teams of processes (`UccTeam`).
//! * [`collective`] — Run collective operations (barrier, bcast, allreduce, etc.).
//! * [`memory`] — Map host memory for use in collectives (`UccMemHandle`).
//! * [`event_engine`] — Event-driven execution engine for triggered collectives.
//! * [`status`] — Status codes and error handling (`UccError`, `UccStatus`).

// Auto-generated FFI bindings from ucc.h (#26, #33): build.rs ALWAYS writes
// the compile input to `$OUT_DIR/bindings.rs` — either a copy of the
// committed `src/bindings.rs` baseline (default) or fresh bindgen output
// (`UCC_GENERATE_BINDINGS=1`) — and the module below compiles ONLY that
// OUT_DIR copy. `src/bindings.rs` itself is never a direct compile input.
//
// Bindings stay crate-private per the #54 downstream migration: downstream
// crates access FFI types through the safe wrappers re-exported by the
// modules below.
//
// The `allow`s mirror the inner attributes bindgen writes at the top of its
// output (build.rs strips them from the OUT_DIR copy because `include!`
// cannot carry inner attributes).
#[allow(non_upper_case_globals)]
#[allow(non_camel_case_types)]
#[allow(non_snake_case)]
#[allow(dead_code)]
#[allow(clippy::all)]
#[allow(unused_unsafe)]
#[allow(unnecessary_transmutes)]
mod bindings {
    include!(concat!(env!("OUT_DIR"), "/bindings.rs"));
}

// Re-export status types at crate root for ergonomic access
pub use status::{check_status, UccError, UccStatus};

// For programs that call UCC from several threads.
pub use typestate::{UccCollectiveMulti, UccContextMulti, UccLibMulti, UccTeamMulti};

/// UCC version the committed `src/bindings.rs` was generated from (#33).
///
/// Single source of truth is the `BINDINGS_UCC_VERSION` sentinel in `build.rs`,
/// which injects this value via `cargo:rustc-env` at compile time. Build-time
/// and unit-test checks assert it matches the `UCC_VERSION_STRING` embedded in
/// the committed bindings.
pub const BINDINGS_UCC_VERSION: &str = env!("UCC_BINDINGS_VERSION");

// Core modules
pub mod collective;
pub mod context;
pub mod event_engine;
pub mod lib_init;
pub mod memory;
mod oob;
pub mod status;
pub mod team;
pub mod typestate;

#[cfg(test)]
mod multi_rank_tests;

#[cfg(test)]
mod bindings_version_tests {
    use super::{bindings::UCC_VERSION_STRING, BINDINGS_UCC_VERSION};

    /// The version sentinel must match the `UCC_VERSION_STRING` embedded in
    /// the committed bindings (#33). If this fails, either the bindings were
    /// regenerated without updating the sentinel in `build.rs`, or the
    /// sentinel was edited by hand — update whichever is stale.
    #[test]
    fn sentinel_matches_committed_bindings() {
        let committed = UCC_VERSION_STRING
            .strip_suffix(b"\0".as_slice())
            .unwrap_or(UCC_VERSION_STRING.as_ref());
        let committed = std::str::from_utf8(committed).expect("UCC_VERSION_STRING is ASCII");
        assert_eq!(
            committed, BINDINGS_UCC_VERSION,
            "version sentinel {BINDINGS_UCC_VERSION} does not match committed bindings ({committed})"
        );
    }

    /// The committed bindings baseline is UCC 1.9.0; the sentinel must name it.
    #[test]
    fn sentinel_names_1_9_0_baseline() {
        assert_eq!(BINDINGS_UCC_VERSION, "1.9.0");
    }
}
