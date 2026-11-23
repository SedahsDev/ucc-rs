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

// Auto-generated FFI bindings from ucc.h — kept private so no bindgen type
// can leak into the public API (issues #22/#23).
mod bindings;

// Re-export status types at crate root for ergonomic access
pub use status::{check_status, UccError, UccStatus};

// Re-export the native team wrappers added for issue #23 at the crate root,
// so callers can name them without module paths or any `bindings::` type.
pub use team::{UccOobColl, UccPostOrdering, UccTeamAttrs};

// Core modules
pub mod collective;
pub mod context;
pub mod event_engine;
pub mod lib_init;
pub mod memory;
pub mod status;
pub mod team;

#[cfg(test)]
mod tests {
    //! Regression guard for issue #23: the native wrappers introduced to
    //! replace bindgen types must be reachable at the crate root, so external
    //! consumers never need a module path or a `bindings::` type.

    #[test]
    fn root_reexports_native_wrappers() {
        use crate::{UccOobColl, UccPostOrdering, UccTeamAttrs};

        // Value-level check on the enum replacing ucc_post_ordering_t.
        let ordered = UccPostOrdering::Ordered;
        assert_eq!(UccPostOrdering::from(ordered as u32), ordered);

        // Type-level presence: these paths must resolve from the crate root.
        let _: fn(UccPostOrdering) -> UccPostOrdering = |v| v;
        let _: fn(UccOobColl) -> UccOobColl = |v| v;
        let _: fn(UccTeamAttrs) -> UccTeamAttrs = |v| v;
    }
}
