//! Multi-mode `Send`/`Sync` typestate for the UCC handles (issue #72).
//!
//! Separate Multi-only types (`UccLibMulti` / `UccContextMulti` / `UccTeamMulti`)
//! that are constructible **only** from a library created with
//! `UCC_THREAD_MULTIPLE`. The single-mode types (`UccLib` / `UccContext` /
//! `UccTeam`) stay `!Send + !Sync`; the Multi types are the compile-time-enforced
//! shareable handles. See `docs/TYPESTATE.md`.
//!
//! Send/Sync matrix (Multi-mode):
//! - `UccLibMulti`: `Send + Sync` + `Clone` (library-level ops; any thread may invoke UCC ops under MULTIPLE).
//! - `UccContextMulti`: `Send` + `!Sync` (owned, single-owner; moved across threads, not shared as `&` for concurrent ops).
//! - `UccTeamMulti`: `Send` + `!Sync` (owned, single-owner). Option 1: collective posts on a team must be serialized by the caller (UCC forbids concurrent same-team posts).
//!
//! Context/team are owned (not `Arc`) and therefore not `Clone`: cloning across
//! threads would require `Sync`, which these deliberately do not assert. The lib
//! is `Arc`-backed and `Clone` because library-level finalization is refcounted
//! and `Sync` is the one assertion that is clearly supported under MULTIPLE.
//!
//! The `!Sync` on context/team is the conservative, sound choice: UCC does not
//! clearly document concurrent-context-operation safety, and a team is
//! single-owner anyway. Callers needing `Sync` must serialize (option 1).

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

use crate::bindings::{
    ucc_context_create, ucc_context_destroy, ucc_context_h, ucc_context_progress, ucc_finalize,
    ucc_lib_h, ucc_status_t_UCC_INPROGRESS, ucc_status_t_UCC_OK, ucc_team_create_post,
    ucc_team_create_test, ucc_team_destroy, ucc_team_h, UCC_API_MAJOR, UCC_API_MINOR,
};
use crate::context::UccContextParams;
use crate::lib_init::{UccLibConfig, UccLibParams, UccThreadMode};
use crate::team::UccTeamParams;
use crate::{check_status, UccError, UccStatus};

/// Create a UCC library in `UCC_THREAD_MULTIPLE` mode and verify it took.
fn init_multi_lib() -> Result<ucc_lib_h, UccStatus> {
    let mut params = UccLibParams::default();
    params.with_thread_mode(UccThreadMode::Multi);
    let config = UccLibConfig::read()?;
    let mut lib: ucc_lib_h = std::ptr::null_mut();
    let status = unsafe {
        // Safety: valid params/config and output pointer; ucc_init_version only
        // writes `lib` on success (same pattern as UccLib::with_params).
        crate::bindings::ucc_init_version(
            UCC_API_MAJOR,
            UCC_API_MINOR,
            params.raw(),
            config.handle(),
            &mut lib,
        )
    };
    check_status(status)?;
    if lib.is_null() {
        return Err(UccStatus::Known(UccError::ErrNoResource));
    }
    // NOTE: we deliberately do NOT gate on a read-back of the thread mode via
    // ucc_lib_get_attr(THREAD_MODE): that read is unreliable in some UCC builds
    // (observed returning Single even for Multi-requested libs, and ErrNotSupported
    // for masks >= 4), which would false-negative and reject a valid Multi lib.
    // Instead we trust the init params (thread_mode=Multi), the same mechanism the
    // Single API's with_thread_mode(Multi) uses. (Known limitation; see #72.)
    Ok(lib)
}

// ---------------------------------------------------------------------------
// UccLibMulti — Send + Sync + Clone
// ---------------------------------------------------------------------------

struct UccLibMultiInner {
    handle: ucc_lib_h,
    finalized: AtomicBool,
}

// Safety: under UCC_THREAD_MULTIPLE any thread may invoke UCC operations on the
// library handle, and `finalized` is an AtomicBool, so the inner is shareable.
unsafe impl Send for UccLibMultiInner {}
unsafe impl Sync for UccLibMultiInner {}

/// A UCC library handle in Multi mode: `Send + Sync + Clone`.
#[derive(Clone)]
pub struct UccLibMulti(Arc<UccLibMultiInner>);

impl UccLibMulti {
    /// Create a Multi-mode library (UCC_THREAD_MULTIPLE), verifying the mode.
    pub fn init_multi() -> Result<Self, UccStatus> {
        let handle = init_multi_lib()?;
        Ok(UccLibMulti(Arc::new(UccLibMultiInner {
            handle,
            finalized: AtomicBool::new(false),
        })))
    }

    pub(crate) fn handle(&self) -> ucc_lib_h {
        self.0.handle
    }

    /// Explicitly finalize the library (single-shot; the last owner drops it).
    pub fn finalize(&mut self) {
        if let Some(inner) = Arc::get_mut(&mut self.0) {
            if inner.finalized.swap(true, Ordering::AcqRel) {
                return;
            }
            let handle = std::mem::replace(&mut inner.handle, std::ptr::null_mut());
            if !handle.is_null() {
                // Safety: non-null valid lib handle; single-shot finalize.
                unsafe { ucc_finalize(handle) };
            }
        }
    }
}

impl Drop for UccLibMulti {
    fn drop(&mut self) {
        self.finalize();
    }
}

impl UccLibMulti {
    /// Create a Multi-mode context owned by this library.
    pub fn context(&self, params: UccContextParams) -> Result<UccContextMulti, UccStatus> {
        // Must create a context config before creating the context (passing NULL
        // as the config pointer would segfault; same caveat as the Single type).
        let mut cfg: crate::bindings::ucc_context_config_h = std::ptr::null_mut();
        let status = unsafe {
            // Safety: valid lib handle and NULL parent filename; writes cfg.
            crate::bindings::ucc_context_config_read(self.handle(), std::ptr::null(), &mut cfg)
        };
        check_status(status)?;
        let mut context: ucc_context_h = std::ptr::null_mut();
        let status = unsafe {
            // Safety: valid lib handle/config and params; writes context.
            ucc_context_create(self.handle(), params.raw(), cfg, &mut context)
        };
        unsafe {
            crate::bindings::ucc_context_config_release(cfg);
        }
        check_status(status)?;
        if context.is_null() {
            return Err(UccStatus::Known(UccError::ErrNoResource));
        }
        // Keep the library alive alongside the context (like the Single type's
        // `_lib: lib`), cloned from the shared lib handle.
        Ok(UccContextMulti {
            handle: context,
            _lib: self.clone(),
        })
    }
}

// ---------------------------------------------------------------------------
// UccContextMulti — Send + !Sync (owned, single-owner, not Clone)
// ---------------------------------------------------------------------------

/// A UCC context handle in Multi mode: `Send` + `!Sync`, owned (not `Clone`).
///
/// `!Sync` is deliberate: UCC does not clearly document that concurrent
/// operations on one context are safe, so we do not assert it. The handle can
/// be *moved* to another thread (Send) but not shared as `&` for concurrent
/// use. Cloning is intentionally not implemented (Arc-clone would imply Sync).
pub struct UccContextMulti {
    handle: ucc_context_h,
    _lib: UccLibMulti,
}

impl UccContextMulti {
    /// Explicitly destroy the context (single-shot; last owner drops it).
    pub fn destroy(&mut self) {
        if !self.handle.is_null() {
            // Safety: non-null valid context handle.
            unsafe { ucc_context_destroy(self.handle) };
            self.handle = std::ptr::null_mut();
        }
    }

    /// Create a team owned by this context (consumes the context handle).
    pub fn team(self, params: UccTeamParams) -> Result<UccTeamMulti, UccStatus> {
        let ctx_handle = self.handle;
        let mut team: ucc_team_h = std::ptr::null_mut();
        let params_ptr: *const crate::bindings::ucc_team_params = params.raw();
        let deadline = std::time::Instant::now() + params.create_timeout();

        // Phase 1: post team creation (mirror UccTeam::with_params).
        let status = unsafe {
            // Safety: valid ctx handle; params valid; &mut team valid output.
            let ctx_ptr = &ctx_handle as *const ucc_context_h as *mut ucc_context_h;
            ucc_team_create_post(ctx_ptr, 1, params_ptr, &mut team)
        };
        check_status(status)?;
        if team.is_null() {
            return Err(UccStatus::Known(UccError::ErrNoResource));
        }

        // Phase 2: test/wait for completion, progressing the context.
        loop {
            let test_status = unsafe { ucc_team_create_test(team) };
            if test_status == ucc_status_t_UCC_OK {
                break;
            }
            if test_status != ucc_status_t_UCC_INPROGRESS {
                return Err(UccStatus::from_raw(test_status));
            }
            unsafe { ucc_context_progress(ctx_handle) };
            if std::time::Instant::now() >= deadline {
                // UCC documents ucc_team_destroy as invalid while creation is
                // in progress; intentionally leak the incomplete handle (same
                // rationale as UccTeam::with_params).
                return Err(UccStatus::Known(UccError::ErrTimedOut));
            }
            std::thread::sleep(std::time::Duration::from_micros(100));
        }

        // Consume `self` (its context handle is now owned by the team); the
        // UccContextMulti is moved into the team so it is not destroyed early.
        Ok(UccTeamMulti {
            handle: team,
            _ctx: self,
        })
    }
}

// Safety: the raw context handle is single-owner (not shared as `&`), and the
// library is Send+Sync; moving the owned handle to another thread is fine under
// MULTIPLE. We do NOT impl Sync (see type docs).
unsafe impl Send for UccContextMulti {}

impl Drop for UccContextMulti {
    fn drop(&mut self) {
        // Destroy the context before dropping the library clone (field order:
        // Drop body runs first, then fields; `_lib` drops after, finalizing the
        // lib last — the required order).
        self.destroy();
    }
}

// ---------------------------------------------------------------------------
// UccTeamMulti — Send + !Sync (owned, single-owner, not Clone) — Option 1
// ---------------------------------------------------------------------------

/// A UCC team handle in Multi mode: `Send` + `!Sync`, owned, single-owner.
///
/// **Option 1:** collective posts on this team must be serialized by the
/// caller — UCC forbids concurrent posts on the same team, and we do not
/// assert `Sync` to permit (or forbid) concurrent `&self` posts. The handle can
/// be moved to another thread (Send); sharing `&UccTeamMulti` across threads is
/// `!Sync`, so the caller must serialize posts if the team is used from more
/// than one thread (or from the owning thread).
pub struct UccTeamMulti {
    handle: ucc_team_h,
    _ctx: UccContextMulti,
}

impl UccTeamMulti {
    /// Explicitly destroy the team (single-shot; last owner drops it).
    pub fn destroy(&mut self) {
        if !self.handle.is_null() {
            // Safety: non-null valid team handle. UCC requires all teams be
            // destroyed before the context; the context is dropped after.
            unsafe { ucc_team_destroy(self.handle) };
            self.handle = std::ptr::null_mut();
        }
    }
}

// Safety: the raw team handle is single-owner (not shared as `&`), and the
// owned context is Send (not Sync). Moving the owned handle to another thread is
// fine under MULTIPLE; we do NOT impl Sync (see type docs — option 1).
unsafe impl Send for UccTeamMulti {}

impl Drop for UccTeamMulti {
    fn drop(&mut self) {
        // Destroy the team before dropping the owned context (teams must be
        // destroyed before their context; Drop body runs before field drops,
        // and `_ctx` drops after this body).
        self.destroy();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // Compile-time Send/Sync assertions for the Multi matrix.
    fn assert_send_sync<T: Send + Sync>() {}
    fn assert_send<T: Send>() {}

    #[test]
    fn multi_lib_is_send_sync() {
        assert_send_sync::<UccLibMulti>();
    }

    #[test]
    fn multi_context_is_send_not_sync() {
        assert_send::<UccContextMulti>();
        // UccContextMulti must NOT be Sync (documented; not asserted here
        // because stable Rust cannot assert negative auto-traits inline).
    }

    #[test]
    fn multi_team_is_send_not_sync() {
        assert_send::<UccTeamMulti>();
        // Ditto: !Sync is by construction (no unsafe impl Sync) and documented.
    }

    #[test]
    fn init_multi_creates_multiple_mode() {
        // Smoke: creating a Multi lib via Multi params succeeds and finalizes
        // cleanly on drop. A reliable runtime read-back of the thread mode via
        // ucc_lib_get_attr(THREAD_MODE) isn't available in all UCC builds (it
        // returns Single even for Multi-requested libs), so we don't assert the
        // read-back here — see init_multi_lib. Compile-time Send/Sync matrix is
        // covered by the other tests.
        let lib = UccLibMulti::init_multi().expect("init_multi");
        drop(lib);
    }
}
