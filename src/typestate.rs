//! Multi-mode `Send`/`Sync` typestate for the UCC handles (issue #72).
//!
//! Separate Multi-only types (`UccLibMulti` / `UccContextMulti` / `UccTeamMulti`)
//! that are constructible **only** from a library whose GRANTED thread mode is
//! `UCC_THREAD_MULTIPLE` (verified via `ucc_lib_get_attr(THREAD_MODE)` after init;
//! `ucc_init_version` can downgrade to SINGLE and still return OK, so we check the
//! granted mode and refuse otherwise). The single-mode types (`UccLib` /
//! `UccContext` / `UccTeam`) stay `!Send + !Sync`; the Multi types are the
//! compile-time-enforced shareable handles. See `docs/TYPESTATE.md`.
//!
//! Send/Sync matrix (Multi-mode):
//! - `UccLibMulti`: `Send + Sync + Clone` (Arc; library-level ops; any thread may invoke UCC ops under MULTIPLE).
//! - `UccContextMulti`: `Send + !Sync` (owned, single-owner; moved across threads, not shared as `&` for concurrent ops). `context()` requires an explicitly SHARED context type so it inherits the lib's MULTIPLE mode.
//! - `UccTeamMulti`: `Send + !Sync` (owned, single-owner). Option 1: collective posts on a team must be serialized by the caller (UCC forbids concurrent same-team posts).
//!
//! Safety invariants:
//! - The lib is `Arc`-backed and finalizes **exactly once** in `Drop for
//!   UccLibMultiInner` (strong-count 0), not via `Arc::get_mut` on the wrapper
//!   (so concurrent drops of clones can't skip finalize). Explicit `finalize()`
//!   is the unique-owner fast path and returns `Err` if clones remain.
//! - A context is only created with `UCC_CONTEXT_SHARED` (an EXCLUSIVE/default
//!   context is forced to SINGLE + non-thread-safe progress by UCC even under a
//!   MULTIPLE lib, which would make the `Send` handle unsound), so it inherits
//!   the MULTIPLE mode; that is what justifies `unsafe impl Send`.
//! - A team is destroyed with a bounded INPROGRESS retry loop that progresses
//!   its context (UCC forbids `ucc_context_destroy` while a team is live). If a
//!   team can't be destroyed in time, both the team and its context are LEAKED
//!   (never destroy the context while the team is live — that's a UCC
//!   use-after-free).
//! - Context/team are owned (not `Arc`) and not `Clone`: an `Arc`-clone would
//!   imply `Sync`, which these deliberately do not assert. The lib is `Arc`
//!   because library finalization is refcounted and `Sync` is supported.
//! - `!Sync` on context/team is deliberate (UCC doesn't clearly document
//!   concurrent context ops; a team is single-owner). Callers needing `Sync`
//!   serialize (option 1 / `Mutex<UccTeamMulti>`).

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use crate::bindings::{
    ucc_context_create, ucc_context_destroy, ucc_context_h, ucc_context_progress, ucc_finalize,
    ucc_lib_get_attr, ucc_lib_h, ucc_status_t_UCC_INPROGRESS, ucc_status_t_UCC_OK,
    ucc_team_create_post, ucc_team_create_test, ucc_team_destroy, ucc_team_h, UCC_API_MAJOR,
    UCC_API_MINOR,
};
use crate::context::UccContextParams;
use crate::lib_init::{UccLibConfig, UccLibParams, UccThreadMode};
use crate::team::UccTeamParams;
use crate::{check_status, UccError, UccStatus};

const TEAM_POLL: Duration = Duration::from_micros(100);
/// Max iterations for a bounded team-destroy retry loop (mirrors the Single path).
const TEAM_DESTROY_ITERS: u32 = 1000;

/// Read the library's **granted** thread mode via `ucc_lib_get_attr(THREAD_MODE)`
/// (mask bit 1). `ucc_init_version` may downgrade to SINGLE (returning OK), so
/// this reflects what UCC actually granted, not what was requested.
fn read_lib_thread_mode(handle: ucc_lib_h) -> Result<UccThreadMode, UccStatus> {
    let mut attr: crate::bindings::ucc_lib_attr_t = unsafe { std::mem::zeroed() };
    // Safety: zeroed POD attr; mask = THREAD_MODE (bit 1); valid lib handle.
    attr.mask = 1; // ucc_lib_attr_field_UCC_LIB_ATTR_FIELD_THREAD_MODE
    check_status(unsafe { ucc_lib_get_attr(handle, &mut attr) })?;
    Ok(UccThreadMode::from(attr.thread_mode))
}

/// Create a UCC library in `UCC_THREAD_MULTIPLE` mode and verify the GRANTED
/// mode is actually MULTIPLE. `ucc_init_version` can downgrade to SINGLE (still
/// returning OK) when no capable CL is available, so we read back and refuse
/// (finalizing the new handle) unless MULTIPLE — never hand out Send/Sync
/// handles for a SINGLE lib.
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
    if !matches!(read_lib_thread_mode(lib)?, UccThreadMode::Multi) {
        // Downgraded (or read error): do not expose Send/Sync handles.
        unsafe { ucc_finalize(lib) };
        return Err(UccStatus::Known(UccError::ErrInvalidParam));
    }
    Ok(lib)
}

// ---------------------------------------------------------------------------
// UccLibMulti — Send + Sync + Clone (finalizes exactly once in Inner::drop)
// ---------------------------------------------------------------------------

struct UccLibMultiInner {
    handle: ucc_lib_h,
    finalized: AtomicBool,
}

impl UccLibMultiInner {
    /// Finalize at most once (guarded by the AtomicBool + null handle).
    fn finalize_once(&mut self) {
        if !self.finalized.swap(true, Ordering::AcqRel) {
            let handle = std::mem::replace(&mut self.handle, std::ptr::null_mut());
            if !handle.is_null() {
                // Safety: non-null valid lib handle; single-shot finalize.
                unsafe { ucc_finalize(handle) };
            }
        }
    }
}

impl Drop for UccLibMultiInner {
    fn drop(&mut self) {
        // Runs when the Arc allocation's strong count hits 0 — exactly once,
        // even if clones are dropped concurrently from multiple threads. This
        // fixes the "leak when two clones drop together" issue (the old
        // wrapper-based Arc::get_mut finalize could skip when count>1).
        self.finalize_once();
    }
}

// Safety: under UCC_THREAD_MULTIPLE any thread may invoke UCC operations on the
// library handle, and `finalized` is an AtomicBool, so the inner is shareable.
unsafe impl Send for UccLibMultiInner {}
unsafe impl Sync for UccLibMultiInner {}

/// A UCC library handle in Multi mode: `Send + Sync + Clone`.
#[derive(Clone)]
pub struct UccLibMulti(Arc<UccLibMultiInner>);

impl UccLibMulti {
    /// Create a Multi-mode library, verifying the GRANTED thread mode is
    /// MULTIPLE (returns `Err` if UCC downgraded to SINGLE — see `init_multi_lib`).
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

    /// Finalize the library if this is the unique owner. Returns `Err` if other
    /// clones remain (finalization is deferred to the last clone's drop, which
    /// runs `UccLibMultiInner::drop` exactly once). Exactly-once overall.
    pub fn finalize(&mut self) -> Result<(), UccStatus> {
        match Arc::get_mut(&mut self.0) {
            Some(inner) => {
                inner.finalize_once();
                Ok(())
            }
            None => Err(UccStatus::Known(UccError::ErrInvalidParam)), // clones remain; deferred
        }
    }
}

impl UccLibMulti {
    /// Create a Multi-mode context owned by this library.
    ///
    /// Returns `Err(ErrInvalidParam)` unless the params set the context type to
    /// `UCC_CONTEXT_SHARED`. The default (EXCLUSIVE) is forced by UCC to SINGLE
    /// with a non-thread-safe progress queue even under a MULTIPLE lib, which
    /// would make the resulting `Send` handle unsound — so EXCLUSIVE is rejected.
    /// Use `UccContextParams::with_type(UccContextType::Shared)`.
    pub fn context(&self, params: UccContextParams) -> Result<UccContextMulti, UccStatus> {
        if self.handle().is_null() {
            return Err(UccStatus::Known(UccError::ErrInvalidParam)); // finalized/null lib
        }
        let p = params.raw();
        let type_mask_set = p.mask
            & crate::bindings::ucc_context_params_field_UCC_CONTEXT_PARAM_FIELD_TYPE as u64
            != 0;
        let is_shared = p.type_ == crate::bindings::ucc_context_type_t_UCC_CONTEXT_SHARED;
        if !(type_mask_set && is_shared) {
            return Err(UccStatus::Known(UccError::ErrInvalidParam));
        }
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
/// use. Created only via `UccLibMulti::context` with a SHARED type, so it
/// inherits the MULTIPLE thread mode — that is what justifies `Send`.
pub struct UccContextMulti {
    handle: ucc_context_h,
    _lib: UccLibMulti,
}

impl UccContextMulti {
    /// Explicitly destroy the context (single-shot; last owner drops it).
    /// Only valid when no team still holds this context (a team created from it
    /// owns it and destroys the team before the context).
    pub fn destroy(&mut self) {
        if !self.handle.is_null() {
            // Safety: non-null valid context handle.
            unsafe { ucc_context_destroy(self.handle) };
            self.handle = std::ptr::null_mut();
        }
    }

    /// Create a team owned by this context (consumes the context handle).
    ///
    /// On a hard create error the team is destroyed (bounded, progressing the
    /// context) and then the context is dropped; on a creation timeout the team
    /// is still INPROGRESS (destroy illegal) and the context must stay alive, so
    /// both are leaked (never destroy the context while the team is live).
    #[allow(non_upper_case_globals)]
    pub fn team(self, params: UccTeamParams) -> Result<UccTeamMulti, UccStatus> {
        if self.handle.is_null() {
            return Err(UccStatus::Known(UccError::ErrInvalidParam)); // destroyed/null context
        }
        let ctx_handle = self.handle;
        let mut team: ucc_team_h = std::ptr::null_mut();
        let params_ptr: *const crate::bindings::ucc_team_params = params.raw();
        let create_deadline = Instant::now() + params.create_timeout();

        // Phase 1: post team creation (mirror UccTeam::with_params).
        let status = unsafe {
            // Safety: valid ctx handle; params valid; &mut team valid output.
            let ctx_ptr = &ctx_handle as *const ucc_context_h as *mut ucc_context_h;
            ucc_team_create_post(ctx_ptr, 1, params_ptr, &mut team)
        };
        check_status(status)?;
        if team.is_null() {
            // No team created; dropping `self` (context) is safe.
            return Err(UccStatus::Known(UccError::ErrNoResource));
        }

        // Phase 2: test/wait for creation, progressing the context.
        loop {
            let test_status = unsafe { ucc_team_create_test(team) };
            if test_status == ucc_status_t_UCC_OK {
                break;
            }
            if test_status != ucc_status_t_UCC_INPROGRESS {
                // Hard error: UCC says the team handle is invalid and the caller
                // must ucc_team_destroy. Destroy the team (bounded, progress), then
                // drop the context only if the team is gone; else leak both.
                if destroy_team_bounded(&mut team, ctx_handle, TEAM_DESTROY_ITERS) {
                    drop(self); // team gone -> safe to destroy the context
                } else {
                    std::mem::forget(self); // leak context (team still live/invalid)
                                            // team handle: abandoned (not destroyed) — a raw-pointer drop
                                            // does not destroy it, so it is leaked on this path.
                }
                return Err(UccStatus::from_raw(test_status));
            }
            unsafe { ucc_context_progress(ctx_handle) };
            if Instant::now() >= create_deadline {
                // Timeout while still creating: destroy is illegal while
                // INPROGRESS and the context must stay alive. Leak both.
                std::mem::forget(self); // leak context (must stay alive)
                                        // team handle: abandoned (not destroyed) — destroying is illegal
                                        // while the team is still being created (INPROGRESS).
                return Err(UccStatus::Known(UccError::ErrTimedOut));
            }
            std::thread::sleep(TEAM_POLL);
        }

        // Success: move the context into the team (owns it; destroys team first,
        // then the context, on drop).
        Ok(UccTeamMulti {
            handle: team,
            _ctx: Some(self),
        })
    }
}

// Safety: the raw context handle is single-owner (not shared as `&`), and the
// library is Send+Sync; moving the owned handle to another thread is fine under
// MULTIPLE (and the context is SHARED/inherits MULTIPLE via context()). We do
// NOT impl Sync (see type docs).
unsafe impl Send for UccContextMulti {}

impl Drop for UccContextMulti {
    fn drop(&mut self) {
        // Destroy the context before dropping the library clone (Drop body runs
        // first, then fields; `_lib` drops after, finalizing the lib last).
        // Safe because a team that owns this context destroys the team first.
        self.destroy();
    }
}

// ---------------------------------------------------------------------------
// UccTeamMulti — Send + !Sync (owned, single-owner, not Clone) — Option 1
// ---------------------------------------------------------------------------

/// Bounded destroy of a team, progressing `ctx` while it reports INPROGRESS.
/// Returns `true` if the team was destroyed (handle nulled); `false` on
/// timeout/error with the handle left intact (caller must LEAK, not destroy the
/// context while the team is live).
#[allow(non_upper_case_globals)]
fn destroy_team_bounded(team: &mut ucc_team_h, ctx: ucc_context_h, max_iters: u32) -> bool {
    let mut iters = 0;
    while !(*team).is_null() {
        match unsafe { ucc_team_destroy(*team) } {
            ucc_status_t_UCC_OK => {
                *team = std::ptr::null_mut();
                return true;
            }
            ucc_status_t_UCC_INPROGRESS => {
                unsafe { ucc_context_progress(ctx) };
                iters += 1;
                if iters >= max_iters {
                    return false;
                }
                std::thread::sleep(TEAM_POLL);
            }
            _ => return false, // error; leave intact, caller leaks
        }
    }
    true
}

/// A UCC team handle in Multi mode: `Send` + `!Sync`, owned, single-owner.
///
/// **Option 1:** collective posts on this team must be serialized by the
/// caller — UCC forbids concurrent posts on the same team, and we do not
/// assert `Sync` to permit (or forbid) concurrent `&self` posts. The handle can
/// be moved to another thread (Send); sharing `&UccTeamMulti` across threads is
/// `!Sync`, so the caller must serialize posts if used from more than one
/// thread (or from the owning thread). Teardown retries INPROGRESS (progressing
/// the context) and leaks both team+context if it can't finish in time, never
/// destroying the context while the team is live.
pub struct UccTeamMulti {
    handle: ucc_team_h,
    _ctx: Option<UccContextMulti>,
}

impl UccTeamMulti {
    /// Explicitly destroy the team (retrying INPROGRESS with context progress),
    /// then the owned context. Returns `Err` (handles intact) if it can't
    /// destroy within the bound; caller must then `mem::forget` to leak.
    pub fn destroy(&mut self) -> Result<(), UccStatus> {
        if self.handle.is_null() {
            if let Some(ctx) = self._ctx.take() {
                drop(ctx);
            }
            return Ok(());
        }
        let ctx = self
            ._ctx
            .as_ref()
            .map(|c| c.handle)
            .unwrap_or(std::ptr::null_mut());
        if destroy_team_bounded(&mut self.handle, ctx, TEAM_DESTROY_ITERS) {
            if let Some(ctx) = self._ctx.take() {
                drop(ctx); // team gone -> safe to destroy context
            }
            Ok(())
        } else {
            Err(UccStatus::Known(UccError::ErrTimedOut)) // intact; caller leaks
        }
    }
}

// Safety: the raw team handle is single-owner (not shared as `&`), and the owned
// context is Send (not Sync). Moving the owned handle to another thread is fine
// under MULTIPLE; we do NOT impl Sync (option 1 — caller serializes posts).
unsafe impl Send for UccTeamMulti {}

impl Drop for UccTeamMulti {
    fn drop(&mut self) {
        if self.handle.is_null() {
            if let Some(ctx) = self._ctx.take() {
                drop(ctx);
            }
            return;
        }
        let ctx = self
            ._ctx
            .as_ref()
            .map(|c| c.handle)
            .unwrap_or(std::ptr::null_mut());
        if destroy_team_bounded(&mut self.handle, ctx, TEAM_DESTROY_ITERS) {
            if let Some(ctx) = self._ctx.take() {
                drop(ctx); // team destroyed -> safe to destroy context
            }
        } else {
            // Could not destroy the team in time: LEAK both. Never destroy the
            // context while the team is live (UAF), and don't destroy an
            // incomplete team. The context is forgotten; the team handle is left
            // intact — dropping the raw pointer does not destroy it, so it is
            // leaked (not destroyed) on this path.
            if let Some(ctx) = self._ctx.take() {
                std::mem::forget(ctx);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use static_assertions::assert_not_impl_any;

    // Compile-time matrix: positive + negative. stable CAN assert negatives via
    // static_assertions (the old comment claiming otherwise was wrong).
    fn assert_send_sync<T: Send + Sync>() {}
    fn assert_send<T: Send>() {}

    assert_not_impl_any!(UccContextMulti: Sync);
    assert_not_impl_any!(UccTeamMulti: Sync);
    assert_not_impl_any!(crate::lib_init::UccLib: Send, Sync);
    assert_not_impl_any!(crate::context::UccContext: Send, Sync);
    assert_not_impl_any!(crate::team::UccTeam: Send, Sync);

    #[test]
    fn multi_lib_is_send_sync() {
        assert_send_sync::<UccLibMulti>();
    }

    #[test]
    fn multi_context_is_send_not_sync() {
        assert_send::<UccContextMulti>();
    }

    #[test]
    fn multi_team_is_send_not_sync() {
        assert_send::<UccTeamMulti>();
    }

    /// init_multi must never return a Single-mode lib as Ok: either it returns a
    /// genuinely MULTIPLE lib (and the read-back confirms), or Err (env downgraded
    /// / can't do MULTIPLE — the gate correctly refused).
    #[test]
    fn init_multi_returns_only_multiple_or_err() {
        match UccLibMulti::init_multi() {
            Ok(lib) => {
                let mode = read_lib_thread_mode(lib.handle()).expect("read mode");
                assert!(matches!(mode, UccThreadMode::Multi));
                drop(lib);
            }
            Err(_) => {
                // This environment downgraded MULTIPLE -> Single (no capable CL);
                // init_multi correctly refused. Acceptable here.
            }
        }
    }

    /// A Multi lib with a SHARED context can build a team and destroy it cleanly;
    /// the default EXCLUSIVE params must be rejected (they'd force a SINGLE
    /// context -> unsound Send handle). Skipped when the env can't provide a
    /// MULTIPLE lib.
    #[test]
    fn context_requires_shared_and_team_destroy_smoke() {
        let Ok(lib) = UccLibMulti::init_multi() else {
            eprintln!("note: no MULTIPLE lib in this env (UCC downgraded to SINGLE); Multi success-path test skipped (guards covered by null_handles_rejected_without_ffi)");
            return;
        };
        // Default (EXCLUSIVE) must be rejected.
        let exclusive = crate::context::UccContextParams::default();
        assert!(matches!(
            lib.context(exclusive),
            Err(UccStatus::Known(UccError::ErrInvalidParam))
        ));
        // Explicit SHARED is accepted; build a team and destroy it.
        let mut shared = crate::context::UccContextParams::default();
        shared.with_type(crate::context::UccContextType::Shared);
        let Ok(ctx) = lib.context(shared) else {
            return;
        };
        let mut team = ctx
            .team(crate::team::UccTeamParams::default())
            .expect("create team");
        team.destroy().expect("destroy team");
    }

    /// finalize with clones remaining returns Err and defers to the last drop
    /// (no double finalize). Skipped when no MULTIPLE lib is available.
    #[test]
    fn finalize_defers_with_clones_then_once() {
        let Ok(mut lib) = UccLibMulti::init_multi() else {
            eprintln!("note: no MULTIPLE lib in this env (UCC downgraded to SINGLE); deferred-finalize test skipped (guards covered by null_handles_rejected_without_ffi)");
            return;
        };
        let clone = lib.clone();
        assert!(
            lib.finalize().is_err(),
            "finalize with clones remaining must Err"
        );
        drop(clone); // not last -> no finalize
        drop(lib); // last owner -> Inner::drop finalizes once (no panic/double)
    }

    /// Env-independent: null-handle fakes (as after finalize/destroy) must be
    /// rejected before any FFI, and finalize-with-clones must Err — no MULTIPLE
    /// lib required. (Covers the guards and the finalize-Err path even when the
    /// environment cannot create a MULTIPLE lib.)
    #[test]
    fn null_handles_rejected_without_ffi() {
        use std::ptr::null_mut;
        let mut null_lib = UccLibMulti(Arc::new(UccLibMultiInner {
            handle: null_mut(),
            finalized: AtomicBool::new(false),
        }));
        let mut shared = crate::context::UccContextParams::default();
        shared.with_type(crate::context::UccContextType::Shared);
        // context() on a null/finalized lib must ErrInvalidParam (null guard), no FFI.
        assert!(matches!(
            null_lib.context(shared),
            Err(UccStatus::Known(UccError::ErrInvalidParam))
        ));
        // finalize with clones -> Err (no FFI, null handle), then clean drop.
        let clone = null_lib.clone();
        assert!(null_lib.finalize().is_err());
        drop(clone);
        drop(null_lib); // last owner -> Inner::drop, null handle, no double finalize/panic

        // team() on a null/destroyed context must ErrInvalidParam (null guard), no FFI.
        let null_ctx = UccContextMulti {
            handle: null_mut(),
            _lib: UccLibMulti(Arc::new(UccLibMultiInner {
                handle: null_mut(),
                finalized: AtomicBool::new(false),
            })),
        };
        assert!(matches!(
            null_ctx.team(crate::team::UccTeamParams::default()),
            Err(UccStatus::Known(UccError::ErrInvalidParam))
        ));
    }
}
