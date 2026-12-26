//! UCC handles that can move between threads.
//!
//! UCC allows calls from several threads only if the library was granted
//! `UCC_THREAD_MULTIPLE`. The types here exist only for such a library, so the
//! compiler enforces that rule. [`UccLib`], [`UccContext`] and [`UccTeam`] are
//! neither `Send` nor `Sync`. See `docs/TYPESTATE.md`.
//!
//! | Type | `Send` | `Sync` | `Clone` |
//! |---|---|---|---|
//! | [`UccLibMulti`] | yes | yes | yes |
//! | [`UccContextMulti`] | yes | no | no |
//! | [`UccTeamMulti`] | yes | no | no |
//! | [`UccCollectiveMulti`] | no | no | no |
//!
//! UCC forbids concurrent collective calls on one team. A [`UccTeamMulti`] is
//! therefore used by one thread at a time: move it, or share it in a `Mutex`.
//! Its collectives borrow it, so it cannot move while one of them exists.
//!
//! Each type wraps its single-threaded counterpart and never gives it out,
//! because a clone of it could stay behind on another thread.

use std::marker::PhantomData;

use crate::collective::{Buffers, CollectiveBuilder, UccCollective};
use crate::context::{UccContext, UccContextParams};
use crate::lib_init::{UccLib, UccLibAttrField, UccLibParams, UccThreadMode};
use crate::team::{UccTeam, UccTeamParams};
use crate::{UccError, UccStatus};

/// A UCC library that was granted `UCC_THREAD_MULTIPLE`.
#[derive(Clone)]
pub struct UccLibMulti(UccLib);

// SAFETY: under UCC_THREAD_MULTIPLE any thread may call UCC. The handle never
// changes, and the reference count is atomic, so exactly one owner releases it.
unsafe impl Send for UccLibMulti {}
unsafe impl Sync for UccLibMulti {}

impl UccLibMulti {
    /// Initialize UCC in `UCC_THREAD_MULTIPLE` mode.
    ///
    /// UCC reports success even if it grants less than was asked, so this
    /// checks the granted mode and returns `ErrInvalidParam` if it is lower.
    /// UCC grants `UCC_THREAD_MULTIPLE` only if the UCX it loads was built with
    /// `--enable-mt`.
    pub fn init_multi() -> Result<Self, UccStatus> {
        let mut params = UccLibParams::default();
        params.with_thread_mode(UccThreadMode::Multi);
        let lib = UccLib::with_params(params)?;
        let granted = lib.get_attr(UccLibAttrField::THREAD_MODE.bits())?;
        if granted.thread_mode() != UccThreadMode::Multi {
            return Err(UccStatus::Known(UccError::ErrInvalidParam));
        }
        Ok(Self(lib))
    }

    /// Finalize the library and report UCC's status.
    ///
    /// Dropping the last clone also finalizes the library, but ignores the
    /// status. If other clones exist, this returns `ErrInvalidParam` and the
    /// last clone finalizes the library when it drops. Every context holds a
    /// clone.
    ///
    /// This consumes the handle, so it cannot be used afterwards:
    ///
    /// ```compile_fail,E0382
    /// fn use_after_finalize(lib: ucc::typestate::UccLibMulti) {
    ///     let _ = lib.finalize();
    ///     let _ = lib.clone();
    /// }
    /// ```
    pub fn finalize(self) -> Result<(), UccStatus> {
        self.0.finalize()
    }

    /// Create a context.
    ///
    /// Returns `ErrInvalidParam` unless the params ask for a shared context,
    /// with `UccContextParams::with_type(UccContextType::Shared)`. UCC runs an
    /// exclusive context, which is the default, in single-threaded mode
    /// whatever the library was granted.
    pub fn context(&self, params: UccContextParams) -> Result<UccContextMulti, UccStatus> {
        if !params.is_shared() {
            return Err(UccStatus::Known(UccError::ErrInvalidParam));
        }
        UccContext::with_params(self.0.clone(), params).map(UccContextMulti)
    }
}

/// A UCC context that can move to another thread.
///
/// It is not `Sync`, because UCC does not document concurrent use of a context.
pub struct UccContextMulti(UccContext);

// SAFETY: the context is shared and its library was granted
// UCC_THREAD_MULTIPLE, so any thread may use it. This is its only owner. Its
// exchange function is `Send`.
unsafe impl Send for UccContextMulti {}

impl UccContextMulti {
    /// Destroy the context and report UCC's status.
    ///
    /// Dropping the context also destroys it, but ignores the status.
    ///
    /// This consumes the handle, so it cannot be used afterwards:
    ///
    /// ```compile_fail,E0382
    /// fn use_after_destroy(context: ucc::typestate::UccContextMulti) {
    ///     let _ = context.destroy();
    ///     let _ = context.team(Default::default());
    /// }
    /// ```
    pub fn destroy(self) -> Result<(), UccStatus> {
        self.0.destroy()
    }

    /// Create a team that owns this context.
    ///
    /// If creation fails or times out while UCC still needs the context, the
    /// context is leaked, as in [`UccTeam::with_params`].
    pub fn team(self, params: UccTeamParams) -> Result<UccTeamMulti, UccStatus> {
        UccTeam::with_params(self.0, params).map(UccTeamMulti)
    }
}

/// A UCC team that can move to another thread, together with its context.
///
/// # Example
///
/// ```no_run
/// use ucc::collective::{CollectiveBuilder, UccCollectiveType};
/// use ucc::context::{UccContextParams, UccContextType};
/// use ucc::typestate::UccLibMulti;
///
/// let lib = UccLibMulti::init_multi().unwrap();
/// let mut params = UccContextParams::default();
/// params.with_type(UccContextType::Shared);
/// let team = lib.context(params).unwrap().team(Default::default()).unwrap();
/// std::thread::spawn(move || {
///     let barrier = CollectiveBuilder::new(UccCollectiveType::Barrier).with_count(0);
///     let barrier = team.init_and_post(barrier).unwrap();
///     while !barrier.test().unwrap() {
///         team.progress();
///     }
/// });
/// ```
pub struct UccTeamMulti(UccTeam);

// SAFETY: as for UccContextMulti, which this owns. The only clones of the team
// are in its collectives. Those borrow this handle, so it cannot move until
// they are gone, or they were leaked and nothing uses their clone.
unsafe impl Send for UccTeamMulti {}

impl UccTeamMulti {
    /// Initialize a collective without posting it. See
    /// [`CollectiveBuilder::init`].
    ///
    /// The team cannot move to another thread while the collective exists:
    ///
    /// ```compile_fail,E0505
    /// use ucc::{collective::CollectiveBuilder, typestate::UccTeamMulti};
    /// fn move_while_in_use(team: UccTeamMulti, builder: CollectiveBuilder) {
    ///     let collective = team.init(builder);
    ///     std::thread::spawn(move || team.progress());
    ///     drop(collective);
    /// }
    /// ```
    #[must_use = "Result should be checked"]
    pub fn init(&self, builder: CollectiveBuilder) -> Result<UccCollectiveMulti<'_>, UccStatus> {
        builder.init(&self.0).map(UccCollectiveMulti::new)
    }

    /// Initialize and post a collective. See
    /// [`CollectiveBuilder::init_and_post`].
    #[must_use = "Result should be checked"]
    pub fn init_and_post(
        &self,
        builder: CollectiveBuilder,
    ) -> Result<UccCollectiveMulti<'_>, UccStatus> {
        builder.init_and_post(&self.0).map(UccCollectiveMulti::new)
    }

    /// Progress the team's context.
    pub fn progress(&self) {
        self.0.progress();
    }

    /// The number of ranks in the team.
    pub fn size(&self) -> Result<u32, UccStatus> {
        self.0.size()
    }

    /// This rank's endpoint in the team.
    pub fn ep(&self) -> Result<u64, UccStatus> {
        self.0.ep()
    }

    /// Destroy the team and report UCC's status, then destroy its context.
    ///
    /// Dropping the team does the same, but ignores the status. If UCC does not
    /// destroy the team, the team and its context are leaked. If a running
    /// collective was abandoned, this returns `ErrInvalidParam` and leaves the
    /// team and its context alive. See [`UccTeam::destroy`].
    ///
    /// This consumes the handle, so it cannot be used afterwards:
    ///
    /// ```compile_fail,E0382
    /// fn use_after_destroy(team: ucc::typestate::UccTeamMulti) {
    ///     let _ = team.destroy();
    ///     let _ = team.destroy();
    /// }
    /// ```
    pub fn destroy(self) -> Result<(), UccStatus> {
        self.0.destroy()
    }
}

/// A collective on a [`UccTeamMulti`]. It works like [`UccCollective`], but
/// borrows its team.
#[must_use = "Collective operations should be posted and waited on"]
pub struct UccCollectiveMulti<'team> {
    collective: UccCollective,
    _team: PhantomData<&'team UccTeamMulti>,
}

impl UccCollectiveMulti<'_> {
    fn new(collective: UccCollective) -> Self {
        Self {
            collective,
            _team: PhantomData,
        }
    }

    /// See [`UccCollective::post`].
    pub fn post(&mut self) -> Result<(), UccStatus> {
        self.collective.post()
    }

    /// See [`UccCollective::test`].
    pub fn test(&self) -> Result<bool, UccStatus> {
        self.collective.test()
    }

    /// See [`UccCollective::buffers_mut`].
    pub fn buffers_mut(&mut self) -> Option<(&mut [u8], &mut [u8])> {
        self.collective.buffers_mut()
    }

    /// See [`UccCollective::finalize`].
    pub fn finalize(self) -> Result<Buffers, UccStatus> {
        self.collective.finalize()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::collective::UccCollectiveType;
    use static_assertions::{assert_impl_all, assert_not_impl_any};

    assert_impl_all!(UccLibMulti: Send, Sync);
    assert_impl_all!(UccContextMulti: Send);
    assert_impl_all!(UccTeamMulti: Send);
    assert_not_impl_any!(UccContextMulti: Sync, Clone);
    assert_not_impl_any!(UccTeamMulti: Sync, Clone);
    assert_not_impl_any!(UccCollectiveMulti<'static>: Send, Sync, Clone);
    assert_not_impl_any!(UccLib: Send, Sync);
    assert_not_impl_any!(UccContext: Send, Sync);
    assert_not_impl_any!(UccTeam: Send, Sync);
    assert_not_impl_any!(UccCollective: Send, Sync);

    const REFUSED: Result<(), UccStatus> = Err(UccStatus::Known(UccError::ErrInvalidParam));

    /// A library to test the ownership rules with. These tests stay on one
    /// thread, so they also run where UCC grants only single-threaded mode.
    fn any_mode_lib() -> UccLibMulti {
        UccLibMulti::init_multi().unwrap_or_else(|_| UccLibMulti(UccLib::init().unwrap()))
    }

    fn shared() -> UccContextParams {
        let mut params = UccContextParams::default();
        params.with_type(crate::context::UccContextType::Shared);
        params
    }

    #[test]
    fn init_multi_returns_only_a_multi_threaded_library() {
        // UCC reports success even if it grants only single-threaded mode.
        if let Ok(lib) = UccLibMulti::init_multi() {
            let granted = lib.0.get_attr(UccLibAttrField::THREAD_MODE.bits()).unwrap();
            assert_eq!(granted.thread_mode(), UccThreadMode::Multi);
        }
    }

    #[test]
    fn context_requires_the_shared_type() {
        // The default is exclusive.
        let exclusive = any_mode_lib().context(UccContextParams::default());
        assert_eq!(exclusive.map(drop), REFUSED);
    }

    #[test]
    fn finalize_needs_the_last_clone() {
        let lib = any_mode_lib();
        assert_eq!(lib.clone().finalize(), REFUSED);
        let context = lib.context(shared()).unwrap();
        assert_eq!(lib.clone().finalize(), REFUSED);
        assert_eq!(context.destroy(), Ok(()));
        assert_eq!(lib.finalize(), Ok(()));
    }

    #[test]
    fn destroying_or_dropping_a_team_releases_its_context() {
        for explicit in [true, false] {
            let lib = any_mode_lib();
            let team = lib.context(shared()).unwrap().team(Default::default());
            let team = team.unwrap();
            let barrier = CollectiveBuilder::new(UccCollectiveType::Barrier).with_count(0);
            let barrier = team.init_and_post(barrier).unwrap();
            while !barrier.test().unwrap() {
                team.progress();
            }
            drop(barrier);
            if explicit {
                assert_eq!(team.destroy(), Ok(()));
            } else {
                drop(team);
            }
            // The context held a clone of the library.
            assert_eq!(lib.finalize(), Ok(()));
        }
    }
}
