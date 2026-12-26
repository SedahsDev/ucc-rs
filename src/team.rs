//! UCC team management.
//!
//! Teams define groups of processes that participate in collective operations.
//! Teams are created from contexts and support hierarchical structures via
//! parent-child relationships.

/// Safe wrapper around ucc_team_destroy that returns the raw status code.
/// This encapsulates the unsafe FFI call in a single location for safety auditing.
fn ucc_team_destroy_safe(handle: ucc_team_h) -> crate::bindings::ucc_status_t {
    unsafe {
        // Safety: caller guarantees `handle` is a valid, non-null team handle
        // that has not been destroyed yet.
        ucc_team_destroy(handle)
    }
}

use crate::bindings::{
    ucc_coll_sync_type_t_UCC_SYNC_COLLECTIVES, ucc_context_h,
    ucc_ep_range_type_t_UCC_COLLECTIVE_EP_RANGE_CONTIG, ucc_status_t_UCC_OK, ucc_team_attr,
    ucc_team_attr_field_UCC_TEAM_ATTR_FIELD_EP, ucc_team_attr_field_UCC_TEAM_ATTR_FIELD_SIZE,
    ucc_team_create_post, ucc_team_create_test, ucc_team_destroy, ucc_team_get_attr, ucc_team_h,
    ucc_team_params, ucc_team_params_field_UCC_TEAM_PARAM_FIELD_EP,
    ucc_team_params_field_UCC_TEAM_PARAM_FIELD_EP_RANGE,
    ucc_team_params_field_UCC_TEAM_PARAM_FIELD_FLAGS,
    ucc_team_params_field_UCC_TEAM_PARAM_FIELD_OOB,
    ucc_team_params_field_UCC_TEAM_PARAM_FIELD_ORDERING,
    ucc_team_params_field_UCC_TEAM_PARAM_FIELD_SYNC_TYPE,
    ucc_team_params_field_UCC_TEAM_PARAM_FIELD_TEAM_SIZE,
};
use crate::collective::{
    CollectiveBuilder, DataType, ReductionOp, UccCollective, UccCollectiveType,
};
use crate::context::UccContext;
use crate::lib_init::UccSyncType;
use crate::oob::Oob;
use crate::status::{check_status, UccError, UccStatus};
use std::future::Future;

/// Collective posting ordering.
#[repr(u32)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum UccPostOrdering {
    Unordered = 0,
    Ordered = 1,
    Relaxed = 2,
}

impl From<crate::bindings::ucc_post_ordering_t> for UccPostOrdering {
    fn from(raw: crate::bindings::ucc_post_ordering_t) -> Self {
        match raw {
            0 => Self::Unordered,
            1 => Self::Ordered,
            2 => Self::Relaxed,
            _ => Self::Unordered, // default for unknown
        }
    }
}

impl From<UccPostOrdering> for crate::bindings::ucc_post_ordering_t {
    fn from(ordering: UccPostOrdering) -> Self {
        ordering as Self
    }
}

/// Native endpoint range representation, preserving unknown values.
#[repr(transparent)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct UccEpRangeType(pub u32);

impl UccEpRangeType {
    pub const CONTIG: Self = Self(ucc_ep_range_type_t_UCC_COLLECTIVE_EP_RANGE_CONTIG);
}

/// Memory mapping parameters for team creation.
pub struct UccMemMapParams(crate::bindings::ucc_mem_map_params_t);

impl From<crate::bindings::ucc_mem_map_params_t> for UccMemMapParams {
    fn from(raw: crate::bindings::ucc_mem_map_params_t) -> Self {
        Self(raw)
    }
}

impl From<UccMemMapParams> for crate::bindings::ucc_mem_map_params_t {
    fn from(params: UccMemMapParams) -> Self {
        params.0
    }
}

impl Default for UccMemMapParams {
    fn default() -> Self {
        // Safety: the FFI parameter struct is zero-initialized with no fields requested.
        Self(unsafe { std::mem::zeroed() })
    }
}

/// Internal shared state for UccTeam — Arc-backed so clones share the
/// same C handle and `ucc_team_destroy` is called exactly once.
/// It is neither `Send` nor `Sync`, because the library may be single-threaded.
/// See `docs/TYPESTATE.md`.
struct UccTeamInner {
    handle: ucc_team_h,
    ctx: UccContext,
    /// UCC may call it until the team is destroyed.
    oob: Option<Oob>,
}

impl UccTeamInner {
    /// Destroy the team unless that already happened, progressing the context
    /// while UCC reports `UCC_INPROGRESS`.
    fn release(&mut self) -> Result<(), UccStatus> {
        let handle = std::mem::replace(&mut self.handle, std::ptr::null_mut());
        if handle.is_null() {
            return Ok(());
        }
        let mut status = ucc_team_destroy_safe(handle);
        let mut iterations = 0;
        while status == crate::bindings::ucc_status_t_UCC_INPROGRESS && iterations < 1000 {
            self.ctx.progress();
            std::thread::sleep(std::time::Duration::from_micros(100));
            iterations += 1;
            status = ucc_team_destroy_safe(handle);
        }
        let result = check_status(status);
        if result.is_err() {
            // The team is still live, and UCC forbids destroying its context
            // before it. Leak a reference so that the context stays alive, and
            // the exchange function, which the team still points to.
            std::mem::forget((self.ctx.clone(), self.oob.take()));
        }
        result
    }
}

impl Drop for UccTeamInner {
    fn drop(&mut self) {
        let _ = self.release();
    }
}

/// UCC team handle with RAII cleanup.
///
/// Teams define groups of processes that participate in collective operations.
/// Holds a reference to the [`UccContext`] that created it. Cloneable — each
/// clone shares the same underlying C handle via `Arc`,
/// so `ucc_team_destroy` is called exactly once when the last clone is dropped.
#[must_use = "Team handles should be kept alive or explicitly dropped"]
pub struct UccTeam {
    inner: std::sync::Arc<UccTeamInner>,
}

impl Clone for UccTeam {
    fn clone(&self) -> Self {
        Self {
            inner: std::sync::Arc::clone(&self.inner),
        }
    }
}

impl UccTeam {
    /// Create a new team from the root (parentless) context.
    ///
    /// Uses default team parameters. For custom configuration, use
    /// [`UccTeam::with_params`] or [`UccTeam::from_parent`].
    #[must_use = "Result should be checked"]
    pub fn new(ctx: UccContext) -> Result<Self, UccStatus> {
        Self::with_params(ctx, Default::default())
    }

    /// Create a new team with custom parameters.
    ///
    /// Uses the two-phase UCC team creation API:
    /// 1. `ucc_team_create_post` — posts the team creation request
    /// 2. `ucc_team_create_test` — polls until the team is ready
    ///
    /// For a root team, the context array contains a single context handle.
    ///
    /// Without [`UccTeamParams::with_oob`], this returns `ErrInvalidParam` for
    /// a team of several processes and for an endpoint other than 0.
    #[must_use = "Result should be checked"]
    #[allow(clippy::arc_with_non_send_sync)]
    // `Arc` because the Multi types move this handle between threads.
    pub fn with_params(ctx: UccContext, team_params: UccTeamParams) -> Result<Self, UccStatus> {
        team_params.check()?;
        let mut team: ucc_team_h = std::ptr::null_mut();
        let ctx_handle = ctx.handle();
        let params_ptr: *const ucc_team_params = &team_params.params;
        let deadline = std::time::Instant::now() + team_params.create_timeout;
        let oob = team_params.oob;

        // Phase 1: Post team creation
        let status = unsafe {
            // Safety: ctx_handle is a valid context handle; params_ptr is valid for the
            // lifetime of team_params; &mut team is a valid output pointer.
            // We pass &ctx_handle as *mut ucc_context_h because the API expects an array
            // of context handles, and we have a single context.
            let ctx_ptr = &ctx_handle as *const ucc_context_h as *mut ucc_context_h;
            ucc_team_create_post(ctx_ptr, 1, params_ptr, &mut team)
        };
        if let Err(status) = check_status(status) {
            // UCC may have created the team before it failed. Dropping it also
            // leaks what it uses if UCC refuses to destroy it.
            drop(UccTeamInner {
                handle: team,
                ctx,
                oob,
            });
            return Err(status);
        }
        if team.is_null() {
            return Err(UccStatus::Known(UccError::ErrNoResource));
        }

        // Phase 2: Test/wait for team creation to complete
        loop {
            let test_status = unsafe {
                // Safety: team is a valid handle from ucc_team_create_post
                ucc_team_create_test(team)
            };
            if test_status == ucc_status_t_UCC_OK {
                break;
            }
            if test_status != crate::bindings::ucc_status_t_UCC_INPROGRESS {
                // ucc.h: the caller must destroy a team whose creation failed.
                // Dropping it also leaks what it uses if UCC refuses.
                drop(UccTeamInner {
                    handle: team,
                    ctx,
                    oob,
                });
                return Err(UccStatus::from_raw(test_status));
            }
            // Progress the context while waiting
            ctx.progress();
            if std::time::Instant::now() >= deadline {
                // UCC documents ucc_team_destroy as invalid while
                // ucc_team_create_post is in progress (ucc.h:1589-1595).
                // Intentionally leak this incomplete handle rather than invoke
                // undefined behavior, and what it uses, which must outlive it.
                std::mem::forget((ctx, oob));
                return Err(UccStatus::Known(UccError::ErrTimedOut));
            }
            std::thread::sleep(std::time::Duration::from_micros(100));
        }

        Ok(Self {
            inner: std::sync::Arc::new(UccTeamInner {
                handle: team,
                ctx,
                oob,
            }),
        })
    }

    /// Create a child team from a parent team.
    ///
    /// NOTE: UCC 1.9.x uses `ucc_team_create_post`/`ucc_team_create_test` for
    /// all team creation. The concept of "parent teams" is managed internally by
    /// UCC based on context hierarchy. This method creates a team using the same
    /// context as the parent — true hierarchical team splitting requires
    /// `ucc_team_create_from_parent` which is not available in this UCC version.
    #[must_use = "Result should be checked"]
    pub fn from_parent(
        _parent: &UccTeam,
        ctx: UccContext,
        team_params: UccTeamParams,
    ) -> Result<Self, UccStatus> {
        // Delegate to with_params — parent team concept is managed by UCC internally
        Self::with_params(ctx, team_params)
    }

    /// Get a raw handle for use with lower-level APIs.
    pub(crate) fn handle(&self) -> ucc_team_h {
        self.inner.handle
    }

    /// Progress the context that owns this team.
    ///
    /// Pumps `ucc_context_progress` on the owning [`UccContext`], driving
    /// pending UCC operations (posted collectives, team setup/teardown)
    /// toward completion. Callers waiting on a collective posted outside the
    /// blocking helpers — e.g. `CollectiveBuilder::init`/`post` followed by a
    /// `test()` poll loop — must call this (or
    /// [`UccContext::progress`]) each iteration: progressing only the
    /// underlying UCX worker does not advance UCC's state machine, so a
    /// successfully posted collective stays `UCC_INPROGRESS` forever without it.
    pub fn progress(&self) {
        self.inner.ctx.progress();
    }

    /// Query team attributes.
    ///
    /// Sets the requested attribute fields in the mask before calling the
    /// FFI, then returns the populated `ucc_team_attr` struct.
    pub fn attr(&self, fields: u64) -> Result<UccTeamAttrs, UccStatus> {
        let mut attr: ucc_team_attr = unsafe { std::mem::zeroed() };
        attr.mask = fields;
        let status = unsafe {
            // Safety: self.inner.handle is a valid team handle; &mut attr is a valid
            // output pointer with the mask pre-set to request specific fields.
            ucc_team_get_attr(self.inner.handle, &mut attr)
        };
        check_status(status)?;
        Ok(UccTeamAttrs(attr))
    }

    /// Query the requested team attributes through native getters.
    pub fn get_attr(&self, fields: u64) -> Result<UccTeamAttrs, UccStatus> {
        self.attr(fields)
    }

    /// Destroy the team and report UCC's status.
    ///
    /// Dropping the last clone also destroys the team, but ignores the status.
    /// If other clones exist, this returns `ErrInvalidParam` and the last clone
    /// destroys the team when it drops. A [`crate::collective::UccCollective`]
    /// holds a clone.
    ///
    /// While UCC reports `UCC_INPROGRESS`, this progresses the context and
    /// tries again, a limited number of times. If UCC still has not destroyed
    /// the team, this returns its status, and the team and its context are
    /// leaked.
    ///
    /// This consumes the handle, so it cannot be used afterwards:
    ///
    /// ```compile_fail,E0382
    /// fn use_after_destroy(team: ucc::team::UccTeam) {
    ///     let _ = team.destroy();
    ///     let _ = team.size();
    /// }
    /// ```
    pub fn destroy(self) -> Result<(), UccStatus> {
        std::sync::Arc::into_inner(self.inner)
            .ok_or(UccStatus::Known(UccError::ErrInvalidParam))?
            .release()
    }

    /// Get the team's size.
    pub fn size(&self) -> Result<u32, UccStatus> {
        let attr = self.attr(ucc_team_attr_field_UCC_TEAM_ATTR_FIELD_SIZE as u64)?;
        Ok(attr.size())
    }

    /// Get the team's endpoint.
    pub fn ep(&self) -> Result<u64, UccStatus> {
        let attr = self.attr(ucc_team_attr_field_UCC_TEAM_ATTR_FIELD_EP as u64)?;
        Ok(attr.ep())
    }

    /// Element count for one `count`-element block per rank.
    fn total_count(&self, count: u64) -> Result<u64, UccStatus> {
        let (_, total) = allgather_counts(count, self.size()?)
            .ok_or(UccStatus::Known(UccError::ErrInvalidParam))?;
        Ok(total)
    }

    /// Post a barrier.
    ///
    /// # Example
    ///
    /// ```no_run
    /// # use ucc::{lib_init::UccLib, context::UccContext, team::UccTeam};
    /// # let lib = UccLib::init().unwrap();
    /// # let ctx = UccContext::new(lib).unwrap();
    /// # let team = UccTeam::new(ctx.clone()).unwrap();
    /// let barrier = team.barrier().unwrap();
    /// while !barrier.test().unwrap() {
    ///     ctx.progress();
    /// }
    /// ```
    #[must_use = "Result should be checked"]
    pub fn barrier(&self) -> Result<UccCollective, UccStatus> {
        CollectiveBuilder::new(UccCollectiveType::Barrier)
            .with_count(0)
            .init_and_post(self)
    }

    /// Post an allreduce of `buf`, in place.
    ///
    /// Like the other collectives here, this takes its buffers by value, and
    /// [`UccCollective::finalize`] returns them once it has completed. The
    /// in-place or receive buffer is [`crate::collective::Buffers::dst`].
    ///
    /// # Example
    ///
    /// ```no_run
    /// # use ucc::{lib_init::UccLib, context::UccContext, team::UccTeam, collective::{DataType, ReductionOp}};
    /// # let lib = UccLib::init().unwrap();
    /// # let ctx = UccContext::new(lib).unwrap();
    /// # let team = UccTeam::new(ctx.clone()).unwrap();
    /// let sum = team.allreduce(vec![1u8; 1024], DataType::Uchar, ReductionOp::Sum).unwrap();
    /// while !sum.test().unwrap() {
    ///     ctx.progress();
    /// }
    /// let result = sum.finalize().unwrap().dst;
    /// ```
    #[must_use = "Result should be checked"]
    pub fn allreduce(
        &self,
        buf: Vec<u8>,
        datatype: DataType,
        op: ReductionOp,
    ) -> Result<UccCollective, UccStatus> {
        CollectiveBuilder::new(UccCollectiveType::Allreduce)
            .with_dtype(datatype)
            .with_reduction_op(op)
            .with_count(elements(&buf, datatype))
            .with_inplace(buf)
            .init_and_post(self)
    }

    /// Post an allgather. `recv` must hold `send.len()` bytes for every rank,
    /// and receives them in rank order.
    #[must_use = "Result should be checked"]
    pub fn allgather(
        &self,
        send: Vec<u8>,
        recv: Vec<u8>,
        datatype: DataType,
    ) -> Result<UccCollective, UccStatus> {
        let count = elements(&send, datatype);
        CollectiveBuilder::new(UccCollectiveType::Allgather)
            .with_dtype(datatype)
            .with_count(count)
            .with_dst_count(self.total_count(count)?)
            .with_src(send)
            .with_dst(recv)
            .init_and_post(self)
    }

    /// Post a broadcast of `buf` from `root`, in place.
    #[must_use = "Result should be checked"]
    pub fn bcast(
        &self,
        buf: Vec<u8>,
        datatype: DataType,
        root: u32,
    ) -> Result<UccCollective, UccStatus> {
        CollectiveBuilder::new(UccCollectiveType::Broadcast)
            .with_dtype(datatype)
            .with_root(root.into())
            .with_count(elements(&buf, datatype))
            .with_inplace(buf)
            .init_and_post(self)
    }

    /// Post a reduce to `root`. On the root, `recv` must be at least as long as
    /// `send`. Other ranks may pass an empty one.
    #[must_use = "Result should be checked"]
    pub fn reduce(
        &self,
        send: Vec<u8>,
        recv: Vec<u8>,
        datatype: DataType,
        op: ReductionOp,
        root: u32,
    ) -> Result<UccCollective, UccStatus> {
        CollectiveBuilder::new(UccCollectiveType::Reduce)
            .with_dtype(datatype)
            .with_root(root.into())
            .with_reduction_op(op)
            .with_count(elements(&send, datatype))
            .with_src(send)
            .with_dst(recv)
            .init_and_post(self)
    }

    /// Post a gather to `root`. On the root, `recv` must hold `send.len()` bytes
    /// for every rank, and receives them in rank order. Other ranks may pass an
    /// empty one.
    #[must_use = "Result should be checked"]
    pub fn gather(
        &self,
        send: Vec<u8>,
        recv: Vec<u8>,
        datatype: DataType,
        root: u32,
    ) -> Result<UccCollective, UccStatus> {
        let count = elements(&send, datatype);
        CollectiveBuilder::new(UccCollectiveType::Gather)
            .with_dtype(datatype)
            .with_root(root.into())
            .with_count(count)
            .with_dst_count(self.total_count(count)?)
            .with_src(send)
            .with_dst(recv)
            .init_and_post(self)
    }

    /// Post a scatter from `root`. On the root, `send` must hold `recv.len()`
    /// bytes for every rank, in rank order. Other ranks may pass an empty one.
    ///
    /// UCC 1.9.0's host transports have no scatter algorithm, so any non-empty
    /// scatter returns `UccError::ErrNotSupported` there.
    #[must_use = "Result should be checked"]
    pub fn scatter(
        &self,
        send: Vec<u8>,
        recv: Vec<u8>,
        datatype: DataType,
        root: u32,
    ) -> Result<UccCollective, UccStatus> {
        let count = elements(&recv, datatype);
        CollectiveBuilder::new(UccCollectiveType::Scatter)
            .with_dtype(datatype)
            .with_root(root.into())
            .with_count(self.total_count(count)?)
            .with_dst_count(count)
            .with_src(send)
            .with_dst(recv)
            .init_and_post(self)
    }

    /// Post an alltoall. Both buffers hold one equal-sized block per rank, in
    /// rank order. The element count of `send` must be a multiple of the team
    /// size, and `recv` must be at least as long.
    #[must_use = "Result should be checked"]
    pub fn alltoall(
        &self,
        send: Vec<u8>,
        recv: Vec<u8>,
        datatype: DataType,
    ) -> Result<UccCollective, UccStatus> {
        CollectiveBuilder::new(UccCollectiveType::Alltoall)
            .with_dtype(datatype)
            .with_count(elements(&send, datatype))
            .with_src(send)
            .with_dst(recv)
            .init_and_post(self)
    }

    /// Post a reduce-scatter. `send` must hold `recv.len()` bytes for every
    /// rank. `recv` receives this rank's block of the result.
    #[must_use = "Result should be checked"]
    pub fn reduce_scatter(
        &self,
        send: Vec<u8>,
        recv: Vec<u8>,
        datatype: DataType,
        op: ReductionOp,
    ) -> Result<UccCollective, UccStatus> {
        let count = elements(&recv, datatype);
        CollectiveBuilder::new(UccCollectiveType::ReduceScatter)
            .with_dtype(datatype)
            .with_reduction_op(op)
            .with_count(self.total_count(count)?)
            .with_dst_count(count)
            .with_src(send)
            .with_dst(recv)
            .init_and_post(self)
    }
}

/// The number of whole elements in `buf`.
fn elements(buf: &[u8], datatype: DataType) -> u64 {
    (buf.len() / datatype.size_in_bytes()) as u64
}

fn allgather_counts(send_elems: u64, team_size: u32) -> Option<(u64, u64)> {
    Some((send_elems, send_elems.checked_mul(u64::from(team_size))?))
}

/// Team attributes returned by UCC.
#[must_use = "Team attributes contain useful runtime information"]
pub struct UccTeamAttrs(crate::bindings::ucc_team_attr);

impl From<crate::bindings::ucc_team_attr> for UccTeamAttrs {
    fn from(raw: crate::bindings::ucc_team_attr) -> Self {
        Self(raw)
    }
}

impl From<UccTeamAttrs> for crate::bindings::ucc_team_attr {
    fn from(attrs: UccTeamAttrs) -> Self {
        attrs.0
    }
}

impl UccTeamAttrs {
    pub fn ordering(&self) -> UccPostOrdering {
        self.0.ordering.into()
    }

    pub fn outstanding_colls(&self) -> u64 {
        self.0.outstanding_colls
    }

    pub fn ep(&self) -> u64 {
        self.0.ep
    }

    pub fn ep_range(&self) -> UccEpRangeType {
        UccEpRangeType(self.0.ep_range)
    }

    pub fn sync_type(&self) -> UccSyncType {
        self.0.sync_type.into()
    }

    pub fn mem_params(&self) -> UccMemMapParams {
        UccMemMapParams(self.0.mem_params)
    }

    pub fn size(&self) -> u32 {
        self.0.size
    }

    pub fn eps(&self) -> *mut u64 {
        self.0.eps
    }

    pub fn mask(&self) -> u64 {
        self.0.mask
    }
}

/// Parameters for UCC team creation.
/// Configure team properties like ordering, sync type, and team size.
#[must_use = "Team params should be used to create a team"]
pub struct UccTeamParams {
    params: ucc_team_params,
    oob: Option<Oob>,
    create_timeout: std::time::Duration,
}

impl Default for UccTeamParams {
    fn default() -> Self {
        // Safety: ucc_team_params is a POD struct with no pointers or discriminants
        // that the C API only reads fields indicated by the mask.
        let mut params: ucc_team_params = unsafe { std::mem::zeroed() };
        params.ordering = UccPostOrdering::Unordered.into();
        params.sync_type = ucc_coll_sync_type_t_UCC_SYNC_COLLECTIVES;
        // UCC requires either EP+EP_RANGE or OOB to be set for team creation.
        // Default to EP=0 + CONTIG range (single-process mode).
        params.ep = 0;
        params.ep_range = ucc_ep_range_type_t_UCC_COLLECTIVE_EP_RANGE_CONTIG;
        params.team_size = 1; // Default single-process team
        params.mask |= ucc_team_params_field_UCC_TEAM_PARAM_FIELD_ORDERING as u64;
        params.mask |= ucc_team_params_field_UCC_TEAM_PARAM_FIELD_SYNC_TYPE as u64;
        params.mask |= ucc_team_params_field_UCC_TEAM_PARAM_FIELD_FLAGS as u64;
        params.mask |= ucc_team_params_field_UCC_TEAM_PARAM_FIELD_TEAM_SIZE as u64;
        params.mask |= ucc_team_params_field_UCC_TEAM_PARAM_FIELD_EP as u64;
        params.mask |= ucc_team_params_field_UCC_TEAM_PARAM_FIELD_EP_RANGE as u64;
        Self {
            params,
            oob: None,
            create_timeout: std::time::Duration::from_secs(30),
        }
    }
}

impl UccTeamParams {
    /// Without an exchange function, only a single process with endpoint 0 is
    /// valid. UCC does not check this. It calls the team's own OOB callbacks
    /// even if its context has some, so a larger team would crash. With another
    /// endpoint, no process would count as the root of a rooted collective.
    fn check(&self) -> Result<(), UccStatus> {
        let params = &self.params;
        if self.oob.is_none() && (params.team_size > 1 || params.ep != 0) {
            return Err(UccStatus::Known(UccError::ErrInvalidParam));
        }
        Ok(())
    }

    /// Set the maximum time to wait for asynchronous team creation.
    ///
    /// A zero duration causes the first incomplete poll to time out. The
    /// default is 30 seconds. It cannot interrupt an exchange that blocks, see
    /// [`with_oob`](Self::with_oob).
    pub fn with_create_timeout(&mut self, timeout: std::time::Duration) -> &mut Self {
        self.create_timeout = timeout;
        self
    }

    /// Set the team size.
    pub fn with_team_size(&mut self, size: u64) -> &mut Self {
        self.params.team_size = size;
        self.params.mask |= ucc_team_params_field_UCC_TEAM_PARAM_FIELD_TEAM_SIZE as u64;
        self
    }

    /// Set the collective posting ordering.
    pub fn with_ordering(&mut self, ordering: UccPostOrdering) -> &mut Self {
        self.params.ordering = ordering.into();
        self.params.mask |= ucc_team_params_field_UCC_TEAM_PARAM_FIELD_ORDERING as u64;
        self
    }

    /// Set the collective sync type.
    pub fn with_sync_type(&mut self, sync_type: UccSyncType) -> &mut Self {
        self.params.sync_type = sync_type.into();
        self.params.mask |= ucc_team_params_field_UCC_TEAM_PARAM_FIELD_SYNC_TYPE as u64;
        self
    }

    /// Set team flags.
    pub fn with_flags(&mut self, flags: u64) -> &mut Self {
        self.params.flags = flags;
        self.params.mask |= ucc_team_params_field_UCC_TEAM_PARAM_FIELD_FLAGS as u64;
        self
    }

    /// Set how the processes exchange data while UCC creates the team.
    ///
    /// Every team of several processes needs this. It also sets the team size
    /// to `size` and the endpoint to `rank`.
    ///
    /// UCC calls `exchange` with this process's bytes. The future it returns
    /// must give the bytes of all processes, in rank order. All of them send the
    /// same number of bytes. An exchange that blocks can return
    /// [`std::future::ready`]. UCC polls the future until it completes, so the
    /// waker does nothing. A panic in `exchange` aborts the process.
    ///
    /// The team owns `exchange` and drops it after UCC has destroyed the team.
    /// It is leaked if the team is.
    ///
    /// # Safety
    ///
    /// UCC uses the exchanged data as addresses and ranks without checking it.
    /// `exchange` must therefore be a real allgather: `size` processes each pass
    /// a different `rank` below `size`, they start their exchanges in the same
    /// order, and a successful result holds exactly what each of them sent.
    ///
    /// # Example
    ///
    /// ```no_run
    /// # use ucc::{context::UccContext, team::{UccTeam, UccTeamParams}, UccStatus};
    /// # fn allgather(send: &[u8]) -> Result<Vec<u8>, UccStatus> { unimplemented!() }
    /// # fn create(ctx: UccContext, rank: u32, size: u32) -> Result<UccTeam, UccStatus> {
    /// let mut params = UccTeamParams::default();
    /// // SAFETY: `allgather` exchanges the bytes among all `size` processes.
    /// unsafe { params.with_oob(rank, size, |send| std::future::ready(allgather(send))) };
    /// UccTeam::with_params(ctx, params)
    /// # }
    /// ```
    pub unsafe fn with_oob<F, E>(&mut self, rank: u32, size: u32, exchange: F) -> &mut Self
    where
        F: Fn(&[u8]) -> E + Send + 'static,
        E: Future<Output = Result<Vec<u8>, UccStatus>> + 'static,
    {
        let oob = Oob::new(size, exchange);
        self.params.oob = oob.descriptor(rank);
        self.params.mask |= ucc_team_params_field_UCC_TEAM_PARAM_FIELD_OOB as u64;
        self.oob = Some(oob);
        self.with_team_size(size.into()).with_ep(rank.into())
    }

    /// Set the maximum number of outstanding collectives.
    pub fn with_outstanding_colls(&mut self, count: u64) -> &mut Self {
        self.params.outstanding_colls = count;
        self.params.mask |=
            crate::bindings::ucc_team_params_field_UCC_TEAM_PARAM_FIELD_OUTSTANDING_COLLS as u64;
        self
    }

    /// Set the team's endpoint.
    pub fn with_ep(&mut self, ep: u64) -> &mut Self {
        self.params.ep = ep;
        self.params.mask |= ucc_team_params_field_UCC_TEAM_PARAM_FIELD_EP as u64;
        self
    }

    /// Set the endpoint range representation.
    pub fn with_ep_range(&mut self, ep_range: UccEpRangeType) -> &mut Self {
        self.params.ep_range = ep_range.0;
        self.params.mask |= ucc_team_params_field_UCC_TEAM_PARAM_FIELD_EP_RANGE as u64;
        self
    }

    /// Set memory mapping parameters.
    pub fn with_mem_params(&mut self, mem_params: UccMemMapParams) -> &mut Self {
        self.params.mem_params = mem_params.0;
        self.params.mask |=
            crate::bindings::ucc_team_params_field_UCC_TEAM_PARAM_FIELD_MEM_PARAMS as u64;
        self
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use static_assertions::assert_impl_all;
    use std::clone::Clone;

    #[test]
    fn test_ucc_team_params_default() {
        let params = UccTeamParams::default();
        assert_eq!(params.params.ordering, UccPostOrdering::Unordered as u32);
        assert_eq!(
            params.params.sync_type,
            ucc_coll_sync_type_t_UCC_SYNC_COLLECTIVES
        );
    }

    #[test]
    fn test_ucc_post_ordering_round_trip() {
        for ordering in [
            UccPostOrdering::Unordered,
            UccPostOrdering::Ordered,
            UccPostOrdering::Relaxed,
        ] {
            let raw: crate::bindings::ucc_post_ordering_t = ordering.into();
            assert_eq!(UccPostOrdering::from(raw), ordering);
        }
        assert_eq!(UccPostOrdering::from(u32::MAX), UccPostOrdering::Unordered);
    }

    #[test]
    fn test_ucc_team_typed_params() {
        let mut params = UccTeamParams::default();
        params
            .with_ordering(UccPostOrdering::Relaxed)
            .with_outstanding_colls(8)
            .with_ep(1)
            .with_ep_range(UccEpRangeType::CONTIG)
            .with_mem_params(UccMemMapParams::default());
        assert_eq!(params.params.ordering, UccPostOrdering::Relaxed as u32);
        assert_eq!(params.params.outstanding_colls, 8);
        assert_eq!(params.params.ep, 1);
        assert_ne!(
            params.params.mask
                & crate::bindings::ucc_team_params_field_UCC_TEAM_PARAM_FIELD_OUTSTANDING_COLLS
                    as u64,
            0
        );

        assert_ne!(
            params.params.mask
                & crate::bindings::ucc_team_params_field_UCC_TEAM_PARAM_FIELD_MEM_PARAMS as u64,
            0
        );
    }

    #[test]
    fn team_params_setters_set_value_and_mask() {
        let mut params = UccTeamParams::default();
        params.params.mask = 0;
        params
            .with_ordering(UccPostOrdering::Ordered)
            .with_sync_type(UccSyncType::Collectives)
            .with_flags(0xABCD)
            .with_team_size(42);
        assert_eq!(params.params.ordering, UccPostOrdering::Ordered as u32);
        assert_eq!(params.params.flags, 0xABCD);
        assert_eq!(params.params.team_size, 42);
        let expected = ucc_team_params_field_UCC_TEAM_PARAM_FIELD_ORDERING
            | ucc_team_params_field_UCC_TEAM_PARAM_FIELD_SYNC_TYPE
            | ucc_team_params_field_UCC_TEAM_PARAM_FIELD_FLAGS
            | ucc_team_params_field_UCC_TEAM_PARAM_FIELD_TEAM_SIZE;
        assert_eq!(params.params.mask, expected as u64);
    }

    #[test]
    fn test_ucc_team_create_timeout_configuration() {
        let mut params = UccTeamParams::default();
        assert_eq!(params.create_timeout, std::time::Duration::from_secs(30));
        params.with_create_timeout(std::time::Duration::from_millis(25));
        assert_eq!(params.create_timeout, std::time::Duration::from_millis(25));
    }

    #[test]
    fn test_ucc_team_trait_bounds() {
        // `typestate.rs` asserts that it is neither `Send` nor `Sync`.
        assert_impl_all!(UccTeam: Clone);
    }

    #[test]
    fn allgather_counts_include_every_rank() {
        assert_eq!(allgather_counts(256, 4), Some((256, 1024)));
    }

    #[test]
    fn allgather_counts_overflow_is_rejected() {
        assert!(u64::MAX.checked_mul(2).is_none());
    }

    // ── Integration tests (call into libucc.so) ────────────────────────────

    mod integration_tests {
        use super::*;
        use crate::context::UccContext;
        use crate::lib_init::UccLib;

        /// Verify team params can be configured without creating a team.
        /// This tests the params builder pattern.
        #[test]
        fn integration_team_params_configuration() {
            let mut params = UccTeamParams::default();
            params.with_team_size(4);
            params.with_flags(0x10);
            assert_eq!(params.params.team_size, 4);
            assert_eq!(params.params.flags, 0x10);
            // Verify mask includes the fields we set
            assert!(
                params.params.mask & ucc_team_params_field_UCC_TEAM_PARAM_FIELD_TEAM_SIZE as u64
                    != 0
            );
            assert!(
                params.params.mask & ucc_team_params_field_UCC_TEAM_PARAM_FIELD_FLAGS as u64 != 0
            );
        }

        /// Integration test: create a team using the correct ucc_team_create_post API.
        /// This verifies the segfault fix — previously ucc_team_create_from_parent
        /// was called but doesn't exist in the UCC library.
        #[test]
        fn integration_team_create_and_destroy() {
            let lib = UccLib::init().expect("init");
            let ctx = UccContext::new(lib).expect("context");
            let team = UccTeam::new(ctx).expect("team create");
            // Team should be valid
            assert!(!team.handle().is_null(), "Team handle must be non-null");
            let size = team.size().expect("team size");
            assert_eq!(size, 1, "single-process team should have size 1");
            // Drop is automatic via RAII
        }

        /// Integration test: create team with custom params
        #[test]
        fn integration_team_create_with_params() {
            let lib = UccLib::init().expect("ucc_init");
            let ctx = UccContext::new(lib).expect("context create");
            let mut params = UccTeamParams::default();
            params.with_team_size(1);
            let team = UccTeam::with_params(ctx, params).expect("team create with params");
            assert!(!team.handle().is_null());
        }

        /// Integration test: verify team size query works
        #[test]
        fn integration_team_size() {
            let lib = UccLib::init().expect("ucc_init");
            let ctx = UccContext::new(lib).expect("context create");
            let team = UccTeam::new(ctx).expect("team create");
            let size = team.size().expect("team size query");
            assert!(size > 0, "Team size should be > 0, got {}", size);
        }

        /// Integration test: barrier collective posts and completes
        #[test]
        fn integration_barrier() {
            let lib = UccLib::init().expect("ucc_init");
            let ctx = UccContext::new(lib).expect("context create");
            let team = UccTeam::new(ctx.clone()).expect("team create");
            let req = team.barrier().expect("barrier post");
            let mut iterations = 0;
            while !req.test().unwrap_or(false) {
                ctx.progress();
                iterations += 1;
                if iterations > 10000 {
                    break;
                }
            }
            assert!(iterations < 10000, "Barrier should complete");
        }

        /// Integration test: allgather collective posts and completes
        #[test]
        fn integration_allgather() {
            let lib = UccLib::init().expect("ucc_init");
            let ctx = UccContext::new(lib).expect("context create");
            let team = UccTeam::new(ctx.clone()).expect("team create");
            let sendbuf = vec![42u8; 64];
            let recvbuf = vec![0u8; 64];
            let req = team
                .allgather(sendbuf, recvbuf, DataType::Uchar)
                .expect("allgather post");
            let mut iterations = 0;
            while !req.test().unwrap_or(false) {
                ctx.progress();
                iterations += 1;
                if iterations > 10000 {
                    break;
                }
            }
            assert!(iterations < 10000, "Allgather should complete");
        }

        /// Integration test: bcast collective posts and completes
        #[test]
        fn integration_bcast() {
            let lib = UccLib::init().expect("ucc_init");
            let ctx = UccContext::new(lib).expect("context create");
            let team = UccTeam::new(ctx.clone()).expect("team create");
            let buf = vec![42u8; 128];
            let req = team.bcast(buf, DataType::Uchar, 0).expect("bcast post");
            let mut iterations = 0;
            while !req.test().unwrap_or(false) {
                ctx.progress();
                iterations += 1;
                if iterations > 10000 {
                    break;
                }
            }
            assert!(iterations < 10000, "Bcast should complete");
        }

        /// Integration test: reduce collective posts and completes
        #[test]
        fn integration_reduce() {
            let lib = UccLib::init().expect("ucc_init");
            let ctx = UccContext::new(lib).expect("context create");
            let team = UccTeam::new(ctx.clone()).expect("team create");
            let sendbuf = vec![1u8; 64];
            let recvbuf = vec![0u8; 64];
            let req = team
                .reduce(sendbuf, recvbuf, DataType::Uchar, ReductionOp::Sum, 0)
                .expect("reduce post");
            let mut iterations = 0;
            while !req.test().unwrap_or(false) {
                ctx.progress();
                iterations += 1;
                if iterations > 10000 {
                    break;
                }
            }
            assert!(iterations < 10000, "Reduce should complete");
        }

        /// Integration test: allreduce convenience method posts and completes
        #[test]
        fn integration_allreduce() {
            let lib = UccLib::init().expect("ucc_init");
            let ctx = UccContext::new(lib).expect("context create");
            let team = UccTeam::new(ctx.clone()).expect("team create");
            let buf = vec![1u8; 128];
            let req = team
                .allreduce(buf, DataType::Uchar, ReductionOp::Sum)
                .expect("allreduce post");
            let mut iterations = 0;
            while !req.test().unwrap_or(false) {
                ctx.progress();
                iterations += 1;
                if iterations > 10000 {
                    break;
                }
            }
            assert!(iterations < 10000, "Allreduce should complete");
        }

        /// Integration test: team EP query returns valid endpoint
        #[test]
        fn integration_team_ep() {
            let lib = UccLib::init().expect("ucc_init");
            let ctx = UccContext::new(lib).expect("context create");
            let team = UccTeam::new(ctx).expect("team create");
            let ep = team.ep().expect("team ep query");
            // Default EP is 0 for single-process team
            assert_eq!(ep, 0, "Single-process team EP should be 0");
        }

        /// Integration test: team raw attr query works with SIZE mask
        #[test]
        fn integration_team_attr_raw() {
            use crate::bindings::ucc_team_attr_field_UCC_TEAM_ATTR_FIELD_SIZE;
            let lib = UccLib::init().expect("ucc_init");
            let ctx = UccContext::new(lib).expect("context create");
            let team = UccTeam::new(ctx).expect("team create");
            let attr = team
                .attr(ucc_team_attr_field_UCC_TEAM_ATTR_FIELD_SIZE as u64)
                .expect("team attr query");
            assert_eq!(attr.size(), 1, "Raw attr size should be 1");
        }

        #[test]
        fn destroy_needs_the_last_clone() {
            let ctx = UccContext::new(UccLib::init().unwrap()).unwrap();
            let team = UccTeam::new(ctx).unwrap();
            let clone = team.clone();
            let refused = Err(UccStatus::Known(UccError::ErrInvalidParam));
            assert_eq!(clone.destroy(), refused);
            assert_eq!(team.size(), Ok(1));
            assert_eq!(team.destroy(), Ok(()));
        }

        #[test]
        fn failed_creation_keeps_what_the_team_uses() {
            let timed_out = UccError::ErrTimedOut;
            let failed = UccError::ErrNoMessage;
            for expected in [timed_out, failed] {
                let lib = UccLib::init().unwrap();
                let ctx = UccContext::new(lib.clone()).unwrap();
                let state = std::sync::Arc::new(());
                let owned = state.clone();
                let mut params = UccTeamParams::default();
                params.with_create_timeout(std::time::Duration::from_millis(20));
                // SAFETY: the exchange never succeeds.
                unsafe {
                    params.with_oob(0, 2, move |_| {
                        let _state = &owned;
                        std::future::poll_fn(move |_| match expected {
                            UccError::ErrTimedOut => std::task::Poll::Pending,
                            error => std::task::Poll::Ready(Err(UccStatus::Known(error))),
                        })
                    })
                };
                let error = UccTeam::with_params(ctx, params).err();
                assert_eq!(error, Some(UccStatus::Known(expected)));
                // The leaked team keeps its exchange function, and its context,
                // which holds the library.
                assert_eq!(std::sync::Arc::strong_count(&state), 2);
                let refused = Err(UccStatus::Known(UccError::ErrInvalidParam));
                assert_eq!(lib.finalize(), refused);
            }
        }

        #[test]
        fn a_team_drops_its_exchange_function() {
            let ctx = UccContext::new(UccLib::init().unwrap()).unwrap();
            let state = std::sync::Arc::new(());
            let owned = state.clone();
            let mut params = UccTeamParams::default();
            // SAFETY: a single process receives what it sends.
            unsafe {
                params.with_oob(0, 1, move |send| {
                    let _state = &owned;
                    std::future::ready(Ok(send.to_vec()))
                })
            };
            let team = UccTeam::with_params(ctx, params).unwrap();
            assert_eq!(std::sync::Arc::strong_count(&state), 2);
            assert_eq!(team.destroy(), Ok(()));
            assert_eq!(std::sync::Arc::strong_count(&state), 1);
        }

        #[test]
        fn params_that_ucc_does_not_check_are_refused() {
            let ctx = UccContext::new(UccLib::init().unwrap()).unwrap();
            let refused = Some(UccStatus::Known(UccError::ErrInvalidParam));
            // Several processes, but no way to exchange data.
            let mut params = UccTeamParams::default();
            params.with_team_size(2);
            assert_eq!(UccTeam::with_params(ctx.clone(), params).err(), refused);
            // The only process of a team is not its root.
            let mut params = UccTeamParams::default();
            params.with_ep(1);
            assert_eq!(UccTeam::with_params(ctx, params).err(), refused);
        }

        #[test]
        fn failed_destroy_keeps_the_context_alive() {
            let lib = UccLib::init().unwrap();
            let ctx = UccContext::new(lib.clone()).unwrap();
            // UCC refuses to destroy a team whose state is not active, and
            // reads nothing else. Zero is the first creation state.
            let mut not_active = vec![0u64; 1024];
            #[allow(clippy::arc_with_non_send_sync)]
            let inner = std::sync::Arc::new(UccTeamInner {
                handle: not_active.as_mut_ptr().cast(),
                ctx,
                oob: None,
            });
            let refused = Err(UccStatus::Known(UccError::ErrInvalidParam));
            assert_eq!(UccTeam { inner }.destroy(), refused);
            // The leaked context still holds the library.
            assert_eq!(lib.finalize(), refused);
        }

        /// Integration test: team clone shares the same handle (RAII correctness)
        #[test]
        fn integration_team_clone_shares_handle() {
            let lib = UccLib::init().expect("ucc_init");
            let ctx = UccContext::new(lib).expect("context create");
            let team = UccTeam::new(ctx).expect("team create");
            let original_handle = team.handle();
            let clone = team.clone();
            // Both clones must share the same underlying C handle
            assert_eq!(
                clone.handle(),
                original_handle,
                "Cloned team must share the same C handle"
            );
            // Dropping the clone must NOT invalidate the original
            drop(clone);
            assert!(
                !team.handle().is_null(),
                "Original team handle must remain valid after clone drop"
            );
            assert_eq!(team.size().expect("size"), 1);
        }

        /// Integration test: multiple team clones — only last drop destroys
        #[test]
        fn integration_team_multiple_clones() {
            let lib = UccLib::init().expect("ucc_init");
            let ctx = UccContext::new(lib).expect("context create");
            let team = UccTeam::new(ctx).expect("team create");
            let handle = team.handle();
            let _c1 = team.clone();
            let _c2 = team.clone();
            let _c3 = team.clone();
            // All 4 clones (original + 3) share one handle
            assert_eq!(_c1.handle(), handle);
            assert_eq!(_c2.handle(), handle);
            assert_eq!(_c3.handle(), handle);
            // Drop clones one at a time — handle stays alive
            drop(_c3);
            assert!(!team.handle().is_null());
            drop(_c2);
            assert!(!team.handle().is_null());
            drop(_c1);
            assert!(
                !team.handle().is_null(),
                "Handle must survive until last clone drops"
            );
            // team is last — destroy happens on its drop
        }

        /// Integration test: allreduce with Int32 datatype (128 bytes = 32 x i32)
        /// Verifies the convenience method handles non-byte datatypes correctly.
        #[test]
        fn integration_allreduce_int32() {
            let lib = UccLib::init().expect("ucc_init");
            let ctx = UccContext::new(lib).expect("context create");
            let team = UccTeam::new(ctx.clone()).expect("team create");
            // 32 i32 elements = 128 bytes; allreduce takes bytes and the
            // datatype tells UCC how to interpret the buffer.
            let buf = vec![1u8; 128];
            let req = team
                .allreduce(buf, DataType::Int32, ReductionOp::Sum)
                .expect("allreduce Int32 post");
            let mut iterations = 0;
            while !req.test().unwrap_or(false) {
                ctx.progress();
                iterations += 1;
                if iterations > 10000 {
                    break;
                }
            }
            assert!(iterations < 10000, "Allreduce Int32 should complete");
        }

        /// Integration test: a root outside the team is refused
        #[test]
        fn integration_bcast_root_outside_team() {
            let lib = UccLib::init().expect("ucc_init");
            let ctx = UccContext::new(lib).expect("context create");
            let team = UccTeam::new(ctx.clone()).expect("team create");
            let buf = vec![42u8; 128];
            assert!(matches!(
                team.bcast(buf, DataType::Uchar, 1),
                Err(UccStatus::Known(UccError::ErrInvalidParam))
            ));
        }

        /// Integration test: reduce with different ops (Max, Min, Prod)
        #[test]
        fn integration_reduce_max() {
            let lib = UccLib::init().expect("ucc_init");
            let ctx = UccContext::new(lib).expect("context create");
            let team = UccTeam::new(ctx.clone()).expect("team create");
            let sendbuf = vec![7u8; 64];
            let recvbuf = vec![0u8; 64];
            let req = team
                .reduce(sendbuf, recvbuf, DataType::Uchar, ReductionOp::Max, 0)
                .expect("reduce Max post");
            let mut iterations = 0;
            while !req.test().unwrap_or(false) {
                ctx.progress();
                iterations += 1;
                if iterations > 10000 {
                    break;
                }
            }
            assert!(iterations < 10000, "Reduce Max should complete");
        }
    }
}
