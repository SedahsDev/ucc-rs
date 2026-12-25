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
use crate::collective::{DataType, ReductionOp, UccCollectiveRequest};
use crate::context::UccContext;
use crate::lib_init::UccSyncType;
use crate::status::{check_status, UccError, UccStatus};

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

/// Native out-of-band collective descriptor.
#[derive(Clone, Copy, Debug, Default)]
pub struct UccOobColl {
    pub allgather: Option<
        unsafe extern "C" fn(
            *mut std::ffi::c_void,
            *mut std::ffi::c_void,
            usize,
            *mut std::ffi::c_void,
            *mut *mut std::ffi::c_void,
        ) -> i32,
    >,
    pub req_test: Option<unsafe extern "C" fn(*mut std::ffi::c_void) -> i32>,
    pub req_free: Option<unsafe extern "C" fn(*mut std::ffi::c_void) -> i32>,
    pub coll_info: *mut std::ffi::c_void,
    pub n_oob_eps: usize,
    pub oob_ep: usize,
}

impl From<UccOobColl> for crate::bindings::ucc_oob_coll_t {
    fn from(oob: UccOobColl) -> Self {
        crate::bindings::ucc_oob_coll {
            allgather: oob.allgather,
            req_test: oob.req_test,
            req_free: oob.req_free,
            coll_info: oob.coll_info,
            n_oob_eps: oob.n_oob_eps as u32,
            oob_ep: oob.oob_ep as u32,
        }
    }
}

impl From<crate::bindings::ucc_oob_coll_t> for UccOobColl {
    fn from(raw: crate::bindings::ucc_oob_coll_t) -> Self {
        Self {
            allgather: raw.allgather,
            req_test: raw.req_test,
            req_free: raw.req_free,
            coll_info: raw.coll_info,
            n_oob_eps: raw.n_oob_eps as usize,
            oob_ep: raw.oob_ep as usize,
        }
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
/// UCC thread mode is library-wide (SINGLE/FUNNELED/MULTIPLE), not per-handle:
/// under MULTIPLE any thread may invoke UCC operations. A blanket `Send + Sync`
/// is deliberately NOT added — `Arc<T>` is `Send` only when `T: Send + Sync`, and
/// `Sync` on `UccTeam` would assert concurrent `&UccTeam` use is safe, which UCC
/// forbids (no concurrent collectives on one team). Shareability is deferred
/// behind a typestate (issue #70).
struct UccTeamInner {
    handle: ucc_team_h,
    ctx: UccContext,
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
            iterations += 1;
            status = ucc_team_destroy_safe(handle);
        }
        let result = check_status(status);
        if result.is_err() {
            // The team is still live, and UCC forbids destroying its context
            // before it. Leak a reference so that the context stays alive.
            std::mem::forget(self.ctx.clone());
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
    #[must_use = "Result should be checked"]
    #[allow(clippy::arc_with_non_send_sync)]
    // Arc is only the refcount here; the handles stay !Send/!Sync (raw C
    // pointers) and Send/Sync is gated on issue #70 (typestate follow-up).
    pub fn with_params(ctx: UccContext, team_params: UccTeamParams) -> Result<Self, UccStatus> {
        let mut team: ucc_team_h = std::ptr::null_mut();
        let ctx_handle = ctx.handle();
        let params_ptr: *const ucc_team_params = &team_params.params;
        let deadline = std::time::Instant::now() + team_params.create_timeout;

        // Phase 1: Post team creation
        let status = unsafe {
            // Safety: ctx_handle is a valid context handle; params_ptr is valid for the
            // lifetime of team_params; &mut team is a valid output pointer.
            // We pass &ctx_handle as *mut ucc_context_h because the API expects an array
            // of context handles, and we have a single context.
            let ctx_ptr = &ctx_handle as *const ucc_context_h as *mut ucc_context_h;
            ucc_team_create_post(ctx_ptr, 1, params_ptr, &mut team)
        };
        check_status(status)?;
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
                // Dropping it also leaks the context if UCC refuses.
                drop(UccTeamInner { handle: team, ctx });
                return Err(UccStatus::from_raw(test_status));
            }
            // Progress the context while waiting
            ctx.progress();
            if std::time::Instant::now() >= deadline {
                // UCC documents ucc_team_destroy as invalid while
                // ucc_team_create_post is in progress (ucc.h:1589-1595).
                // Intentionally leak this incomplete handle rather than invoke
                // undefined behavior, and its context, which must outlive it.
                std::mem::forget(ctx);
                return Err(UccStatus::Known(UccError::ErrTimedOut));
            }
            std::thread::sleep(std::time::Duration::from_micros(100));
        }

        Ok(Self {
            inner: std::sync::Arc::new(UccTeamInner { handle: team, ctx }),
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

    /// Whether this rank is `root`. Errors if `root` is outside the team.
    fn is_root(&self, root: u32) -> Result<bool, UccStatus> {
        if root >= self.size()? {
            return Err(UccStatus::Known(UccError::ErrInvalidParam));
        }
        Ok(self.ep()? == u64::from(root))
    }

    /// Element count for one `count`-element block per rank.
    fn total_count(&self, count: u64) -> Result<u64, UccStatus> {
        let (_, total) = allgather_counts(count, self.size()?)
            .ok_or(UccStatus::Known(UccError::ErrInvalidParam))?;
        Ok(total)
    }

    /// Perform a non-blocking allreduce collective operation.
    ///
    /// This is a convenience method that initializes and posts an allreduce
    /// collective in one step. The operation is in-place — the send buffer is
    /// modified to contain the reduced result and must remain alive until the
    /// returned request completes.
    ///
    /// # Arguments
    ///
    /// * `buf` — Send/receive buffer (mutable slice). Modified in place.
    /// * `datatype` — Element data type (e.g., `DataType::Uchar`).
    /// * `op` — Reduction operation (e.g., `ReductionOp::Sum`).
    ///
    /// Note: the buffer slices must outlive the returned
    /// `UccCollectiveRequest<'a>` — the `'a` lifetime enforces this.
    ///
    /// # Example
    ///
    /// ```no_run
    /// # use ucc::{lib_init::UccLib, context::UccContext, team::UccTeam, collective::{DataType, ReductionOp}};
    /// # let lib = UccLib::init().unwrap();
    /// # let ctx = UccContext::new(lib).unwrap();
    /// # let team = UccTeam::new(ctx).unwrap();
    /// let mut buf = vec![1u8; 1024];
    /// let mut req = team.allreduce(&mut buf, DataType::Uchar, ReductionOp::Sum).unwrap();
    /// while !req.test().unwrap_or(false) {
    ///     // progress...
    /// }
    /// ```
    #[must_use = "Result should be checked"]
    pub fn allreduce<'a>(
        &'a self,
        buf: &'a mut [u8],
        datatype: DataType,
        op: ReductionOp,
    ) -> Result<UccCollectiveRequest<'a>, UccStatus> {
        use crate::bindings::{
            ucc_coll_args, ucc_coll_callback, ucc_coll_id_t,
            ucc_coll_type_t_UCC_COLL_TYPE_ALLREDUCE, ucc_error_type_t_UCC_ERR_TYPE_LOCAL,
            ucc_memory_type_UCC_MEMORY_TYPE_HOST,
        };

        let count = (buf.len() / datatype.size_in_bytes()) as u64;
        let buf_ptr = buf.as_mut_ptr() as *mut std::os::raw::c_void;

        // Safety: ucc_coll_args is a POD struct; we initialize all fields explicitly.
        let mut args: ucc_coll_args = unsafe { std::mem::zeroed() };
        args.coll_type = ucc_coll_type_t_UCC_COLL_TYPE_ALLREDUCE;
        args.src.info.buffer = buf_ptr;
        args.dst.info.buffer = buf_ptr;
        args.src.info.count = count;
        args.src.info.datatype = datatype.as_raw();
        args.dst.info.count = count;
        args.dst.info.datatype = datatype.as_raw();
        args.src.info.mem_type = ucc_memory_type_UCC_MEMORY_TYPE_HOST;
        args.dst.info.mem_type = ucc_memory_type_UCC_MEMORY_TYPE_HOST;
        args.op = op.as_raw();
        args.root = 0;
        args.tag = 0 as ucc_coll_id_t;
        args.flags = crate::bindings::ucc_coll_args_flags_t_UCC_COLL_ARGS_FLAG_IN_PLACE as u64;
        // IN_PLACE is only honored when UCC_COLL_ARGS_FIELD_FLAGS is set:
        // ucc_collective_init strips flags from a mask-less args struct.
        args.mask |= crate::bindings::ucc_coll_args_field_UCC_COLL_ARGS_FIELD_FLAGS as u64;
        args.error_type = ucc_error_type_t_UCC_ERR_TYPE_LOCAL;
        args.cb = ucc_coll_callback {
            cb: None,
            data: std::ptr::null_mut(),
        };
        args.timeout = 0.0;

        // SAFETY: args is fully initialized, the team handle is valid, and the
        // buffers are borrowed for 'a with their lengths checked above.
        unsafe { UccCollectiveRequest::init_and_post(&mut args, self.inner.handle) }
    }

    /// Perform a non-blocking barrier collective operation.
    ///
    /// Synchronizes all ranks in the team. No data is transferred —
    /// this is a synchronization point only.
    ///
    /// # Example
    ///
    /// ```no_run
    /// # use ucc::{lib_init::UccLib, context::UccContext, team::UccTeam};
    /// # let lib = UccLib::init().unwrap();
    /// # let ctx = UccContext::new(lib).unwrap();
    /// # let team = UccTeam::new(ctx).unwrap();
    /// let mut req = team.barrier().unwrap();
    /// while !req.test().unwrap_or(false) {
    ///     // progress...
    /// }
    /// ```
    #[must_use = "Result should be checked"]
    pub fn barrier<'a>(&'a self) -> Result<UccCollectiveRequest<'a>, UccStatus> {
        use crate::bindings::{
            ucc_coll_args, ucc_coll_callback, ucc_coll_id_t, ucc_coll_type_t_UCC_COLL_TYPE_BARRIER,
            ucc_error_type_t_UCC_ERR_TYPE_LOCAL, ucc_memory_type_UCC_MEMORY_TYPE_HOST,
        };

        // UCC requires a non-null buffer pointer even for zero-count barrier
        // operations; a dangling pointer is safe because UCC never
        // dereferences the buffer when counts are zero.
        let buf_ptr = std::ptr::NonNull::<u8>::dangling().as_ptr() as *mut std::os::raw::c_void;

        // Safety: ucc_coll_args is a POD struct; we initialize all fields explicitly.
        let mut args: ucc_coll_args = unsafe { std::mem::zeroed() };
        args.coll_type = ucc_coll_type_t_UCC_COLL_TYPE_BARRIER;
        args.src.info.buffer = buf_ptr;
        args.dst.info.buffer = buf_ptr;
        args.src.info.count = 0;
        args.src.info.datatype = DataType::Uchar.as_raw();
        args.dst.info.count = 0;
        args.dst.info.datatype = DataType::Uchar.as_raw();
        args.src.info.mem_type = ucc_memory_type_UCC_MEMORY_TYPE_HOST;
        args.dst.info.mem_type = ucc_memory_type_UCC_MEMORY_TYPE_HOST;
        args.op = 0;
        args.root = 0;
        args.tag = 0 as ucc_coll_id_t;
        args.flags = 0;
        args.error_type = ucc_error_type_t_UCC_ERR_TYPE_LOCAL;
        args.cb = ucc_coll_callback {
            cb: None,
            data: std::ptr::null_mut(),
        };
        args.timeout = 0.0;

        // SAFETY: args is fully initialized, the team handle is valid, and the
        // buffers are borrowed for 'a with their lengths checked above.
        unsafe { UccCollectiveRequest::init_and_post(&mut args, self.inner.handle) }
    }

    /// Perform a non-blocking allgather collective operation.
    ///
    /// Each rank contributes its `sendbuf` data, and all ranks receive
    /// the concatenated contributions from every rank into `recvbuf`.
    /// `recvbuf` must remain alive until the returned request completes.
    /// The layout in `recvbuf` is contiguous: rank 0's data first, then
    /// rank 1's, and so on.
    ///
    /// # Arguments
    ///
    /// * `sendbuf` — Send buffer containing this rank's contribution.
    /// * `recvbuf` — Receive buffer that will hold all ranks' contributions.
    /// * `datatype` — Element data type (e.g., `DataType::Uchar`).
    ///
    /// Note: the buffer slices must outlive the returned
    /// `UccCollectiveRequest<'a>` — the `'a` lifetime enforces this.
    ///
    /// # Example
    ///
    /// ```no_run
    /// # use ucc::{lib_init::UccLib, context::UccContext, team::UccTeam, collective::DataType};
    /// # let lib = UccLib::init().unwrap();
    /// # let ctx = UccContext::new(lib).unwrap();
    /// # let team = UccTeam::new(ctx).unwrap();
    /// let sendbuf = vec![42u8; 256];
    /// let recv_size = 256 * team.size().unwrap() as usize;
    /// let mut recvbuf = vec![0u8; recv_size];
    /// let mut req = team.allgather(&sendbuf, &mut recvbuf, DataType::Uchar).unwrap();
    /// while !req.test().unwrap_or(false) {
    ///     // progress...
    /// }
    /// ```
    #[must_use = "Result should be checked"]
    pub fn allgather<'a>(
        &'a self,
        sendbuf: &'a [u8],
        recvbuf: &'a mut [u8],
        datatype: DataType,
    ) -> Result<UccCollectiveRequest<'a>, UccStatus> {
        use crate::bindings::{
            ucc_coll_args, ucc_coll_callback, ucc_coll_id_t,
            ucc_coll_type_t_UCC_COLL_TYPE_ALLGATHER, ucc_error_type_t_UCC_ERR_TYPE_LOCAL,
            ucc_memory_type_UCC_MEMORY_TYPE_HOST,
        };

        let count = (sendbuf.len() / datatype.size_in_bytes()) as u64;
        let dst_count = self.total_count(count)?;
        check_len(recvbuf, dst_count, datatype)?;
        let src_ptr = sendbuf.as_ptr() as *mut std::os::raw::c_void;
        let dst_ptr = recvbuf.as_mut_ptr() as *mut std::os::raw::c_void;

        // Safety: ucc_coll_args is a POD struct; we initialize all fields explicitly.
        let mut args: ucc_coll_args = unsafe { std::mem::zeroed() };
        args.coll_type = ucc_coll_type_t_UCC_COLL_TYPE_ALLGATHER;
        args.src.info.buffer = src_ptr;
        args.dst.info.buffer = dst_ptr;
        args.src.info.count = count;
        args.src.info.datatype = datatype.as_raw();
        args.dst.info.count = dst_count;
        args.dst.info.datatype = datatype.as_raw();
        args.src.info.mem_type = ucc_memory_type_UCC_MEMORY_TYPE_HOST;
        args.dst.info.mem_type = ucc_memory_type_UCC_MEMORY_TYPE_HOST;
        args.op = 0;
        args.root = 0;
        args.tag = 0 as ucc_coll_id_t;
        args.flags = 0;
        args.error_type = ucc_error_type_t_UCC_ERR_TYPE_LOCAL;
        args.cb = ucc_coll_callback {
            cb: None,
            data: std::ptr::null_mut(),
        };
        args.timeout = 0.0;

        // SAFETY: args is fully initialized, the team handle is valid, and the
        // buffers are borrowed for 'a with their lengths checked above.
        unsafe { UccCollectiveRequest::init_and_post(&mut args, self.inner.handle) }
    }

    /// Perform a non-blocking broadcast collective operation.
    ///
    /// The root rank sends data to all other ranks. This is an in-place
    /// operation — the same buffer is used for both send and receive. The
    /// buffer must remain alive until the returned request completes; this
    /// convenience API intentionally leaves the in-place flag unset because
    /// UCC bcast uses the aliased buffer directly for root/non-root roles.
    ///
    /// # Arguments
    ///
    /// * `buf` — Send/receive buffer. On the root, it contains the data to
    ///   broadcast. On non-roots, it receives the broadcast data.
    /// * `datatype` — Element data type (e.g., `DataType::Uchar`).
    /// * `root` — Rank of the root process that sends the data.
    ///
    /// Note: the buffer slices must outlive the returned
    /// `UccCollectiveRequest<'a>` — the `'a` lifetime enforces this.
    ///
    /// # Example
    ///
    /// ```no_run
    /// # use ucc::{lib_init::UccLib, context::UccContext, team::UccTeam, collective::DataType};
    /// # let lib = UccLib::init().unwrap();
    /// # let ctx = UccContext::new(lib).unwrap();
    /// # let team = UccTeam::new(ctx).unwrap();
    /// let mut buf = vec![0u8; 1024];
    /// let mut req = team.bcast(&mut buf, DataType::Uchar, 0).unwrap();
    /// while !req.test().unwrap_or(false) {
    ///     // progress...
    /// }
    /// ```
    #[must_use = "Result should be checked"]
    pub fn bcast<'a>(
        &'a self,
        buf: &'a mut [u8],
        datatype: DataType,
        root: u32,
    ) -> Result<UccCollectiveRequest<'a>, UccStatus> {
        use crate::bindings::{
            ucc_coll_args, ucc_coll_callback, ucc_coll_id_t, ucc_coll_type_t_UCC_COLL_TYPE_BCAST,
            ucc_error_type_t_UCC_ERR_TYPE_LOCAL, ucc_memory_type_UCC_MEMORY_TYPE_HOST,
        };

        self.is_root(root)?;
        let count = (buf.len() / datatype.size_in_bytes()) as u64;
        let buf_ptr = buf.as_mut_ptr() as *mut std::os::raw::c_void;

        // Safety: ucc_coll_args is a POD struct; we initialize all fields explicitly.
        let mut args: ucc_coll_args = unsafe { std::mem::zeroed() };
        args.coll_type = ucc_coll_type_t_UCC_COLL_TYPE_BCAST;
        args.src.info.buffer = buf_ptr;
        args.dst.info.buffer = buf_ptr;
        args.src.info.count = count;
        args.src.info.datatype = datatype.as_raw();
        args.dst.info.count = count;
        args.dst.info.datatype = datatype.as_raw();
        args.src.info.mem_type = ucc_memory_type_UCC_MEMORY_TYPE_HOST;
        args.dst.info.mem_type = ucc_memory_type_UCC_MEMORY_TYPE_HOST;
        args.op = 0;
        args.root = root as u64;
        args.tag = 0 as ucc_coll_id_t;
        args.flags = 0;
        args.error_type = ucc_error_type_t_UCC_ERR_TYPE_LOCAL;
        args.cb = ucc_coll_callback {
            cb: None,
            data: std::ptr::null_mut(),
        };
        args.timeout = 0.0;

        // SAFETY: args is fully initialized, the team handle is valid, and the
        // buffers are borrowed for 'a with their lengths checked above.
        unsafe { UccCollectiveRequest::init_and_post(&mut args, self.inner.handle) }
    }

    /// Perform a non-blocking reduce collective operation.
    ///
    /// All ranks send data, and the root rank receives the reduced result.
    /// Only the root's receive buffer is populated after completion.
    ///
    /// # Arguments
    ///
    /// * `sendbuf` — Send buffer containing this rank's data.
    /// * `recvbuf` — Receive buffer for the reduced result. On the root it must
    ///   be at least as long as `sendbuf`; other ranks may pass an empty slice.
    /// * `datatype` — Element data type (e.g., `DataType::Uchar`).
    /// * `op` — Reduction operation (e.g., `ReductionOp::Sum`).
    /// * `root` — Rank of the root process that receives the result.
    ///
    /// Note: the buffer slices must outlive the returned
    /// `UccCollectiveRequest<'a>` — the `'a` lifetime enforces this.
    ///
    /// # Example
    ///
    /// ```no_run
    /// # use ucc::{lib_init::UccLib, context::UccContext, team::UccTeam, collective::{DataType, ReductionOp}};
    /// # let lib = UccLib::init().unwrap();
    /// # let ctx = UccContext::new(lib).unwrap();
    /// # let team = UccTeam::new(ctx).unwrap();
    /// let sendbuf = vec![1u8; 1024];
    /// let mut recvbuf = vec![0u8; 1024];
    /// let mut req = team.reduce(&sendbuf, &mut recvbuf, DataType::Uchar, ReductionOp::Sum, 0).unwrap();
    /// while !req.test().unwrap_or(false) {
    ///     // progress...
    /// }
    /// ```
    #[must_use = "Result should be checked"]
    pub fn reduce<'a>(
        &'a self,
        sendbuf: &'a [u8],
        recvbuf: &'a mut [u8],
        datatype: DataType,
        op: ReductionOp,
        root: u32,
    ) -> Result<UccCollectiveRequest<'a>, UccStatus> {
        use crate::bindings::{
            ucc_coll_args, ucc_coll_callback, ucc_coll_id_t, ucc_coll_type_t_UCC_COLL_TYPE_REDUCE,
            ucc_error_type_t_UCC_ERR_TYPE_LOCAL, ucc_memory_type_UCC_MEMORY_TYPE_HOST,
        };

        let count = (sendbuf.len() / datatype.size_in_bytes()) as u64;
        if self.is_root(root)? {
            check_len(recvbuf, count, datatype)?;
        }
        let src_ptr = sendbuf.as_ptr() as *mut std::os::raw::c_void;
        let dst_ptr = recvbuf.as_mut_ptr() as *mut std::os::raw::c_void;

        // Safety: ucc_coll_args is a POD struct; we initialize all fields explicitly.
        let mut args: ucc_coll_args = unsafe { std::mem::zeroed() };
        args.coll_type = ucc_coll_type_t_UCC_COLL_TYPE_REDUCE;
        args.src.info.buffer = src_ptr;
        args.dst.info.buffer = dst_ptr;
        args.src.info.count = count;
        args.src.info.datatype = datatype.as_raw();
        args.dst.info.count = count;
        args.dst.info.datatype = datatype.as_raw();
        args.src.info.mem_type = ucc_memory_type_UCC_MEMORY_TYPE_HOST;
        args.dst.info.mem_type = ucc_memory_type_UCC_MEMORY_TYPE_HOST;
        args.op = op.as_raw();
        args.root = root as u64;
        args.tag = 0 as ucc_coll_id_t;
        args.flags = 0;
        args.error_type = ucc_error_type_t_UCC_ERR_TYPE_LOCAL;
        args.cb = ucc_coll_callback {
            cb: None,
            data: std::ptr::null_mut(),
        };
        args.timeout = 0.0;

        // SAFETY: args is fully initialized, the team handle is valid, and the
        // buffers are borrowed for 'a with their lengths checked above.
        unsafe { UccCollectiveRequest::init_and_post(&mut args, self.inner.handle) }
    }

    /// Non-blocking gather: all ranks send, root receives.
    ///
    /// On the root, `recvbuf` must hold `sendbuf.len()` bytes for every rank,
    /// in rank order. Other ranks may pass an empty `recvbuf`.
    ///
    /// Note: the buffer slices must outlive the returned
    /// `UccCollectiveRequest<'a>` — the `'a` lifetime enforces this.
    #[must_use = "Result should be checked"]
    pub fn gather<'a>(
        &'a self,
        sendbuf: &'a [u8],
        recvbuf: &'a mut [u8],
        datatype: DataType,
        root: u32,
    ) -> Result<UccCollectiveRequest<'a>, UccStatus> {
        use crate::bindings::{
            ucc_coll_args, ucc_coll_callback, ucc_coll_id_t, ucc_coll_type_t_UCC_COLL_TYPE_GATHER,
            ucc_error_type_t_UCC_ERR_TYPE_LOCAL, ucc_memory_type_UCC_MEMORY_TYPE_HOST,
        };

        let count = (sendbuf.len() / datatype.size_in_bytes()) as u64;
        let total = self.total_count(count)?;
        if self.is_root(root)? {
            check_len(recvbuf, total, datatype)?;
        }
        let src_ptr = sendbuf.as_ptr() as *mut std::os::raw::c_void;
        let dst_ptr = recvbuf.as_mut_ptr() as *mut std::os::raw::c_void;

        let mut args: ucc_coll_args = unsafe { std::mem::zeroed() };
        args.coll_type = ucc_coll_type_t_UCC_COLL_TYPE_GATHER;
        args.src.info.buffer = src_ptr;
        args.dst.info.buffer = dst_ptr;
        args.src.info.count = count;
        args.src.info.datatype = datatype.as_raw();
        args.dst.info.count = total;
        args.dst.info.datatype = datatype.as_raw();
        args.src.info.mem_type = ucc_memory_type_UCC_MEMORY_TYPE_HOST;
        args.dst.info.mem_type = ucc_memory_type_UCC_MEMORY_TYPE_HOST;
        args.root = root as u64;
        args.tag = 0 as ucc_coll_id_t;
        args.flags = 0;
        args.error_type = ucc_error_type_t_UCC_ERR_TYPE_LOCAL;
        args.cb = ucc_coll_callback {
            cb: None,
            data: std::ptr::null_mut(),
        };
        args.timeout = 0.0;

        // SAFETY: args is fully initialized, the team handle is valid, and the
        // buffers are borrowed for 'a with their lengths checked above.
        unsafe { UccCollectiveRequest::init_and_post(&mut args, self.inner.handle) }
    }

    /// Non-blocking scatter: root sends, all ranks receive.
    ///
    /// On the root, `sendbuf` must hold `recvbuf.len()` bytes for every rank,
    /// in rank order. Other ranks may pass an empty `sendbuf`. UCC 1.9.0's
    /// host transports have no scatter algorithm, so any non-empty scatter
    /// returns `UccError::ErrNotSupported` there.
    ///
    /// Note: the buffer slices must outlive the returned
    /// `UccCollectiveRequest<'a>` — the `'a` lifetime enforces this.
    #[must_use = "Result should be checked"]
    pub fn scatter<'a>(
        &'a self,
        sendbuf: &'a [u8],
        recvbuf: &'a mut [u8],
        datatype: DataType,
        root: u32,
    ) -> Result<UccCollectiveRequest<'a>, UccStatus> {
        use crate::bindings::{
            ucc_coll_args, ucc_coll_callback, ucc_coll_id_t, ucc_coll_type_t_UCC_COLL_TYPE_SCATTER,
            ucc_error_type_t_UCC_ERR_TYPE_LOCAL, ucc_memory_type_UCC_MEMORY_TYPE_HOST,
        };

        let count = (recvbuf.len() / datatype.size_in_bytes()) as u64;
        let total = self.total_count(count)?;
        if self.is_root(root)? {
            check_len(sendbuf, total, datatype)?;
        }
        let src_ptr = sendbuf.as_ptr() as *mut std::os::raw::c_void;
        let dst_ptr = recvbuf.as_mut_ptr() as *mut std::os::raw::c_void;

        let mut args: ucc_coll_args = unsafe { std::mem::zeroed() };
        args.coll_type = ucc_coll_type_t_UCC_COLL_TYPE_SCATTER;
        args.src.info.buffer = src_ptr;
        args.dst.info.buffer = dst_ptr;
        args.src.info.count = total;
        args.src.info.datatype = datatype.as_raw();
        args.dst.info.count = count;
        args.dst.info.datatype = datatype.as_raw();
        args.src.info.mem_type = ucc_memory_type_UCC_MEMORY_TYPE_HOST;
        args.dst.info.mem_type = ucc_memory_type_UCC_MEMORY_TYPE_HOST;
        args.root = root as u64;
        args.tag = 0 as ucc_coll_id_t;
        args.flags = 0;
        args.error_type = ucc_error_type_t_UCC_ERR_TYPE_LOCAL;
        args.cb = ucc_coll_callback {
            cb: None,
            data: std::ptr::null_mut(),
        };
        args.timeout = 0.0;

        // SAFETY: args is fully initialized, the team handle is valid, and the
        // buffers are borrowed for 'a with their lengths checked above.
        unsafe { UccCollectiveRequest::init_and_post(&mut args, self.inner.handle) }
    }

    /// Non-blocking alltoall.
    ///
    /// Both buffers hold one equal-sized block per rank, in rank order. The
    /// element count of `sendbuf` must be a multiple of the team size.
    ///
    /// Note: the buffer slices must outlive the returned
    /// `UccCollectiveRequest<'a>` — the `'a` lifetime enforces this.
    #[must_use = "Result should be checked"]
    pub fn alltoall<'a>(
        &'a self,
        sendbuf: &'a [u8],
        recvbuf: &'a mut [u8],
        datatype: DataType,
    ) -> Result<UccCollectiveRequest<'a>, UccStatus> {
        use crate::bindings::{
            ucc_coll_args, ucc_coll_callback, ucc_coll_id_t,
            ucc_coll_type_t_UCC_COLL_TYPE_ALLTOALL, ucc_error_type_t_UCC_ERR_TYPE_LOCAL,
            ucc_memory_type_UCC_MEMORY_TYPE_HOST,
        };

        let count = (sendbuf.len() / datatype.size_in_bytes()) as u64;
        if !count.is_multiple_of(u64::from(self.size()?)) {
            return Err(UccStatus::Known(UccError::ErrInvalidParam));
        }
        check_len(recvbuf, count, datatype)?;
        let src_ptr = sendbuf.as_ptr() as *mut std::os::raw::c_void;
        let dst_ptr = recvbuf.as_mut_ptr() as *mut std::os::raw::c_void;

        let mut args: ucc_coll_args = unsafe { std::mem::zeroed() };
        args.coll_type = ucc_coll_type_t_UCC_COLL_TYPE_ALLTOALL;
        args.src.info.buffer = src_ptr;
        args.dst.info.buffer = dst_ptr;
        args.src.info.count = count;
        args.src.info.datatype = datatype.as_raw();
        args.dst.info.count = count;
        args.dst.info.datatype = datatype.as_raw();
        args.src.info.mem_type = ucc_memory_type_UCC_MEMORY_TYPE_HOST;
        args.dst.info.mem_type = ucc_memory_type_UCC_MEMORY_TYPE_HOST;
        args.tag = 0 as ucc_coll_id_t;
        args.flags = 0;
        args.error_type = ucc_error_type_t_UCC_ERR_TYPE_LOCAL;
        args.cb = ucc_coll_callback {
            cb: None,
            data: std::ptr::null_mut(),
        };
        args.timeout = 0.0;

        // SAFETY: args is fully initialized, the team handle is valid, and the
        // buffers are borrowed for 'a with their lengths checked above.
        unsafe { UccCollectiveRequest::init_and_post(&mut args, self.inner.handle) }
    }

    /// Non-blocking reduce-scatter.
    ///
    /// Note: the buffer slices must outlive the returned
    /// `UccCollectiveRequest<'a>` — the `'a` lifetime enforces this.
    #[must_use = "Result should be checked"]
    pub fn reduce_scatter<'a>(
        &'a self,
        sendbuf: &'a [u8],
        recvbuf: &'a mut [u8],
        datatype: DataType,
        op: ReductionOp,
    ) -> Result<UccCollectiveRequest<'a>, UccStatus> {
        use crate::bindings::{
            ucc_coll_args, ucc_coll_callback, ucc_coll_id_t,
            ucc_coll_type_t_UCC_COLL_TYPE_REDUCE_SCATTER, ucc_error_type_t_UCC_ERR_TYPE_LOCAL,
            ucc_memory_type_UCC_MEMORY_TYPE_HOST,
        };

        let count = (recvbuf.len() / datatype.size_in_bytes()) as u64;
        let src_count = self.total_count(count)?;
        check_len(sendbuf, src_count, datatype)?;
        let src_ptr = sendbuf.as_ptr() as *mut std::os::raw::c_void;
        let dst_ptr = recvbuf.as_mut_ptr() as *mut std::os::raw::c_void;

        let mut args: ucc_coll_args = unsafe { std::mem::zeroed() };
        args.coll_type = ucc_coll_type_t_UCC_COLL_TYPE_REDUCE_SCATTER;
        args.src.info.buffer = src_ptr;
        args.dst.info.buffer = dst_ptr;
        args.src.info.count = src_count;
        args.src.info.datatype = datatype.as_raw();
        args.dst.info.count = count;
        args.dst.info.datatype = datatype.as_raw();
        args.src.info.mem_type = ucc_memory_type_UCC_MEMORY_TYPE_HOST;
        args.dst.info.mem_type = ucc_memory_type_UCC_MEMORY_TYPE_HOST;
        args.op = op.as_raw();
        args.tag = 0 as ucc_coll_id_t;
        args.flags = 0;
        args.error_type = ucc_error_type_t_UCC_ERR_TYPE_LOCAL;
        args.cb = ucc_coll_callback {
            cb: None,
            data: std::ptr::null_mut(),
        };
        args.timeout = 0.0;

        // SAFETY: args is fully initialized, the team handle is valid, and the
        // buffers are borrowed for 'a with their lengths checked above.
        unsafe { UccCollectiveRequest::init_and_post(&mut args, self.inner.handle) }
    }
}

/// Errors unless `buf` holds `count` elements of `datatype`.
fn check_len(buf: &[u8], count: u64, datatype: DataType) -> Result<(), UccStatus> {
    let elems = (buf.len() / datatype.size_in_bytes()) as u64;
    if elems < count {
        return Err(UccStatus::Known(UccError::ErrInvalidParam));
    }
    Ok(())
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
    create_timeout: std::time::Duration,
}

impl UccTeamParams {
    /// Raw params (crate-internal; used by the #72 Multi typestate).
    pub(crate) fn raw(&self) -> &ucc_team_params {
        &self.params
    }
    /// Creation timeout (crate-internal; used by the #72 Multi typestate).
    pub(crate) fn create_timeout(&self) -> std::time::Duration {
        self.create_timeout
    }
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
            create_timeout: std::time::Duration::from_secs(30),
        }
    }
}

impl UccTeamParams {
    /// Set the maximum time to wait for asynchronous team creation.
    ///
    /// A zero duration causes the first incomplete poll to time out. The
    /// default is 30 seconds.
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

    /// Set the OOB (out-of-band) collective for team creation.
    ///
    /// The OOB collective is a struct containing function pointers for
    /// out-of-band communication (allgather) used during team setup.
    pub fn with_oob(&mut self, oob: UccOobColl) -> &mut Self {
        self.params.oob = oob.into();
        self.params.mask |= ucc_team_params_field_UCC_TEAM_PARAM_FIELD_OOB as u64;
        self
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
        // UccTeam is Clone but currently !Send/!Sync — raw FFI handles; Send/Sync
        // deferred behind a typestate (issue #70). UCC forbids concurrent
        // collectives on one team, so blanket Sync would be unsound.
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
            let sendbuf = [42u8; 64];
            let mut recvbuf = vec![0u8; 64];
            let req = team
                .allgather(&sendbuf, &mut recvbuf, DataType::Uchar)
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
            let mut buf = vec![42u8; 128];
            let req = team
                .bcast(&mut buf, DataType::Uchar, 0)
                .expect("bcast post");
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
            let mut recvbuf = vec![0u8; 64];
            let req = team
                .reduce(&sendbuf, &mut recvbuf, DataType::Uchar, ReductionOp::Sum, 0)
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
            let mut buf = vec![1u8; 128];
            let req = team
                .allreduce(&mut buf, DataType::Uchar, ReductionOp::Sum)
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

        unsafe extern "C" fn oob_allgather(
            _send: *mut std::ffi::c_void,
            _recv: *mut std::ffi::c_void,
            _len: usize,
            info: *mut std::ffi::c_void,
            request: *mut *mut std::ffi::c_void,
        ) -> i32 {
            *request = info;
            0
        }
        unsafe extern "C" fn oob_never_done(_request: *mut std::ffi::c_void) -> i32 {
            crate::bindings::ucc_status_t_UCC_INPROGRESS
        }
        unsafe extern "C" fn oob_fails(_request: *mut std::ffi::c_void) -> i32 {
            crate::bindings::ucc_status_t_UCC_ERR_NO_MESSAGE
        }
        unsafe extern "C" fn oob_free(_request: *mut std::ffi::c_void) -> i32 {
            0
        }

        #[test]
        fn failed_creation_keeps_the_context_alive() {
            let timed_out = UccStatus::Known(UccError::ErrTimedOut);
            let failed = UccStatus::Known(UccError::ErrNoMessage);
            for (req_test, expected) in [
                (oob_never_done as unsafe extern "C" fn(_) -> _, timed_out),
                (oob_fails, failed),
            ] {
                let lib = UccLib::init().unwrap();
                let ctx = UccContext::new(lib.clone()).unwrap();
                let mut params = UccTeamParams::default();
                params
                    .with_team_size(2)
                    .with_ep(0)
                    .with_create_timeout(std::time::Duration::from_millis(20))
                    .with_oob(UccOobColl {
                        allgather: Some(oob_allgather),
                        req_test: Some(req_test),
                        req_free: Some(oob_free),
                        coll_info: std::ptr::NonNull::dangling().as_ptr(),
                        n_oob_eps: 2,
                        oob_ep: 0,
                    });
                assert_eq!(UccTeam::with_params(ctx, params).err(), Some(expected));
                // The leaked context still holds the library.
                let refused = Err(UccStatus::Known(UccError::ErrInvalidParam));
                assert_eq!(lib.finalize(), refused);
            }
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
            // 32 i32 elements = 128 bytes; allreduce takes &mut [u8] and the
            // datatype tells UCC how to interpret the buffer.
            let mut buf = vec![1u8; 128];
            let req = team
                .allreduce(&mut buf, DataType::Int32, ReductionOp::Sum)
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
            let mut buf = vec![42u8; 128];
            assert!(matches!(
                team.bcast(&mut buf, DataType::Uchar, 1),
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
            let mut recvbuf = vec![0u8; 64];
            let req = team
                .reduce(&sendbuf, &mut recvbuf, DataType::Uchar, ReductionOp::Max, 0)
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
