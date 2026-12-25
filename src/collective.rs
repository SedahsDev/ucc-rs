//! UCC collective operation builder and execution.
//!
//! Provides a type-safe builder for initializing and posting collective
//! operations (allreduce, broadcast, allgather, reduce, barrier, etc.).

use crate::bindings::{
    ucc_coll_args, ucc_coll_args_field_UCC_COLL_ARGS_FIELD_FLAGS,
    ucc_coll_args_field_UCC_COLL_ARGS_FIELD_TAG, ucc_coll_args_flags_t_UCC_COLL_ARGS_FLAG_IN_PLACE,
    ucc_coll_callback, ucc_coll_id_t, ucc_coll_req_h, ucc_coll_type_t,
    ucc_coll_type_t_UCC_COLL_TYPE_ALLGATHER, ucc_coll_type_t_UCC_COLL_TYPE_ALLREDUCE,
    ucc_coll_type_t_UCC_COLL_TYPE_ALLTOALL, ucc_coll_type_t_UCC_COLL_TYPE_ALLTOALLV,
    ucc_coll_type_t_UCC_COLL_TYPE_BARRIER, ucc_coll_type_t_UCC_COLL_TYPE_BCAST,
    ucc_coll_type_t_UCC_COLL_TYPE_FANIN, ucc_coll_type_t_UCC_COLL_TYPE_FANOUT,
    ucc_coll_type_t_UCC_COLL_TYPE_GATHER, ucc_coll_type_t_UCC_COLL_TYPE_GATHERV,
    ucc_coll_type_t_UCC_COLL_TYPE_REDUCE, ucc_coll_type_t_UCC_COLL_TYPE_REDUCE_SCATTER,
    ucc_coll_type_t_UCC_COLL_TYPE_SCATTER, ucc_coll_type_t_UCC_COLL_TYPE_SCATTERV,
    ucc_collective_finalize, ucc_collective_init, ucc_collective_post,
    ucc_collective_triggered_post, ucc_datatype_t, ucc_dt_type_t_UCC_DATATYPE_PREDEFINED,
    ucc_dt_type_t_UCC_DATATYPE_SHIFT, ucc_error_type_t_UCC_ERR_TYPE_LOCAL,
    ucc_memory_type_UCC_MEMORY_TYPE_HOST, ucc_reduction_op_t, ucc_reduction_op_t_UCC_OP_BAND,
    ucc_reduction_op_t_UCC_OP_BOR, ucc_reduction_op_t_UCC_OP_BXOR, ucc_reduction_op_t_UCC_OP_LAND,
    ucc_reduction_op_t_UCC_OP_LOR, ucc_reduction_op_t_UCC_OP_LXOR, ucc_reduction_op_t_UCC_OP_MAX,
    ucc_reduction_op_t_UCC_OP_MIN, ucc_reduction_op_t_UCC_OP_PROD, ucc_reduction_op_t_UCC_OP_SUM,
    ucc_status_t, ucc_status_t_UCC_INPROGRESS, ucc_status_t_UCC_OK,
    ucc_status_t_UCC_OPERATION_INITIALIZED, ucc_team_h,
};
use crate::status::{check_status, UccError, UccStatus};
use crate::team::UccTeam;
use std::mem;

/// `ucc_collective_test` is a `static inline` function in the UCC 1.9 header
/// (`ucc/api/ucc.h`: `return request->status;`), so it is not an exported
/// library symbol and cannot be declared `extern "C"`. Reproduce its exact
/// semantics here; every call-site goes through this single wrapper, so if a
/// future UCC makes `ucc_coll_req_t` truly opaque, only this body changes.
///
/// # Safety
/// `request` must be a valid `ucc_coll_req_h` (non-null, not finalized).
#[inline]
unsafe fn ucc_collective_test(request: ucc_coll_req_h) -> ucc_status_t {
    (*request).status
}

/// Collective type enum for safe API usage.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u32)]
pub enum UccCollectiveType {
    Allreduce = ucc_coll_type_t_UCC_COLL_TYPE_ALLREDUCE,
    Reduce = ucc_coll_type_t_UCC_COLL_TYPE_REDUCE,
    Broadcast = ucc_coll_type_t_UCC_COLL_TYPE_BCAST,
    Allgather = ucc_coll_type_t_UCC_COLL_TYPE_ALLGATHER,
    ReduceScatter = ucc_coll_type_t_UCC_COLL_TYPE_REDUCE_SCATTER,
    Gather = ucc_coll_type_t_UCC_COLL_TYPE_GATHER,
    GatherV = ucc_coll_type_t_UCC_COLL_TYPE_GATHERV,
    Scatter = ucc_coll_type_t_UCC_COLL_TYPE_SCATTER,
    ScatterV = ucc_coll_type_t_UCC_COLL_TYPE_SCATTERV,
    Alltoall = ucc_coll_type_t_UCC_COLL_TYPE_ALLTOALL,
    AlltoallV = ucc_coll_type_t_UCC_COLL_TYPE_ALLTOALLV,
    Barrier = ucc_coll_type_t_UCC_COLL_TYPE_BARRIER,
    FanIn = ucc_coll_type_t_UCC_COLL_TYPE_FANIN,
    FanOut = ucc_coll_type_t_UCC_COLL_TYPE_FANOUT,
}

impl UccCollectiveType {
    /// Convert to the raw FFI type.
    pub(crate) fn as_raw(self) -> ucc_coll_type_t {
        self as ucc_coll_type_t
    }
}

/// Reduction operation enum for safe API usage.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u32)]
pub enum UccReductionOp {
    Sum = ucc_reduction_op_t_UCC_OP_SUM,
    Prod = ucc_reduction_op_t_UCC_OP_PROD,
    Min = ucc_reduction_op_t_UCC_OP_MIN,
    Max = ucc_reduction_op_t_UCC_OP_MAX,
    Land = ucc_reduction_op_t_UCC_OP_LAND,
    Lor = ucc_reduction_op_t_UCC_OP_LOR,
    Lxor = ucc_reduction_op_t_UCC_OP_LXOR,
    Band = ucc_reduction_op_t_UCC_OP_BAND,
    Bor = ucc_reduction_op_t_UCC_OP_BOR,
    Bxor = ucc_reduction_op_t_UCC_OP_BXOR,
}

impl UccReductionOp {
    /// Convert to the raw FFI type.
    pub(crate) fn as_raw(self) -> ucc_reduction_op_t {
        self as ucc_reduction_op_t
    }
}

/// Alias for backward compatibility with osu-rs import paths.
pub type ReductionOp = UccReductionOp;

/// UCC datatype enum for safe API usage.
///
/// Maps directly to the `UCC_DT_*` predefined datatypes from the UCC C API.
/// The committed bindings do not expose the `UCC_DT_*` preprocessor macros.
/// The discriminants therefore mirror the values in `ucc/api/ucc.h` from the
/// API version against which those bindings were generated.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u32)]
#[allow(non_upper_case_globals)]
pub enum DataType {
    /// 8-bit signed integer (int8_t), `UCC_DT_INT8` (0).
    Int8 = 0,
    /// 16-bit signed integer (int16_t), `UCC_DT_INT16` (1).
    Int16 = 1,
    /// 32-bit signed integer (int32_t), `UCC_DT_INT32` (2).
    Int32 = 2,
    /// 64-bit signed integer (int64_t), `UCC_DT_INT64` (3).
    Int64 = 3,
    /// 128-bit signed integer, `UCC_DT_INT128` (4).
    Int128 = 4,
    /// 8-bit unsigned integer (uint8_t / unsigned char), `UCC_DT_UINT8` (5).
    Uint8 = 5,
    /// 16-bit unsigned integer (uint16_t), `UCC_DT_UINT16` (6).
    Uint16 = 6,
    /// 32-bit unsigned integer (uint32_t), `UCC_DT_UINT32` (7).
    Uint32 = 7,
    /// 64-bit unsigned integer (uint64_t), `UCC_DT_UINT64` (8).
    Uint64 = 8,
    /// 128-bit unsigned integer, `UCC_DT_UINT128` (9).
    Uint128 = 9,
    /// 16-bit float (half precision), `UCC_DT_FLOAT16` (10).
    Float16 = 10,
    /// 32-bit float (single precision), `UCC_DT_FLOAT32` (11).
    Float32 = 11,
    /// 64-bit float (double precision), `UCC_DT_FLOAT64` (12).
    Float64 = 12,
    /// 16-bit brain float (bfloat16), `UCC_DT_BFLOAT16` (13).
    BFloat16 = 13,
    /// 128-bit float (quad precision), `UCC_DT_FLOAT128` (14).
    Float128 = 14,
    /// 32-bit complex float (two single-precision floats), `UCC_DT_FLOAT32_COMPLEX` (15).
    Float32Complex = 15,
    /// 64-bit complex float (two double-precision floats), `UCC_DT_FLOAT64_COMPLEX` (16).
    Float64Complex = 16,
    /// 128-bit complex float (two quad-precision floats), `UCC_DT_FLOAT128_COMPLEX` (17).
    Float128Complex = 17,
}

impl DataType {
    /// Alias for unsigned char — commonly used in byte-level benchmarks.
    #[allow(non_upper_case_globals)]
    pub const Uchar: Self = Self::Uint8;

    /// Convert to the raw FFI type (`ucc_datatype_t` = u64).
    ///
    /// Returns the `UCC_PREDEFINED_DT(id)` encoding from
    /// `ucc/api/ucc_def.h`: `((id << UCC_DATATYPE_SHIFT) |
    /// UCC_DATATYPE_PREDEFINED)`. UCC decodes a datatype value by splitting
    /// off its low `UCC_DATATYPE_CLASS_MASK` bits (the class) and shifting
    /// the rest (the id), so passing the bare enum id is misread: id 8
    /// (Uint64) decodes as predefined INT16 (2-byte elements), id 9
    /// (Uint128) decodes as a user-defined GENERIC handle, and id 5 (Uint8)
    /// has a bogus class — wrong element sizes, garbage contig sizes, and
    /// crashes inside UCC.
    pub(crate) fn as_raw(self) -> ucc_datatype_t {
        (self.ordinal() << ucc_dt_type_t_UCC_DATATYPE_SHIFT as ucc_datatype_t)
            | ucc_dt_type_t_UCC_DATATYPE_PREDEFINED as ucc_datatype_t
    }

    /// The bare predefined-datatype ordinal (the `id` inside
    /// `UCC_PREDEFINED_DT(id)`), matching the `UCC_DT_*` macro ids in
    /// `ucc/api/ucc.h`. This is *not* a valid `ucc_datatype_t`; use
    /// [`Self::as_raw`] for anything handed to UCC.
    pub(crate) fn ordinal(self) -> ucc_datatype_t {
        self as ucc_datatype_t
    }

    /// Size in bytes for this datatype.
    pub fn size_in_bytes(self) -> usize {
        match self {
            Self::Int8 | Self::Uint8 => 1,
            Self::Int16 | Self::Uint16 | Self::Float16 | Self::BFloat16 => 2,
            Self::Int32 | Self::Uint32 | Self::Float32 => 4,
            Self::Int64 | Self::Uint64 | Self::Float64 => 8,
            Self::Int128 | Self::Uint128 | Self::Float128 => 16,
            Self::Float32Complex => 8,
            Self::Float64Complex => 16,
            Self::Float128Complex => 32,
        }
    }
}

/// Non-blocking collective request handle.
///
/// Returned by convenience methods like [`UccTeam::allreduce`].
/// Use [`UccCollectiveRequest::test`] to poll for completion.
///
/// Dropping an incomplete request intentionally leaks its UCC request rather
/// than finalizing it while it is in flight, which would be undefined behavior.
pub struct UccCollectiveRequest<'a> {
    pub(crate) request: ucc_coll_req_h,
    pub(crate) completed: std::cell::Cell<bool>,
    _phantom: std::marker::PhantomData<&'a mut [u8]>,
}

impl<'a> UccCollectiveRequest<'a> {
    /// Get the raw status value from the request.
    ///
    /// # Safety
    /// This exposes the raw FFI status type. Prefer is_complete(), is_in_progress(),
    /// or check() for idiomatic Rust code.
    #[allow(non_upper_case_globals)]
    pub(crate) fn raw_status(&self) -> ucc_status_t {
        unsafe { ucc_collective_test(self.request) }
    }

    /// Check if the collective operation has completed.
    ///
    /// Returns true if the operation has completed (either successfully or with an error).
    /// This does not advance the operation; it only checks the current status.
    pub fn is_complete(&self) -> bool {
        let status = self.raw_status();
        status == ucc_status_t_UCC_OK || status < 0
    }

    /// Check if the collective operation is still in progress.
    ///
    /// Returns true while the operation is running: `UCC_INPROGRESS` (posted,
    /// in progress) or `UCC_OPERATION_INITIALIZED` (initialized, not yet
    /// posted). `UCC_ERR_NO_MESSAGE` is a genuine error, not an in-progress
    /// state.
    pub fn is_in_progress(&self) -> bool {
        let status = self.raw_status();
        status == ucc_status_t_UCC_INPROGRESS || status == ucc_status_t_UCC_OPERATION_INITIALIZED
    }

    /// Check the status of the collective operation.
    ///
    /// Returns Ok(()) if the operation has completed successfully.
    /// Returns Err if the operation has completed with an error.
    /// Returns Ok(()) if the operation is still in progress (caller should poll again).
    ///
    /// This is the recommended way to check status instead of peeking at raw fields.
    #[allow(non_upper_case_globals)]
    pub fn check(&self) -> Result<(), UccStatus> {
        let status = self.raw_status();
        match status {
            ucc_status_t_UCC_OK => Ok(()),
            ucc_status_t_UCC_INPROGRESS | ucc_status_t_UCC_OPERATION_INITIALIZED => Ok(()),
            s if s < 0 => Err(UccStatus::from_raw(s)),
            s => Err(UccStatus::Unknown(s)),
        }
    }

    /// Test whether the collective operation has completed.
    ///
    /// Returns `Ok(true)` if the operation is complete, `Ok(false)` if
    /// still in progress, or `Err` if the operation failed.
    ///
    /// Polls the request via the `ucc_collective_test()` wrapper (a
    /// `static inline` accessor in the UCC header, reproduced in this module).
    #[allow(non_upper_case_globals)]
    pub fn test(&self) -> Result<bool, UccStatus> {
        let status = unsafe {
            // Safety: self.request is a valid handle from ucc_collective_init.
            ucc_collective_test(self.request)
        };
        match status {
            ucc_status_t_UCC_OK => {
                self.completed.set(true);
                Ok(true)
            }
            ucc_status_t_UCC_INPROGRESS | ucc_status_t_UCC_OPERATION_INITIALIZED => Ok(false),
            s if s < 0 => Err(UccStatus::from_raw(s)),
            s => Err(UccStatus::Unknown(s)),
        }
    }

    /// Initialize `args` on `team` and post the operation.
    ///
    /// If the post fails, `Drop` finalizes the request, or leaks it if UCC
    /// already marked it in progress.
    ///
    /// # Safety
    /// `args` must be fully initialized, `team` must be a valid team handle,
    /// and the buffers in `args` must be large enough for the operation and
    /// stay valid for `'a`.
    pub(crate) unsafe fn init_and_post(
        args: &mut ucc_coll_args,
        team: ucc_team_h,
    ) -> Result<Self, UccStatus> {
        let mut request: ucc_coll_req_h = std::ptr::null_mut();
        check_status(ucc_collective_init(args, &mut request, team))?;
        if request.is_null() {
            return Err(UccStatus::Known(UccError::ErrNoResource));
        }
        let request = Self::new(request);
        check_status(ucc_collective_post(request.request))?;
        Ok(request)
    }

    pub(crate) fn new(request: ucc_coll_req_h) -> Self {
        Self {
            request,
            completed: std::cell::Cell::new(false),
            _phantom: std::marker::PhantomData,
        }
    }

    /// Explicitly finalize the collective operation.
    /// After calling this, the request is invalid and cannot be used.
    /// Returns Ok(()) if finalized successfully, or if already finalized.
    pub fn finalize(&mut self) -> Result<(), UccStatus> {
        let request = mem::replace(&mut self.request, std::ptr::null_mut());
        if request.is_null() {
            return Ok(()); // Already finalized
        }
        let status = unsafe {
            // Safety: request is a valid collective request handle.
            ucc_collective_finalize(request)
        };
        check_status(status)
    }

    /// Check if the request is still valid (has not been finalized).
    pub fn is_valid(&self) -> bool {
        !self.request.is_null()
    }
}

impl<'a> Drop for UccCollectiveRequest<'a> {
    fn drop(&mut self) {
        if self.request.is_null() {
            return;
        }
        // ucc.h: ucc_collective_finalize is the only release path for a
        // request — including after an error, where the handle is invalid
        // for polling but must still be finalized (UCC's own wait loops
        // break on status < 0 and finalize; the allocation stays valid
        // until then). Finalizing while the operation is still posted and
        // running would free state the TL transports still reference, so
        // a running request is leaked instead.
        let running = self.raw_status() == ucc_status_t_UCC_INPROGRESS;
        if self.completed.get() || !running {
            let request = mem::replace(&mut self.request, std::ptr::null_mut());
            let _ = unsafe { ucc_collective_finalize(request) };
        } else {
            eprintln!(
                "dropping a running UCC collective request; finalizing mid-flight \
                 would free state the transports still use, so it is leaked"
            );
        }
    }
}

/// Builder for UCC collective operations.
///
/// Provides a type-safe, ergonomic API for constructing collective
/// operations. Use the builder pattern to set all required fields,
/// then call `init()` or `init_and_post()` to execute.
///
/// Buffer pointers come from borrowed slices. Lifetime `'a` ties the
/// builder to those buffers for construction; callers must also keep the
/// buffers alive until the collective request is finalized (UCC does not
/// copy payload data).
///
/// # Example
///
/// ```no_run
/// # use ucc::{lib_init::UccLib, context::UccContext, team::UccTeam, collective::{CollectiveBuilder, UccCollectiveType, UccReductionOp, DataType}};
/// # let lib = UccLib::init().unwrap();
/// # let ctx = UccContext::new(lib.clone()).unwrap();
/// # let team = UccTeam::new(ctx.clone()).unwrap();
/// let mut buf = vec![1u8; 256];
/// let coll = CollectiveBuilder::new(UccCollectiveType::Allreduce)
///     .with_inplace(&mut buf)
///     .with_count(256)
///     .with_dtype(DataType::Uchar)
///     .with_reduction_op(UccReductionOp::Sum)
///     .init(&team)
///     .unwrap();
/// ```
///
/// Note: The input/output buffer slice must remain alive until the collective
/// request completes. The lifetime `'a` on the returned `UccCollective<'a>`
/// ties it to the buffer borrow.
pub struct CollectiveBuilder<'a> {
    coll_type: UccCollectiveType,
    /// Host buffer pointer for `src.info.buffer` (live until coll completes).
    src: Option<*mut std::os::raw::c_void>,
    /// Host buffer pointer for `dst.info.buffer` (live until coll completes).
    dst: Option<*mut std::os::raw::c_void>,
    count: Option<u64>,
    dst_count: Option<u64>,
    datatype: Option<u32>,
    reduction_op: Option<UccReductionOp>,
    root: Option<u64>,
    tag: Option<u16>,
    flags: u64,
    _bufs: std::marker::PhantomData<&'a mut [u8]>,
}

impl<'a> CollectiveBuilder<'a> {
    /// Create a new collective builder with the specified collective type.
    pub fn new(coll_type: UccCollectiveType) -> Self {
        Self {
            coll_type,
            src: None,
            dst: None,
            count: None,
            dst_count: None,
            datatype: None,
            reduction_op: None,
            root: None,
            tag: None,
            flags: 0,
            _bufs: std::marker::PhantomData,
        }
    }

    /// Set the source buffer from an immutable byte slice.
    ///
    /// The memory must remain valid until the collective request is finalized.
    pub fn with_src(mut self, src: &'a [u8]) -> Self {
        self.src = Some(src.as_ptr() as *mut std::os::raw::c_void);
        self
    }

    /// Set the destination buffer from a mutable byte slice.
    ///
    /// The memory must remain valid until the collective request is finalized.
    pub fn with_dst(mut self, dst: &'a mut [u8]) -> Self {
        self.dst = Some(dst.as_mut_ptr() as *mut std::os::raw::c_void);
        self
    }

    /// Set both source and destination to the same in-place buffer.
    pub fn with_inplace(mut self, buf: &'a mut [u8]) -> Self {
        let ptr = buf.as_mut_ptr() as *mut std::os::raw::c_void;
        self.src = Some(ptr);
        self.dst = Some(ptr);
        self.flags |= ucc_coll_args_flags_t_UCC_COLL_ARGS_FLAG_IN_PLACE as u64;
        self
    }

    /// Set a raw source pointer (advanced).
    ///
    /// # Safety
    /// `src` must point to a valid host buffer that remains live until the
    /// collective request is finalized.
    pub unsafe fn with_src_ptr(mut self, src: *mut std::os::raw::c_void) -> Self {
        self.src = Some(src);
        self
    }

    /// Set a raw destination pointer (advanced).
    ///
    /// # Safety
    /// `dst` must point to a valid host buffer that remains live until the
    /// collective request is finalized.
    pub unsafe fn with_dst_ptr(mut self, dst: *mut std::os::raw::c_void) -> Self {
        self.dst = Some(dst);
        self
    }

    /// Set the element count.
    pub fn with_count(mut self, count: u64) -> Self {
        self.count = Some(count);
        self
    }

    /// Set the destination element count (for operations where src and dst counts differ).
    pub fn with_dst_count(mut self, count: u64) -> Self {
        self.dst_count = Some(count);
        self
    }

    /// Set the data type using the type-safe predefined datatype enum.
    pub fn with_dtype(self, datatype: DataType) -> Self {
        self.with_dtype_raw(datatype.as_raw() as u32)
    }

    /// Set the data type from an already-encoded raw `ucc_datatype_t` value
    /// (advanced use, e.g. a `UCC_PREDEFINED_DT` value obtained from UCC
    /// itself). The value is passed through to
    /// `ucc_coll_args.src/dst.info.datatype` verbatim; use [`Self::with_dtype`]
    /// unless you hold a pre-encoded UCC handle.
    pub fn with_dtype_raw(mut self, dt: u32) -> Self {
        self.datatype = Some(dt);
        self
    }

    /// Set the reduction operation.
    pub fn with_reduction_op(mut self, op: UccReductionOp) -> Self {
        self.reduction_op = Some(op);
        self
    }

    /// Set the root rank for broadcast/reduce/gather operations.
    pub fn with_root(mut self, root: u64) -> Self {
        self.root = Some(root);
        self
    }

    /// Set the collective tag for ordering.
    pub fn with_tag(mut self, tag: u16) -> Self {
        self.tag = Some(tag);
        self
    }

    /// Set collective flags.
    pub fn with_flags(mut self, flags: u64) -> Self {
        self.flags = flags;
        self
    }

    /// Initialize the collective operation (without posting).
    ///
    /// Returns a [`UccCollective<'a>`] that can be posted later via `post()`.
    #[must_use = "Result should be checked"]
    pub fn init(self, team: &UccTeam) -> Result<UccCollective<'a>, UccStatus> {
        let mut args = self.build_args()?;
        let mut coll_req: ucc_coll_req_h = std::ptr::null_mut();
        let status = unsafe {
            // SAFETY: args is fully initialized POD; team handle is valid.
            ucc_collective_init(&mut args, &mut coll_req, team.handle())
        };
        check_status(status)?;
        if coll_req.is_null() {
            return Err(UccStatus::Known(UccError::ErrNoResource));
        }
        Ok(UccCollective {
            request: coll_req,
            coll_type: self.coll_type,
            completed: std::cell::Cell::new(false),
            _team: team.clone(),
            _phantom: std::marker::PhantomData,
        })
    }

    /// Initialize and post the collective in a single call.
    ///
    /// Same as [`Self::init`] followed by [`UccCollective::post`]. UCC's own
    /// `ucc_collective_init_and_post` always returns
    /// `UCC_ERR_NOT_IMPLEMENTED`, so it is not used.
    #[must_use = "Result should be checked"]
    pub fn init_and_post(self, team: &UccTeam) -> Result<UccCollective<'a>, UccStatus> {
        let collective = self.init(team)?;
        collective.post()?;
        Ok(collective)
    }

    /// Build the internal `ucc_coll_args` struct from builder state.
    fn build_args(&self) -> Result<ucc_coll_args, UccStatus> {
        let src = self
            .src
            .ok_or(UccStatus::Known(UccError::ErrInvalidParam))?;
        let dst = self
            .dst
            .ok_or(UccStatus::Known(UccError::ErrInvalidParam))?;
        let count = self.count.unwrap_or(1);
        let datatype = self.datatype.unwrap_or(DataType::Uint8.as_raw() as u32);

        // SAFETY: ucc_coll_args is a POD struct; we initialize all fields explicitly.
        let mut args: ucc_coll_args = unsafe { std::mem::zeroed() };
        args.coll_type = self.coll_type.as_raw();
        args.src.info.buffer = src;
        args.dst.info.buffer = dst;
        args.src.info.count = count;
        args.src.info.datatype = datatype as ucc_datatype_t;
        args.dst.info.count = self.dst_count.unwrap_or(count);
        args.dst.info.datatype = datatype as ucc_datatype_t;
        args.src.info.mem_type = ucc_memory_type_UCC_MEMORY_TYPE_HOST;
        args.dst.info.mem_type = ucc_memory_type_UCC_MEMORY_TYPE_HOST;
        args.op = self
            .reduction_op
            .map(|op| op.as_raw())
            .unwrap_or(ucc_reduction_op_t_UCC_OP_SUM);
        args.root = self.root.unwrap_or(0);
        args.tag = self.tag.unwrap_or(0) as ucc_coll_id_t;
        args.flags = self.flags;
        // UCC 1.9.0 memcpys the args, then forces flags to 0 and copies them
        // back only when mask & UCC_COLL_ARGS_FIELD_FLAGS; the user tag is
        // honored only when mask & UCC_COLL_ARGS_FIELD_TAG (otherwise a
        // sequence number is substituted). Without these bits, with_inplace /
        // with_tag settings are silently stripped by ucc_collective_init.
        if self.flags != 0 {
            args.mask |= ucc_coll_args_field_UCC_COLL_ARGS_FIELD_FLAGS as u64;
        }
        if self.tag.is_some() {
            args.mask |= ucc_coll_args_field_UCC_COLL_ARGS_FIELD_TAG as u64;
        }
        args.error_type = ucc_error_type_t_UCC_ERR_TYPE_LOCAL;
        args.cb = ucc_coll_callback {
            cb: None,
            data: std::ptr::null_mut(),
        };
        args.timeout = 0.0;
        Ok(args)
    }
}

/// An initialized collective operation ready to be posted.
///
/// Holds the collective request handle until the operation completes.
/// Use [`Self::test`] to record completion. Dropping a collective whose
/// completion was not recorded by `test()` leaks its UCC request rather than
/// finalizing it while in flight (UB).
#[must_use = "Collective operations should be posted and waited on"]
pub struct UccCollective<'a> {
    request: ucc_coll_req_h,
    coll_type: UccCollectiveType,
    completed: std::cell::Cell<bool>,
    _team: UccTeam,
    _phantom: std::marker::PhantomData<&'a mut [u8]>,
}

impl<'a> UccCollective<'a> {
    /// Get the raw status value from the request.
    ///
    /// # Safety
    /// This exposes the raw FFI status type. Prefer is_complete(), is_in_progress(),
    /// or check() for idiomatic Rust code.
    #[allow(non_upper_case_globals)]
    pub(crate) fn raw_status(&self) -> ucc_status_t {
        unsafe { ucc_collective_test(self.request) }
    }

    /// Check if the collective operation has completed.
    ///
    /// Returns true if the operation has completed (either successfully or with an error).
    /// This does not advance the operation; it only checks the current status.
    pub fn is_complete(&self) -> bool {
        let status = self.raw_status();
        status == ucc_status_t_UCC_OK || status < 0
    }

    /// Check if the collective operation is still in progress.
    ///
    /// Returns true while the operation is running: `UCC_INPROGRESS` (posted,
    /// in progress) or `UCC_OPERATION_INITIALIZED` (initialized, not yet
    /// posted). `UCC_ERR_NO_MESSAGE` is a genuine error, not an in-progress
    /// state.
    pub fn is_in_progress(&self) -> bool {
        let status = self.raw_status();
        status == ucc_status_t_UCC_INPROGRESS || status == ucc_status_t_UCC_OPERATION_INITIALIZED
    }

    /// Check the status of the collective operation.
    ///
    /// Returns Ok(()) if the operation has completed successfully.
    /// Returns Err if the operation has completed with an error.
    /// Returns Ok(()) if the operation is still in progress (caller should poll again).
    ///
    /// This is the recommended way to check status instead of peeking at raw fields.
    #[allow(non_upper_case_globals)]
    pub fn check(&self) -> Result<(), UccStatus> {
        let status = self.raw_status();
        match status {
            ucc_status_t_UCC_OK => Ok(()),
            ucc_status_t_UCC_INPROGRESS | ucc_status_t_UCC_OPERATION_INITIALIZED => Ok(()),
            s if s < 0 => Err(UccStatus::from_raw(s)),
            s => Err(UccStatus::Unknown(s)),
        }
    }

    /// Post the collective operation for asynchronous execution.
    ///
    /// Returns immediately — the collective runs asynchronously.
    /// Use `request()` to get the raw handle for completion testing.
    pub fn post(&self) -> Result<(), UccStatus> {
        let status = unsafe {
            // Safety: self.request is a valid collective request handle from ucc_collective_init.
            ucc_collective_post(self.request)
        };
        check_status(status)
    }

    /// Triggered post — post the collective with an execution engine event.
    ///
    /// Posts the collective operation to be triggered by the specified
    /// event from the execution engine. The collective will execute
    /// when the event is signaled.
    ///
    /// # Safety
    ///
    /// The `ee` and `event` must be valid and obtained from the execution engine
    /// (e.g., via `UccExecutionEngine::wait_event()`). The event must remain
    /// valid for the duration of the triggered post call.
    pub unsafe fn triggered_post(
        &self,
        ee: &crate::event_engine::UccExecutionEngine,
        event: &crate::event_engine::UccEvent,
    ) -> Result<(), UccStatus> {
        let status = ucc_collective_triggered_post(ee.as_raw(), event.as_raw());
        check_status(status)
    }

    /// Explicitly finalize the collective operation.
    /// After calling this, the request is invalid and cannot be used.
    /// Returns Ok(()) if finalized successfully, or if already finalized.
    pub fn finalize(&mut self) -> Result<(), UccStatus> {
        let request = mem::replace(&mut self.request, std::ptr::null_mut());
        if request.is_null() {
            return Ok(()); // Already finalized
        }
        let status = unsafe {
            // Safety: request is a valid collective request handle.
            ucc_collective_finalize(request)
        };
        check_status(status)
    }

    /// Check if the collective is still valid (has not been finalized).
    pub fn is_valid(&self) -> bool {
        !self.request.is_null()
    }

    /// Get the raw request handle for internal use.
    #[allow(dead_code)]
    pub(crate) fn request(&self) -> ucc_coll_req_h {
        self.request
    }

    /// Test whether this collective has completed and track completion for drop.
    ///
    /// Polls the request via the `ucc_collective_test()` wrapper (a
    /// `static inline` accessor in the UCC header, reproduced in this module).
    #[allow(non_upper_case_globals)]
    pub fn test(&self) -> Result<bool, UccStatus> {
        let status = unsafe {
            // SAFETY: self.request is a valid handle from ucc_collective_init.
            ucc_collective_test(self.request)
        };
        match status {
            ucc_status_t_UCC_OK => {
                self.completed.set(true);
                Ok(true)
            }
            ucc_status_t_UCC_INPROGRESS | ucc_status_t_UCC_OPERATION_INITIALIZED => Ok(false),
            s if s < 0 => Err(UccStatus::from_raw(s)),
            s => Err(UccStatus::Unknown(s)),
        }
    }

    /// Get the collective type.
    pub fn coll_type(&self) -> UccCollectiveType {
        self.coll_type
    }
}

impl<'a> Drop for UccCollective<'a> {
    fn drop(&mut self) {
        if self.request.is_null() {
            return;
        }
        // See UccCollectiveRequest::drop: terminal (completed or errored)
        // requests are finalized; a still-running one is leaked because
        // finalizing mid-flight would free state the TL transports use.
        let running = self.raw_status() == ucc_status_t_UCC_INPROGRESS;
        if self.completed.get() || !running {
            let request = mem::replace(&mut self.request, std::ptr::null_mut());
            let _ = unsafe { ucc_collective_finalize(request) };
        } else {
            eprintln!(
                "dropping a running UCC collective; finalizing mid-flight \
                 would free state the transports still use, so it is leaked"
            );
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::bindings::{
        ucc_dt_type_t_UCC_DATATYPE_CLASS_MASK, ucc_dt_type_t_UCC_DATATYPE_GENERIC,
    };
    use crate::context::UccContext;
    use crate::lib_init::UccLib;

    #[test]
    fn collective_types_map_to_their_ucc_constants() {
        use UccCollectiveType::*;
        for (ty, raw) in [
            (Allreduce, ucc_coll_type_t_UCC_COLL_TYPE_ALLREDUCE),
            (Reduce, ucc_coll_type_t_UCC_COLL_TYPE_REDUCE),
            (Broadcast, ucc_coll_type_t_UCC_COLL_TYPE_BCAST),
            (Allgather, ucc_coll_type_t_UCC_COLL_TYPE_ALLGATHER),
            (ReduceScatter, ucc_coll_type_t_UCC_COLL_TYPE_REDUCE_SCATTER),
            (Gather, ucc_coll_type_t_UCC_COLL_TYPE_GATHER),
            (GatherV, ucc_coll_type_t_UCC_COLL_TYPE_GATHERV),
            (Scatter, ucc_coll_type_t_UCC_COLL_TYPE_SCATTER),
            (ScatterV, ucc_coll_type_t_UCC_COLL_TYPE_SCATTERV),
            (Alltoall, ucc_coll_type_t_UCC_COLL_TYPE_ALLTOALL),
            (AlltoallV, ucc_coll_type_t_UCC_COLL_TYPE_ALLTOALLV),
            (Barrier, ucc_coll_type_t_UCC_COLL_TYPE_BARRIER),
            (FanIn, ucc_coll_type_t_UCC_COLL_TYPE_FANIN),
            (FanOut, ucc_coll_type_t_UCC_COLL_TYPE_FANOUT),
        ] {
            assert_eq!(ty.as_raw(), raw, "{ty:?}");
        }
    }

    #[test]
    fn reduction_ops_map_to_their_ucc_constants() {
        use UccReductionOp::*;
        for (op, raw) in [
            (Sum, ucc_reduction_op_t_UCC_OP_SUM),
            (Prod, ucc_reduction_op_t_UCC_OP_PROD),
            (Max, ucc_reduction_op_t_UCC_OP_MAX),
            (Min, ucc_reduction_op_t_UCC_OP_MIN),
            (Land, ucc_reduction_op_t_UCC_OP_LAND),
            (Lor, ucc_reduction_op_t_UCC_OP_LOR),
            (Lxor, ucc_reduction_op_t_UCC_OP_LXOR),
            (Band, ucc_reduction_op_t_UCC_OP_BAND),
            (Bor, ucc_reduction_op_t_UCC_OP_BOR),
            (Bxor, ucc_reduction_op_t_UCC_OP_BXOR),
        ] {
            assert_eq!(op.as_raw(), raw, "{op:?}");
        }
    }

    #[test]
    fn datatype_ordinals_and_sizes_match_ucc_header() {
        let expected = [
            (DataType::Int8, 0, 1),
            (DataType::Int16, 1, 2),
            (DataType::Int32, 2, 4),
            (DataType::Int64, 3, 8),
            (DataType::Int128, 4, 16),
            (DataType::Uint8, 5, 1),
            (DataType::Uint16, 6, 2),
            (DataType::Uint32, 7, 4),
            (DataType::Uint64, 8, 8),
            (DataType::Uint128, 9, 16),
            (DataType::Float16, 10, 2),
            (DataType::Float32, 11, 4),
            (DataType::Float64, 12, 8),
            (DataType::BFloat16, 13, 2),
            (DataType::Float128, 14, 16),
            (DataType::Float32Complex, 15, 8),
            (DataType::Float64Complex, 16, 16),
            (DataType::Float128Complex, 17, 32),
        ];
        for (datatype, ordinal, size) in expected {
            // Bare ordinal matches the UCC_DT_* macro ids in ucc/api/ucc.h...
            assert_eq!(datatype.ordinal(), ordinal);
            // ...and the raw value UCC receives is the UCC_PREDEFINED_DT
            // encoding of that id, per ucc/api/ucc_def.h.
            assert_eq!(datatype.as_raw(), predefined_dt_encoding(ordinal));
            assert_eq!(datatype.size_in_bytes(), size);
        }
    }

    /// `UCC_PREDEFINED_DT(_id)` from ucc/api/ucc_def.h, computed from the
    /// bindgen-generated class/shift constants so the encoding is cross-checked
    /// against the committed bindings rather than hard-coded bits here.
    fn predefined_dt_encoding(id: u64) -> ucc_datatype_t {
        (id << ucc_dt_type_t_UCC_DATATYPE_SHIFT as ucc_datatype_t)
            | ucc_dt_type_t_UCC_DATATYPE_PREDEFINED as ucc_datatype_t
    }

    #[test]
    fn datatype_as_raw_uses_predefined_dt_encoding() {
        // Representative set: ids 5 (UCC_DT_UINT8), 8 (UCC_DT_UINT64),
        // 2 (UCC_DT_INT32), 12 (UCC_DT_FLOAT64), 0 (UCC_DT_INT8),
        // 15 (UCC_DT_FLOAT32_COMPLEX) per the UCC 1.9.0 header enum order.
        let cases = [
            (DataType::Int8, 0u64),
            (DataType::Uint8, 5),
            (DataType::Int32, 2),
            (DataType::Uint64, 8),
            (DataType::Float64, 12),
            (DataType::Float32Complex, 15),
        ];
        for (datatype, id) in cases {
            assert_eq!(datatype.as_raw(), predefined_dt_encoding(id));
        }
        // The bug this fixes: the raw value must not be the bare id.
        assert_ne!(DataType::Uint64.as_raw(), 8);
        assert_eq!(DataType::Uint64.as_raw(), 8 << 3);
        assert_eq!(
            DataType::Uint64.as_raw(),
            8u64 << ucc_dt_type_t_UCC_DATATYPE_SHIFT
        );
    }

    #[test]
    fn datatype_encoding_classifies_as_predefined_not_generic() {
        // UCC distinguishes predefined from user-defined (generic) datatypes
        // purely via the low UCC_DATATYPE_CLASS_MASK bits: every encoded
        // predefined value must have the PREDEFINED class and must NOT carry
        // the GENERIC bit, so a raw user-defined handle (which does) can never
        // collide with a predefined one.
        for datatype in [
            DataType::Int8,
            DataType::Int16,
            DataType::Int32,
            DataType::Int64,
            DataType::Int128,
            DataType::Uint8,
            DataType::Uint16,
            DataType::Uint32,
            DataType::Uint64,
            DataType::Uint128,
            DataType::Float16,
            DataType::Float32,
            DataType::Float64,
            DataType::BFloat16,
            DataType::Float128,
            DataType::Float32Complex,
            DataType::Float64Complex,
            DataType::Float128Complex,
        ] {
            let raw = datatype.as_raw();
            assert_eq!(
                raw & ucc_dt_type_t_UCC_DATATYPE_CLASS_MASK as ucc_datatype_t,
                ucc_dt_type_t_UCC_DATATYPE_PREDEFINED as ucc_datatype_t
            );
            assert_eq!(
                raw & ucc_dt_type_t_UCC_DATATYPE_GENERIC as ucc_datatype_t,
                0
            );
            // The id must round-trip back out of the encoding.
            assert_eq!(
                raw >> ucc_dt_type_t_UCC_DATATYPE_SHIFT as ucc_datatype_t,
                datatype.ordinal()
            );
        }
    }

    #[test]
    fn typed_and_raw_dtype_builder_methods_set_same_value() {
        let typed = CollectiveBuilder::new(UccCollectiveType::Allreduce)
            .with_dtype(DataType::Float64)
            .datatype;
        let raw = CollectiveBuilder::new(UccCollectiveType::Allreduce)
            .with_dtype_raw(DataType::Float64.as_raw() as u32)
            .datatype;
        assert_eq!(typed, raw);
        // The stored value flows verbatim into ucc_coll_args.info.datatype.
        let src = [0u8; 8];
        let mut dst = [0u8; 8];
        let args = CollectiveBuilder::new(UccCollectiveType::Allreduce)
            .with_dtype(DataType::Float64)
            .with_src(&src)
            .with_dst(&mut dst)
            .build_args()
            .unwrap();
        // SAFETY: build_args fully initializes both operands' union fields.
        unsafe {
            assert_eq!(args.src.info.datatype, DataType::Float64.as_raw());
            assert_eq!(args.dst.info.datatype, DataType::Float64.as_raw());
        }
    }

    #[test]
    fn inplace_builder_sets_in_place_flag() {
        let mut buf = [0u8; 4];
        let args = CollectiveBuilder::new(UccCollectiveType::Allreduce)
            .with_inplace(&mut buf)
            .build_args()
            .unwrap();
        assert_ne!(
            args.flags & ucc_coll_args_flags_t_UCC_COLL_ARGS_FLAG_IN_PLACE as u64,
            0
        );
        // ucc_collective_init copies flags back only through this mask bit;
        // without it UCC strips the IN_PLACE flag and UCC_IS_INPLACE() lies.
        assert_ne!(
            args.mask & ucc_coll_args_field_UCC_COLL_ARGS_FIELD_FLAGS as u64,
            0
        );
    }

    #[test]
    fn tag_builder_sets_tag_mask_bit() {
        let src = [0u8; 4];
        let mut dst = [0u8; 4];
        let args = CollectiveBuilder::new(UccCollectiveType::Allreduce)
            .with_src(&src)
            .with_dst(&mut dst)
            .with_count(1)
            .with_tag(42)
            .build_args()
            .unwrap();
        assert_ne!(args.tag, 0);
        // tl_ucp honors the user tag only when this bit is set; otherwise it
        // substitutes a sequence number and cross-matching breaks.
        assert_ne!(
            args.mask & ucc_coll_args_field_UCC_COLL_ARGS_FIELD_TAG as u64,
            0
        );
        // Flags untouched -> no FLAGS bit.
        assert_eq!(
            args.mask & ucc_coll_args_field_UCC_COLL_ARGS_FIELD_FLAGS as u64,
            0
        );
    }

    #[test]
    fn plain_builder_leaves_flags_and_tag_mask_zero() {
        let src = [0u8; 4];
        let mut dst = [0u8; 4];
        let args = CollectiveBuilder::new(UccCollectiveType::Allreduce)
            .with_src(&src)
            .with_dst(&mut dst)
            .with_count(1)
            .build_args()
            .unwrap();
        assert_eq!(args.flags, 0);
        assert_eq!(args.tag, 0);
        assert_eq!(
            args.mask
                & (ucc_coll_args_field_UCC_COLL_ARGS_FIELD_FLAGS
                    | ucc_coll_args_field_UCC_COLL_ARGS_FIELD_TAG) as u64,
            0
        );
    }

    #[test]
    fn test_collective_builder_creation() {
        let builder = CollectiveBuilder::new(UccCollectiveType::Allreduce);
        let _ = builder
            .with_count(100)
            .with_reduction_op(UccReductionOp::Sum)
            .with_root(0);
        // Builder created successfully — actual init requires live UCC resources
    }

    #[test]
    fn test_collective_builder_dst_count() {
        let src_buf = [1u8; 4];
        let mut dst_buf = [0u8; 16];
        let args = CollectiveBuilder::new(UccCollectiveType::Allgather)
            .with_count(4)
            .with_dst_count(16)
            .with_dtype(DataType::Uchar)
            .with_src(&src_buf)
            .with_dst(&mut dst_buf)
            .build_args()
            .unwrap();
        unsafe {
            assert_eq!(args.src.info.count, 4);
        }
        unsafe {
            assert_eq!(args.dst.info.count, 16);
        }
    }

    #[test]
    fn test_raw_status_ok() {
        // Test that raw_status returns the correct value for a completed request
        // This test will be a compile-time check that the method exists
        let _fn_exists: fn(&UccCollectiveRequest<'static>) -> ucc_status_t =
            UccCollectiveRequest::<'static>::raw_status;
    }

    #[test]
    fn test_is_complete_true() {
        // Test that is_complete returns true for completed operations
        // This test will be a compile-time check that the method exists
        let _fn_exists: fn(&UccCollectiveRequest<'static>) -> bool =
            UccCollectiveRequest::<'static>::is_complete;
    }

    #[test]
    fn test_is_in_progress_inprogress() {
        // Test that is_in_progress returns true for INPROGRESS status
        // This test will be a compile-time check that the method exists
        let _fn_exists: fn(&UccCollectiveRequest<'static>) -> bool =
            UccCollectiveRequest::<'static>::is_in_progress;
    }

    #[test]
    fn test_is_in_progress_no_message() {
        // Existence check for is_in_progress. Note: UCC_ERR_NO_MESSAGE is a
        // genuine error status, not an in-progress state (#17).
        let _fn_exists: fn(&UccCollectiveRequest<'static>) -> bool =
            UccCollectiveRequest::<'static>::is_in_progress;
    }

    #[test]
    fn test_check_error() {
        // Test that check returns Err for error status
        // This test will be a compile-time check that the method exists
        let _fn_exists: fn(&UccCollectiveRequest<'static>) -> Result<(), UccStatus> =
            UccCollectiveRequest::<'static>::check;
    }

    #[test]
    fn test_collective_explicit_finalize() {
        // This test verifies the finalize() API exists and is callable.
        // Actual UCC execution requires live resources, so we test the API surface.
        // Create a mock request structure to test finalize logic
        let mut mock_request = UccCollectiveRequest::new(std::ptr::null_mut());

        // Finalize on null request should return Ok
        assert!(mock_request.finalize().is_ok());
        assert!(!mock_request.is_valid());

        // is_valid should return false for null request
        assert!(!mock_request.is_valid());
    }

    #[test]
    fn test_collective_is_valid() {
        let mock_request = UccCollectiveRequest::new(std::ptr::null_mut());

        assert!(!mock_request.is_valid());
    }

    #[test]
    fn test_collective_auto_finalize() {
        // Verify that Drop does not panic
        let mock_request = UccCollectiveRequest::new(std::ptr::null_mut());

        drop(mock_request);
        // If we reach here, no panic occurred
    }

    #[test]
    fn allgather_counts_zero_send_elems() {
        let lib = UccLib::init().unwrap();
        let ctx = UccContext::new(lib.clone()).unwrap();
        let team = UccTeam::new(ctx.clone()).unwrap();
        let team_size = 1;
        let send_elems = 0;
        let send_buf: &[u8] = &[];
        let mut recv_buf = vec![0u8; team_size * send_elems];

        let request = team
            .allgather(send_buf, &mut recv_buf, DataType::Uint8)
            .unwrap();
        while !request.test().unwrap() {
            ctx.progress();
        }
        assert_eq!(request.raw_status(), ucc_status_t_UCC_OK);
        drop(request);

        assert!(recv_buf.is_empty());
    }

    #[test]
    fn allgather_counts_single_rank() {
        let lib = UccLib::init().unwrap();
        let ctx = UccContext::new(lib.clone()).unwrap();
        let team = UccTeam::new(ctx.clone()).unwrap();
        let send_buf = [1u8, 2, 3, 4];
        let mut recv_buf = [0u8; 4];

        let request = team
            .allgather(&send_buf, &mut recv_buf, DataType::Uint8)
            .unwrap();
        while !request.test().unwrap() {
            ctx.progress();
        }
        assert_eq!(request.raw_status(), ucc_status_t_UCC_OK);
        drop(request);

        assert_eq!(recv_buf, send_buf);
    }
}
