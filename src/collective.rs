//! UCC collective operation builder and execution.
//!
//! Provides a type-safe builder for initializing and posting collective
//! operations (allreduce, broadcast, allgather, reduce, barrier, etc.).

use crate::bindings::{
    ucc_coll_args, ucc_coll_args_field_UCC_COLL_ARGS_FIELD_FLAGS,
    ucc_coll_args_field_UCC_COLL_ARGS_FIELD_TAG,
    ucc_coll_args_flags_t_UCC_COLL_ARGS_FLAG_CONTIG_DST_BUFFER,
    ucc_coll_args_flags_t_UCC_COLL_ARGS_FLAG_CONTIG_SRC_BUFFER,
    ucc_coll_args_flags_t_UCC_COLL_ARGS_FLAG_COUNT_64BIT,
    ucc_coll_args_flags_t_UCC_COLL_ARGS_FLAG_DISPLACEMENTS_64BIT,
    ucc_coll_args_flags_t_UCC_COLL_ARGS_FLAG_IN_PLACE,
    ucc_coll_args_flags_t_UCC_COLL_ARGS_FLAG_PERSISTENT,
    ucc_coll_args_hints_t_UCC_COLL_ARGS_HINT_OPTIMIZE_LATENCY,
    ucc_coll_args_hints_t_UCC_COLL_ARGS_HINT_OPTIMIZE_OVERLAP_CPU,
    ucc_coll_args_hints_t_UCC_COLL_ARGS_HINT_OPTIMIZE_OVERLAP_GPU, ucc_coll_callback,
    ucc_coll_id_t, ucc_coll_req_h, ucc_coll_type_t, ucc_coll_type_t_UCC_COLL_TYPE_ALLGATHER,
    ucc_coll_type_t_UCC_COLL_TYPE_ALLREDUCE, ucc_coll_type_t_UCC_COLL_TYPE_ALLTOALL,
    ucc_coll_type_t_UCC_COLL_TYPE_ALLTOALLV, ucc_coll_type_t_UCC_COLL_TYPE_BARRIER,
    ucc_coll_type_t_UCC_COLL_TYPE_BCAST, ucc_coll_type_t_UCC_COLL_TYPE_FANIN,
    ucc_coll_type_t_UCC_COLL_TYPE_FANOUT, ucc_coll_type_t_UCC_COLL_TYPE_GATHER,
    ucc_coll_type_t_UCC_COLL_TYPE_GATHERV, ucc_coll_type_t_UCC_COLL_TYPE_REDUCE,
    ucc_coll_type_t_UCC_COLL_TYPE_REDUCE_SCATTER, ucc_coll_type_t_UCC_COLL_TYPE_SCATTER,
    ucc_coll_type_t_UCC_COLL_TYPE_SCATTERV, ucc_collective_finalize, ucc_collective_init,
    ucc_collective_post, ucc_collective_triggered_post, ucc_datatype_t,
    ucc_dt_type_t_UCC_DATATYPE_PREDEFINED, ucc_dt_type_t_UCC_DATATYPE_SHIFT,
    ucc_error_type_t_UCC_ERR_TYPE_LOCAL, ucc_memory_type_UCC_MEMORY_TYPE_HOST, ucc_reduction_op_t,
    ucc_reduction_op_t_UCC_OP_BAND, ucc_reduction_op_t_UCC_OP_BOR, ucc_reduction_op_t_UCC_OP_BXOR,
    ucc_reduction_op_t_UCC_OP_LAND, ucc_reduction_op_t_UCC_OP_LOR, ucc_reduction_op_t_UCC_OP_LXOR,
    ucc_reduction_op_t_UCC_OP_MAX, ucc_reduction_op_t_UCC_OP_MIN, ucc_reduction_op_t_UCC_OP_PROD,
    ucc_reduction_op_t_UCC_OP_SUM, ucc_status_t, ucc_status_t_UCC_INPROGRESS, ucc_status_t_UCC_OK,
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

    /// The predefined datatype that `raw` encodes, if any.
    fn from_raw(raw: u32) -> Option<Self> {
        Self::ALL
            .into_iter()
            .find(|datatype| datatype.as_raw() == ucc_datatype_t::from(raw))
    }

    const ALL: [Self; 18] = [
        Self::Int8,
        Self::Int16,
        Self::Int32,
        Self::Int64,
        Self::Int128,
        Self::Uint8,
        Self::Uint16,
        Self::Uint32,
        Self::Uint64,
        Self::Uint128,
        Self::Float16,
        Self::Float32,
        Self::Float64,
        Self::BFloat16,
        Self::Float128,
        Self::Float32Complex,
        Self::Float64Complex,
        Self::Float128Complex,
    ];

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

    /// Finalize the collective and report UCC's status.
    ///
    /// Dropping a finished collective also finalizes it, but ignores the
    /// status. If the collective is still running, UCC refuses and returns
    /// `ErrInvalidParam`, and the UCC request is leaked as in `Drop`.
    ///
    /// This consumes the collective, so it cannot be used afterwards:
    ///
    /// ```compile_fail,E0382
    /// fn use_after_finalize(request: ucc::collective::UccCollectiveRequest<'_>) {
    ///     let _ = request.finalize();
    ///     let _ = request.test();
    /// }
    /// ```
    pub fn finalize(mut self) -> Result<(), UccStatus> {
        // Leave null behind so that `Drop` does not finalize it again.
        let request = mem::replace(&mut self.request, std::ptr::null_mut());
        // SAFETY: the handle came from ucc_collective_init, and only this
        // method and `Drop` release it.
        check_status(unsafe { ucc_collective_finalize(request) })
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
///
/// # Counts
///
/// Counts are in elements. With `n` ranks, [`Self::init`] requires:
///
/// | Collective | `with_count` (source) | `with_dst_count` (default: same) |
/// |---|---|---|
/// | Allreduce, Reduce | elements | same as source |
/// | Broadcast | elements | ignored |
/// | Allgather, Gather | elements per rank | `n` times the source |
/// | ReduceScatter, Scatter | `n` times the destination | elements per rank |
/// | Alltoall | elements for all ranks, a multiple of `n` | same as source |
/// | Barrier, FanIn, FanOut | ignored | ignored |
///
/// Reduce, Gather and Scatter check the counts against each other only on the
/// root.
/// In-place Allgather, Gather and ReduceScatter take their total from the
/// destination count, and in-place Scatter from the source count.
///
/// `init` returns `ErrInvalidParam`, without calling UCC, if:
///
/// * a slice this rank uses is shorter than its count
/// * the counts break the table above, or the root is outside the team
/// * a rank other than the root broadcasts from [`Self::with_src`], which is
///   read-only; use [`Self::with_inplace`]
/// * the raw datatype is not a predefined one, or a flag needs an argument
///   the builder cannot set (timeout, memory handles)
///
/// It returns `ErrNotSupported` for GatherV, ScatterV and AlltoallV, which
/// need per-rank counts that the builder cannot express.
pub struct CollectiveBuilder<'a> {
    coll_type: UccCollectiveType,
    /// Host buffer for `src.info.buffer` (live until coll completes).
    src: Option<Buffer>,
    /// Host buffer for `dst.info.buffer` (live until coll completes).
    dst: Option<Buffer>,
    count: Option<u64>,
    dst_count: Option<u64>,
    datatype: Option<u32>,
    reduction_op: Option<UccReductionOp>,
    root: Option<u64>,
    tag: Option<u16>,
    flags: u64,
    _bufs: std::marker::PhantomData<&'a mut [u8]>,
}

#[derive(Clone, Copy)]
struct Buffer {
    ptr: *mut std::os::raw::c_void,
    /// Length in bytes. `None` for a raw pointer, whose caller vouches for it.
    len: Option<usize>,
    writable: bool,
}

impl Buffer {
    /// Whether the buffer holds `count` elements of `elem_size` bytes.
    fn holds(&self, count: u64, elem_size: usize) -> bool {
        let needed = count.checked_mul(elem_size as u64);
        self.len
            .is_none_or(|len| needed.is_some_and(|needed| needed <= len as u64))
    }
}

/// Flags that need no argument beyond what [`CollectiveBuilder`] sets.
const SUPPORTED_FLAGS: u64 = (ucc_coll_args_flags_t_UCC_COLL_ARGS_FLAG_IN_PLACE
    | ucc_coll_args_flags_t_UCC_COLL_ARGS_FLAG_PERSISTENT
    | ucc_coll_args_flags_t_UCC_COLL_ARGS_FLAG_COUNT_64BIT
    | ucc_coll_args_flags_t_UCC_COLL_ARGS_FLAG_DISPLACEMENTS_64BIT
    | ucc_coll_args_flags_t_UCC_COLL_ARGS_FLAG_CONTIG_SRC_BUFFER
    | ucc_coll_args_flags_t_UCC_COLL_ARGS_FLAG_CONTIG_DST_BUFFER
    | ucc_coll_args_hints_t_UCC_COLL_ARGS_HINT_OPTIMIZE_OVERLAP_CPU
    | ucc_coll_args_hints_t_UCC_COLL_ARGS_HINT_OPTIMIZE_OVERLAP_GPU
    | ucc_coll_args_hints_t_UCC_COLL_ARGS_HINT_OPTIMIZE_LATENCY)
    as u64;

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
        self.src = Some(Buffer {
            ptr: src.as_ptr() as *mut std::os::raw::c_void,
            len: Some(src.len()),
            writable: false,
        });
        self
    }

    /// Set the destination buffer from a mutable byte slice.
    ///
    /// The memory must remain valid until the collective request is finalized.
    pub fn with_dst(mut self, dst: &'a mut [u8]) -> Self {
        self.dst = Some(Buffer {
            ptr: dst.as_mut_ptr() as *mut std::os::raw::c_void,
            len: Some(dst.len()),
            writable: true,
        });
        self
    }

    /// Set both source and destination to the same in-place buffer.
    pub fn with_inplace(mut self, buf: &'a mut [u8]) -> Self {
        let buffer = Buffer {
            ptr: buf.as_mut_ptr() as *mut std::os::raw::c_void,
            len: Some(buf.len()),
            writable: true,
        };
        self.src = Some(buffer);
        self.dst = Some(buffer);
        self.flags |= ucc_coll_args_flags_t_UCC_COLL_ARGS_FLAG_IN_PLACE as u64;
        self
    }

    /// Set a raw source pointer (advanced).
    ///
    /// # Safety
    /// `src` must point to a valid host buffer that remains live until the
    /// collective request is finalized. Its length is not checked: it must hold
    /// the elements given by [`Self::with_count`].
    /// It must also be writable for a broadcast on a rank other than the root.
    pub unsafe fn with_src_ptr(mut self, src: *mut std::os::raw::c_void) -> Self {
        self.src = Some(Buffer {
            ptr: src,
            len: None,
            writable: true,
        });
        self
    }

    /// Set a raw destination pointer (advanced).
    ///
    /// # Safety
    /// `dst` must point to a valid host buffer that remains live until the
    /// collective request is finalized. Its length is not checked: it must hold
    /// the elements given by [`Self::with_dst_count`].
    pub unsafe fn with_dst_ptr(mut self, dst: *mut std::os::raw::c_void) -> Self {
        self.dst = Some(Buffer {
            ptr: dst,
            len: None,
            writable: true,
        });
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
    /// unless you hold a pre-encoded UCC handle. [`Self::init`] refuses values
    /// that are not predefined datatypes.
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

    /// Set collective flags. The in-place flag stays set after
    /// [`Self::with_inplace`].
    pub fn with_flags(mut self, flags: u64) -> Self {
        let in_place = ucc_coll_args_flags_t_UCC_COLL_ARGS_FLAG_IN_PLACE as u64;
        self.flags = flags | (self.flags & in_place);
        self
    }

    /// Initialize the collective operation (without posting).
    ///
    /// Returns a [`UccCollective<'a>`] that can be posted later via `post()`.
    /// See [`CollectiveBuilder`] for the arguments it refuses.
    #[must_use = "Result should be checked"]
    pub fn init(self, team: &UccTeam) -> Result<UccCollective<'a>, UccStatus> {
        let mut args = self.build_args()?;
        self.check_args(team.ep()?, u64::from(team.size()?))?;
        let mut coll_req: ucc_coll_req_h = std::ptr::null_mut();
        let status = unsafe {
            // SAFETY: args is fully initialized POD, check_args matched its
            // counts to the buffers, and the team handle is valid.
            ucc_collective_init(&mut args, &mut coll_req, team.handle())
        };
        check_status(status)?;
        if coll_req.is_null() {
            return Err(UccStatus::Known(UccError::ErrNoResource));
        }
        Ok(UccCollective {
            request: coll_req,
            coll_type: self.coll_type,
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

    /// Refuse arguments that would let UCC access memory outside the buffers.
    ///
    /// UCC's algorithms take the copy size from either count, so the counts
    /// must agree with each other as well as fit their buffers.
    fn check_args(&self, rank: u64, team_size: u64) -> Result<(), UccStatus> {
        use UccCollectiveType::*;
        const INVALID: UccStatus = UccStatus::Known(UccError::ErrInvalidParam);

        let (Some(src), Some(dst)) = (self.src, self.dst) else {
            return Err(INVALID);
        };
        let elem_size = match self.datatype {
            None => DataType::Uint8.size_in_bytes(),
            Some(raw) => DataType::from_raw(raw).ok_or(INVALID)?.size_in_bytes(),
        };
        if self.flags & !SUPPORTED_FLAGS != 0 {
            return Err(INVALID);
        }
        let root = self.root.unwrap_or(0);
        let rooted = matches!(
            self.coll_type,
            Broadcast | Reduce | Gather | Scatter | FanIn | FanOut
        );
        if rooted && root >= team_size {
            return Err(INVALID);
        }

        let is_root = rank == root;
        let in_place = self.flags & ucc_coll_args_flags_t_UCC_COLL_ARGS_FLAG_IN_PLACE as u64 != 0;
        let count = self.count.unwrap_or(1);
        let dst_count = self.dst_count.unwrap_or(count);
        let is_total = |total: u64, block: u64| block.checked_mul(team_size) == Some(total);
        let divides = |total: u64| total.is_multiple_of(team_size);

        let (counts_agree, uses_src, uses_dst) = match self.coll_type {
            Barrier | FanIn | FanOut => return Ok(()),
            GatherV | ScatterV | AlltoallV => {
                return Err(UccStatus::Known(UccError::ErrNotSupported));
            }
            // UCC receives into the source buffer on every rank but the root.
            Broadcast => (is_root || src.writable, true, false),
            Allreduce => (count == dst_count, true, true),
            Reduce => (!is_root || count == dst_count, true, is_root),
            Allgather if in_place => (divides(dst_count), true, true),
            Allgather => (is_total(dst_count, count), true, true),
            Gather if in_place && is_root => (divides(dst_count), true, true),
            Gather => (!is_root || is_total(dst_count, count), true, is_root),
            Scatter if in_place && is_root => (divides(count), true, true),
            Scatter => (!is_root || is_total(count, dst_count), is_root, true),
            Alltoall => (count == dst_count && divides(count), true, true),
            ReduceScatter if in_place => (divides(dst_count), true, true),
            ReduceScatter => (is_total(count, dst_count), true, true),
        };
        let fits = (!uses_src || src.holds(count, elem_size))
            && (!uses_dst || dst.holds(dst_count, elem_size));
        if counts_agree && fits {
            Ok(())
        } else {
            Err(INVALID)
        }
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
        args.src.info.buffer = src.ptr;
        args.dst.info.buffer = dst.ptr;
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
/// Dropping a collective that is still running leaks its UCC request, because
/// UCC cannot finalize it. A collective built with the persistent flag can be
/// posted again once it has completed.
#[must_use = "Collective operations should be posted and waited on"]
pub struct UccCollective<'a> {
    request: ucc_coll_req_h,
    coll_type: UccCollectiveType,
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

    /// Finalize the collective and report UCC's status.
    ///
    /// Dropping a finished collective also finalizes it, but ignores the
    /// status. If the collective is still running, UCC refuses and returns
    /// `ErrInvalidParam`, and the UCC request is leaked as in `Drop`.
    ///
    /// This consumes the collective, so it cannot be used afterwards:
    ///
    /// ```compile_fail,E0382
    /// fn use_after_finalize(collective: ucc::collective::UccCollective<'_>) {
    ///     let _ = collective.finalize();
    ///     let _ = collective.test();
    /// }
    /// ```
    pub fn finalize(mut self) -> Result<(), UccStatus> {
        // Leave null behind so that `Drop` does not finalize it again.
        let request = mem::replace(&mut self.request, std::ptr::null_mut());
        // SAFETY: the handle came from ucc_collective_init, and only this
        // method and `Drop` release it.
        check_status(unsafe { ucc_collective_finalize(request) })
    }

    /// Get the raw request handle for internal use.
    #[allow(dead_code)]
    pub(crate) fn request(&self) -> ucc_coll_req_h {
        self.request
    }

    /// Test whether this collective has completed.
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
            ucc_status_t_UCC_OK => Ok(true),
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
        // Only the current status counts: a persistent request can be running
        // again after it completed once. UCC refuses to finalize a running
        // request, so it is leaked.
        let running = self.raw_status() == ucc_status_t_UCC_INPROGRESS;
        if !running {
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

    const OK: Result<(), UccStatus> = Ok(());
    const INVALID: Result<(), UccStatus> = Err(UccStatus::Known(UccError::ErrInvalidParam));

    /// `check_args` on 4 ranks with root 0, for `src_len`/`dst_len` bytes and
    /// Int32 counts.
    fn check(
        ty: UccCollectiveType,
        rank: u64,
        (src_len, count): (usize, u64),
        (dst_len, dst_count): (usize, u64),
    ) -> Result<(), UccStatus> {
        CollectiveBuilder::new(ty)
            .with_src(&vec![0; src_len])
            .with_dst(&mut vec![0; dst_len])
            .with_count(count)
            .with_dst_count(dst_count)
            .with_dtype(DataType::Int32)
            .check_args(rank, 4)
    }

    #[test]
    fn check_args_wants_exact_buffers_and_matching_counts() {
        use UccCollectiveType::*;
        // (type, rank, source count, destination count, uses src, uses dst)
        for (ty, rank, count, dst_count, uses_src, uses_dst) in [
            (Allreduce, 0, 8, 8, true, true),
            (Reduce, 0, 8, 8, true, true),
            (Reduce, 1, 8, 8, true, false),
            (Allgather, 1, 2, 8, true, true),
            (Gather, 0, 2, 8, true, true),
            (Gather, 1, 2, 8, true, false),
            (Scatter, 0, 8, 2, true, true),
            (Scatter, 1, 8, 2, false, true),
            (Alltoall, 1, 8, 8, true, true),
            (ReduceScatter, 1, 8, 2, true, true),
            (Broadcast, 0, 8, 8, true, false),
        ] {
            let case = format!("{ty:?} on rank {rank}");
            let (src, dst) = (4 * count as usize, 4 * dst_count as usize);
            let run = |s, d| check(ty, rank, (s, count), (d, dst_count));
            assert_eq!(run(src, dst), OK, "{case}");
            let expect = |used| if used { INVALID } else { OK };
            assert_eq!(run(src - 1, dst), expect(uses_src), "{case}: short src");
            assert_eq!(run(src, dst - 1), expect(uses_dst), "{case}: short dst");
            // Counts that disagree are refused even when both buffers are big.
            if uses_src && uses_dst {
                let more = check(ty, rank, (400, count), (400, dst_count + 4));
                assert_eq!(more, INVALID, "{case}: dst count");
                let more = check(ty, rank, (400, count + 4), (400, dst_count));
                assert_eq!(more, INVALID, "{case}: src count");
            }
        }
        // An alltoall total must split evenly between the 4 ranks.
        assert_eq!(check(Alltoall, 0, (400, 6), (400, 6)), INVALID);
    }

    #[test]
    fn check_args_refuses_counts_that_overflow() {
        use UccCollectiveType::*;
        let wraps = u64::MAX / 4 + 1; // times 4 is 0 in u64
        for ty in [Allreduce, Reduce, Broadcast, Alltoall] {
            assert_eq!(check(ty, 0, (16, wraps), (16, wraps)), INVALID, "{ty:?}");
        }
        // Raw pointers skip the length check, so the total itself must not wrap.
        let raw = |ty, count, dst_count| {
            let null = std::ptr::null_mut();
            // SAFETY: check_args never dereferences the pointers.
            unsafe {
                CollectiveBuilder::new(ty)
                    .with_src_ptr(null)
                    .with_dst_ptr(null)
            }
            .with_count(count)
            .with_dst_count(dst_count)
            .check_args(0, 4)
        };
        assert_eq!(raw(Allgather, wraps, 0), INVALID);
        assert_eq!(raw(Gather, wraps, 0), INVALID);
        assert_eq!(raw(Scatter, 0, wraps), INVALID);
        assert_eq!(raw(ReduceScatter, 0, wraps), INVALID);
    }

    #[test]
    fn check_args_in_place() {
        use UccCollectiveType::*;
        let run = |ty, rank, len: usize, count| {
            CollectiveBuilder::new(ty)
                .with_inplace(&mut vec![0; len])
                .with_count(count)
                .check_args(rank, 4)
        };
        for ty in [
            Allreduce,
            Reduce,
            Allgather,
            Gather,
            Scatter,
            Alltoall,
            ReduceScatter,
        ] {
            assert_eq!(run(ty, 0, 8, 8), OK, "{ty:?}");
            assert_eq!(run(ty, 0, 7, 8), INVALID, "{ty:?}: short");
        }
        for ty in [Allgather, Gather, Scatter, Alltoall, ReduceScatter] {
            assert_eq!(run(ty, 0, 8, 7), INVALID, "{ty:?}: uneven total");
        }
        // UCC writes a broadcast into the source on every rank but the root.
        assert_eq!(run(Broadcast, 1, 8, 8), OK);
        assert_eq!(run(Broadcast, 1, 7, 8), INVALID);
        assert_eq!(check(Broadcast, 1, (32, 8), (32, 8)), INVALID);
    }

    #[test]
    fn check_args_root_flags_datatype_and_v_types() {
        use UccCollectiveType::*;
        let base = |ty| {
            // SAFETY: check_args never dereferences the pointers.
            let null = std::ptr::null_mut();
            unsafe {
                CollectiveBuilder::new(ty)
                    .with_src_ptr(null)
                    .with_dst_ptr(null)
            }
        };
        for ty in [Broadcast, Reduce, Gather, Scatter, FanIn, FanOut] {
            assert_eq!(base(ty).with_root(4).check_args(0, 4), INVALID, "{ty:?}");
            // UCC truncates the root to 32 bits.
            let root = base(ty).with_root(1 << 32).check_args(0, 4);
            assert_eq!(root, INVALID, "{ty:?}");
        }
        for ty in [Barrier, FanIn, FanOut] {
            assert_eq!(base(ty).with_count(9).check_args(0, 4), OK, "{ty:?}");
        }
        for ty in [GatherV, ScatterV, AlltoallV] {
            let refused = Err(UccStatus::Known(UccError::ErrNotSupported));
            assert_eq!(base(ty).check_args(0, 4), refused, "{ty:?}");
        }
        // Timeout, memory handles and unknown bits.
        for bit in [6, 7, 8, 9, 10, 63] {
            let flags = base(Allreduce).with_flags(1 << bit).check_args(0, 4);
            assert_eq!(flags, INVALID, "flag bit {bit}");
        }
        assert_eq!(base(Allreduce).with_flags(2).check_args(0, 4), OK);
        for raw in [1, 5, 18 << 3, u32::MAX] {
            let dtype = base(Allreduce).with_dtype_raw(raw).check_args(0, 4);
            assert_eq!(dtype, INVALID, "datatype {raw}");
        }
        // Raw pointers carry no length, so only the counts are checked.
        assert_eq!(base(Allreduce).with_count(1 << 40).check_args(0, 4), OK);
        assert_eq!(CollectiveBuilder::new(Barrier).check_args(0, 4), INVALID);
    }

    #[test]
    fn with_flags_keeps_the_in_place_flag() {
        let in_place = ucc_coll_args_flags_t_UCC_COLL_ARGS_FLAG_IN_PLACE as u64;
        let mut buf = [0; 4];
        let builder = CollectiveBuilder::new(UccCollectiveType::Allreduce);
        assert_eq!(builder.with_flags(2).flags, 2);
        let builder = CollectiveBuilder::new(UccCollectiveType::Allreduce);
        let builder = builder.with_inplace(&mut buf).with_flags(2);
        assert_eq!(builder.flags, in_place | 2);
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
    fn finalize_reports_success() {
        let ctx = UccContext::new(UccLib::init().unwrap()).unwrap();
        let team = UccTeam::new(ctx.clone()).unwrap();
        let (send, mut recv) = ([7u8; 4], [0u8; 4]);
        let request = team.allgather(&send, &mut recv, DataType::Uint8).unwrap();
        while !request.test().unwrap() {
            ctx.progress();
        }
        assert_eq!(request.finalize(), Ok(()));
        assert_eq!(recv, send);

        let mut buf = [7u8; 4];
        let builder = CollectiveBuilder::new(UccCollectiveType::Allreduce)
            .with_inplace(&mut buf)
            .with_count(4);
        let collective = builder.init(&team).unwrap();
        collective.post().unwrap();
        while !collective.test().unwrap() {
            ctx.progress();
        }
        assert_eq!(collective.finalize(), Ok(()));

        // A collective that was never posted can be finalized too.
        let builder = CollectiveBuilder::new(UccCollectiveType::Allreduce).with_inplace(&mut buf);
        assert_eq!(builder.init(&team).unwrap().finalize(), Ok(()));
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
