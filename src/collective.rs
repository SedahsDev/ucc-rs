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
    ucc_collective_post, ucc_datatype_t, ucc_dt_type_t_UCC_DATATYPE_PREDEFINED,
    ucc_dt_type_t_UCC_DATATYPE_SHIFT, ucc_error_type_t_UCC_ERR_TYPE_LOCAL,
    ucc_memory_type_UCC_MEMORY_TYPE_HOST, ucc_reduction_op_t, ucc_reduction_op_t_UCC_OP_BAND,
    ucc_reduction_op_t_UCC_OP_BOR, ucc_reduction_op_t_UCC_OP_BXOR, ucc_reduction_op_t_UCC_OP_LAND,
    ucc_reduction_op_t_UCC_OP_LOR, ucc_reduction_op_t_UCC_OP_LXOR, ucc_reduction_op_t_UCC_OP_MAX,
    ucc_reduction_op_t_UCC_OP_MIN, ucc_reduction_op_t_UCC_OP_PROD, ucc_reduction_op_t_UCC_OP_SUM,
    ucc_status_t, ucc_status_t_UCC_INPROGRESS, ucc_status_t_UCC_OK,
    ucc_status_t_UCC_OPERATION_INITIALIZED,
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

/// Builder for UCC collective operations.
///
/// Provides a type-safe, ergonomic API for constructing collective
/// operations. Use the builder pattern to set all required fields,
/// then call `init()` or `init_and_post()` to execute.
///
/// UCC reads and writes the buffers while the collective runs, so the builder
/// takes them by value and the [`UccCollective`] owns them.
/// [`UccCollective::finalize`] gives them back as [`Buffers`]. If a call
/// returns an error, its buffers are not returned.
///
/// # Example
///
/// ```no_run
/// # use ucc::{lib_init::UccLib, context::UccContext, team::UccTeam, collective::{CollectiveBuilder, UccCollectiveType, UccReductionOp, DataType}};
/// # let lib = UccLib::init().unwrap();
/// # let ctx = UccContext::new(lib.clone()).unwrap();
/// # let team = UccTeam::new(ctx.clone()).unwrap();
/// let coll = CollectiveBuilder::new(UccCollectiveType::Allreduce)
///     .with_inplace(vec![1u8; 256])
///     .with_count(256)
///     .with_dtype(DataType::Uchar)
///     .with_reduction_op(UccReductionOp::Sum)
///     .init_and_post(&team)
///     .unwrap();
/// while !coll.test().unwrap() {
///     ctx.progress();
/// }
/// let result = coll.finalize().unwrap().dst;
/// ```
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
/// | ScatterV | only the default for `with_dst_count`, see [`with_src_blocks`](Self::with_src_blocks) | elements for this rank |
/// | Alltoall | elements for all ranks, a multiple of `n` | same as source |
/// | Barrier, FanIn, FanOut | ignored | ignored |
///
/// Reduce, Gather, Scatter and ScatterV check the counts against each other only
/// on the root.
/// In-place Allgather, Gather and ReduceScatter take their total from the
/// destination count, and in-place Scatter from the source count. An in-place
/// ScatterV leaves the root's own block where it is.
///
/// `init` returns `ErrInvalidParam`, without calling UCC, if:
///
/// * a buffer this rank uses is missing or shorter than its count
/// * the counts break the table above, or the root is outside the team
/// * the raw datatype is not a predefined one, or a flag needs an argument
///   the builder cannot set (timeout, memory handles)
///
/// It returns `ErrNotSupported` for GatherV and AlltoallV, whose per-rank counts
/// the builder cannot express.
///
/// A broadcast uses only the source, and receives into it on every rank but
/// the root. Barrier, FanIn and FanOut use no buffer. Only the root uses the
/// destination of Reduce and Gather and the source of Scatter and ScatterV.
pub struct CollectiveBuilder {
    coll_type: UccCollectiveType,
    /// Not set by [`Self::with_inplace`], which only sets `dst`.
    src: Option<Buffer>,
    dst: Option<Buffer>,
    src_blocks: Option<Blocks>,
    count: Option<u64>,
    dst_count: Option<u64>,
    datatype: Option<u32>,
    reduction_op: Option<UccReductionOp>,
    root: Option<u64>,
    tag: Option<u16>,
    flags: u64,
    /// `dst` is the source too. Only the in-place setters set this.
    in_place: bool,
}

/// One block of a buffer per rank, in elements. UCC reads both arrays while the
/// collective runs.
#[derive(Debug)]
struct Blocks {
    counts: Vec<u64>,
    displacements: Vec<u64>,
}

impl Blocks {
    /// The elements a buffer needs to hold every block. `None` if there is not
    /// one block for each of `ranks`, or if a block ends past `u64::MAX`.
    fn extent(&self, ranks: u64) -> Option<u64> {
        let Self {
            counts,
            displacements,
        } = self;
        if counts.len() as u64 != ranks || displacements.len() as u64 != ranks {
            return None;
        }
        let ends = counts.iter().zip(displacements);
        ends.map(|(count, at)| at.checked_add(*count))
            .try_fold(0, |extent, end| Some(end?.max(extent)))
    }
}

enum Buffer {
    Owned(Vec<u8>),
    /// The caller vouches for the length and the lifetime.
    Raw(*mut std::os::raw::c_void),
}

impl Buffer {
    fn as_mut_ptr(&mut self) -> *mut std::os::raw::c_void {
        match self {
            Self::Owned(buf) => buf.as_mut_ptr().cast(),
            Self::Raw(ptr) => *ptr,
        }
    }

    /// Whether the buffer holds `count` elements of `elem_size` bytes.
    fn holds(&self, count: u64, elem_size: usize) -> bool {
        match self {
            Self::Owned(buf) => count
                .checked_mul(elem_size as u64)
                .is_some_and(|needed| needed <= buf.len() as u64),
            Self::Raw(_) => true,
        }
    }

    fn into_vec(self) -> Vec<u8> {
        match self {
            Self::Owned(buf) => buf,
            Self::Raw(_) => Vec::new(),
        }
    }
}

/// The buffers of a finished collective.
#[derive(Debug, Default, PartialEq, Eq)]
pub struct Buffers {
    /// The source. Empty if the collective was in place, had no source, or was
    /// given a raw pointer.
    pub src: Vec<u8>,
    /// The destination, or the in-place buffer. Empty if there was none, or if
    /// the collective was given a raw pointer.
    pub dst: Vec<u8>,
}

/// Flags that need no argument beyond what [`CollectiveBuilder`] sets, without
/// the in-place flag, which only the in-place setters set.
const SUPPORTED_FLAGS: u64 = (ucc_coll_args_flags_t_UCC_COLL_ARGS_FLAG_PERSISTENT
    | ucc_coll_args_flags_t_UCC_COLL_ARGS_FLAG_COUNT_64BIT
    | ucc_coll_args_flags_t_UCC_COLL_ARGS_FLAG_DISPLACEMENTS_64BIT
    | ucc_coll_args_flags_t_UCC_COLL_ARGS_FLAG_CONTIG_SRC_BUFFER
    | ucc_coll_args_flags_t_UCC_COLL_ARGS_FLAG_CONTIG_DST_BUFFER
    | ucc_coll_args_hints_t_UCC_COLL_ARGS_HINT_OPTIMIZE_OVERLAP_CPU
    | ucc_coll_args_hints_t_UCC_COLL_ARGS_HINT_OPTIMIZE_OVERLAP_GPU
    | ucc_coll_args_hints_t_UCC_COLL_ARGS_HINT_OPTIMIZE_LATENCY)
    as u64;

impl CollectiveBuilder {
    /// Create a new collective builder with the specified collective type.
    pub fn new(coll_type: UccCollectiveType) -> Self {
        Self {
            coll_type,
            src: None,
            dst: None,
            src_blocks: None,
            count: None,
            dst_count: None,
            datatype: None,
            reduction_op: None,
            root: None,
            tag: None,
            flags: 0,
            in_place: false,
        }
    }

    /// Forget an in-place buffer, because a separate one is being set. Its
    /// length was given for in-place use only.
    fn not_in_place(mut self) -> Self {
        if std::mem::take(&mut self.in_place) {
            self.dst = None;
        }
        self
    }

    /// Set the source buffer. Replaces an in-place buffer.
    pub fn with_src(mut self, src: Vec<u8>) -> Self {
        self = self.not_in_place();
        self.src = Some(Buffer::Owned(src));
        self
    }

    /// Set the destination buffer. Replaces an in-place buffer.
    pub fn with_dst(mut self, dst: Vec<u8>) -> Self {
        self = self.not_in_place();
        self.dst = Some(Buffer::Owned(dst));
        self
    }

    /// Use one buffer as both source and destination. It comes back as
    /// [`Buffers::dst`].
    pub fn with_inplace(mut self, buf: Vec<u8>) -> Self {
        self.src = None;
        self.dst = Some(Buffer::Owned(buf));
        self.in_place = true;
        self
    }

    /// Set a raw source pointer (advanced). Replaces an in-place buffer.
    ///
    /// # Safety
    /// `src` must point to a valid host buffer that nothing else uses until the
    /// collective completes, even if it is dropped earlier. It must also be
    /// writable for a broadcast on a rank other than the root.
    ///
    /// Its length is not checked. It must hold [`Self::with_count`] elements, or
    /// on the root of a ScatterV every block of [`Self::with_src_blocks`].
    pub unsafe fn with_src_ptr(mut self, src: *mut std::os::raw::c_void) -> Self {
        self = self.not_in_place();
        self.src = Some(Buffer::Raw(src));
        self
    }

    /// Set a raw destination pointer (advanced). Replaces an in-place buffer.
    ///
    /// # Safety
    /// `dst` must point to a valid, writable host buffer that nothing else uses
    /// until the collective completes, even if it is dropped earlier.
    ///
    /// Its length is not checked. It must hold [`Self::with_dst_count`]
    /// elements.
    pub unsafe fn with_dst_ptr(mut self, dst: *mut std::os::raw::c_void) -> Self {
        self = self.not_in_place();
        self.dst = Some(Buffer::Raw(dst));
        self
    }

    /// Use one buffer as both source and destination, given as a raw pointer
    /// (advanced).
    ///
    /// # Safety
    /// `buf` must point to a valid host buffer, initialized and writable, that
    /// nothing else uses until the collective completes, even if it is dropped
    /// earlier.
    ///
    /// Its length is not checked. It must hold [`Self::with_count`] elements and
    /// [`Self::with_dst_count`] elements, whichever is more, and on the root of a
    /// ScatterV also every block of [`Self::with_src_blocks`].
    pub unsafe fn with_inplace_ptr(mut self, buf: *mut std::os::raw::c_void) -> Self {
        self.src = None;
        self.dst = Some(Buffer::Raw(buf));
        self.in_place = true;
        self
    }

    /// Set the block of the source buffer that goes to each rank, for ScatterV.
    ///
    /// Rank `r` receives `counts[r]` elements, starting at element
    /// `displacements[r]`. Only the root needs this. [`Self::init`] refuses it
    /// unless both have one entry per rank, every block lies inside the source
    /// buffer, and, if not in place, the root's own count equals its
    /// [`Self::with_dst_count`]. The length of a raw source is not known, so
    /// there the caller must make sure that the blocks fit.
    ///
    /// The [`Self::with_dst_count`] of every other rank must equal its count here.
    /// That is not checked, and the collective can hang if they differ.
    pub fn with_src_blocks(mut self, counts: Vec<u64>, displacements: Vec<u64>) -> Self {
        self.src_blocks = Some(Blocks {
            counts,
            displacements,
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

    /// Set collective flags. [`Self::init`] refuses the in-place flag: use
    /// [`Self::with_inplace`] or [`Self::with_inplace_ptr`].
    pub fn with_flags(mut self, flags: u64) -> Self {
        self.flags = flags;
        self
    }

    /// Initialize the collective operation (without posting).
    ///
    /// Returns a [`UccCollective`] that can be posted later via `post()`.
    /// See [`CollectiveBuilder`] for the arguments it refuses.
    #[must_use = "Result should be checked"]
    pub fn init(mut self, team: &UccTeam) -> Result<UccCollective, UccStatus> {
        self.check_args(team.ep()?, u64::from(team.size()?))?;
        let mut args = self.build_args();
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
            team: team.clone(),
            // Moving a Vec does not move its contents, so the pointers in
            // `args` stay valid.
            buffers: Buffers {
                src: self.src.map_or_else(Vec::new, Buffer::into_vec),
                dst: self.dst.map_or_else(Vec::new, Buffer::into_vec),
            },
            src_blocks: self.src_blocks,
        })
    }

    /// Initialize and post the collective in a single call.
    ///
    /// Same as [`Self::init`] followed by [`UccCollective::post`]. UCC's own
    /// `ucc_collective_init_and_post` always returns
    /// `UCC_ERR_NOT_IMPLEMENTED`, so it is not used.
    #[must_use = "Result should be checked"]
    pub fn init_and_post(self, team: &UccTeam) -> Result<UccCollective, UccStatus> {
        let mut collective = self.init(team)?;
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
            Broadcast | Reduce | Gather | Scatter | ScatterV | FanIn | FanOut
        );
        if rooted && root >= team_size {
            return Err(INVALID);
        }

        let is_root = rank == root;
        let in_place = self.in_place;
        let mut count = self.count.unwrap_or(1);
        let dst_count = self.dst_count.unwrap_or(count);
        if self.coll_type == ScatterV && is_root {
            let blocks = self.src_blocks.as_ref().ok_or(INVALID)?;
            count = blocks.extent(team_size).ok_or(INVALID)?;
            // The root receives its own block too, unless it is in place.
            if !in_place && blocks.counts[root as usize] != dst_count {
                return Err(INVALID);
            }
        }
        let is_total = |total: u64, block: u64| block.checked_mul(team_size) == Some(total);
        let divides = |total: u64| total.is_multiple_of(team_size);

        let (counts_agree, uses_src, uses_dst) = match self.coll_type {
            Barrier | FanIn | FanOut => return Ok(()),
            GatherV | AlltoallV => {
                return Err(UccStatus::Known(UccError::ErrNotSupported));
            }
            // UCC receives into the source buffer on every rank but the root.
            Broadcast => (true, true, false),
            Allreduce => (count == dst_count, true, true),
            Reduce => (!is_root || count == dst_count, true, is_root),
            Allgather if in_place => (divides(dst_count), true, true),
            Allgather => (is_total(dst_count, count), true, true),
            Gather if in_place && is_root => (divides(dst_count), true, true),
            Gather => (!is_root || is_total(dst_count, count), true, is_root),
            Scatter if in_place && is_root => (divides(count), true, true),
            Scatter => (!is_root || is_total(count, dst_count), is_root, true),
            ScatterV => (true, is_root, !(in_place && is_root)),
            Alltoall => (count == dst_count && divides(count), true, true),
            ReduceScatter if in_place => (divides(dst_count), true, true),
            ReduceScatter => (is_total(count, dst_count), true, true),
        };
        let inplace_src = self.dst.as_ref().filter(|_| in_place);
        let src = self.src.as_ref().or(inplace_src);
        let holds = |buffer: Option<&Buffer>, count| {
            buffer.is_some_and(|buffer| buffer.holds(count, elem_size))
        };
        let fits =
            (!uses_src || holds(src, count)) && (!uses_dst || holds(self.dst.as_ref(), dst_count));
        if counts_agree && fits {
            Ok(())
        } else {
            Err(INVALID)
        }
    }

    /// Build the internal `ucc_coll_args` struct from builder state.
    fn build_args(&mut self) -> ucc_coll_args {
        // UCC wants a pointer even for a buffer it does not use.
        let unused = std::ptr::NonNull::dangling().as_ptr();
        let dst = self.dst.as_mut().map_or(unused, Buffer::as_mut_ptr);
        let src = match &mut self.src {
            Some(src) => src.as_mut_ptr(),
            None => dst,
        };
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
        let mut flags = self.flags;
        if self.in_place {
            flags |= ucc_coll_args_flags_t_UCC_COLL_ARGS_FLAG_IN_PLACE as u64;
        }
        if self.coll_type == UccCollectiveType::ScatterV {
            // Only the root's arrays are read.
            let null = std::ptr::null_mut();
            let (counts, displacements) = match &mut self.src_blocks {
                Some(blocks) => (
                    blocks.counts.as_mut_ptr(),
                    blocks.displacements.as_mut_ptr(),
                ),
                None => (null, null),
            };
            // Field by field, because UCC copies the padding too.
            args.src.info_v.buffer = src;
            args.src.info_v.counts = counts;
            args.src.info_v.displacements = displacements;
            args.src.info_v.datatype = datatype as ucc_datatype_t;
            args.src.info_v.mem_type = ucc_memory_type_UCC_MEMORY_TYPE_HOST;
            // Without these, UCC reads the arrays as 32-bit values.
            flags |= (ucc_coll_args_flags_t_UCC_COLL_ARGS_FLAG_COUNT_64BIT
                | ucc_coll_args_flags_t_UCC_COLL_ARGS_FLAG_DISPLACEMENTS_64BIT)
                as u64;
        }
        args.op = self
            .reduction_op
            .map(|op| op.as_raw())
            .unwrap_or(ucc_reduction_op_t_UCC_OP_SUM);
        args.root = self.root.unwrap_or(0);
        args.tag = self.tag.unwrap_or(0) as ucc_coll_id_t;
        args.flags = flags;
        // UCC 1.9.0 memcpys the args, then forces flags to 0 and copies them
        // back only when mask & UCC_COLL_ARGS_FIELD_FLAGS; the user tag is
        // honored only when mask & UCC_COLL_ARGS_FIELD_TAG (otherwise a
        // sequence number is substituted). Without these bits, with_inplace /
        // with_tag settings are silently stripped by ucc_collective_init.
        if flags != 0 {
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
        args
    }
}

/// An initialized collective operation ready to be posted.
///
/// Owns the UCC request and the buffers. A collective built with the persistent
/// flag can be posted again once it has completed.
///
/// Dropping or finalizing a collective that is still running leaks the request
/// and its buffers, because UCC may still use them. It also leaks a clone of the
/// team, so the team and its context are never destroyed.
#[must_use = "Collective operations should be posted and waited on"]
pub struct UccCollective {
    request: ucc_coll_req_h,
    coll_type: UccCollectiveType,
    team: UccTeam,
    buffers: Buffers,
    src_blocks: Option<Blocks>,
}

impl UccCollective {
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
    /// Returns immediately — the collective runs asynchronously. Call
    /// [`Self::test`] and progress the context until it completes.
    pub fn post(&mut self) -> Result<(), UccStatus> {
        let status = unsafe {
            // Safety: self.request is a valid collective request handle from ucc_collective_init.
            ucc_collective_post(self.request)
        };
        check_status(status)
    }

    /// Finalize the collective and return its buffers.
    ///
    /// Works on a collective that completed or was never posted. Otherwise the
    /// buffers are leaked, because UCC may still use them:
    ///
    /// * if it is still running, this returns `InProgress`, and also leaks the
    ///   UCC request and a clone of the team
    /// * if it failed, this returns the error it failed with
    ///
    /// Dropping the collective does the same, but does not return anything.
    ///
    /// This consumes the collective, so it cannot be used afterwards:
    ///
    /// ```compile_fail,E0382
    /// fn use_after_finalize(collective: ucc::collective::UccCollective) {
    ///     let _ = collective.finalize();
    ///     let _ = collective.test();
    /// }
    /// ```
    pub fn finalize(mut self) -> Result<Buffers, UccStatus> {
        self.release()
    }

    /// [`Self::finalize`], leaving nothing for `Drop` to release.
    fn release(&mut self) -> Result<Buffers, UccStatus> {
        let status = self.raw_status();
        let request = mem::replace(&mut self.request, std::ptr::null_mut());
        let buffers = mem::take(&mut self.buffers);
        let src_blocks = self.src_blocks.take();
        if status == ucc_status_t_UCC_INPROGRESS {
            // UCC cannot finalize a running request, and forbids destroying
            // its team.
            mem::forget((buffers, src_blocks));
            mem::forget(self.team.clone());
            return Err(UccStatus::from_raw(status));
        }
        // SAFETY: the handle came from ucc_collective_init and is released once.
        let finalized = check_status(unsafe { ucc_collective_finalize(request) });
        if status < 0 {
            // Other transfers of a failed collective may still be pending.
            mem::forget((buffers, src_blocks));
            return Err(UccStatus::from_raw(status));
        }
        finalized.map(|()| buffers)
    }

    /// The source and the destination, to read or change them between the posts
    /// of a persistent collective. Laid out as in [`Buffers`].
    ///
    /// Returns `None` while the collective is running and after it failed.
    pub fn buffers_mut(&mut self) -> Option<(&mut [u8], &mut [u8])> {
        let status = self.raw_status();
        if status != ucc_status_t_UCC_OK && status != ucc_status_t_UCC_OPERATION_INITIALIZED {
            return None;
        }
        Some((&mut self.buffers.src, &mut self.buffers.dst))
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

impl Drop for UccCollective {
    fn drop(&mut self) {
        if self.request.is_null() {
            return;
        }
        if self.release() == Err(UccStatus::Known(UccError::InProgress)) {
            eprintln!("dropping a running UCC collective; it and its buffers are leaked");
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
        let args = CollectiveBuilder::new(UccCollectiveType::Allreduce)
            .with_dtype(DataType::Float64)
            .with_src(vec![0; 8])
            .with_dst(vec![0; 8])
            .build_args();
        // SAFETY: build_args fully initializes both operands' union fields.
        unsafe {
            assert_eq!(args.src.info.datatype, DataType::Float64.as_raw());
            assert_eq!(args.dst.info.datatype, DataType::Float64.as_raw());
        }
    }

    #[test]
    fn inplace_builder_sets_in_place_flag() {
        let args = CollectiveBuilder::new(UccCollectiveType::Allreduce)
            .with_inplace(vec![0; 4])
            .build_args();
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
        let args = CollectiveBuilder::new(UccCollectiveType::Allreduce)
            .with_src(vec![0; 8])
            .with_dst(vec![0; 8])
            .with_count(1)
            .with_tag(42)
            .build_args();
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
        let args = CollectiveBuilder::new(UccCollectiveType::Allreduce)
            .with_src(vec![0; 8])
            .with_dst(vec![0; 8])
            .with_count(1)
            .build_args();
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
        let args = CollectiveBuilder::new(UccCollectiveType::Allgather)
            .with_count(4)
            .with_dst_count(16)
            .with_dtype(DataType::Uchar)
            .with_src(vec![1; 4])
            .with_dst(vec![0; 16])
            .build_args();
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
            .with_src(vec![0; src_len])
            .with_dst(vec![0; dst_len])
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
                .with_inplace(vec![0; len])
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
        assert_eq!(check(Broadcast, 1, (32, 8), (0, 8)), OK);
        assert_eq!(check(Broadcast, 1, (31, 8), (32, 8)), INVALID);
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
        for ty in [Broadcast, Reduce, Gather, Scatter, ScatterV, FanIn, FanOut] {
            assert_eq!(base(ty).with_root(4).check_args(0, 4), INVALID, "{ty:?}");
            // UCC truncates the root to 32 bits.
            let root = base(ty).with_root(1 << 32).check_args(0, 4);
            assert_eq!(root, INVALID, "{ty:?}");
        }
        for ty in [Barrier, FanIn, FanOut] {
            assert_eq!(base(ty).with_count(9).check_args(0, 4), OK, "{ty:?}");
        }
        for ty in [GatherV, AlltoallV] {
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
        assert_eq!(CollectiveBuilder::new(Barrier).check_args(0, 4), OK);
    }

    #[test]
    fn check_args_scatterv() {
        const COUNTS: [u64; 4] = [2, 0, 3, 1];
        const AT: [u64; 4] = [4, 9, 0, 6];
        // 4 ranks with root 0. The last block ends at element 9.
        let run = |counts: &[u64], at: &[u64], src_len: usize, dst_count: u64, dst_len: usize| {
            CollectiveBuilder::new(UccCollectiveType::ScatterV)
                .with_src(vec![0; src_len])
                .with_src_blocks(counts.to_vec(), at.to_vec())
                .with_dst(vec![0; dst_len])
                .with_dst_count(dst_count)
                .with_dtype(DataType::Int32)
        };
        let root = |builder: CollectiveBuilder| builder.check_args(0, 4);
        assert_eq!(root(run(&COUNTS, &AT, 36, 2, 8)), OK);
        assert_eq!(root(run(&COUNTS, &AT, 35, 2, 8)), INVALID, "short source");
        assert_eq!(root(run(&COUNTS, &AT, 36, 2, 7)), INVALID, "short dest");
        assert_eq!(root(run(&COUNTS, &AT, 36, 3, 99)), INVALID, "own count");
        assert_eq!(root(run(&COUNTS[..3], &AT, 36, 2, 8)), INVALID, "3 counts");
        assert_eq!(root(run(&COUNTS, &AT[..3], 36, 2, 8)), INVALID, "3 places");
        let wraps = [2, 0, u64::MAX, 1];
        assert_eq!(root(run(&wraps, &[4, 9, 1, 6], 36, 2, 8)), INVALID);
        let missing = CollectiveBuilder::new(UccCollectiveType::ScatterV)
            .with_src(vec![0; 36])
            .with_dst(vec![0; 8]);
        assert_eq!(root(missing), INVALID, "no blocks");

        // The other ranks need only the destination, and it must be big enough.
        let other = |len| {
            CollectiveBuilder::new(UccCollectiveType::ScatterV)
                .with_dst(vec![0; len])
                .with_dst_count(3)
                .check_args(2, 4)
        };
        assert_eq!(other(3), OK);
        assert_eq!(other(2), INVALID);

        // In place, the root's block stays in the source.
        let in_place = |len| {
            CollectiveBuilder::new(UccCollectiveType::ScatterV)
                .with_inplace(vec![0; len])
                .with_src_blocks(COUNTS.to_vec(), AT.to_vec())
                .check_args(0, 4)
        };
        assert_eq!(in_place(9), OK);
        assert_eq!(in_place(8), INVALID);
    }

    #[test]
    fn scatterv_passes_its_blocks_as_64_bit_arrays() {
        let mut builder = CollectiveBuilder::new(UccCollectiveType::ScatterV)
            .with_src(vec![0; 3])
            .with_dst(vec![0; 1])
            .with_src_blocks(vec![1, 2], vec![2, 0]);
        let args = builder.build_args();
        let blocks = builder.src_blocks.as_ref().unwrap();
        // SAFETY: build_args sets `info_v` for a ScatterV.
        let src = unsafe { args.src.info_v };
        assert_eq!(src.counts.cast_const(), blocks.counts.as_ptr());
        assert_eq!(
            src.displacements.cast_const(),
            blocks.displacements.as_ptr()
        );
        let wide = (ucc_coll_args_flags_t_UCC_COLL_ARGS_FLAG_COUNT_64BIT
            | ucc_coll_args_flags_t_UCC_COLL_ARGS_FLAG_DISPLACEMENTS_64BIT)
            as u64;
        assert_eq!(args.flags & wide, wide);
        let field = ucc_coll_args_field_UCC_COLL_ARGS_FIELD_FLAGS as u64;
        assert_ne!(args.mask & field, 0);
    }

    #[test]
    fn check_args_wants_only_the_buffers_a_rank_uses() {
        use UccCollectiveType::*;
        // (type, rank, needs a source, needs a destination)
        for (ty, rank, needs_src, needs_dst) in [
            (Allreduce, 0, true, true),
            (Broadcast, 0, true, false),
            (Broadcast, 1, true, false),
            (Reduce, 0, true, true),
            (Reduce, 1, true, false),
            (Gather, 1, true, false),
            (Scatter, 1, false, true),
        ] {
            let case = format!("{ty:?} on rank {rank}");
            let expect = |ok| if ok { OK } else { INVALID };
            let new = || CollectiveBuilder::new(ty);
            let only_src = new().with_src(vec![0]).check_args(rank, 4);
            assert_eq!(only_src, expect(!needs_dst), "{case}: only a source");
            let only_dst = new().with_dst(vec![0]).check_args(rank, 4);
            assert_eq!(only_dst, expect(!needs_src), "{case}: only a destination");
        }
    }

    /// Only the in-place setters can make a collective in place, and a separate
    /// buffer ends it: the length of either buffer would be wrong for the other
    /// use.
    #[test]
    fn only_the_in_place_setters_set_the_flag() {
        const IN_PLACE: u64 = ucc_coll_args_flags_t_UCC_COLL_ARGS_FLAG_IN_PLACE as u64;
        let base = || CollectiveBuilder::new(UccCollectiveType::Broadcast).with_count(4);
        let flag = |mut builder: CollectiveBuilder| builder.build_args().flags & IN_PLACE;
        let refused = Err(UccStatus::Known(UccError::ErrInvalidParam));

        let buffer = || vec![0; 4];
        assert_eq!(flag(base().with_inplace(buffer()).with_flags(2)), IN_PLACE);
        assert_eq!(base().with_inplace(buffer()).check_args(1, 4), Ok(()));
        let separate = || base().with_src(buffer()).with_dst(buffer());
        assert_eq!(separate().check_args(1, 4), Ok(()));
        let by_flag = separate().with_flags(IN_PLACE);
        assert_eq!(by_flag.check_args(1, 4), refused);

        let raw = std::ptr::NonNull::dangling().as_ptr();
        // SAFETY: nothing is posted.
        let replaced = unsafe {
            [
                base().with_inplace(buffer()).with_dst(buffer()),
                base().with_inplace(buffer()).with_dst_ptr(raw),
                base().with_inplace_ptr(raw).with_dst(buffer()),
                base().with_inplace_ptr(raw).with_dst_ptr(raw),
            ]
        };
        for builder in replaced {
            // A broadcast needs a source, and there is none any more.
            assert_eq!(builder.check_args(1, 4), refused);
            assert_eq!(flag(builder), 0);
        }
        // SAFETY: nothing is posted.
        let sources = unsafe {
            [
                base().with_inplace(buffer()).with_src(buffer()),
                base().with_inplace_ptr(raw).with_src_ptr(raw),
            ]
        };
        for builder in sources {
            assert!(builder.dst.is_none());
            assert_eq!(flag(builder), 0);
        }
    }

    #[test]
    fn finalize_returns_the_buffers() {
        let ctx = UccContext::new(UccLib::init().unwrap()).unwrap();
        let team = UccTeam::new(ctx.clone()).unwrap();
        let (src, dst) = (vec![7u8; 4], vec![0u8; 4]);
        let addresses = (src.as_ptr(), dst.as_ptr());
        let collective = team.allgather(src, dst, DataType::Uint8).unwrap();
        while !collective.test().unwrap() {
            ctx.progress();
        }
        let buffers = collective.finalize().unwrap();
        assert_eq!((buffers.src.as_ptr(), buffers.dst.as_ptr()), addresses);
        assert_eq!((buffers.src, buffers.dst), (vec![7; 4], vec![7; 4]));

        // A collective that was never posted returns its buffer unchanged.
        let collective = CollectiveBuilder::new(UccCollectiveType::Allreduce)
            .with_inplace(vec![7; 4])
            .init(&team)
            .unwrap();
        let buffers = collective.finalize().unwrap();
        assert_eq!((buffers.src, buffers.dst), (vec![], vec![7; 4]));
        // Nothing was leaked, so this is the last clone of the team.
        assert_eq!(team.destroy(), Ok(()));
    }

    #[test]
    fn allgather_of_nothing() {
        let ctx = UccContext::new(UccLib::init().unwrap()).unwrap();
        let team = UccTeam::new(ctx.clone()).unwrap();
        let collective = team.allgather(vec![], vec![], DataType::Uint8).unwrap();
        while !collective.test().unwrap() {
            ctx.progress();
        }
        assert_eq!(collective.finalize(), Ok(Buffers::default()));
    }
}
