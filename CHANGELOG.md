# Changelog

## Unreleased

### Breaking Changes
- `UccLib::finalize`, `UccTeam::destroy`, `UccLibMulti::finalize`, `UccContextMulti::destroy` and `UccTeamMulti::destroy` take `self`, so a released handle can no longer be used. Before, using a `UccLib` or `UccTeam` after releasing it, for example with `UccContext::new(lib)` or `team.size()`, crashed from safe code. `UccContextMulti::destroy` now returns UCC's status. `UccTeamMulti::destroy` returns UCC's status instead of always `ErrTimedOut`.
- `UccTeam::destroy` returns `ErrInvalidParam` if other clones of the team exist, as `UccLib::finalize` does. It used to return `Ok(())` without destroying the team.
- Collectives own their buffers. `CollectiveBuilder::with_src`, `with_dst` and `with_inplace` and the `UccTeam` collectives take `Vec<u8>` instead of slices, and `UccCollective::finalize` returns them as `Buffers`. Before, safe code could drop, forget or finalize a running collective and reuse its buffer while UCC still wrote to it. An abandoned or failed collective now leaks its buffers.
- `UccCollectiveRequest` is removed. The `UccTeam` collectives return `UccCollective`.
- `UccCollective` and `CollectiveBuilder` have no lifetime parameter. `UccCollective::post` takes `&mut self`.
- `UccCollective::finalize` takes `self`, so a finalized collective can no longer be used. Before, most calls after `finalize()` dereferenced a null pointer from safe code. `is_valid()` is removed, because it would always be true.
- Finalizing a running collective returns `InProgress` instead of `ErrInvalidParam`, and finalizing a failed one returns the error it failed with.
- `UccTeamParams::with_oob` and `UccContextParams::with_oob` take `(rank, size, exchange)`, where `exchange` is a Rust function that returns a future, and are `unsafe`, because UCC trusts the exchanged data. The team or context owns the function. Before, safe code could pass C callbacks with a pointer that was invalid or did not live long enough, and UCC uses a context's pointer even while destroying the context. On a team, `with_oob` also sets the size and endpoint. `UccOobColl` is removed.
- `UccContextType` is the native enum replacing `ucc_context_type_t` in `UccContextParams::with_type()` and `UccContextAttrs::context_type()` (#36).
- `UccContextParams` no longer exposes `inner_mut()`; use typed setters instead (#36).
- `UccContextAttrs` exposes native attribute values through typed getters, including `context_type()` (#36).
- `UccContextConfig::handle()` is now `pub(crate)`; the `bindings` module is now `pub(crate)`, so bindgen types are no longer reachable from downstream crates (#36).
- `UccExecutionEngineParams` no longer exposes `inner_mut()`; use `with_type(UccEeType)` and `with_context(ptr, size)` instead of modifying raw `ucc_ee_params` fields (#32).
- `UccEeType` is the native enum replacing `ucc_ee_type_t` (#32).
- `UccEvent` replaces raw `ucc_ev_t` in public signatures; `as_ptr()`, `as_raw()`, and `from_raw()` are now `pub(crate)` (#32).
- `UccExecutionEngine::{handle, as_raw}()` and the raw-event setters `set_event_raw`/`ack_event_raw` are now `pub(crate)`, so raw execution-engine handles and events no longer appear in public signatures (#32).
- Wrap collective.rs FFI types: `UccEvent` and `UccExecutionEngine` replace raw `ucc_ev_t`/`ucc_ee_h` in `Collective::triggered_post()` signatures; `as_raw()` on `UccCollectiveType`, `UccReductionOp`, `DataType` is `pub(crate)`; `UccCollective::request()` is removed (#38)
- `UccPostOrdering` is the native enum replacing `ucc_post_ordering_t` in public signatures.
- `UccTeamParams` replaces raw team parameters in public signatures; `inner_mut()` is removed in favor of typed setters.
- `UccTeamAttrs` replaces raw team attributes returned by `UccTeam::get_attr()` and provides typed getters.
- `UccTeam::handle()` is now `pub(crate)`.
- `UccThreadMode` is the native enum replacing `ucc_thread_mode_t` in public signatures (#30).
- `UccSyncType` is the native enum replacing `ucc_coll_sync_type_t` in public signatures (#30).
- `UccLibParams` no longer exposes `inner_mut()`; use typed setters instead (#30).
- `UccLibAttrs` exposes native attribute values through typed getters instead of bindgen types (#30).
- `as_raw()` on `UccCollectiveType`, `UccReductionOp`, and `DataType` is now `pub(crate)`; bindgen types (`ucc_coll_type_t`, `ucc_reduction_op_t`, `ucc_datatype_t`, `ucc_coll_req_h`) no longer appear in public signatures.
- `handle()` on `UccLibConfig`, `UccLib`, `UccContext`, `UccTeam`, and `UccMemHandle` is now `pub(crate)` (`UccMemHandle::handle` is test-only); the bindgen handle types (`ucc_lib_h`, `ucc_lib_config_h`, `ucc_context_h`, `ucc_team_h`, `ucc_mem_map_mem_h`) no longer appear in public signatures.

### Features
- `UccTeamMulti::init` and `init_and_post` run collectives, so a team can now be used from several threads. They return `UccCollectiveMulti`, which borrows the team. `UccTeamMulti` also has `progress`, `size` and `ep`.
- `UccContext::destroy` destroys the context and reports UCC's status.
- `UccLibAttrField::bits` gives the mask for one field, for `UccLib::get_attr`.
- `CollectiveBuilder` needs only the buffers a rank uses, so Barrier, FanIn and FanOut need none.
- `UccCollective::buffers_mut` gives access to the buffers between the posts of a persistent collective.
- `UccLib::finalize(self) -> Result<(), UccStatus>`: explicit, fallible teardown of the library handle (#25). Rejected with an error while other `UccLib` clones exist; `Drop` still auto-finalizes when `finalize()` was not called.

### Documentation
- README states UCC 1.9.0 as the supported version (bindings baseline and CI-tested); add `BINDINGS.md` documenting that committed `src/bindings.rs` is the source of truth and when to rerun bindgen (#20)

### CI
- The unit-test job fails if its UCX cannot run UCC in multi-threaded mode, so the threaded tests are never skipped there.
- Build a sha256-pinned UCC 1.9.0 from source (tag-archive tarball, `actions/cache` keyed on version + hash) instead of best-effort `libucc-dev || true`; clippy and `cargo test --lib` / `--doc` are hard gates with no `|| true` / `::warning::` swallowing; CI uses committed bindings (no bindgen) and links the built libucc; an explicitly-labelled offline-bindings `cargo check` job covers the bindings-only path (#35, #62)
- Drop the optional `ucx-sys` path dependency (`../ucx-rs`) and its `ucx-integration` feature: no code referenced it, but cargo still tried to resolve the path on every invocation, failing both CI jobs (including the offline-bindings `cargo check`) before the fmt/clippy/test gates could run; this also ends the recurring `Cargo.lock` churn noted in #66 (#67)

### Tests
- Add edge-case tests for allgather_counts: `allgather_counts_zero_send_elems` and `allgather_counts_single_rank` (#49)

### Fixes
- Without `with_oob`, creating a team of several processes, or with an endpoint other than 0, returns `ErrInvalidParam`. The first crashed UCC. The second let `UccTeam::gather` and `reduce` crash, because the only process did not count as the root.
- When creating a `UccTeam` fails or times out, or UCC fails to destroy one, its context is leaked. It used to be destroyed while the team was still live, which UCC forbids.
- `CollectiveBuilder::init` checks its arguments before calling UCC. Safe code could make UCC read and write outside the slices, or crash, with a count larger than the buffer, counts that disagree, a GatherV, ScatterV or AlltoallV, or an invalid `with_dtype_raw` value. These now return `ErrInvalidParam` (`ErrNotSupported` for the V types). See the `CollectiveBuilder` docs for the count each collective expects.
- Dropping a persistent `UccCollective` that was posted again and is still running no longer tries to finalize it.
- `CollectiveBuilder::init` refuses the timeout and memory-handle flags, because the builder cannot set the arguments they need, and `with_flags` no longer clears the flag set by `with_inplace`.
- `UccTeam`'s collective methods and `CollectiveBuilder::init_and_post` no longer fail on every call. They called UCC's `ucc_collective_init_and_post`, which always returns `UCC_ERR_NOT_IMPLEMENTED`; they now initialize and then post. `UccTeam::scatter` still returns `ErrNotSupported` for host buffers, because UCC 1.9.0 has no scatter algorithm for them.
- `UccTeam::{reduce, gather, scatter, alltoall}` return `ErrInvalidParam` for a buffer that is too small, instead of letting UCC write or read past it. `bcast`, `reduce`, `gather` and `scatter` do the same for a root outside the team, and `alltoall` for a count that is not a multiple of the team size.
- `UccTeam::gather` and `UccTeam::scatter` pass UCC the total element count on the root side, not the per-rank count.
- `build.rs` no longer runs bindgen on a normal build and can never write into `src/`: the committed `src/bindings.rs` (UCC 1.9.0) is the default compile path, copied into `OUT_DIR` (#26)
- Bindings regeneration is opt-in via `UCC_GENERATE_BINDINGS=1`, emits into `OUT_DIR` only, and fails loudly if bindgen fails; `UCC_UPDATE_COMMITTED_BINDINGS` is removed and `UCC_USE_PREGENERATED_BINDINGS` is a no-op alias of the default (#26)
- New `BINDINGS_UCC_VERSION` sentinel (`1.9.0`, exposed as `ucc::BINDINGS_UCC_VERSION`) records the UCC version of the committed bindings; header/sentinel mismatches trigger warnings naming both versions, checked by the build script and `bindings_version_tests` unit tests (#33)
- `UccTeam::drop` now properly handles `UCC_INPROGRESS` from `ucc_team_destroy` by looping with context progress.
- Add safe status helpers (raw_status, is_complete, is_in_progress, check) to UccCollective
- Fix `UccTeam::drop` to re-drive `ucc_team_destroy` on `UCC_INPROGRESS`; add fallible `UccTeam::destroy()` for explicit teardown
- Fix CollectiveBuilder allgather truncation: add with_dst_count() to express asymmetric src/dst counts
- fix(#17): correct UCC status classification in collective `test()` and the status helpers (`UCC_INPROGRESS`/`UCC_OPERATION_INITIALIZED` = in progress, negative = error, `UCC_ERR_NO_MESSAGE` no longer special-cased) and finalize completed-or-errored requests on drop instead of leaking them
- Migration: Replace `ucc_thread_mode_t_UCC_THREAD_SINGLE` with `UccThreadMode::Single`, `ucc_coll_sync_type_t_UCC_SYNC_COLLECTIVES` with `UccSyncType::Collectives`
- Migration: Replace `ucc_coll_sync_type_t_UCC_SYNC_COLLECTIVES` with `UccSyncType::Collectives`, `ucc_post_ordering_t` with `UccPostOrdering::Unordered`/`Ordered`/`Relaxed`, use `params.with_*()` setters instead of `inner_mut().field = value`
- Migration: Replace `triggered_post(ee_handle, event_ptr)` with `triggered_post(&ee, &event)` using native `UccExecutionEngine` and `UccEvent` types
- Require bindgen 0.72.1. With libclang 22, older bindgen emits an opaque `ucc_coll_req` (`_address: u8`, no `status`), so `UCC_GENERATE_BINDINGS=1` failed to compile. The committed bindings are unchanged.

### Migration
- Replace `UccLibParams::inner_mut()`, `UccContextParams::inner_mut()`, and `UccTeamParams::inner_mut()` field assignments with the corresponding `with_*()` setters, passing native enums and wrappers rather than bindgen values
- Read library, context, and team attributes through `UccLibAttrs`, `UccContextAttrs`, and `UccTeamAttrs` typed getters; `UccTeam::get_attr()` now returns `UccTeamAttrs`
- Replace `ucc_thread_mode_t_UCC_THREAD_SINGLE` with `UccThreadMode::Single` and `ucc_coll_sync_type_t_UCC_SYNC_COLLECTIVES` with `UccSyncType::Collectives`
- Replace raw `ucc_post_ordering_t` values with `UccPostOrdering::Unordered`, `UccPostOrdering::Ordered`, or `UccPostOrdering::Relaxed`
- Replace `triggered_post(ee_handle, event_ptr)` with `triggered_post(&ee, &event)`, using `UccExecutionEngine` and `UccEvent` rather than raw handles or event pointers
- Callers of resource `handle()`, collective `request()`, or enum `as_raw()` methods must use the native wrapper API instead; these raw accessors are now internal
- Replace `params.inner_mut().ee_type = ucc_ee_type_UCC_EE_CPU_THREAD` with `params.with_type(UccEeType::CpuThread)`
- Replace `params.inner_mut().ee_context = ...` with `params.with_context(ptr, size)`
- Raw execution engine handle access via `handle()` is now internal; use EE methods directly
- Replace `ucc_context_type_t_UCC_CONTEXT_EXCLUSIVE` with `UccContextType::Exclusive` and `ucc_context_type_t_UCC_CONTEXT_SHARED` with `UccContextType::Shared`
- Replace OOB callbacks with one Rust function, passed to `with_oob`. For a blocking exchange, return `std::future::ready(result)`
- Bindgen types are no longer re-exported: `ucc::bindings` is `pub(crate)`, so downstream crates must use the native wrappers

### Downstream Migration (Issue #60)

The following changes are required for downstream crates that depend on ucc-rs:

**OOB Callback Types (gups-rs/src/oob.rs:30)**

Replace direct imports from `ucc::bindings`:
```rust
// OLD - no longer works
// Import ucc_oob_coll_t and ucc_oob_context_t from ucc::bindings.
```

With a Rust function, which the team owns:
```rust
// NEW - `allgather` returns the bytes of every rank, in rank order
unsafe { params.with_oob(rank, size, move |send| std::future::ready(allgather(send))) };
```

**Request Status Access (gups-rs/src/comm.rs:473, :510; openshmem-rs/src/coll.rs:144, :194)**

Replace direct access to the `request()` handle and its `status` field:
```rust
// OLD - no longer works (request() is pub(crate))
// Read the status field through req.request() and compare it to UCC_OK.
// ...
```

With the safe helper methods:
```rust
// NEW - use the public API

// Option 1: Check if complete
if req.is_complete() {
    // ...
}

// Option 2: Get raw status value for comparison
if req.raw_status() == ucc::status::UccStatus::Ok {
    // ...
}

// Option 3: Use check() for error handling
match req.check() {
    Ok(()) => { /* success */ }
    Err(e) => { /* handle error */ }
}
```

The methods `is_complete()`, `is_in_progress()`, `raw_status()`, and `check()` are available on `UccCollective`.

**Summary of Replacements**

| Old Pattern | New Pattern |
|-------------|-------------|
| `ucc::bindings::ucc_oob_coll_t` | A function passed to `UccTeamParams::with_oob` |
| `ucc::bindings::ucc_status_t_UCC_OK` | `ucc::status::UccStatus::Ok` |
| The `status` field accessed through `req.request()` | `req.raw_status()` or `req.is_complete()` |
| `ucc::bindings::*` (any) | Use the corresponding public wrapper type |

## 0.1.0

- Portable `build.rs` (`UCC_PREFIX` / include+lib env)
- `CollectiveBuilder` buffer API uses borrowed slices + lifetime (not raw `usize` mem handles)
- Example: `lib_init_version`
- Fixed optional `ucx-sys` path → `../ucx-rs`
