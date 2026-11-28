# Bindings

`ucc-rs` ships pre-generated FFI bindings in `src/bindings.rs`.

## Source of truth

The **committed `src/bindings.rs` is the source of truth** for the crate's FFI layer. It was generated against the **UCC 1.9.0** headers (`ucc/api/ucc.h`, via `wrapper.h`) — `UCC_VERSION_STRING` in the committed bindings is `"1.9.0"`.

CI never regenerates bindings: it sets `UCC_USE_PREGENERATED_BINDINGS=1`, compiles the committed bindings as-is, and links a sha256-pinned UCC 1.9.0 built from source against them (see [`.github/workflows/ci.yml`](.github/workflows/ci.yml)).

## When to rerun bindgen

Rerun bindgen only when moving the crate to a new UCC version deliberately — i.e. the UCC C API changed and the baseline is being bumped, not to adapt to whatever UCC happens to be installed locally.

By default `build.rs` runs bindgen against the headers found via `UCC_PREFIX` (or `UCC_INCLUDE_DIR` + `UCC_LIB_DIR`):

```bash
export UCC_PREFIX=/path/to/ucc-1.9.0
cargo build  # bindgen runs against $UCC_PREFIX/include
```

To write freshly generated bindings back into the committed file, add `UCC_UPDATE_COMMITTED_BINDINGS=1` and review the diff before committing. To skip bindgen entirely and use the committed bindings (what CI does), set `UCC_USE_PREGENERATED_BINDINGS=1`.

Bindings regenerated against any other UCC version are **not** the baseline: do not commit them as part of unrelated changes, and treat a diff against the committed bindings as a version-baseline change that must be tested against that exact UCC version.
