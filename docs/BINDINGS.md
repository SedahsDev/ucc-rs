# Bindings Regeneration Contract

## Committed Bindings Are Source of Truth

The committed `src/bindings.rs` is the source of truth and the **default** compile path (#26). A normal `cargo build` never runs bindgen and never writes anything into `src/`: the build script copies the committed bindings into `OUT_DIR` and compiles against them.

## When to Rerun Bindgen

Rerun bindings generation when:
- UCC header files change (API additions, modifications)
- UCC version is upgraded
- Binding issues are discovered that require regeneration

## How to Regenerate

Regeneration is opt-in (#26):

```bash
UCC_GENERATE_BINDINGS=1 cargo build
```

The regenerated bindings are written to `OUT_DIR` only — `src/bindings.rs` is never modified. The previously advertised `UCC_UPDATE_COMMITTED_BINDINGS=1` write-back is removed; `UCC_USE_PREGENERATED_BINDINGS=1` is now a no-op alias of the default path.

To adopt regenerated bindings, copy `OUT_DIR`'s `bindings.rs` to `src/bindings.rs`, update the `BINDINGS_UCC_VERSION` sentinel in `build.rs`, and commit both together.

## Version Sentinel

The UCC version the committed bindings were generated from is recorded in the `BINDINGS_UCC_VERSION` sentinel in `build.rs` (#33), currently `1.9.0`. It is:

- exposed as `ucc::BINDINGS_UCC_VERSION`;
- cross-checked against the `UCC_VERSION_STRING` embedded in the committed bindings by the build script and by the `bindings_version_tests` unit tests.

On a header/sentinel version mismatch:
- `UCC_GENERATE_BINDINGS=1`: bindgen still emits into `OUT_DIR`, but a loud warning names both versions and the output is not treated as the committed baseline.
- Default build: a non-fatal warning names both versions (linking against a different UCC than the bindings may cause ABI mismatches).

## Validation

Regenerated bindings must pass the same test suite as the committed bindings. Any test failures indicate breaking changes that require review.
