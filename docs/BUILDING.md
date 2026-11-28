# Building ucc-rs

## Prerequisites

- Rust stable and Cargo
- `libclang-dev` (required by bindgen)
- `libucx-dev` (required by UCC at build/runtime)

Install the distribution packages for your operating system, or build UCX and UCC from source.

## UCC installation

Build and install UCC from the upstream repository:

```bash
git clone https://github.com/openucx/ucc.git
cd ucc
./autogen.sh
./configure --prefix="$HOME/.local/ucc"
make -j"$(nproc)"
make install
```

Alternatively, install UCC and UCX using system packages when your distribution provides them. Ensure the installed versions are compatible.

## Paths and runtime environment

Set `UCC_PREFIX` to an installation prefix, or set both `UCC_INCLUDE_DIR` and `UCC_LIB_DIR` explicitly. `UCX_PREFIX` may be needed for UCC's UCX transport at runtime:

```bash
export UCC_PREFIX="$HOME/.local/ucc"
export UCX_PREFIX="$HOME/.local/ucx"
export LD_LIBRARY_PATH="$UCC_PREFIX/lib:$UCX_PREFIX/lib${LD_LIBRARY_PATH:+:$LD_LIBRARY_PATH}"
cargo build
```

The build script also searches `/usr`, `/usr/local`, and `/opt/ucc` when no explicit UCC paths are provided.

## Offline and pre-generated bindings

The committed `src/bindings.rs` **is the default compile path**: a normal `cargo build` never runs bindgen and never writes anything into `src/`. The build script copies the committed bindings into `OUT_DIR` and compiles against them, so builds work without `libclang` or UCC headers present.

`UCC_USE_PREGENERATED_BINDINGS=1` is kept as a no-op alias of this default for compatibility with existing build environments and can be removed.

## Opt-in bindings regeneration

To regenerate the bindings (e.g. after a UCC header change), opt in explicitly:

```bash
UCC_GENERATE_BINDINGS=1 cargo build
```

With `UCC_GENERATE_BINDINGS=1`:

- bindgen emits into `OUT_DIR` only — the committed `src/bindings.rs` is never modified;
- the build is strict: if bindgen fails, the build fails loudly (no silent fallback to the committed bindings);
- if the discovered headers' UCC version differs from the bindings version sentinel, a loud warning names both versions and the OUT_DIR bindings are flagged as not being the committed baseline.

To adopt regenerated bindings, copy `OUT_DIR`'s `bindings.rs` to `src/bindings.rs`, update the `BINDINGS_UCC_VERSION` sentinel in `build.rs` to match, and commit both together.

## Version sentinel

`BINDINGS_UCC_VERSION` in `build.rs` records the UCC version the committed bindings were generated from (currently `1.9.0`). It is exposed as `ucc::BINDINGS_UCC_VERSION`, and both the build script and a unit test (`bindings_version_tests`) check it against the `UCC_VERSION_STRING` embedded in the committed bindings.

When building against a UCC installation whose headers report a different version, the build emits a non-fatal mismatch warning (ABI/linking risk); see `docs/BINDINGS.md`.

## Tests

Run the normal suite with the same UCC environment used for building:

```bash
cargo test
```

Multi-rank DVM integration tests are ignored by default. Run them explicitly after installing/configuring a DVM such as PRRTE:

```bash
cargo test -- --ignored
```
