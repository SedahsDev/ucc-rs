# Multi-mode typestate for `UccLib` / `UccContext` / `UccTeam` (design for #72)

Status: IMPLEMENTED in `src/typestate.rs`, as Option B with team option 1. See the implementation notes for differences.
Follow-up to #70 (`Rc -> Arc`, merged). Handles are currently `!Send + !Sync`
(raw `ucc_*_h` pointer fields; `finalized: Cell<bool>`).

## Goal
Make the handles genuinely `Send`/`Sync` **when and only when** the underlying
UCC library was created with `UCC_THREAD_MULTIPLE`, so openshmem-rs `Runtime`
(#189) can drop its manual `Send + Sync`. Single-mode libraries must stay
`!Send + !Sync` (a Single-mode program must not be multithreaded, so sharing
would violate UCC's documented precondition).

## Constraints (UCC 1.9.0 research)
- Thread mode is **library-wide** (`ucc_lib_params_t.thread_mode`, inherited by
  contexts). `UCC_THREAD_MULTIPLE`: any thread may invoke UCC operations.
  There is **no per-handle affinity** and no same-thread-of-creation rule.
- `UCC_THREAD_SINGLE`: the program must not be multithreaded. `FUNNELED`: all
  UCC calls from one thread. (The crate currently models only Single/Multi;
  FUNNELED maps to Single.)
- **`UccTeam`: UCC forbids concurrent collective posts on the same team.** So a
  blanket `Sync` on `UccTeam` would assert concurrent `&UccTeam` use is safe —
  unsound unless posts are serialized (internally or by the caller).
- **`Arc<T>` is `Send`/`Sync` only if `T: Send + Sync`.** This is the trap:
  making `UccTeam: Send` "through the Arc chain" forces `UccTeamInner: Sync`,
  i.e. it drags in the unsound team `Sync`. You cannot cleanly express
  "team is `Send` but not `Sync`" via the current `Arc`-wrapped type.

## The core design tension
If the Multi and Single handles share the same inner struct, adding
`unsafe impl Send/Sync` for that inner makes **both** the Multi and Single
handles `Send/Sync` (auto-trait leakage) — losing Single-mode enforcement.
So a typestate that is *enforced at compile time* needs **separate Multi types
(with their own inners)**; a lighter approach accepts a documented runtime
precondition instead.

## Design options

### Option A — minimal: `unsafe impl` + documented MULTIPLE precondition
Add `unsafe impl Send/Sync` for the inners (with SAFETY comments requiring
`UCC_THREAD_MULTIPLE` for cross-thread use; mirrors how ucx-rs `Context`
justifies its manual impls from a config invariant), and change
`finalized: Cell<bool> -> AtomicBool`. Simpler, less code.
- Pros: small; consistent with the existing ucx-rs manual-impl pattern.
- Cons: **no compile-time Single-mode enforcement** — a multithreaded program
  holding a Single-mode handle could still send it (it compiles; using it
  cross-thread violates UCC's Single precondition → UCC-side UB, not Rust UB).
  Relies on the documented precondition, like ucx-rs `Context`.

### Option B — full typestate: separate Multi types (compile-time enforced)
Add Multi-only types with their own inners, constructible only from a
Multi-mode library:
- `UccLibMulti` (Send + Sync), `UccContextMulti` (Send; Sync TBD),
  `UccTeamMulti` (Send; Sync per the decision below).
- Constructors read the mode back and/or require Multi at construction, e.g.
  `UccLib::init_multi() -> Result<UccLibMulti>` (creates with
  `UCC_THREAD_MULTIPLE`, verifies via `get_attr(THREAD_MODE)`), and
  `UccLibMulti::context()` / `.team()`. The existing Single-mode
  `UccLib`/`UccContext`/`UccTeam` stay `!Send + !Sync` and are not Multi.
- Pros: compile-time enforced; a Single-mode lib literally cannot produce a
  Send handle.
- Cons: more code / some duplication of the handle types; API surface grows.

Recommendation: **Option A first** (minimal, unblocks #189's *Send* and
library/context `Sync`), with the team `Sync` decision below; escalate to
Option B if compile-time Single-mode enforcement is required.

## Proposed `Send`/`Sync` matrix (Multi-mode handles)

| Handle | Send | Sync | Notes |
|---|---|---|---|
| `UccLibMulti` | yes | **yes** | Library-level ops any-thread under MULTIPLE; `finalized` → `AtomicBool`. Most plausibly sound. |
| `UccContextMulti` | yes | **TBD** | `Sync` not clearly documented by UCC; needs a test/justification before asserting. Ship `Send` first. |
| `UccTeamMulti` | yes | **decision needed** | See below. |

### The UccTeam `Sync` decision (the crux)
Three sound-ish options, needs ack:
1. **`UccTeamMulti`: `Send`, `!Sync`** — document that collective posts on a
   given team must be serialized by the caller (UCC forbids concurrent posts).
   Aligns with openshmem-rs #189's *external-serialization* option: #189 keeps
   an external lock around team posts and can still drop the blanket manual
   `Sync` for the team part, or uses the lock. Simplest and unambiguously
   sound.
2. **`UccTeamMulti`: `Send + Sync` with internal post-serialization** (a mutex
   around posts/flush/finalize on the team). Sound (Sync implies serialized
   use), but adds a lock on the post path — defeats part of the "lock-free"
   motivation for the hot path, though posts are already the expensive part.
3. **`UccTeamMulti`: `Send + Sync` with a documented "serialize posts"
   contract** — not sound by Rust's definition (Sync would permit concurrent
   `&self` post). **Not recommended.**

Recommendation: **option 1** (`Send`, `!Sync`, documented caller-side
serialization) unless the team genuinely must be shared for concurrent posts,
in which case option 2.

## Mode enforcement (both options)
- Create the lib with `UCC_THREAD_MULTIPLE`; read back
  `ucc_lib_get_attr(lib, THREAD_MODE)` and construct Multi handles only if it
  reports Multi (defense in depth). Single-mode constructors return the
  non-Send types and never produce Multi handles.
- The library is released once, by its last owner (see the implementation notes).

## Tests / compile-time assertions
- Compile-time: Multi lib is `Send + Sync`; Multi context `Send` (+`Sync` if
  adopted); Multi team `Send` (`!Sync` under option 1); Single handles are
  `!Send + !Sync`.
- Runtime: `init_multi()` on a Single-mode UCC (or a forced-Single config)
  errors / does not yield a Multi handle; single-destroy still exact-once.

## Coupling to openshmem-rs #189
- `Runtime` holds `team` + `context` + `lib` and is `Send + Sync` today via a
  manual impl. With Multi handles: `lib`/`context` can contribute real
  `Send`/`Sync`; the **team is the open item** (option 1 → team stays
  `!Sync`, so #189 needs its external serialization for the team and cannot
  fully drop the manual `Sync` on the team field; option 2 → team `Sync`
  with an internal post lock, #189 drops the manual impl but the lock moves
  into the team). #189 and this issue must be planned together.

## Implementation notes

The design above is the original proposal. The code in `src/typestate.rs`
differs from it as follows.

- The Multi types wrap `UccLib`, `UccContext` and `UccTeam`, so creation and
  teardown exist once. The auto-trait leak described above does not occur,
  because the `unsafe impl`s are on the wrappers. The wrappers never give out
  the wrapped handle: a clone of it could stay behind on another thread.
- `UccContextMulti` and `UccTeamMulti` are `Send`, but not `Sync` or `Clone`.
  UCC forbids concurrent collective calls on one team (they update its sequence
  number without a lock), and does not document concurrent use of a context.
- `UccTeamMulti::init` and `init_and_post` return a `UccCollectiveMulti` that
  borrows the team. The team therefore cannot move while a collective exists.
  A collective abandoned while running leaks a clone of the team, which then
  is never destroyed.
- `UccLibMulti::init_multi` checks the granted mode, because UCC reports success
  even if it grants less. UCC grants `UCC_THREAD_MULTIPLE` only if the UCX it
  loads was built with `--enable-mt`. Ordinary single-threaded use needs no
  such UCX.
- `UccLibMulti::context` refuses an exclusive context, which is the default. UCC
  runs those in single-threaded mode whatever the library was granted.
- `UCC_RS_TEST_REQUIRE_MT=1` makes the threaded tests fail, not skip, where UCC
  grants no multi-threaded mode. CI sets it.

## Out of scope / open
- FUNNELED: currently mapped to Single; if FUNNELED should be its own mode
  (all-calls-one-thread, so arguably not shareable either) — decide separately.
