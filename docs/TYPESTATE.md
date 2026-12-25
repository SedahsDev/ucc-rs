# Multi-mode typestate for `UccLib` / `UccContext` / `UccTeam` (design for #72)

Status: IMPLEMENTED (branch `docs/issue-72-typestate-design`) — see `src/typestate.rs`. Design ack: Option B + team Option 1. See Implementation notes for deviations.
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

## Implementation notes (deviations from the proposal)

Implemented in `src/typestate.rs` (wired from `lib.rs`).

- `UccLibMulti`: `Arc<UccLibMultiInner>`, `Send + Sync + Clone`,
  `finalize(self)` + Drop, `init_multi()`, `context()`. No `AtomicBool` is
  needed, because only the last owner releases the handle.
- `UccContextMulti` / `UccTeamMulti`: owned (not `Arc`), `Send` + `!Sync`, NOT
  `Clone` (single-owner; an `Arc`-clone would imply `Sync`, which we do not
  assert for context/team). The team is Option 1 (`Send`, `!Sync`, caller
  serializes posts). The context is `Send` + `!Sync`, NOT asserted `Sync` —
  deliberately conservative (UCC doesn't clearly document concurrent context
  ops; and via `Arc`, `Send` would force `Sync`, so we avoid `Arc` here to keep
  `!Sync`). Deviation from the proposal's "context Sync TBD / send first":
  we ship `Send` only, non-Clone, rather than assert unverified `Sync`.
- `init_multi_lib()` creates the lib with `UCC_THREAD_MULTIPLE` params, then
  **verifies the granted mode** by reading `ucc_lib_get_attr(THREAD_MODE)`
  back (mask bit 1 only — masks >= 4 return ErrNotSupported, so don't OR them).
  `ucc_init_version` can downgrade to SINGLE and still return OK when no capable
  CL is available, so a non-MULTIPLE result is finalized and returned as
  `Err(ErrInvalidParam)` — we never hand out Send/Sync handles for a SINGLE lib.
  The mask=1 read reflects the granted mode. Caveat: some UCC 1.9.0 builds
  downreport Single for a Multi-requested lib even when a capable provider
  exists; in that case this gate returns Err (refusing to expose Send/Sync) —
  correct but could be a false negative that disables Multi. A
  MULTIPLE-capable UCC/CI job is needed to positively confirm the gate is not a
  false negative; the tests here cover ownership and release on one thread,
  in whatever mode UCC grants.
- `UccLibMulti::context()` **requires an explicitly SHARED context type** (mask
  set AND `type_ == UCC_CONTEXT_SHARED`), else `Err(ErrInvalidParam)`. The
  default/EXCLUSIVE context is forced by UCC to SINGLE + non-thread-safe progress
  even under a MULTIPLE lib, which would make the `Send` handle unsound — so it
  is rejected; callers must use `UccContextParams::with_type(Shared)`.
- `UccLibMulti` finalizes **exactly once** in `Drop for UccLibMultiInner` (Arc
  strong-count 0), not via `Arc::get_mut` on the wrapper — so concurrent drops
  of clones can't skip finalize. `finalize(self)` reports the status to the last
  owner and returns `Err` if clones remain (finalization defers to the last drop).
- `UccTeamMulti::destroy`/Drop destroy with a **bounded INPROGRESS retry loop**
  that progresses the context (UCC forbids `ucc_context_destroy` while a team is
  live). If UCC refuses or does not finish in time, `destroy` returns UCC's
  status and it **leaks both team+context** (never
  destroys the context while the team is live — that's a UCC use-after-free).

## Out of scope / open
- FUNNELED: currently mapped to Single; if FUNNELED should be its own mode
  (all-calls-one-thread, so arguably not shareable either) — decide separately.
- Whether to refactor the shared inner vs. duplicate it for Multi (Option B
  cost) — decide with the A/B choice.
