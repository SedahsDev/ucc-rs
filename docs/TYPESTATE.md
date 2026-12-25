# Using UCC from several threads

UCC has one thread mode per library, chosen when it is initialized:

- `UCC_THREAD_SINGLE`: the program must have only one thread.
- `UCC_THREAD_FUNNELED`: other threads may exist, but only one calls UCC.
- `UCC_THREAD_MULTIPLE`: any thread may call UCC. Collective calls on one team
  must still not overlap.

ucc-rs has two sets of types, so the compiler enforces this:

| Type | `Send` | `Sync` | `Clone` |
|---|---|---|---|
| `UccLib`, `UccContext`, `UccTeam` | no | no | yes |
| `UccCollective` | no | no | no |
| `UccLibMulti` | yes | yes | yes |
| `UccContextMulti`, `UccTeamMulti` | yes | no | no |
| `UccCollectiveMulti` | no | no | no |

The Multi types are in `src/typestate.rs`. They exist only for a library that
was granted `UCC_THREAD_MULTIPLE`. ucc-rs does not model `UCC_THREAD_FUNNELED`;
a library that reports it is treated as single-threaded.

## Rules

- **The granted mode is checked.** UCC reports success even if it grants less
  than was asked, so `UccLibMulti::init_multi` reads the mode back and returns an
  error if it is lower. UCC grants `UCC_THREAD_MULTIPLE` only if the UCX it loads
  was built with `--enable-mt`. Single-threaded use needs no such UCX.
- **The context must be shared.** UCC runs an exclusive context, which is the
  default, in single-threaded mode whatever the library was granted.
  `UccLibMulti::context` refuses one.
- **One thread uses a team at a time.** Move the team, or share it in a `Mutex`.
  To run collectives from several threads at once, give each thread its own
  team.
- **A collective borrows its team,** so the team cannot move to another thread
  while the collective exists. A collective that is abandoned while running leaks
  a clone of the team, which is then never destroyed.

## Design

- **Why separate types.** `UccLib`, `UccContext` and `UccTeam` cannot be made
  `Send` for some libraries only. Marking them `Send` for all would let safe code
  use a single-threaded library from several threads.
- **Why wrappers.** The Multi types wrap the single-threaded ones, so creation
  and teardown exist once. They never give out the wrapped handle, because a
  clone of it could stay behind on another thread.
- **Why `UccTeamMulti` is not `Sync`.** UCC updates a team's sequence number
  without a lock when a collective is initialized. A lock inside the team would
  allow `Sync`, but threads could then start collectives in a different order on
  each rank. UCC matches collectives without a tag by that order.
- **Why `UccContextMulti` is not `Sync`.** UCC does not document concurrent use
  of a context.

## Tests

The threaded test in `src/multi_rank_tests.rs` is skipped where UCC grants no
multi-threaded mode. `UCC_RS_TEST_REQUIRE_MT=1` makes it fail instead. CI sets it.
