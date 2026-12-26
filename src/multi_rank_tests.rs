//! Runs the collectives across real processes and checks the data.
//!
//! The test re-runs its own binary once per rank. The ranks exchange UCC's
//! bootstrap data through files, so no launcher is needed.

use crate::collective::{
    Buffers, CollectiveBuilder, DataType, UccCollective, UccCollectiveType, UccReductionOp,
};
use crate::context::{UccContext, UccContextParams, UccContextType};
use crate::lib_init::UccLib;
use crate::status::{UccError, UccStatus};
use crate::team::{UccTeam, UccTeamParams};
use crate::typestate::{UccLibMulti, UccTeamMulti};
use std::future::{poll_fn, ready};
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Barrier, Mutex};
use std::task::Poll;
use std::time::{Duration, Instant};

const RANK: &str = "UCC_RS_TEST_RANK";
const SIZE: &str = "UCC_RS_TEST_SIZE";
const DIR: &str = "UCC_RS_TEST_DIR";
/// Set to `1` to fail, not skip, where UCC grants no multi-threaded mode.
const REQUIRE_MT: &str = "UCC_RS_TEST_REQUIRE_MT";
const TIMEOUT: Duration = Duration::from_secs(60);

#[test]
fn collectives_move_the_right_data_on_1_2_and_3_ranks() {
    if let Ok(rank) = std::env::var(RANK) {
        let size = std::env::var(SIZE).unwrap().parse().unwrap();
        let dir = PathBuf::from(std::env::var(DIR).unwrap());
        return run_rank(rank.parse().unwrap(), size, dir);
    }
    for size in 1..=3 {
        launch(size, "collectives_move_the_right_data_on_1_2_and_3_ranks");
    }
}

#[test]
fn multi_teams_work_from_several_threads_on_1_2_and_3_ranks() {
    if let Ok(rank) = std::env::var(RANK) {
        let size = std::env::var(SIZE).unwrap().parse().unwrap();
        let dir = PathBuf::from(std::env::var(DIR).unwrap());
        return run_threaded_rank(rank.parse().unwrap(), size, dir);
    }
    if let Err(status) = UccLibMulti::init_multi() {
        let required = std::env::var(REQUIRE_MT).as_deref() == Ok("1");
        assert!(!required, "UCC grants no multi-threaded mode: {status:?}");
        eprintln!("skipped: UCC grants no multi-threaded mode; is its UCX built --enable-mt?");
        return;
    }
    for size in 1..=3 {
        launch(
            size,
            "multi_teams_work_from_several_threads_on_1_2_and_3_ranks",
        );
    }
}

fn launch(size: usize, test: &str) {
    let name = format!("ucc-rs-{}-{test}-{size}", std::process::id());
    let dir = std::env::temp_dir().join(name);
    std::fs::create_dir_all(&dir).unwrap();
    let mut ranks: Vec<_> = (0..size)
        .map(|rank| {
            Command::new(std::env::current_exe().unwrap())
                .args(["--exact", "--nocapture"])
                .arg(format!("multi_rank_tests::{test}"))
                .env(RANK, rank.to_string())
                .env(SIZE, size.to_string())
                .env(DIR, &dir)
                .stdin(Stdio::null())
                .spawn()
                .unwrap()
        })
        .collect();
    let deadline = Instant::now() + 2 * TIMEOUT;
    let mut results = vec![None; size];
    while results.iter().any(Option::is_none) && Instant::now() < deadline {
        for (rank, result) in ranks.iter_mut().zip(&mut results) {
            if result.is_none() {
                *result = rank.try_wait().unwrap();
            }
        }
        std::thread::sleep(Duration::from_millis(5));
    }
    for rank in &mut ranks {
        let _ = rank.kill();
        let _ = rank.wait();
    }
    std::fs::remove_dir_all(&dir).unwrap();
    for (rank, result) in results.iter().enumerate() {
        let ok = result.is_some_and(|status| status.success());
        assert!(ok, "rank {rank} of {size}: {result:?} (None = timed out)");
    }
}

/// File-based allgather. UCC calls it in the same order on every rank.
struct Oob {
    dir: PathBuf,
    rank: usize,
    size: usize,
    round: AtomicUsize,
}

impl Oob {
    fn path(&self, round: usize, rank: usize) -> PathBuf {
        self.dir.join(format!("{round}.{rank}"))
    }

    /// Publish `send`, and return the files to read.
    fn start(&self, send: &[u8]) -> std::io::Result<Vec<PathBuf>> {
        let round = self.round.fetch_add(1, Ordering::Relaxed);
        let partial = self.dir.join(format!("{round}.{}.tmp", self.rank));
        std::fs::write(&partial, send)?;
        std::fs::rename(&partial, self.path(round, self.rank))?;
        Ok((0..self.size).map(|rank| self.path(round, rank)).collect())
    }

    fn allgather(&self, send: &[u8]) -> std::io::Result<Vec<u8>> {
        let mut all = vec![];
        for path in self.start(send)? {
            all.extend(read_when_ready(&path)?);
        }
        Ok(all)
    }

    fn new(dir: PathBuf, rank: usize, size: usize) -> Arc<Self> {
        Arc::new(Self {
            dir,
            rank,
            size,
            round: AtomicUsize::new(0),
        })
    }

    /// Params that exchange with a blocking allgather.
    fn team_params(self: &Arc<Self>) -> UccTeamParams {
        let (oob, failed) = (self.clone(), UccStatus::Known(UccError::ErrNoMessage));
        let mut params = UccTeamParams::default();
        // SAFETY: every rank uses the same directory and its own rank.
        unsafe {
            params.with_oob(self.rank as u32, self.size as u32, move |send| {
                ready(oob.allgather(send).map_err(|_| failed))
            })
        };
        params
    }

    /// Context params that exchange with a non-blocking allgather.
    fn context_params(self: &Arc<Self>) -> UccContextParams {
        let oob = self.clone();
        let mut params = UccContextParams::default();
        // SAFETY: as in `team_params`.
        unsafe {
            params.with_oob(self.rank as u32, self.size as u32, move |send| {
                let files = oob.start(send).unwrap();
                poll_fn(move |_| {
                    if !files.iter().all(|file| file.exists()) {
                        return Poll::Pending;
                    }
                    let read = |file| std::fs::read(file).unwrap();
                    Poll::Ready(Ok(files.iter().flat_map(read).collect()))
                })
            })
        };
        params
    }
}

fn read_when_ready(path: &Path) -> std::io::Result<Vec<u8>> {
    let deadline = Instant::now() + TIMEOUT;
    while !path.exists() {
        if Instant::now() > deadline {
            return Err(std::io::ErrorKind::TimedOut.into());
        }
        std::thread::sleep(Duration::from_millis(1));
    }
    std::fs::read(path)
}

fn bytes(values: &[i32]) -> Vec<u8> {
    values.iter().flat_map(|v| v.to_ne_bytes()).collect()
}

fn ints(bytes: &[u8]) -> Vec<i32> {
    let (values, rest) = bytes.as_chunks::<4>();
    assert!(rest.is_empty());
    values.iter().map(|v| i32::from_ne_bytes(*v)).collect()
}

fn poll(ctx: &UccContext, test: impl Fn() -> Result<bool, UccStatus>) {
    let deadline = Instant::now() + TIMEOUT;
    while !test().unwrap() {
        assert!(Instant::now() < deadline, "collective did not complete");
        ctx.progress();
    }
}

fn wait(ctx: &UccContext, collective: Result<UccCollective, UccStatus>) -> Buffers {
    let collective = collective.unwrap();
    poll(ctx, || collective.test());
    collective.finalize().unwrap()
}

fn refused(collective: Result<UccCollective, UccStatus>) -> bool {
    collective.err() == Some(UccStatus::Known(UccError::ErrInvalidParam))
}

fn run_rank(rank: usize, size: usize, dir: PathBuf) {
    let oob = Oob::new(dir, rank, size);
    let ctx = UccContext::new(UccLib::init().unwrap()).unwrap();
    let new_team = || UccTeam::with_params(ctx.clone(), oob.team_params()).unwrap();
    let team = new_team();
    assert_eq!(team.size().unwrap() as usize, size);
    assert_eq!(team.ep().unwrap() as usize, rank);

    let (me, n) = (rank as i32, size as i32);
    let root = size as u32 - 1;
    let is_root = rank == size - 1;
    let sum = UccReductionOp::Sum;
    let int = DataType::Int32;
    let rank_sum = n * (n - 1) / 2;
    let send = bytes(&[me, me + 10]);

    wait(&ctx, team.barrier());

    let sums = wait(&ctx, team.allreduce(send.clone(), int, sum)).dst;
    assert_eq!(ints(&sums), [rank_sum, rank_sum + 10 * n]);

    let buf = bytes(&[if is_root { 77 } else { 0 }; 3]);
    assert_eq!(ints(&wait(&ctx, team.bcast(buf, int, root)).dst), [77; 3]);

    let in_rank_order: Vec<i32> = (0..n).flat_map(|r| [r, r + 10]).collect();
    let all = vec![0; send.len() * size];
    let gathered = wait(&ctx, team.allgather(send.clone(), all.clone(), int));
    assert_eq!(ints(&gathered.dst), in_rank_order);
    assert_eq!(gathered.src, send);

    // Rooted operations: only the root needs a receive buffer.
    let recv = vec![0; if is_root { send.len() } else { 0 }];
    let reduced = wait(&ctx, team.reduce(send.clone(), recv, int, sum, root)).dst;
    let recv = vec![0; if is_root { send.len() * size } else { 0 }];
    let gathered = wait(&ctx, team.gather(send.clone(), recv, int, root)).dst;
    if is_root {
        assert_eq!(ints(&reduced), [rank_sum, rank_sum + 10 * n]);
        assert_eq!(ints(&gathered), in_rank_order);
    }

    // Element `to` of rank `from` is `10 * from + to`.
    let row = bytes(&(0..n).map(|to| 10 * me + to).collect::<Vec<_>>());
    let column: Vec<i32> = (0..n).map(|from| 10 * from + me).collect();
    let recv = wait(&ctx, team.alltoall(row.clone(), vec![0; row.len()], int)).dst;
    assert_eq!(ints(&recv), column);

    let recv = wait(&ctx, team.reduce_scatter(row, vec![0; 4], int, sum)).dst;
    assert_eq!(ints(&recv), [10 * rank_sum + n * me]);

    // UCC 1.9.0 has no host scatter. If a later UCC does, check its result.
    let source = if is_root {
        bytes(&(0..n).map(|r| r + 100).collect::<Vec<_>>())
    } else {
        vec![]
    };
    match team.scatter(source, vec![0; 4], int, root) {
        Err(UccStatus::Known(UccError::ErrNotSupported)) => {}
        scattered => assert_eq!(ints(&wait(&ctx, scattered).dst), [me + 100]),
    }

    builder_collectives(&ctx, &team, me, n);

    // Undersized buffers and bad roots are refused before UCC sees them, on
    // this rank as root so that no other rank has to take part.
    let own = rank as u32;
    let short = || vec![0; send.len() * size - 1];
    let send = || send.clone();
    assert!(refused(team.gather(send(), short(), int, own)));
    assert!(refused(team.allgather(send(), short(), int)));
    assert!(refused(team.scatter(short(), vec![0; 8], int, own)));
    assert!(refused(team.reduce_scatter(short(), vec![0; 8], int, sum)));
    assert!(refused(team.reduce(send(), vec![0; 7], int, sum, own)));
    let row = vec![0; 8 * size];
    let short = vec![0; 8 * size - 1];
    assert!(refused(team.alltoall(row, short, int)));
    if size > 1 {
        let uneven = vec![0; 4 * (size + 1)];
        assert!(refused(team.alltoall(uneven.clone(), uneven, int)));
    }
    let outside = size as u32;
    assert!(refused(team.bcast(vec![0; 4], int, outside)));
    assert!(refused(team.gather(send(), vec![], int, outside)));

    // The refusals left the team in step across ranks.
    wait(&ctx, team.barrier());

    if size > 1 {
        abandoned_collectives(&ctx, new_team, &oob);
    }
    context_with_an_exchange(&oob);
}

/// UCC keeps the exchange function of a context, and calls it one last time
/// while it destroys the context.
fn context_with_an_exchange(oob: &Arc<Oob>) {
    let owners = Arc::strong_count(oob);
    let lib = UccLib::init().unwrap();
    let ctx = UccContext::with_params(lib, oob.context_params()).unwrap();
    if oob.size > 1 {
        // The team needs its own exchange function.
        let mut params = UccTeamParams::default();
        params.with_team_size(oob.size as u64);
        params.with_ep(oob.rank as u64);
        let team = UccTeam::with_params(ctx.clone(), params);
        let refused = UccStatus::Known(UccError::ErrInvalidParam);
        assert_eq!(team.err(), Some(refused));
    }
    let team = UccTeam::with_params(ctx.clone(), oob.team_params()).unwrap();
    assert_eq!(Arc::strong_count(oob), owners + 2);
    let ranks = bytes(&[oob.rank as i32]);
    let sum = team.allreduce(ranks, DataType::Int32, UccReductionOp::Sum);
    let size = oob.size as i32;
    assert_eq!(ints(&wait(&ctx, sum).dst), [size * (size - 1) / 2]);
    assert_eq!(team.destroy(), Ok(()));

    let round = oob.round.load(Ordering::Relaxed);
    assert_eq!(ctx.destroy(), Ok(()));
    let exchanged = oob.round.load(Ordering::Relaxed) > round;
    assert_eq!(exchanged, oob.size > 1, "UCC exchanges during destroy");
    assert_eq!(Arc::strong_count(oob), owners);
}

/// Every rank but the root abandons a broadcast before the root posts it. UCC
/// must then write into memory that nothing else uses.
fn abandoned_collectives(ctx: &UccContext, new_team: impl Fn() -> UccTeam, oob: &Oob) {
    const LEN: usize = 64;
    let is_root = oob.rank == 0;
    let line_up = || {
        oob.allgather(&[0]).unwrap();
    };
    let in_progress = UccStatus::Known(UccError::InProgress);
    let abandon: [fn(UccCollective) -> Option<UccStatus>; 3] = [
        |running| {
            drop(running);
            None
        },
        |running| {
            std::mem::forget(running);
            None
        },
        |running| running.finalize().err(),
    ];
    for (abandon, expected) in abandon.into_iter().zip([None, None, Some(in_progress)]) {
        let team = new_team();
        if is_root {
            line_up();
            let sent = wait(ctx, team.bcast(vec![99; LEN], DataType::Uint8, 0));
            assert_eq!(sent.dst, [99; LEN]);
            line_up();
            continue;
        }
        let buf = vec![0; LEN];
        let address = buf.as_ptr();
        let mut running = team.bcast(buf, DataType::Uint8, 0).unwrap();
        assert_eq!(running.test(), Ok(false));
        assert_eq!(running.buffers_mut(), None);
        assert_eq!(abandon(running), expected);
        // If the buffer was freed, the allocator reuses it for one of these.
        let reused: Vec<_> = (0..32).map(|_| vec![7u8; LEN]).collect();
        line_up();
        poll(ctx, || {
            // SAFETY: the buffer was leaked, so it is still allocated.
            Ok(unsafe { address.read_volatile() } == 99)
        });
        assert!(std::hint::black_box(&reused).iter().all(|b| b == &[7; LEN]));
        line_up();
        // The abandoned collective keeps its team alive.
        let refused = UccStatus::Known(UccError::ErrInvalidParam);
        assert_eq!(team.destroy(), Err(refused));
    }
}

/// The builder accepts each count layout it documents, and UCC then moves the
/// right data with buffers of exactly that size.
fn builder_collectives(ctx: &UccContext, team: &UccTeam, me: i32, n: i32) {
    let root = n - 1;
    let is_root = me == root;
    let size = n as u64;
    let rank_sum = n * (n - 1) / 2;
    let ranks: Vec<i32> = (0..n).collect();
    let row = bytes(&ranks.iter().map(|to| 10 * me + to).collect::<Vec<_>>());
    let on_root = |len: usize| vec![0; if is_root { len } else { 0 }];
    let new = |ty| {
        CollectiveBuilder::new(ty)
            .with_dtype(DataType::Int32)
            .with_reduction_op(UccReductionOp::Sum)
            .with_root(root as u64)
    };
    let run = |builder: CollectiveBuilder| wait(ctx, builder.init_and_post(team)).dst;

    let max = new(UccCollectiveType::Allreduce).with_reduction_op(UccReductionOp::Max);
    let buf = run(max.with_inplace(bytes(&[me])).with_count(1));
    assert_eq!(ints(&buf), [root]);

    let buf = bytes(&[if is_root { 55 } else { 0 }]);
    let buf = run(new(UccCollectiveType::Broadcast)
        .with_inplace(buf)
        .with_count(1));
    assert_eq!(ints(&buf), [55]);

    // Without the in-place flag, a broadcast receives into its source.
    let buf = bytes(&[if is_root { 56 } else { 0 }]);
    let broadcast = new(UccCollectiveType::Broadcast).with_src(buf);
    let buffers = wait(ctx, broadcast.with_count(1).init_and_post(team));
    assert_eq!(ints(&buffers.src), [56]);

    let send = || bytes(&[me]);
    let recv = run(new(UccCollectiveType::Allgather)
        .with_src(send())
        .with_dst(vec![0; 4 * n as usize])
        .with_count(1)
        .with_dst_count(size));
    assert_eq!(ints(&recv), ranks);

    let own_block: Vec<i32> = ranks
        .iter()
        .map(|r| if *r == me { me } else { 0 })
        .collect();
    let buf = run(new(UccCollectiveType::Allgather)
        .with_inplace(bytes(&own_block))
        .with_count(size));
    assert_eq!(ints(&buf), ranks);

    let recv = run(new(UccCollectiveType::Gather)
        .with_src(send())
        .with_dst(on_root(4 * n as usize))
        .with_count(1)
        .with_dst_count(size));
    if is_root {
        assert_eq!(ints(&recv), ranks);
    }

    let recv = run(new(UccCollectiveType::Reduce)
        .with_src(send())
        .with_dst(on_root(4))
        .with_count(1));
    if is_root {
        assert_eq!(ints(&recv), [rank_sum]);
    }

    let recv = run(new(UccCollectiveType::Alltoall)
        .with_src(row.clone())
        .with_dst(vec![0; row.len()])
        .with_count(size));
    let column: Vec<i32> = ranks.iter().map(|from| 10 * from + me).collect();
    assert_eq!(ints(&recv), column);

    let recv = run(new(UccCollectiveType::ReduceScatter)
        .with_src(row)
        .with_dst(vec![0; 4])
        .with_count(size)
        .with_dst_count(1));
    assert_eq!(ints(&recv), [10 * rank_sum + n * me]);

    // ScatterV: rank `r` gets `r + 1` elements, and the blocks lie in reverse
    // rank order with a gap of one element after each.
    let counts: Vec<u64> = (1..=size).collect();
    let mut at = vec![0; n as usize];
    let mut end = 0;
    for r in (0..n as usize).rev() {
        at[r] = end;
        end += counts[r] + 1;
    }
    let mut source = vec![-1; end as usize];
    for r in 0..n as usize {
        for k in 0..counts[r] as usize {
            source[at[r] as usize + k] = 100 * r as i32 + k as i32;
        }
    }
    let mine: Vec<i32> = (0..=me).map(|k| 100 * me + k).collect();
    let scatterv = || new(UccCollectiveType::ScatterV).with_dst_count(me as u64 + 1);
    let with_blocks = |builder: CollectiveBuilder| {
        if is_root {
            builder.with_src_blocks(counts.clone(), at.clone())
        } else {
            builder
        }
    };
    let mut builder = with_blocks(scatterv()).with_dst(vec![0; 4 * mine.len()]);
    if is_root {
        builder = builder.with_src(bytes(&source));
    }
    assert_eq!(ints(&run(builder)), mine);
    // In place on the root, whose source stays as it is.
    let builder = with_blocks(scatterv());
    let got = run(if is_root {
        builder.with_inplace(bytes(&source))
    } else {
        builder.with_dst(vec![0; 4 * mine.len()])
    });
    assert_eq!(ints(&got), if is_root { &source } else { &mine }[..]);

    // Raw pointers: a reduce that is in place on the root only.
    let mut value = [me];
    let pointer = value.as_mut_ptr().cast();
    let reduce = new(UccCollectiveType::Reduce).with_count(1);
    // SAFETY: `value` holds the one element and is not used until the reduce
    // completes in `run`.
    run(unsafe {
        if is_root {
            reduce.with_inplace_ptr(pointer)
        } else {
            reduce.with_src_ptr(pointer)
        }
    });
    assert_eq!(value, [if is_root { rank_sum } else { me }]);

    // A persistent collective runs again on each post.
    let persistent = crate::bindings::ucc_coll_args_flags_t_UCC_COLL_ARGS_FLAG_PERSISTENT;
    let mut collective = new(UccCollectiveType::Allreduce)
        .with_src(send())
        .with_dst(vec![0; 4])
        .with_count(1)
        .with_flags(persistent as u64)
        .init(team)
        .unwrap();
    for round in 0..3 {
        let (src, _) = collective.buffers_mut().unwrap();
        src.copy_from_slice(&bytes(&[me + round]));
        collective.post().unwrap();
        poll(ctx, || collective.test());
        let (_, dst) = collective.buffers_mut().unwrap();
        assert_eq!(ints(dst), [rank_sum + n * round]);
    }
    let last = collective.finalize().unwrap();
    assert_eq!(ints(&last.dst), [rank_sum + n * 2]);

    // `init` applies the checks before UCC runs.
    let short = new(UccCollectiveType::Allreduce)
        .with_inplace(bytes(&[me]))
        .with_count(2)
        .init(team);
    assert!(refused(short));
}

fn run_threaded_rank(rank: usize, size: usize, dir: PathBuf) {
    const ROUNDS: i32 = 200;
    let lib = UccLibMulti::init_multi().unwrap();
    let oob = Oob::new(dir, rank, size);
    let new_team = || {
        let mut shared = UccContextParams::default();
        shared.with_type(UccContextType::Shared);
        lib.context(shared)
            .unwrap()
            .team(oob.team_params())
            .unwrap()
    };
    let (me, n) = (rank as i32, size as i32);
    let rank_sum = n * (n - 1) / 2;
    let sum = |team: &UccTeamMulti, round: i32| {
        let builder = CollectiveBuilder::new(UccCollectiveType::Allreduce)
            .with_dtype(DataType::Int32)
            .with_reduction_op(UccReductionOp::Sum)
            .with_inplace(bytes(&[me + round; 256]))
            .with_count(256);
        let collective = team.init_and_post(builder).unwrap();
        let deadline = Instant::now() + TIMEOUT;
        while !collective.test().unwrap() {
            assert!(Instant::now() < deadline, "collective did not complete");
            team.progress();
        }
        let result = collective.finalize().unwrap().dst;
        assert_eq!(ints(&result), [rank_sum + n * round; 256]);
    };

    // Threads use different teams of one library at the same time.
    let start = Barrier::new(3);
    let teams: Vec<_> = std::thread::scope(|scope| {
        let threads: Vec<_> = (0..3)
            .map(|thread| {
                let team = new_team();
                let (sum, start) = (&sum, &start);
                scope.spawn(move || {
                    start.wait();
                    for round in 0..ROUNDS {
                        sum(&team, 1000 * thread + round);
                    }
                    team
                })
            })
            .collect();
        threads.into_iter().map(|t| t.join().unwrap()).collect()
    });

    // The teams moved back here and still work.
    for team in teams {
        sum(&team, 7);
        assert_eq!(team.destroy(), Ok(()));
    }

    // Threads take turns on one team, in the same order on every rank.
    let shared = Mutex::new((new_team(), 0));
    std::thread::scope(|scope| {
        for thread in 0..3 {
            let (sum, shared) = (&sum, &shared);
            scope.spawn(move || loop {
                let mut turn = shared.lock().unwrap();
                if turn.1 >= ROUNDS {
                    break;
                }
                if turn.1 % 3 == thread {
                    sum(&turn.0, turn.1);
                    turn.1 += 1;
                }
                drop(turn);
                std::thread::yield_now();
            });
        }
    });
    let (team, _) = shared.into_inner().unwrap();
    assert_eq!(team.destroy(), Ok(()));
    assert_eq!(lib.finalize(), Ok(()));
}
