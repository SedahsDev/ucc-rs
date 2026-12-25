//! Runs the collectives across real processes and checks the data.
//!
//! The test re-runs its own binary once per rank. The ranks exchange UCC's
//! bootstrap data through files, so no launcher is needed.

use crate::collective::{
    CollectiveBuilder, DataType, UccCollectiveRequest, UccCollectiveType, UccReductionOp,
};
use crate::context::UccContext;
use crate::lib_init::UccLib;
use crate::status::{UccError, UccStatus};
use crate::team::{UccOobColl, UccTeam, UccTeamParams};
use std::cell::Cell;
use std::ffi::c_void;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

const RANK: &str = "UCC_RS_TEST_RANK";
const SIZE: &str = "UCC_RS_TEST_SIZE";
const DIR: &str = "UCC_RS_TEST_DIR";
const TIMEOUT: Duration = Duration::from_secs(60);

#[test]
fn collectives_move_the_right_data_on_1_2_and_3_ranks() {
    if let Ok(rank) = std::env::var(RANK) {
        let size = std::env::var(SIZE).unwrap().parse().unwrap();
        let dir = PathBuf::from(std::env::var(DIR).unwrap());
        return run_rank(rank.parse().unwrap(), size, dir);
    }
    for size in 1..=3 {
        launch(size);
    }
}

fn launch(size: usize) {
    let dir = std::env::temp_dir().join(format!("ucc-rs-{}-{size}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let mut ranks: Vec<_> = (0..size)
        .map(|rank| {
            Command::new(std::env::current_exe().unwrap())
                .args(["--exact", "--nocapture"])
                .arg("multi_rank_tests::collectives_move_the_right_data_on_1_2_and_3_ranks")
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

/// Blocking file-based allgather. UCC calls it in the same order on every rank.
struct Oob {
    dir: PathBuf,
    rank: usize,
    size: usize,
    round: Cell<usize>,
}

impl Oob {
    fn path(&self, round: usize, rank: usize) -> PathBuf {
        self.dir.join(format!("{round}.{rank}"))
    }

    fn allgather(&self, send: &[u8], recv: &mut [u8]) -> std::io::Result<()> {
        let round = self.round.replace(self.round.get() + 1);
        let partial = self.dir.join(format!("{round}.{}.tmp", self.rank));
        std::fs::write(&partial, send)?;
        std::fs::rename(&partial, self.path(round, self.rank))?;
        for (rank, block) in recv.chunks_exact_mut(send.len()).enumerate() {
            block.copy_from_slice(&read_when_ready(&self.path(round, rank))?);
        }
        Ok(())
    }

    fn descriptor(&self) -> UccOobColl {
        UccOobColl {
            allgather: Some(oob_allgather),
            req_test: Some(oob_done),
            req_free: Some(oob_done),
            coll_info: self as *const Self as *mut c_void,
            n_oob_eps: self.size,
            oob_ep: self.rank,
        }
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

unsafe extern "C" fn oob_allgather(
    send: *mut c_void,
    recv: *mut c_void,
    len: usize,
    info: *mut c_void,
    request: *mut *mut c_void,
) -> i32 {
    let oob = &*(info as *const Oob);
    *request = info;
    if len == 0 {
        return 0;
    }
    let send = std::slice::from_raw_parts(send as *const u8, len);
    let recv = std::slice::from_raw_parts_mut(recv as *mut u8, len * oob.size);
    match oob.allgather(send, recv) {
        Ok(()) => 0,
        Err(_) => crate::bindings::ucc_status_t_UCC_ERR_NO_MESSAGE,
    }
}

unsafe extern "C" fn oob_done(_request: *mut c_void) -> i32 {
    0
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

fn wait(ctx: &UccContext, request: Result<UccCollectiveRequest<'_>, UccStatus>) {
    let request = request.unwrap();
    poll(ctx, || request.test());
}

fn refused(request: Result<UccCollectiveRequest<'_>, UccStatus>) -> bool {
    matches!(request, Err(UccStatus::Known(UccError::ErrInvalidParam)))
}

fn run_rank(rank: usize, size: usize, dir: PathBuf) {
    let oob = Oob {
        dir,
        rank,
        size,
        round: Cell::new(0),
    };
    let ctx = UccContext::new(UccLib::init().unwrap()).unwrap();
    let mut params = UccTeamParams::default();
    params.with_team_size(size as u64).with_ep(rank as u64);
    if size > 1 {
        params.with_oob(oob.descriptor());
    }
    let team = UccTeam::with_params(ctx.clone(), params).unwrap();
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

    let mut buf = send.clone();
    wait(&ctx, team.allreduce(&mut buf, int, sum));
    assert_eq!(ints(&buf), [rank_sum, rank_sum + 10 * n]);

    let mut buf = bytes(&[if is_root { 77 } else { 0 }; 3]);
    wait(&ctx, team.bcast(&mut buf, int, root));
    assert_eq!(ints(&buf), [77; 3]);

    let in_rank_order: Vec<i32> = (0..n).flat_map(|r| [r, r + 10]).collect();
    let mut recv = vec![0; send.len() * size];
    wait(&ctx, team.allgather(&send, &mut recv, int));
    assert_eq!(ints(&recv), in_rank_order);

    // Rooted operations: only the root needs a receive buffer.
    let mut recv = vec![0; if is_root { send.len() } else { 0 }];
    wait(&ctx, team.reduce(&send, &mut recv, int, sum, root));
    if is_root {
        assert_eq!(ints(&recv), [rank_sum, rank_sum + 10 * n]);
    }
    let mut recv = vec![0; if is_root { send.len() * size } else { 0 }];
    wait(&ctx, team.gather(&send, &mut recv, int, root));
    if is_root {
        assert_eq!(ints(&recv), in_rank_order);
    }

    // Element `to` of rank `from` is `10 * from + to`.
    let row = bytes(&(0..n).map(|to| 10 * me + to).collect::<Vec<_>>());
    let mut recv = vec![0; row.len()];
    wait(&ctx, team.alltoall(&row, &mut recv, int));
    let column: Vec<i32> = (0..n).map(|from| 10 * from + me).collect();
    assert_eq!(ints(&recv), column);

    let mut recv = vec![0; 4];
    wait(&ctx, team.reduce_scatter(&row, &mut recv, int, sum));
    assert_eq!(ints(&recv), [10 * rank_sum + n * me]);

    // UCC 1.9.0 has no host scatter. If a later UCC does, check its result.
    let source = bytes(&(0..n).map(|r| r + 100).collect::<Vec<_>>());
    let source = if is_root { &source[..] } else { &[] };
    let mut recv = vec![0; 4];
    match team.scatter(source, &mut recv, int, root) {
        Err(UccStatus::Known(UccError::ErrNotSupported)) => {}
        request => {
            wait(&ctx, request);
            assert_eq!(ints(&recv), [me + 100]);
        }
    }

    builder_collectives(&ctx, &team, me, n);

    // Undersized buffers and bad roots are refused before UCC sees them, on
    // this rank as root so that no other rank has to take part.
    let own = rank as u32;
    let short = &mut vec![0; send.len() * size - 1][..];
    assert!(refused(team.gather(&send, short, int, own)));
    assert!(refused(team.allgather(&send, short, int)));
    assert!(refused(team.scatter(short, &mut [0; 8], int, own)));
    assert!(refused(team.reduce_scatter(short, &mut [0; 8], int, sum)));
    let short = &mut [0; 7][..];
    assert!(refused(team.reduce(&send, short, int, sum, own)));
    assert!(refused(team.alltoall(
        &vec![0; 8 * size],
        &mut vec![0; 8 * size - 1],
        int
    )));
    if size > 1 {
        let uneven = vec![0; 4 * (size + 1)];
        assert!(refused(team.alltoall(&uneven, &mut uneven.clone(), int)));
    }
    let outside = size as u32;
    assert!(refused(team.bcast(&mut [0; 4], int, outside)));
    assert!(refused(team.gather(&send, &mut [], int, outside)));

    // The refusals left the team in step across ranks.
    wait(&ctx, team.barrier());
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
    let run = |builder: CollectiveBuilder<'_>| {
        let request = builder.init_and_post(team).unwrap();
        poll(ctx, || request.test());
    };

    let mut buf = bytes(&[me]);
    let max = new(UccCollectiveType::Allreduce).with_reduction_op(UccReductionOp::Max);
    run(max.with_inplace(&mut buf).with_count(1));
    assert_eq!(ints(&buf), [root]);

    let mut buf = bytes(&[if is_root { 55 } else { 0 }]);
    run(new(UccCollectiveType::Broadcast)
        .with_inplace(&mut buf)
        .with_count(1));
    assert_eq!(ints(&buf), [55]);

    let (send, mut recv) = (bytes(&[me]), vec![0; 4 * n as usize]);
    run(new(UccCollectiveType::Allgather)
        .with_src(&send)
        .with_dst(&mut recv)
        .with_count(1)
        .with_dst_count(size));
    assert_eq!(ints(&recv), ranks);

    let own_block: Vec<i32> = ranks
        .iter()
        .map(|r| if *r == me { me } else { 0 })
        .collect();
    let mut buf = bytes(&own_block);
    run(new(UccCollectiveType::Allgather)
        .with_inplace(&mut buf)
        .with_count(size));
    assert_eq!(ints(&buf), ranks);

    let mut recv = on_root(4 * n as usize);
    run(new(UccCollectiveType::Gather)
        .with_src(&send)
        .with_dst(&mut recv)
        .with_count(1)
        .with_dst_count(size));
    if is_root {
        assert_eq!(ints(&recv), ranks);
    }

    let mut recv = on_root(4);
    run(new(UccCollectiveType::Reduce)
        .with_src(&send)
        .with_dst(&mut recv)
        .with_count(1));
    if is_root {
        assert_eq!(ints(&recv), [rank_sum]);
    }

    let mut recv = vec![0; row.len()];
    run(new(UccCollectiveType::Alltoall)
        .with_src(&row)
        .with_dst(&mut recv)
        .with_count(size));
    let column: Vec<i32> = ranks.iter().map(|from| 10 * from + me).collect();
    assert_eq!(ints(&recv), column);

    let mut recv = vec![0; 4];
    run(new(UccCollectiveType::ReduceScatter)
        .with_src(&row)
        .with_dst(&mut recv)
        .with_count(size)
        .with_dst_count(1));
    assert_eq!(ints(&recv), [10 * rank_sum + n * me]);

    // A persistent collective runs again on each post.
    let persistent = crate::bindings::ucc_coll_args_flags_t_UCC_COLL_ARGS_FLAG_PERSISTENT;
    let mut recv = vec![0; 4];
    let request = new(UccCollectiveType::Allreduce)
        .with_src(&send)
        .with_dst(&mut recv)
        .with_count(1)
        .with_flags(persistent as u64)
        .init(team)
        .unwrap();
    for _ in 0..3 {
        request.post().unwrap();
        poll(ctx, || request.test());
    }
    drop(request);
    assert_eq!(ints(&recv), [rank_sum]);

    // `init` applies the checks before UCC runs.
    let refused = new(UccCollectiveType::Allreduce)
        .with_inplace(&mut buf)
        .with_count(size + 1)
        .init(team);
    assert!(matches!(
        refused.err(),
        Some(UccStatus::Known(UccError::ErrInvalidParam))
    ));
}
