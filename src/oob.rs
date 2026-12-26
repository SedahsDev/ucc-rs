//! Turns a Rust exchange function into UCC's out-of-band allgather callbacks.

use crate::bindings::{
    ucc_oob_coll_t, ucc_status_t, ucc_status_t_UCC_ERR_INVALID_PARAM,
    ucc_status_t_UCC_ERR_NO_MESSAGE, ucc_status_t_UCC_INPROGRESS, ucc_status_t_UCC_OK,
};
use crate::status::UccStatus;
use std::ffi::c_void;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll, Waker};

type Exchange = Pin<Box<dyn Future<Output = Result<Vec<u8>, UccStatus>>>>;
type Start = dyn Fn(&[u8]) -> Exchange + Send;

struct State {
    size: usize,
    start: Box<Start>,
}

/// Owns an exchange function. UCC holds a pointer to it, so it must outlive the
/// context or team that was created with its [`descriptor`](Self::descriptor).
pub(crate) struct Oob {
    // Not a `Box`: Rust may assume that nothing else points into a `Box` that
    // moves, but UCC does.
    state: Arc<State>,
}

impl Oob {
    #[allow(clippy::arc_with_non_send_sync)] // Never cloned.
    pub(crate) fn new<F, E>(size: u32, exchange: F) -> Self
    where
        F: Fn(&[u8]) -> E + Send + 'static,
        E: Future<Output = Result<Vec<u8>, UccStatus>> + 'static,
    {
        Self {
            state: Arc::new(State {
                size: size as usize,
                start: Box::new(move |send| Box::pin(exchange(send))),
            }),
        }
    }

    pub(crate) fn descriptor(&self, rank: u32) -> ucc_oob_coll_t {
        ucc_oob_coll_t {
            allgather: Some(allgather),
            req_test: Some(req_test),
            req_free: Some(req_free),
            coll_info: Arc::as_ptr(&self.state) as *mut c_void,
            n_oob_eps: self.state.size as u32,
            oob_ep: rank,
        }
    }
}

struct Request {
    exchange: Exchange,
    status: ucc_status_t,
    recv: *mut u8,
    recv_len: usize,
}

/// # Safety
///
/// `info` must come from [`Oob::descriptor`] and its `Oob` must be alive. `send`
/// must have `len` bytes. `recv` must have room for `len` bytes per process
/// until the request completes.
unsafe extern "C" fn allgather(
    send: *mut c_void,
    recv: *mut c_void,
    len: usize,
    info: *mut c_void,
    request: *mut *mut c_void,
) -> ucc_status_t {
    let state = &*(info as *const State);
    // UCC leaves some of these bytes uninitialized, so they cannot be borrowed
    // as a slice. Volatile reads load whatever is there. The compiler could
    // treat the result of a plain read or `memcpy` as undefined.
    let send = send as *const u8;
    let send: Vec<u8> = (0..len).map(|i| send.add(i).read_volatile()).collect();
    // A failure is reported by `req_test`, never here: if this call fails, UCC
    // 1.9.0 frees the team's rank array but keeps the pointer to it.
    let started = Request {
        exchange: (state.start)(&send),
        status: ucc_status_t_UCC_INPROGRESS,
        recv: recv.cast(),
        recv_len: len * state.size,
    };
    *request = Box::into_raw(Box::new(started)).cast();
    ucc_status_t_UCC_OK
}

/// # Safety
///
/// `request` must come from [`allgather`] and must not have been freed.
unsafe extern "C" fn req_test(request: *mut c_void) -> ucc_status_t {
    let request = &mut *(request as *mut Request);
    if request.status != ucc_status_t_UCC_INPROGRESS {
        return request.status;
    }
    // UCC polls until the exchange completes, so nothing needs waking.
    let mut context = Context::from_waker(Waker::noop());
    request.status = match request.exchange.as_mut().poll(&mut context) {
        Poll::Pending => ucc_status_t_UCC_INPROGRESS,
        Poll::Ready(Ok(all)) if all.len() == request.recv_len => {
            std::ptr::copy_nonoverlapping(all.as_ptr(), request.recv, all.len());
            ucc_status_t_UCC_OK
        }
        Poll::Ready(Ok(_)) => ucc_status_t_UCC_ERR_INVALID_PARAM,
        // UCC would take a status that is not an error for success or progress.
        Poll::Ready(Err(status)) => match status.to_raw() {
            error if error < 0 => error,
            _ => ucc_status_t_UCC_ERR_NO_MESSAGE,
        },
    };
    request.status
}

/// # Safety
///
/// `request` must come from [`allgather`] and must not have been freed.
unsafe extern "C" fn req_free(request: *mut c_void) -> ucc_status_t {
    drop(Box::from_raw(request as *mut Request));
    ucc_status_t_UCC_OK
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::status::UccError;
    use std::cell::Cell;
    use std::future::{poll_fn, ready};

    /// Runs one exchange of `[1, 2]` among 2 processes as UCC would. Returns
    /// the status of each test, and the receive buffer.
    fn run<E>(exchange: impl Fn(&[u8]) -> E + Send + 'static) -> (Vec<ucc_status_t>, [u8; 4])
    where
        E: Future<Output = Result<Vec<u8>, UccStatus>> + 'static,
    {
        let oob = Oob::new(2, exchange);
        let raw = oob.descriptor(1);
        assert_eq!((raw.n_oob_eps, raw.oob_ep), (2, 1));
        let mut send = [1u8, 2];
        let mut recv = [9u8; 4];
        let mut request = std::ptr::null_mut();
        let mut statuses = vec![];
        // SAFETY: the buffers have the promised sizes and outlive the request.
        unsafe {
            let (send, recv) = (send.as_mut_ptr().cast(), recv.as_mut_ptr().cast());
            let started = raw.allgather.unwrap()(send, recv, 2, raw.coll_info, &mut request);
            assert_eq!(started, ucc_status_t_UCC_OK);
            // One test more than needed: a completed request keeps its status.
            for _ in 0..4 {
                statuses.push(raw.req_test.unwrap()(request));
            }
            raw.req_free.unwrap()(request);
        }
        (statuses, recv)
    }

    #[test]
    fn a_blocking_exchange_completes_at_once() {
        let result = run(|send| ready(Ok([send, &[3, 4]].concat())));
        assert_eq!(result, (vec![ucc_status_t_UCC_OK; 4], [1, 2, 3, 4]));
    }

    #[test]
    fn a_pending_exchange_is_polled_until_it_completes() {
        let result = run(|send| {
            let all = [send, send].concat();
            let polls = Cell::new(0);
            poll_fn(move |_| {
                polls.set(polls.get() + 1);
                assert!(polls.get() <= 3, "polled after it completed");
                match polls.get() {
                    3 => Poll::Ready(Ok(all.clone())),
                    _ => Poll::Pending,
                }
            })
        });
        let (wait, ok) = (ucc_status_t_UCC_INPROGRESS, ucc_status_t_UCC_OK);
        assert_eq!(result, (vec![wait, wait, ok, ok], [1, 2, 1, 2]));
    }

    #[test]
    fn a_wrong_length_or_an_error_fails_the_exchange() {
        let invalid = ucc_status_t_UCC_ERR_INVALID_PARAM;
        for len in [0, 3, 5] {
            let result = run(move |_| ready(Ok(vec![0; len])));
            assert_eq!(result, (vec![invalid; 4], [9; 4]));
        }
        let no_message = ucc_status_t_UCC_ERR_NO_MESSAGE;
        for (error, expected) in [
            (UccError::ErrInvalidParam, invalid),
            // Not errors, so UCC must not see them.
            (UccError::Ok, no_message),
            (UccError::InProgress, no_message),
        ] {
            let result = run(move |_| ready(Err(UccStatus::Known(error))));
            assert_eq!(result, (vec![expected; 4], [9; 4]));
        }
    }
}
