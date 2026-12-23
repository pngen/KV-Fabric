//! Connection handling shared by the coordinator and the node servers.
//!
//! Every connection has its own thread. The number of connections and the time
//! a peer may stay silent are bounded, so idle or stuck peers cannot keep
//! others from being served.

use std::net::{TcpListener, TcpStream};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use crate::error::{ErrorKind, KvError, KvResult};
use crate::protocol::{encode_error, read_frame, write_frame, Op};

/// Most connections one server holds open at a time.
pub const MAX_CONNECTIONS: usize = 256;

/// A connection without a request for this long is closed.
pub const IDLE_TIMEOUT: Duration = Duration::from_secs(60);

/// Longest wait for a peer that does not take its answer.
const WRITE_TIMEOUT: Duration = Duration::from_secs(15);

/// Pause after a failed accept, which may repeat at once.
const ACCEPT_RETRY_DELAY: Duration = Duration::from_millis(50);

/// One of the `MAX_CONNECTIONS` places.
struct Place<'a>(&'a AtomicUsize);

impl<'a> Place<'a> {
    fn take(used: &'a AtomicUsize) -> Option<Place<'a>> {
        used.fetch_update(Ordering::SeqCst, Ordering::SeqCst, |n| (n < MAX_CONNECTIONS).then_some(n + 1)).ok().map(|_| Place(used))
    }
}

impl Drop for Place<'_> {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::SeqCst);
    }
}

/// Accept connections and give each one to `handle` on a thread of its own.
/// Runs until the process ends; no problem of a single connection ends it.
pub fn serve_connections(listener: &TcpListener, handle: impl Fn(TcpStream) + Sync) -> KvResult<()> {
    let used = AtomicUsize::new(0);
    let handle = &handle;
    std::thread::scope(|scope| loop {
        let mut stream = match listener.accept() {
            Ok((stream, _)) => stream,
            Err(_) => {
                std::thread::sleep(ACCEPT_RETRY_DELAY);
                continue;
            }
        };
        let Some(place) = Place::take(&used) else {
            let _ = stream.set_write_timeout(Some(ACCEPT_RETRY_DELAY));
            let _ = write_frame(&mut stream, 0, Op::ErrCode, &encode_error(&KvError::busy("too many connections")));
            continue;
        };
        // Without a new thread the connection is closed and its place is free
        // again: both belong to the closure.
        let _ = std::thread::Builder::new().name("kvfabric-connection".into()).spawn_scoped(scope, move || {
            let _place = place;
            handle(stream);
        });
    })
}

/// Answer the requests of one connection until the peer closes it, stays
/// silent for too long or sends something that is not a frame.
pub fn serve_connection(mut stream: TcpStream, answer: impl Fn(Op, &[u8]) -> KvResult<Vec<u8>>) -> KvResult<()> {
    let _ = stream.set_nodelay(true);
    stream.set_read_timeout(Some(IDLE_TIMEOUT))?;
    stream.set_write_timeout(Some(WRITE_TIMEOUT))?;
    loop {
        let frame = match read_frame(&mut stream) {
            Ok(f) => f,
            Err(e) => {
                if e.kind() == ErrorKind::Protocol {
                    // Where the next frame starts is unknown, so the
                    // connection ends here.
                    let _ = write_frame(&mut stream, 0, Op::ErrCode, &encode_error(&e));
                }
                return Ok(());
            }
        };
        let refused = match answer(frame.op, &frame.payload) {
            // A reply that cannot be framed is reported, never dropped: the
            // peer would otherwise wait for an answer that never comes.
            Ok(reply) => match write_frame(&mut stream, frame.request_id, Op::Reply, &reply) {
                Err(e) if e.kind() == ErrorKind::Protocol => Some(e),
                other => {
                    other?;
                    None
                }
            },
            Err(e) => Some(e),
        };
        if let Some(e) = refused {
            write_frame(&mut stream, frame.request_id, Op::ErrCode, &encode_error(&e))?;
        }
    }
}
