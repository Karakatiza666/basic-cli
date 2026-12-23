//! `Wait.first!`: wait until one of several sources is ready.
//!
//! One future on the Roc thread polls every source. The network runtime wakes
//! it for requests, sockets and time (see `runtime`).
//!
//! # Adding a kind of source
//!
//! Add its tag to `Host.WaitFor` and an arm to `poll_source` that polls the
//! resource with the given `Context`. If it also becomes ready at some moment
//! without a wake of its own, add that moment to `due`.
use crate::http::{Exchange, StreamingBody};
use crate::resources::{resource_mut, resource_ref};
use crate::roc_host;
use crate::roc_platform_abi::*;
use crate::socket::Goal;
use core::mem::ManuallyDrop;
use std::future::{poll_fn, Future};
use std::hash::BuildHasher;
use std::pin::pin;
use std::task::{Context, Poll};
use std::time::{Duration, Instant};

type Source = AlwaysOrAtOrChildReadOrHttpBodyOrHttpPendingOrTaskDoneOrTcpAcceptOrTcpReadOrUnixAcceptOrUnixRead;
type SourceTag = AlwaysOrAtOrChildReadOrHttpBodyOrHttpPendingOrTaskDoneOrTcpAcceptOrTcpReadOrUnixAcceptOrUnixReadTag;

/// When a source becomes ready by time alone. `None` is never.
fn due(source: &Source) -> Option<Instant> {
    match source.tag {
        // A time the clock cannot represent never comes.
        SourceTag::At => crate::monotonic_origin()
            .checked_add(Duration::from_nanos(unsafe { *source.payload.at })),
        // The request deadline ends a body also when nothing arrives.
        SourceTag::HttpBody => {
            unsafe { resource_ref::<StreamingBody>(*source.payload.http_body) }.deadline()
        }
        _ => None,
    }
}

/// Whether a source is ready for a reason other than `due`. If not, `cx` is
/// woken when it may be.
fn poll_source(source: &Source, cx: &mut Context<'_>) -> Poll<()> {
    // SAFETY: each arm reads the payload of its tag. The list holds a
    // reference to every handle, and each borrow of a resource ends with its
    // arm, so a list may name one handle twice.
    unsafe {
        match source.tag {
            SourceTag::Always => Poll::Ready(()),
            SourceTag::At => Poll::Pending,
            SourceTag::TaskDone => {
                resource_ref::<crate::task::TaskHandle>(*source.payload.task_done).poll_ended(cx)
            }
            SourceTag::ChildRead => {
                resource_ref::<crate::process_service::Child>(*source.payload.child_read)
                    .poll_readable(cx)
            }
            SourceTag::HttpPending => {
                resource_ref::<Exchange>(*source.payload.http_pending).poll_ready(cx)
            }
            SourceTag::HttpBody => {
                resource_ref::<StreamingBody>(*source.payload.http_body).poll_ready(cx)
            }
            SourceTag::TcpAccept => {
                resource_ref::<crate::listener::Listener>(*source.payload.tcp_accept).poll_ready(cx)
            }
            SourceTag::TcpRead => {
                let read = &source.payload.tcp_read;
                resource_ref::<crate::tcp::Connection>(read._0).poll_ready(goal(&read._1), cx)
            }
            SourceTag::UnixAccept => {
                resource_ref::<crate::unix_socket::Listener>(*source.payload.unix_accept)
                    .poll_ready(cx)
            }
            SourceTag::UnixRead => {
                let read = &source.payload.unix_read;
                resource_ref::<crate::unix_socket::Connection>(read._0)
                    .poll_ready(goal(&read._1), cx)
            }
        }
    }
}

fn goal(goal: &BytesOrExactlyOrUntil) -> Goal {
    // SAFETY: each arm reads the payload of its tag.
    unsafe {
        match goal.tag {
            BytesOrExactlyOrUntilTag::Bytes => Goal::Bytes,
            BytesOrExactlyOrUntilTag::Exactly => Goal::Exactly(*goal.payload.exactly),
            BytesOrExactlyOrUntilTag::Until => Goal::Until {
                delimiter: goal.payload.until.delimiter,
                limit: goal.payload.until.limit,
            },
        }
    }
}

/// Queued requests are sent as others finish, which the app may itself be
/// holding up, with responses it has not read. So if every request of this wait
/// is queued, send the first now, as `response!` does.
fn skip_queue(sources: &[Source]) {
    // SAFETY: as in `poll_source`.
    let request =
        |source: &Source| unsafe { resource_ref::<Exchange>(*source.payload.http_pending) };
    let mut requests = sources
        .iter()
        .filter(|source| source.tag == SourceTag::HttpPending);
    if let Some(first) = requests.clone().next() {
        if requests.all(|source| request(source).is_queued()) {
            request(first).skip_queue();
        }
    }
}

/// Wait until a source is ready, and return the index of one that is. Every
/// source is polled each time, and the choice among the ready ones is random:
/// list order would let a busy source starve those after it.
async fn first(sources: &[Source]) -> usize {
    let next = sources.iter().filter_map(due).min();
    let mut timer = pin!(async {
        match next {
            Some(time) => tokio::time::sleep_until(time.into()).await,
            None => std::future::pending().await,
        }
    });
    // Without `unconstrained`, tokio reports every source after the 128th
    // ready one as not ready, to make a busy task yield.
    tokio::task::unconstrained(poll_fn(move |cx| loop {
        let now = Instant::now();
        let ready: Vec<usize> = (0..sources.len())
            .filter(|&index| {
                due(&sources[index]).is_some_and(|time| time <= now)
                    || poll_source(&sources[index], cx).is_ready()
            })
            .collect();
        if !ready.is_empty() {
            return Poll::Ready(ready[random_index(ready.len())]);
        }
        skip_queue(sources);
        // Once it fires, the next turn finds the source that is due.
        std::task::ready!(timer.as_mut().poll(cx));
    }))
    .await
}

fn random_index(count: usize) -> usize {
    // Every `RandomState` has other keys, so this needs no state of our own.
    let random = std::hash::RandomState::new().hash_one(());
    (random % count as u64) as usize
}

fn wait_any(sources: &[Source]) -> Result<usize, InterruptedOrNoSources> {
    if crate::signals::is_pending() {
        return Err(InterruptedOrNoSources::Interrupted);
    }
    if sources.is_empty() {
        return Err(InterruptedOrNoSources::NoSources);
    }
    crate::runtime::handle().block_on(async {
        tokio::select! {
            biased;
            _ = crate::signals::cancelled() => Err(InterruptedOrNoSources::Interrupted),
            index = first(sources) => Ok(index),
        }
    })
}

#[no_mangle]
pub extern "C" fn hosted_wait_any(sources: RocList<Source>) -> HostWaitAnyResult {
    let result = wait_any(sources.as_slice());
    // Only now, outside `block_on`: the list may hold the last references.
    unsafe {
        decref_list_of_always_or_at_or_child_read_or_http_body_or_http_pending_or_task_done_or_tcp_accept_or_tcp_read_or_unix_accept_or_unix_read(
            sources,
            roc_host(),
        )
    };
    match result {
        Ok(index) => HostWaitAnyResult {
            payload: HostWaitAnyResultPayload {
                ok: ManuallyDrop::new(index as u64),
            },
            tag: HostWaitAnyResultTag::Ok,
        },
        Err(error) => HostWaitAnyResult {
            payload: HostWaitAnyResultPayload {
                err: ManuallyDrop::new(error),
            },
            tag: HostWaitAnyResultTag::Err,
        },
    }
}

#[cfg(test)]
pub(crate) mod testing {
    use super::*;

    type Payload =
        AlwaysOrAtOrChildReadOrHttpBodyOrHttpPendingOrTaskDoneOrTcpAcceptOrTcpReadOrUnixAcceptOrUnixReadPayload;

    /// The index of the source that ends a wait for these requests, or then
    /// these bodies, or then `after`.
    pub(crate) fn first_of(requests: &[*mut u64], bodies: &[*mut u64], after: Duration) -> usize {
        let mut sources = Vec::new();
        for &request in requests {
            sources.push(Source {
                payload: Payload {
                    http_pending: ManuallyDrop::new(request),
                },
                tag: SourceTag::HttpPending,
            });
        }
        for &body in bodies {
            sources.push(Source {
                payload: Payload {
                    http_body: ManuallyDrop::new(body),
                },
                tag: SourceTag::HttpBody,
            });
        }
        let time = crate::monotonic_origin().elapsed() + after;
        sources.push(Source {
            payload: Payload {
                at: ManuallyDrop::new(time.as_nanos() as u64),
            },
            tag: SourceTag::At,
        });
        wait_any(&sources).unwrap()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::listener::testing::listen_on_loopback;
    use crate::registration::with_each_kind;
    use crate::resources::{box_resource, make_host, release};
    use crate::tcp::Connection;
    use std::io::Write;
    use std::net::{TcpListener, TcpStream};

    type Payload =
        AlwaysOrAtOrChildReadOrHttpBodyOrHttpPendingOrTaskDoneOrTcpAcceptOrTcpReadOrUnixAcceptOrUnixReadPayload;
    type TcpReadPayload =
        AlwaysOrAtOrChildReadOrHttpBodyOrHttpPendingOrTaskDoneOrTcpAcceptOrTcpReadOrUnixAcceptOrUnixReadTcpReadPayload;

    const ALWAYS: Source = Source {
        payload: Payload { always: [] },
        tag: SourceTag::Always,
    };

    fn at(nanos: u64) -> Source {
        Source {
            payload: Payload {
                at: ManuallyDrop::new(nanos),
            },
            tag: SourceTag::At,
        }
    }

    /// `Wait.after!`
    fn after(millis: u64) -> Source {
        let time = crate::monotonic_origin().elapsed() + Duration::from_millis(millis);
        at(time.as_nanos() as u64)
    }

    fn accept(listener: *mut u64) -> Source {
        Source {
            payload: Payload {
                tcp_accept: ManuallyDrop::new(listener),
            },
            tag: SourceTag::TcpAccept,
        }
    }

    fn read(connection: *mut u64, goal: BytesOrExactlyOrUntil) -> Source {
        Source {
            payload: Payload {
                tcp_read: ManuallyDrop::new(TcpReadPayload {
                    _0: connection,
                    _1: goal,
                }),
            },
            tag: SourceTag::TcpRead,
        }
    }

    const BYTES: BytesOrExactlyOrUntil = BytesOrExactlyOrUntil {
        payload: BytesOrExactlyOrUntilPayload { bytes: [] },
        tag: BytesOrExactlyOrUntilTag::Bytes,
    };

    fn exactly(count: u64) -> BytesOrExactlyOrUntil {
        BytesOrExactlyOrUntil {
            payload: BytesOrExactlyOrUntilPayload {
                exactly: ManuallyDrop::new(count),
            },
            tag: BytesOrExactlyOrUntilTag::Exactly,
        }
    }

    /// A handle to one end of a connection, and the other end.
    fn pair(host: &RocHost) -> (*mut u64, TcpStream) {
        let listener = TcpListener::bind(("127.0.0.1", 0)).unwrap();
        let client = TcpStream::connect(listener.local_addr().unwrap()).unwrap();
        let (peer, _) = listener.accept().unwrap();
        let connection = Connection::new(client).unwrap();
        (box_resource(connection, host).unwrap(), peer)
    }

    #[test]
    fn a_pending_signal_comes_before_everything_else() {
        struct Reset;
        impl Drop for Reset {
            fn drop(&mut self) {
                crate::signals::set_test_pending(false);
            }
        }
        assert_eq!(wait_any(&[]), Err(InterruptedOrNoSources::NoSources));
        let _reset = Reset;
        crate::signals::set_test_pending(true);
        for sources in [&[ALWAYS] as &[_], &[]] {
            assert_eq!(wait_any(sources), Err(InterruptedOrNoSources::Interrupted));
        }
    }

    #[test]
    fn times_are_ready_from_their_moment_on() {
        let elapsed = |sources: &[Source], expected| {
            let started = Instant::now();
            assert_eq!(wait_any(sources), Ok(expected));
            started.elapsed()
        };
        // In the past, and `Wait.after!(Duration.zero)`.
        elapsed(&[at(0)], 0);
        elapsed(&[after(0)], 0);
        // The earliest wins, not the first in the list. The longest time Roc
        // can name neither fires nor fails.
        let took = elapsed(&[at(u64::MAX), after(10_000), after(30)], 2);
        assert!(took >= Duration::from_millis(29), "{took:?}");
        assert!(took < Duration::from_secs(5), "{took:?}");
        // One time shared by several waits is not extended by them.
        let started = Instant::now();
        let shared = after(40);
        while wait_any(&[shared, after(5)]) != Ok(0) {}
        assert!(started.elapsed() >= Duration::from_millis(40));
        assert!(started.elapsed() < Duration::from_secs(5));
    }

    #[test]
    fn every_ready_source_is_chosen_and_no_other() {
        let mut chosen = [0; 4];
        for _ in 0..400 {
            chosen[wait_any(&[ALWAYS, after(60_000), ALWAYS, at(0)]).unwrap()] += 1;
        }
        assert_eq!(chosen[1], 0);
        assert!([0, 2, 3].iter().all(|&i| chosen[i] > 0), "{chosen:?}");
    }

    #[test]
    fn a_source_that_is_always_ready_does_not_starve_the_others() {
        with_each_kind(|| {
            let host = make_host();
            let (busy, mut busy_peer) = pair(&host);
            busy_peer.write_all(b"never read").unwrap();
            let (quiet, mut quiet_peer) = pair(&host);
            let writer = std::thread::spawn(move || {
                std::thread::sleep(Duration::from_millis(30));
                quiet_peer.write_all(b"x").unwrap();
                quiet_peer
            });
            let sources = [read(busy, BYTES), read(quiet, BYTES), after(60)];
            let started = Instant::now();
            let mut chosen = [0; 3];
            while chosen.contains(&0) {
                chosen[wait_any(&sources).unwrap()] += 1;
                assert!(started.elapsed() < Duration::from_secs(10), "{chosen:?}");
            }
            drop(writer.join().unwrap());
            release(busy, &host);
            release(quiet, &host);
        });
    }

    #[test]
    fn a_list_may_name_one_handle_more_than_once() {
        with_each_kind(|| {
            let host = make_host();
            let (connection, mut peer) = pair(&host);
            let four = read(connection, exactly(4));
            let any = read(connection, BYTES);
            assert_eq!(wait_any(&[four, any, four, after(20)]), Ok(3));
            peer.write_all(b"abc").unwrap();
            for _ in 0..20 {
                assert_eq!(wait_any(&[four, any, four]), Ok(1));
            }
            peer.write_all(b"d").unwrap();
            assert!(wait_any(&[four, four]).is_ok());
            release(connection, &host);
        });
    }

    #[test]
    fn more_ready_sources_than_the_task_budget_are_all_seen() {
        with_each_kind(|| {
            let host = make_host();
            let (listener, address) = listen_on_loopback();
            let listener = box_resource(listener, &host).unwrap();
            // Register it, so that each poll of it asks tokio, which stops
            // answering a task after 128 times.
            assert_eq!(wait_any(&[accept(listener), after(20)]), Ok(1));
            let _client = TcpStream::connect(address).unwrap();
            let sources = [accept(listener); 500];
            let last = (0..50).map(|_| wait_any(&sources).unwrap()).max();
            assert!(last > Some(128), "{last:?}");
            release(listener, &host);
        });
    }

    #[test]
    fn a_closed_listener_is_ready() {
        with_each_kind(|| {
            let host = make_host();
            let (listener, address) = listen_on_loopback();
            let listener = box_resource(listener, &host).unwrap();
            assert_eq!(wait_any(&[accept(listener), after(20)]), Ok(1));
            unsafe { resource_ref::<crate::listener::Listener>(listener) }.close();
            assert_eq!(wait_any(&[accept(listener), after(10_000)]), Ok(0));
            // The registration does not keep the port.
            assert!(crate::listener::testing::becomes_free(address));
            release(listener, &host);
        });
    }
}
