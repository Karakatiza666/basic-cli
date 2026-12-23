//! HTTP requests, whole (`Http.send!`, `Http.start!`) and streamed (`Http.send_streaming!`,
//! `Http.start_streaming!`).
//!
//! Every request is an [`Exchange`]: a task on the network runtime that queues, sends the request on
//! a pooled connection (`http_pool.rs`), follows redirects (`http_redirect.rs`), applies the
//! timeouts and, for a whole response, reads the body. It proceeds whatever the Roc threads do.
//! Those only start exchanges and wait for their results. They read the body of a streamed
//! response themselves, through [`StreamingBody`]; the connection stops reading when nobody asks
//! for more, so an unread body does not fill memory.
//!
//! Several Roc threads may use one handle. Any number of them can wait for the result of an
//! exchange, and each gets it. Reads of one body take turns. A call holds a reference to its handle
//! while it waits, so a release elsewhere takes nothing away from it.
use core::mem::ManuallyDrop;
use std::future::{poll_fn, Future};
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::task::{ready, Context, Poll, Wake, Waker};
use std::time::{Duration, Instant};

use bytes::{Bytes, BytesMut};
use http_body_util::{BodyExt, Full};
use hyper::body::Body;
use tokio::sync::Notify;
use tokio::task::JoinHandle;

use crate::http_pool::{BoxError, HyperRequest, Pool, ResponseBody, Slot};
use crate::http_url::ParseErr;
use crate::park::{Taken, Turn, Wakers};
use crate::roc_platform_abi::*;
use crate::tls::Trust;
use crate::{http_redirect, resources, roc_host, roc_u8_list_from_slice, runtime};

// Host ABI headers are `(Str, Str)` tuples, rendered as a struct with `_0` (name) and `_1`
// (value) fields.
type HttpHeader = HostHttpStartArg0Headers;

/// The largest chunk handed to Roc.
const MAX_CHUNK_BYTES: usize = 64 * 1024;

// ============================================================================
// Requests

// Numeric method tags must match `to_host_method` in platform/InternalHttp.roc.
fn as_hyper_method(method: u8, method_ext: &str) -> Option<hyper::Method> {
    match method {
        0 => Some(hyper::Method::CONNECT),
        1 => Some(hyper::Method::DELETE),
        2 => hyper::Method::from_bytes(method_ext.as_bytes()).ok(),
        3 => Some(hyper::Method::GET),
        4 => Some(hyper::Method::HEAD),
        5 => Some(hyper::Method::OPTIONS),
        6 => Some(hyper::Method::PATCH),
        7 => Some(hyper::Method::POST),
        8 => Some(hyper::Method::PUT),
        9 => Some(hyper::Method::TRACE),
        _ => None,
    }
}

/// Fields that belong to one connection, or that the host sets itself. So do those `Connection` names.
const HOP_BY_HOP: [&str; 9] = [
    "host",
    "content-length",
    "connection",
    "keep-alive",
    "proxy-connection",
    "te",
    "trailer",
    "transfer-encoding",
    "upgrade",
];

fn build_hyper_request(request: &HostHttpStartArg0) -> Result<HyperRequest, String> {
    let method = as_hyper_method(request.method, request.method_ext.as_str())
        .ok_or_else(|| "invalid HTTP method".to_string())?;
    let mut builder = hyper::Request::builder()
        .method(method)
        .uri(request.uri.as_str());

    let headers = request.headers.as_slice();
    let named_by_connection: Vec<String> = headers
        .iter()
        .filter(|header| header._0.as_str().eq_ignore_ascii_case("connection"))
        .flat_map(|header| header._1.as_str().split(','))
        .map(|name| name.trim().to_ascii_lowercase())
        .collect();
    for header in headers {
        let name = header._0.as_str().to_ascii_lowercase();
        // Defaults are resolved in Roc. None is added here, where it could reappear after a
        // redirect has dropped it.
        if !HOP_BY_HOP.contains(&name.as_str()) && !named_by_connection.contains(&name) {
            builder = builder.header(name, header._1.as_str());
        }
    }

    let body = Full::new(Bytes::from(request.body.as_slice().to_vec()));
    builder.body(body).map_err(|err| err.to_string())
}

fn is_https(request: &HyperRequest) -> bool {
    request.uri().scheme() == Some(&hyper::http::uri::Scheme::HTTPS)
}

/// The host a request is sent to, as `Tcp.connect_tls!` would be given it: an IPv6 address
/// without its URI brackets.
fn request_host(request: &HyperRequest) -> String {
    let host = request.uri().host().unwrap_or_default();
    host.strip_prefix('[')
        .and_then(|inner| inner.strip_suffix(']'))
        .unwrap_or(host)
        .to_string()
}

// ============================================================================
// Failures

/// A transport failure, as `Http.TransportErr` names it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum Failure {
    Interrupted,
    Timeout,
    /// The server was not reached, or the connection failed. An `io::Error` in parts, which can be
    /// copied: every call for one result returns the same failure.
    Network {
        kind: std::io::ErrorKind,
        message: String,
    },
    BadBody,
    Other(String),
    RedirectLimitExceeded(u64),
    InvalidRedirectUrl(ParseErr),
    AmbiguousRedirectLocation,
    InsecureRedirect,
    /// A failed TLS handshake with `host`, the hop that was being sent.
    Tls {
        host: String,
        reason: crate::tls::Reason,
        detail: String,
    },
    /// Unusable roots, found before anything was sent to the hop that needs them.
    BadPem(String),
}

impl Failure {
    fn to_roc(&self, roc_host: &RocHost) -> HttpErr {
        type Payload = HttpErrPayload;
        type Tag = HttpErrTag;
        let (tag, payload) = match self {
            Failure::Interrupted => (Tag::Interrupted, Payload { interrupted: [] }),
            Failure::Timeout => (Tag::Timeout, Payload { timeout: [] }),
            Failure::Network { kind, message } => (
                Tag::NetworkError,
                Payload {
                    network_error: ManuallyDrop::new(crate::tcp::tcp_io_err(
                        std::io::Error::new(*kind, message.as_str()),
                        roc_host,
                    )),
                },
            ),
            Failure::BadBody => (Tag::BadBody, Payload { bad_body: [] }),
            Failure::Other(message) => (
                Tag::Other,
                Payload {
                    other: ManuallyDrop::new(roc_u8_list_from_slice(message.as_bytes(), roc_host)),
                },
            ),
            Failure::RedirectLimitExceeded(max) => (
                Tag::RedirectLimitExceeded,
                Payload {
                    redirect_limit_exceeded: ManuallyDrop::new(*max),
                },
            ),
            Failure::InvalidRedirectUrl(error) => (
                Tag::InvalidRedirectUrl,
                Payload {
                    invalid_redirect_url: ManuallyDrop::new(error.to_roc(roc_host)),
                },
            ),
            Failure::AmbiguousRedirectLocation => (
                Tag::AmbiguousRedirectLocation,
                Payload {
                    ambiguous_redirect_location: [],
                },
            ),
            Failure::InsecureRedirect => (
                Tag::InsecureRedirect,
                Payload {
                    insecure_redirect: [],
                },
            ),
            Failure::Tls {
                host,
                reason,
                detail,
            } => (
                Tag::TlsErr,
                Payload {
                    tls_err: ManuallyDrop::new(crate::tls::tls_err_to_roc(
                        host, *reason, detail, roc_host,
                    )),
                },
            ),
            Failure::BadPem(message) => (
                Tag::BadPem,
                Payload {
                    bad_pem: ManuallyDrop::new(RocStr::from_str(message, roc_host)),
                },
            ),
        };
        HttpErr { payload, tag }
    }

    /// A TLS failure on the way to `host`.
    fn tls(host: &str, failure: crate::tls::TlsFailure) -> Self {
        match failure {
            crate::tls::TlsFailure::Handshake { reason, detail } => Failure::Tls {
                host: host.to_string(),
                reason,
                detail,
            },
            crate::tls::TlsFailure::BadPem(message) => Failure::BadPem(message),
        }
    }

    /// A request to `host` that got no response.
    fn unanswered(host: &str, error: &BoxError) -> Self {
        use crate::tls::{causes, rustls_error_in, TlsFailure};
        if let Some(tls) = rustls_error_in(error.as_ref()) {
            return Failure::tls(host, TlsFailure::from_rustls(tls));
        }
        // The innermost error is the one the system gave.
        let io_error = causes(error.as_ref())
            .filter_map(|cause| cause.downcast_ref::<std::io::Error>())
            .last();
        match io_error {
            // How tokio-rustls says that the server closed the connection.
            Some(io_error) if io_error.to_string() == "tls handshake eof" => Failure::tls(
                host,
                TlsFailure::other("the server closed the connection during the TLS handshake"),
            ),
            Some(io_error) => Failure::Network {
                kind: io_error.kind(),
                message: io_error.to_string(),
            },
            // The server closed the connection in place of an answer. Whether the system calls that a
            // reset depends on what was still on its way.
            None if causes(error.as_ref())
                .filter_map(|cause| cause.downcast_ref::<hyper::Error>())
                .any(hyper::Error::is_incomplete_message) =>
            {
                Failure::Network {
                    kind: std::io::ErrorKind::ConnectionReset,
                    message: describe(error.as_ref()),
                }
            }
            None => Failure::Other(describe(error.as_ref())),
        }
    }
}

/// An error and its causes, leaving out a cause that the text before it already names.
fn describe(error: &(dyn std::error::Error + 'static)) -> String {
    let mut text = error.to_string();
    let mut cause = error.source();
    while let Some(error) = cause {
        let message = error.to_string();
        if !text.contains(&message) {
            text = format!("{text}: {message}");
        }
        cause = error.source();
    }
    text
}

// ============================================================================
// Exchanges

struct Options {
    /// Read the whole body before the exchange is finished.
    collect: bool,
    /// The longest wait for the head of each hop, and for each part of a streamed body.
    idle_timeout: Option<Duration>,
    /// The `Request` timeout, which covers everything after the queue.
    timeout: Option<Duration>,
    max_redirects: u64,
    /// Wait for a slot. Otherwise the app is about to block on the exchange.
    queue: bool,
}

/// Wakes every task that waits for one thing of the network runtime, which itself remembers only
/// the last one that asked.
#[derive(Default)]
struct Everyone(Wakers);

impl Wake for Everyone {
    fn wake(self: Arc<Self>) {
        self.0.wake();
    }
}

/// The TLS configuration for a request. If it could not be made, that is the failure of the first
/// hop that needs it.
type Config = Result<Arc<rustls::ClientConfig>, Failure>;

/// The resource behind a `Resource.HttpPending` handle. Dropping it cancels the request.
pub struct Exchange {
    /// Locked for moments only, never while a call waits.
    state: Mutex<State>,
    ended: Arc<Everyone>,
    place: Arc<Place>,
}

enum State {
    Running(JoinHandle<Result<Arrived, Failure>>),
    /// The whole response. Every result hands Roc its own reader of `body`.
    Whole {
        head: Head,
        body: Bytes,
    },
    /// A streamed response. Every result hands Roc the same body.
    Streamed {
        head: Head,
        body: StreamingBody,
    },
    Failed(Failure),
}

/// What an exchange's task ends with.
enum Arrived {
    Whole(Head, Bytes),
    Streamed(Head, StreamingBody),
}

/// An exchange's place in the queue, shared by its task and the Roc threads.
#[derive(Default)]
struct Place {
    queued: AtomicBool,
    skip: Notify,
}

/// The status line and headers of a response.
struct Head {
    status: u16,
    headers: Vec<(String, String)>,
    content_length: Option<u64>,
}

impl Exchange {
    fn start(pool: &'static Pool, request: HyperRequest, config: Config, options: Options) -> Self {
        let place = Arc::new(Place {
            queued: AtomicBool::new(options.queue),
            skip: Notify::new(),
        });
        let task = run(pool, request, config, options, place.clone());
        Self {
            state: Mutex::new(State::Running(runtime::handle().spawn(task))),
            ended: Arc::default(),
            place,
        }
    }

    /// An exchange that failed before anything could be sent.
    fn failed(failure: Failure) -> Self {
        Self {
            state: Mutex::new(State::Failed(failure)),
            ended: Arc::default(),
            place: Arc::default(),
        }
    }

    fn state(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Ready once `result` would not wait. Never consumes the outcome.
    pub(crate) fn poll_ready(&self, cx: &mut Context<'_>) -> Poll<()> {
        self.ended.0.poll(cx, || {
            let mut state = self.state();
            if let State::Running(task) = &mut *state {
                let waker = Waker::from(self.ended.clone());
                let ended = ready!(Pin::new(task).poll(&mut Context::from_waker(&waker)));
                // The task is aborted only by `drop`, so a failure to join it is a panic.
                *state = match ended.unwrap_or_else(|e| Err(Failure::Other(e.to_string()))) {
                    Ok(Arrived::Whole(head, body)) => State::Whole { head, body },
                    Ok(Arrived::Streamed(head, body)) => State::Streamed { head, body },
                    Err(failure) => State::Failed(failure),
                };
            }
            Poll::Ready(())
        })
    }

    /// Whether the request still waits for a slot, so nothing of it has been sent.
    pub(crate) fn is_queued(&self) -> bool {
        self.place.queued.load(Ordering::Acquire)
    }

    /// Send the request now, whatever is ahead of it: the app is waiting for it.
    pub(crate) fn skip_queue(&self) {
        // Kept for the task if it does not wait yet, and without effect once it has a slot.
        self.place.skip.notify_one();
    }

    /// Wait for the outcome. `Interrupted` leaves the exchange as it is.
    fn wait(&self) -> Result<(), Failure> {
        self.skip_queue();
        runtime::handle().block_on(await_io(None, poll_fn(|cx| self.poll_ready(cx))))?;
        // An event that came while the ready outcome was being polled still wins over it.
        if crate::signals::is_pending() {
            return Err(Failure::Interrupted);
        }
        Ok(())
    }

    /// Wait for the response, and make a handle Roc reads its body through.
    fn result(&self, roc_host: &RocHost) -> Result<HostHttpPendingResultOk, Failure> {
        self.wait()?;
        let state = self.state();
        let (head, body) = match &*state {
            State::Running(_) => unreachable!("the wait ended without an outcome"),
            State::Failed(failure) => return Err(failure.clone()),
            State::Whole { head, body } => (head, StreamingBody::whole(body.clone())),
            State::Streamed { head, body } => (head, body.clone()),
        };
        let handle = resources::box_resource(body, roc_host)
            .map_err(|error| Failure::Other(error.to_string()))?;
        Ok(head.to_roc(handle, roc_host))
    }
}

impl Drop for Exchange {
    fn drop(&mut self) {
        if let State::Running(task) = &*self.state() {
            task.abort();
        }
    }
}

impl Place {
    /// Wait for a slot, or go without one when told to skip the queue.
    async fn take(&self, pool: &Pool) -> Option<Slot> {
        let slot = tokio::select! {
            biased;
            slot = pool.slot() => Some(slot),
            _ = self.skip.notified() => None,
        };
        self.queued.store(false, Ordering::Release);
        slot
    }
}

impl Head {
    fn new(status: hyper::StatusCode, headers: &hyper::HeaderMap) -> Self {
        Self {
            status: status.as_u16(),
            headers: header_pairs(headers),
            content_length: declared_content_length(headers),
        }
    }

    fn to_roc(&self, body: *mut u64, roc_host: &RocHost) -> HostHttpPendingResultOk {
        let content_length = match self.content_length {
            Some(length) => KnownOrUnknown {
                payload: KnownOrUnknownPayload {
                    known: ManuallyDrop::new(length),
                },
                tag: KnownOrUnknownTag::Known,
            },
            None => KnownOrUnknown {
                payload: KnownOrUnknownPayload { unknown: [] },
                tag: KnownOrUnknownTag::Unknown,
            },
        };
        HostHttpPendingResultOk {
            content_length,
            body,
            headers: build_roc_headers(&self.headers, roc_host),
            status: self.status,
        }
    }
}

fn header_pairs(headers: &hyper::HeaderMap) -> Vec<(String, String)> {
    headers
        .iter()
        .map(|(name, value)| {
            (
                name.as_str().to_string(),
                std::str::from_utf8(value.as_bytes())
                    .unwrap_or_default()
                    .to_string(),
            )
        })
        .collect()
}

fn build_roc_headers(pairs: &[(String, String)], roc_host: &RocHost) -> RocList<HttpHeader> {
    let list = unsafe { RocList::<HttpHeader>::allocate(pairs.len(), roc_host) };
    for (index, (name, value)) in pairs.iter().enumerate() {
        let header = HttpHeader {
            _0: RocStr::from_str(name, roc_host),
            _1: RocStr::from_str(value, roc_host),
        };
        unsafe {
            list.elements.add(index).write(header);
        }
    }
    list
}

/// The task of an exchange.
async fn run(
    pool: &'static Pool,
    request: HyperRequest,
    config: Config,
    options: Options,
    place: Arc<Place>,
) -> Result<Arrived, Failure> {
    let slot = if options.queue {
        place.take(pool).await
    } else {
        None
    };
    // The queue is ours, so it must not use up the request's time.
    let deadline = options
        .timeout
        .and_then(|timeout| Instant::now().checked_add(timeout));
    let response = send(pool, request, config, &options, deadline, slot).await?;
    let (parts, body) = response.into_parts();
    let head = Head::new(parts.status, &parts.headers);
    if !options.collect {
        let body = StreamingBody::open(body, options.idle_timeout, deadline);
        return Ok(Arrived::Streamed(head, body));
    }
    match within(deadline, body.collect()).await? {
        Ok(collected) => Ok(Arrived::Whole(head, collected.to_bytes())),
        Err(_) => Err(Failure::BadBody),
    }
}

/// Send `request` and follow redirects until the head of the final response is there.
async fn send(
    pool: &'static Pool,
    mut request: HyperRequest,
    config: Config,
    options: &Options,
    deadline: Option<Instant>,
    slot: Option<Slot>,
) -> Result<hyper::Response<ResponseBody>, Failure> {
    let mut followed = 0;
    loop {
        let now = Instant::now();
        let budget = wait_budget(options.idle_timeout, deadline, now)
            .ok()
            .filter(|budget| *budget != Some(Duration::ZERO))
            .ok_or(Failure::Timeout)?;
        let until = budget.and_then(|budget| now.checked_add(budget));
        let host = request_host(&request);
        // Kept only while there are redirects to follow.
        let next = (followed < options.max_redirects).then(|| request.clone());
        let config = match &config {
            Ok(config) => config.clone(),
            Err(failure) if is_https(&request) => return Err(failure.clone()),
            // Without TLS nothing looks at it.
            Err(_) => crate::tls::bundled_config(),
        };
        let sent = pool.send(request, config, slot.clone());
        let (response, released) = within(until, sent)
            .await?
            .map_err(|error| Failure::unanswered(&host, &error))?;
        if options.max_redirects == 0 {
            return Ok(response);
        }
        let status = response.status();
        let Some(location) = http_redirect::location(status, response.headers())? else {
            return Ok(response);
        };
        let Some(mut next) = next else {
            return Err(Failure::RedirectLimitExceeded(options.max_redirects));
        };
        http_redirect::follow(&mut next, status, &location)?;
        drop(response);
        // So that the next hop can use the connection. This takes a moment at most.
        let _ = released.await;
        request = next;
        followed += 1;
    }
}

/// Await `operation` until `until`. What has arrived by then wins.
async fn within<T>(
    until: Option<Instant>,
    operation: impl Future<Output = T>,
) -> Result<T, Failure> {
    match until {
        Some(until) => tokio::time::timeout_at(until.into(), operation)
            .await
            .map_err(|_| Failure::Timeout),
        None => Ok(operation.await),
    }
}

/// Wait on a Roc thread. Poll cancellation, then the clock, then readiness:
/// `tokio::time::timeout` polls its inner future first, which would let ready
/// I/O beat an expired timeout.
async fn await_io<T>(
    until: Option<Instant>,
    operation: impl Future<Output = T>,
) -> Result<T, Failure> {
    if crate::signals::is_pending() {
        return Err(Failure::Interrupted);
    }
    if until.is_some_and(|until| until <= Instant::now()) {
        return Err(Failure::Timeout);
    }
    tokio::select! {
        biased;
        _ = crate::signals::cancelled() => Err(Failure::Interrupted),
        _ = async {
            match until {
                Some(until) => tokio::time::sleep_until(until.into()).await,
                None => std::future::pending::<()>().await,
            }
        } => Err(Failure::Timeout),
        result = operation => Ok(result),
    }
}

// ============================================================================
// Response bodies

#[derive(Debug, PartialEq, Eq)]
enum ReadToEndErr {
    /// More than the caller's limit of unread bytes has arrived. They are kept.
    LimitExceeded,
    Failed(Failure),
}

enum BodyState {
    /// The connection is open and the body has not ended.
    Open(ResponseBody),
    /// The body has arrived in full. Its last bytes may still be `pending`.
    Ended,
    /// The body failed for good and the connection has been released. Every
    /// later read reports the same failure.
    Failed(Failure),
}

/// The resource behind a `Resource.HttpResponse` handle. Every stream and
/// `read_to_end!` call of one response reads through the same `Reader`, so they
/// share one cursor. Dropping the last copy gives an unread body up, which closes
/// its connection.
#[derive(Clone)]
pub struct StreamingBody(Arc<Shared>);

struct Shared {
    /// A read keeps its turn while it waits, so that `read_to_end` gets
    /// everything up to the end.
    reader: Turn<Reader>,
    limits: Limits,
}

struct Reader {
    state: BodyState,
    /// Bytes that have arrived and not been handed to Roc yet: the tail of a
    /// frame larger than one chunk, or what `read_to_end` had collected when
    /// it stopped at an idle timeout or at its limit.
    pending: Bytes,
    limits: Limits,
    /// Whoever waits for the next part: a read, and any number of `wait_any!`.
    arrived: Arc<Everyone>,
}

#[derive(Clone, Copy)]
struct Limits {
    /// The longest single wait for the next part of the body.
    idle_timeout: Option<Duration>,
    /// The `Request` timeout: when the whole exchange has to be over.
    deadline: Option<Instant>,
}

const _: fn() = || {
    fn shared_by_tasks<T: Send + Sync>() {}
    shared_by_tasks::<Exchange>();
    shared_by_tasks::<StreamingBody>();
};

impl Limits {
    /// When a wait for one part has to end that began at `since`.
    fn until(&self, since: Instant) -> Option<Instant> {
        wait_budget(self.idle_timeout, self.deadline, since)
            .unwrap_or(Some(Duration::ZERO))
            .and_then(|budget| since.checked_add(budget))
    }
}

/// The time allowed for one wait: the idle timeout, cut short by the deadline.
/// `Err` means the deadline has already passed.
fn wait_budget(
    idle_timeout: Option<Duration>,
    deadline: Option<Instant>,
    now: Instant,
) -> Result<Option<Duration>, ()> {
    let remaining = match deadline {
        Some(deadline) if deadline <= now => return Err(()),
        Some(deadline) => Some(deadline - now),
        None => None,
    };
    Ok(match (idle_timeout, remaining) {
        (Some(idle), Some(remaining)) => Some(idle.min(remaining)),
        (idle, remaining) => idle.or(remaining),
    })
}

/// The body length a response declares: its `Content-Length`, unless the body
/// is sent with a transfer encoding, whose length is not known in advance.
fn declared_content_length(headers: &hyper::HeaderMap) -> Option<u64> {
    if headers.contains_key(hyper::header::TRANSFER_ENCODING) {
        return None;
    }
    let mut lengths = headers
        .get_all(hyper::header::CONTENT_LENGTH)
        .iter()
        .map(|value| value.to_str().ok()?.trim().parse::<u64>().ok());
    let first = lengths.next()??;
    lengths.all(|length| length == Some(first)).then_some(first)
}

impl StreamingBody {
    fn open(body: ResponseBody, idle_timeout: Option<Duration>, deadline: Option<Instant>) -> Self {
        let limits = Limits {
            idle_timeout,
            deadline,
        };
        Self::new(BodyState::Open(body), Bytes::new(), limits)
    }

    /// A body that has already arrived in full.
    fn whole(bytes: Bytes) -> Self {
        let limits = Limits {
            idle_timeout: None,
            deadline: None,
        };
        Self::new(BodyState::Ended, bytes, limits)
    }

    fn new(state: BodyState, pending: Bytes, limits: Limits) -> Self {
        let reader = Turn::new(Reader {
            state,
            pending,
            limits,
            arrived: Arc::default(),
        });
        Self(Arc::new(Shared { reader, limits }))
    }

    /// When the request deadline ends the body. Once it has ended otherwise,
    /// it is ready at any time.
    pub(crate) fn deadline(&self) -> Option<Instant> {
        self.0.limits.deadline
    }

    /// Ready once `read_chunk` would not wait. Consumes nothing. The caller
    /// wakes itself at `deadline`. While another task reads, that one gets what
    /// arrives, so this looks again when it is done.
    pub(crate) fn poll_ready(&self, cx: &mut Context<'_>) -> Poll<()> {
        let mut reader = ready!(self.0.reader.poll_take(cx));
        if !reader.pending.is_empty() || reader.is_past_deadline() {
            return Poll::Ready(());
        }
        reader.poll_more(cx)
    }

    /// Wait for the turn to read. That is part of the wait for the next part of
    /// the body, which began at `since`.
    fn take(&self, since: Instant) -> Result<Taken<'_, Reader>, Failure> {
        let taken = self.0.reader.take(self.0.limits.until(since));
        taken.map_err(|error| match error.kind() {
            std::io::ErrorKind::Interrupted => Failure::Interrupted,
            _ => Failure::Timeout,
        })
    }

    /// The next non-empty chunk of at most `MAX_CHUNK_BYTES`, or `None` at the
    /// end of the body.
    fn read_chunk(&self) -> Result<Option<Bytes>, Failure> {
        let mut since = Instant::now();
        let mut reader = self.take(since)?;
        loop {
            reader.check_read()?;
            if !reader.pending.is_empty() {
                let len = reader.pending.len().min(MAX_CHUNK_BYTES);
                return Ok(Some(reader.pending.split_to(len)));
            }
            if matches!(reader.state, BodyState::Ended) {
                return Ok(None);
            }
            reader.wait(since)?;
            since = Instant::now();
        }
    }

    /// Everything that has not been read, once the body has ended.
    ///
    /// Fails as soon as more than `max` unread bytes have arrived. Whatever
    /// had been collected when this stops at the limit or at an idle timeout
    /// stays unread, so a later read continues from the same place.
    fn read_to_end(&self, max: u64) -> Result<Bytes, ReadToEndErr> {
        let mut since = Instant::now();
        let mut reader = self.take(since).map_err(ReadToEndErr::Failed)?;
        loop {
            reader.check_read().map_err(ReadToEndErr::Failed)?;
            if reader.pending.len() as u64 > max {
                return Err(ReadToEndErr::LimitExceeded);
            }
            if matches!(reader.state, BodyState::Ended) {
                return Ok(std::mem::take(&mut reader.pending));
            }
            reader.wait(since).map_err(ReadToEndErr::Failed)?;
            since = Instant::now();
        }
    }
}

impl Reader {
    fn is_past_deadline(&self) -> bool {
        let deadline = self.limits.deadline;
        matches!(self.state, BodyState::Open(_))
            && deadline.is_some_and(|deadline| deadline <= Instant::now())
    }

    /// Take in the next part of the body: bytes are added to `pending`, and
    /// the end or a failure changes `state`.
    fn poll_more(&mut self, cx: &mut Context<'_>) -> Poll<()> {
        let arrived = self.arrived.clone();
        let waker = Waker::from(arrived.clone());
        arrived.0.poll(cx, || {
            while let BodyState::Open(body) = &mut self.state {
                let mut everyone = Context::from_waker(&waker);
                match ready!(Pin::new(body).poll_frame(&mut everyone)) {
                    Some(Ok(frame)) => match frame.into_data() {
                        Ok(data) if !data.is_empty() => {
                            self.append(data);
                            break;
                        }
                        // An empty frame carries nothing, and trailers are not exposed.
                        _ => {}
                    },
                    Some(Err(_)) => {
                        self.fail(Failure::BadBody);
                    }
                    None => self.state = BodyState::Ended,
                }
            }
            Poll::Ready(())
        })
    }

    fn append(&mut self, data: Bytes) {
        self.pending = if self.pending.is_empty() {
            data
        } else {
            let mut bytes = BytesMut::from(std::mem::take(&mut self.pending));
            bytes.extend_from_slice(&data);
            bytes.freeze()
        };
    }

    fn fail(&mut self, failure: Failure) -> Failure {
        self.pending.clear();
        // Dropping an open body gives its connection up.
        self.state = BodyState::Failed(failure.clone());
        failure
    }

    fn check_read(&mut self) -> Result<(), Failure> {
        if crate::signals::is_pending() {
            return Err(Failure::Interrupted);
        }
        if let BodyState::Failed(failure) = &self.state {
            return Err(failure.clone());
        }
        if self.is_past_deadline() {
            return Err(self.fail(Failure::Timeout));
        }
        Ok(())
    }

    /// Wait for the next part of the body, since `since`. After `Interrupted`,
    /// or `Timeout` before the deadline, the body is intact and the wait can be
    /// repeated.
    fn wait(&mut self, since: Instant) -> Result<(), Failure> {
        let until = self.limits.until(since);
        let waited = await_io(until, poll_fn(|cx| self.poll_more(cx)));
        match runtime::handle().block_on(waited) {
            Err(Failure::Timeout) if self.is_past_deadline() => Err(self.fail(Failure::Timeout)),
            waited => waited,
        }
    }
}

// ============================================================================
// Hosted functions

#[no_mangle]
pub extern "C" fn hosted_http_start(
    request: HostHttpStartArg0,
    options: HostHttpStartArg1,
) -> HostHttpStartResult {
    http_start(request, options, roc_host())
}

fn http_start(
    request: HostHttpStartArg0,
    options: HostHttpStartArg1,
    roc_host: &RocHost,
) -> HostHttpStartResult {
    let trust = Trust::from_roc(options.trust, roc_host);
    let options = Options {
        collect: options.body == CollectOrStream::Collect,
        idle_timeout: match options.idle_timeout.tag {
            AfterOrNoTimeoutTag::After => Some(Duration::from_nanos(unsafe {
                *options.idle_timeout.payload.after
            })),
            AfterOrNoTimeoutTag::NoTimeout => None,
        },
        // Zero means the caller did not set one.
        timeout: (request.timeout_ms > 0).then(|| Duration::from_millis(request.timeout_ms)),
        max_redirects: options.max_redirects,
        queue: options.queue,
    };
    // The hyper request copies what it needs, so the Roc values can go.
    let hyper_request = build_hyper_request(&request);
    unsafe { request.decref(roc_host) };

    let started = if !options.queue && crate::signals::is_pending() {
        Err(Failure::Interrupted)
    } else {
        let exchange = hyper_request
            .map_err(Failure::Other)
            .and_then(|request| {
                let config = config_for(&trust, &request, options.max_redirects)?;
                let pool = crate::http_pool::shared();
                Ok(Exchange::start(pool, request, config, options))
            })
            .unwrap_or_else(Exchange::failed);
        resources::box_resource(exchange, roc_host)
            .map_err(|error| Failure::Other(error.to_string()))
    };
    match started {
        Ok(handle) => HostHttpStartResult {
            payload: HostHttpStartResultPayload {
                ok: ManuallyDrop::new(handle),
            },
            tag: HostHttpStartResultTag::Ok,
        },
        Err(failure) => HostHttpStartResult {
            payload: HostHttpStartResultPayload {
                err: ManuallyDrop::new(failure.to_roc(roc_host)),
            },
            tag: HostHttpStartResultTag::Err,
        },
    }
}

/// The configuration for `trust`. A PEM that is no good fails here, also for
/// plain HTTP, so that it does not go unnoticed. The roots of the system are not
/// the app's choice, so they matter, and are read, only where TLS may be used.
fn config_for(trust: &Trust, request: &HyperRequest, redirects: u64) -> Result<Config, Failure> {
    let https = is_https(request);
    if *trust == Trust::System && !https && redirects == 0 {
        return Ok(Ok(crate::tls::bundled_config()));
    }
    let config = crate::tls::client_config(trust)
        .map_err(|failure| Failure::tls(&request_host(request), failure));
    match config {
        Err(failure) if https || *trust != Trust::System => Err(failure),
        config => Ok(config),
    }
}

/// # Safety
///
/// `handle` must be a live handle from `hosted_http_start`.
#[no_mangle]
pub unsafe extern "C" fn hosted_http_pending_result(
    handle: *mut u64,
) -> HostHttpPendingResultResult {
    unsafe { http_pending_result(handle, roc_host()) }
}

/// # Safety
///
/// As `hosted_http_pending_result`.
unsafe fn http_pending_result(handle: *mut u64, roc_host: &RocHost) -> HostHttpPendingResultResult {
    let exchange = unsafe { resources::resource_ref::<Exchange>(handle) };
    let result = match exchange.result(roc_host) {
        Ok(response) => HostHttpPendingResultResult {
            payload: HostHttpPendingResultResultPayload {
                ok: ManuallyDrop::new(response),
            },
            tag: HostHttpPendingResultResultTag::Ok,
        },
        Err(failure) => HostHttpPendingResultResult {
            payload: HostHttpPendingResultResultPayload {
                err: ManuallyDrop::new(failure.to_roc(roc_host)),
            },
            tag: HostHttpPendingResultResultTag::Err,
        },
    };
    // Only now: this may be the last reference.
    resources::release(handle, roc_host);
    result
}

fn read_body_err(error: HostHttpReadBodyErr) -> HostHttpReadBodyResult {
    HostHttpReadBodyResult {
        payload: HostHttpReadBodyResultPayload {
            err: ManuallyDrop::new(error),
        },
        tag: HostHttpReadBodyResultTag::Err,
    }
}

fn read_body_ok(bytes: &[u8], roc_host: &RocHost) -> HostHttpReadBodyResult {
    HostHttpReadBodyResult {
        payload: HostHttpReadBodyResultPayload {
            ok: ManuallyDrop::new(roc_u8_list_from_slice(bytes, roc_host)),
        },
        tag: HostHttpReadBodyResultTag::Ok,
    }
}

fn read_body_failed(failure: &Failure, roc_host: &RocHost) -> HostHttpReadBodyResult {
    read_body_err(HostHttpReadBodyErr {
        payload: HostHttpReadBodyErrPayload {
            http_err: ManuallyDrop::new(failure.to_roc(roc_host)),
        },
        tag: HostHttpReadBodyErrTag::HttpErr,
    })
}

/// # Safety
///
/// `handle` must be a live response handle from `hosted_http_pending_result`.
#[no_mangle]
pub unsafe extern "C" fn hosted_http_read_body(
    handle: *mut u64,
    amount: ChunkOrToEnd,
) -> HostHttpReadBodyResult {
    let roc_host = roc_host();
    let body = unsafe { resources::resource_ref::<StreamingBody>(handle) };
    let result = match amount.tag {
        ChunkOrToEndTag::Chunk => match body.read_chunk() {
            Ok(Some(chunk)) => read_body_ok(&chunk, roc_host),
            Ok(None) => read_body_err(HostHttpReadBodyErr {
                payload: HostHttpReadBodyErrPayload { end_of_body: [] },
                tag: HostHttpReadBodyErrTag::EndOfBody,
            }),
            Err(failure) => read_body_failed(&failure, roc_host),
        },
        ChunkOrToEndTag::ToEnd => match body.read_to_end(unsafe { *amount.payload.to_end }) {
            Ok(rest) => read_body_ok(&rest, roc_host),
            Err(ReadToEndErr::LimitExceeded) => read_body_err(HostHttpReadBodyErr {
                payload: HostHttpReadBodyErrPayload {
                    read_limit_exceeded: [],
                },
                tag: HostHttpReadBodyErrTag::ReadLimitExceeded,
            }),
            Err(ReadToEndErr::Failed(failure)) => read_body_failed(&failure, roc_host),
        },
    };
    // Only now: this may be the last reference.
    resources::release(handle, roc_host);
    result
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::http_pool::testing::{answer, eventually, ok, Server};
    use crate::tls::{
        client_config,
        testing::{server_config, LOCALHOST_PEM},
        Reason, Trust,
    };
    use std::io::{Read, Write};
    use std::net::{TcpListener, TcpStream};
    use std::sync::mpsc;
    use std::thread;

    #[test]
    fn ring_tls_handshake_and_untrusted_certificate_rejection() {
        use rustls::pki_types::{CertificateDer, PrivateKeyDer, ServerName};
        use std::io::{Read, Write};
        use std::sync::Arc;

        let cert = CertificateDer::from(include_bytes!("../tests/tls/localhost-cert.der").to_vec());
        let key =
            PrivateKeyDer::try_from(include_bytes!("../tests/tls/localhost-key.der").to_vec())
                .unwrap();
        let provider = Arc::new(rustls::crypto::ring::default_provider());
        let config = rustls::ServerConfig::builder_with_provider(provider.clone())
            .with_safe_default_protocol_versions()
            .unwrap()
            .with_no_client_auth()
            .with_single_cert(vec![cert.clone()], key)
            .unwrap();
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        listener.set_nonblocking(true).unwrap();
        let address = listener.local_addr().unwrap();
        let server = thread::spawn(move || {
            for accepted in [true, false] {
                let deadline = std::time::Instant::now() + Duration::from_secs(5);
                let socket = loop {
                    match listener.accept() {
                        Ok((socket, _)) => break socket,
                        Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                            assert!(
                                std::time::Instant::now() < deadline,
                                "TLS client did not connect"
                            );
                            thread::sleep(Duration::from_millis(5));
                        }
                        Err(error) => panic!("TLS listener failed: {error}"),
                    }
                };
                socket.set_nonblocking(false).unwrap();
                socket
                    .set_read_timeout(Some(Duration::from_secs(5)))
                    .unwrap();
                socket
                    .set_write_timeout(Some(Duration::from_secs(5)))
                    .unwrap();
                let connection = rustls::ServerConnection::new(Arc::new(config.clone())).unwrap();
                let mut tls = rustls::StreamOwned::new(connection, socket);
                let mut byte = [0];
                if accepted {
                    tls.read_exact(&mut byte).unwrap();
                    assert_eq!(byte, [42]);
                    tls.write_all(&[43]).unwrap();
                    tls.flush().unwrap();
                } else {
                    assert!(
                        tls.read(&mut byte).is_err(),
                        "untrusted certificate was accepted"
                    );
                }
            }
        });
        let mut roots = rustls::RootCertStore::empty();
        roots.add(cert).unwrap();
        let config = rustls::ClientConfig::builder_with_provider(provider)
            .with_safe_default_protocol_versions()
            .unwrap()
            .with_root_certificates(roots)
            .with_no_client_auth();
        let connection = rustls::ClientConnection::new(
            Arc::new(config),
            ServerName::try_from("localhost").unwrap(),
        )
        .unwrap();
        let socket =
            std::net::TcpStream::connect_timeout(&address, Duration::from_secs(5)).unwrap();
        socket
            .set_read_timeout(Some(Duration::from_secs(5)))
            .unwrap();
        socket
            .set_write_timeout(Some(Duration::from_secs(5)))
            .unwrap();
        let mut tls = rustls::StreamOwned::new(connection, socket);
        tls.write_all(&[42]).unwrap();
        tls.flush().unwrap();
        let mut byte = [0];
        tls.read_exact(&mut byte).unwrap();
        assert_eq!(byte, [43]);
        drop(tls);

        // The actual HTTP connector trusts WebPKI roots, so our test certificate
        // must fail even though the same ring implementation completed TLS above.
        let sent = start(
            Pool::leaked(1),
            &format!("https://localhost:{}/", address.port()),
            Options {
                timeout: Some(Duration::from_secs(5)),
                ..STREAM
            },
        );
        assert_eq!(
            failure_of(opened(sent)),
            ("localhost".to_string(), Reason::UnknownIssuer)
        );
        server.join().unwrap();
    }

    const STREAM: Options = Options {
        collect: false,
        idle_timeout: None,
        timeout: None,
        max_redirects: 0,
        queue: false,
    };
    const COLLECT: Options = Options {
        collect: true,
        ..STREAM
    };
    const FIVE_SECONDS: Option<Duration> = Some(Duration::from_secs(5));

    /// The options behind `send!`, `send_streaming!`, `start!` and `start_streaming!`.
    fn entry_points(max_redirects: u64) -> [Options; 4] {
        [(true, false), (false, false), (true, true), (false, true)].map(|(collect, queue)| {
            Options {
                collect,
                queue,
                max_redirects,
                timeout: FIVE_SECONDS,
                idle_timeout: None,
            }
        })
    }

    fn get(uri: &str) -> HyperRequest {
        hyper::Request::get(uri).body(Full::default()).unwrap()
    }

    fn start(pool: &'static Pool, uri: &str, options: Options) -> Exchange {
        Exchange::start(pool, get(uri), Ok(crate::tls::bundled_config()), options)
    }

    /// Wait for the outcome and take it out of the exchange, as `result` hands it to Roc.
    fn opened(exchange: Exchange) -> Result<(Head, StreamingBody), Failure> {
        exchange.wait()?;
        let taken = State::Failed(Failure::Interrupted);
        let state = std::mem::replace(&mut *exchange.state(), taken);
        match state {
            State::Whole { head, body } => Ok((head, StreamingBody::whole(body))),
            State::Streamed { head, body } => Ok((head, body)),
            State::Failed(failure) => Err(failure),
            State::Running(_) => unreachable!(),
        }
    }

    /// The status and body of the outcome.
    fn fetched(exchange: Exchange) -> Result<(u16, Vec<u8>), Failure> {
        let (head, body) = opened(exchange)?;
        match body.read_to_end(u64::MAX) {
            Ok(bytes) => Ok((head.status, bytes.to_vec())),
            Err(ReadToEndErr::Failed(failure)) => Err(failure),
            Err(ReadToEndErr::LimitExceeded) => unreachable!(),
        }
    }

    fn open_stream(
        uri: &str,
        timeout_ms: u64,
        idle_timeout: Option<Duration>,
    ) -> Result<(Head, StreamingBody), Failure> {
        let options = Options {
            timeout: (timeout_ms > 0).then(|| Duration::from_millis(timeout_ms)),
            idle_timeout,
            ..STREAM
        };
        opened(start(Pool::leaked(8), uri, options))
    }

    fn reader(body: &StreamingBody) -> Taken<'_, Reader> {
        body.0.reader.try_take().expect("nobody reads")
    }

    /// Makes a caught signal pending for the calling test until dropped.
    struct PendingSignal;
    impl PendingSignal {
        fn new() -> Self {
            crate::signals::set_test_pending(true);
            Self
        }
    }
    impl Drop for PendingSignal {
        fn drop(&mut self) {
            crate::signals::set_test_pending(false);
        }
    }

    fn poll_once(mut poll: impl FnMut(&mut Context<'_>) -> Poll<()>) -> bool {
        let _runtime = runtime::handle().enter();
        poll(&mut Context::from_waker(std::task::Waker::noop())).is_ready()
    }

    fn roc_request(
        method: u8,
        method_ext: &str,
        uri: &str,
        headers: &[(&str, &str)],
        host: &RocHost,
    ) -> HostHttpStartArg0 {
        let headers: Vec<(String, String)> = headers
            .iter()
            .map(|(name, value)| (name.to_string(), value.to_string()))
            .collect();
        HostHttpStartArg0 {
            timeout_ms: 0,
            body: roc_u8_list_from_slice(b"payload", host),
            headers: build_roc_headers(&headers, host),
            method_ext: RocStr::from_str(method_ext, host),
            uri: RocStr::from_str(uri, host),
            method,
        }
    }

    /// The request built from what Roc passes.
    fn built(
        method: u8,
        method_ext: &str,
        uri: &str,
        headers: &[(&str, &str)],
    ) -> Result<HyperRequest, String> {
        let host = resources::make_host();
        let request = roc_request(method, method_ext, uri, headers, &host);
        let built = build_hyper_request(&request);
        unsafe { request.decref(&host) };
        built
    }

    // ---- Requests -----------------------------------------------------------

    // Serves one connection after consuming the request head, so closing the
    // socket cannot reset it while the client is still writing.
    fn local_server(
        handler: impl FnOnce(TcpStream) + Send + 'static,
    ) -> (String, thread::JoinHandle<()>) {
        let listener = TcpListener::bind(("127.0.0.1", 0)).unwrap();
        let uri = format!(
            "http://127.0.0.1:{}/",
            listener.local_addr().unwrap().port()
        );
        let server = thread::spawn(move || {
            let (mut stream, _) = listener.accept().unwrap();
            let mut head = Vec::new();
            let mut byte = [0u8; 1];
            while !head.ends_with(b"\r\n\r\n") && stream.read(&mut byte).unwrap() == 1 {
                head.push(byte[0]);
            }
            handler(stream);
        });
        (uri, server)
    }

    // Mirrors `to_host_method` in platform/InternalHttp.roc: the two tables can
    // only drift apart silently, since the method crosses the ABI as a bare `U8`.
    #[test]
    fn method_tags_match_the_platform_encoding() {
        let expected = [
            (0, hyper::Method::CONNECT),
            (1, hyper::Method::DELETE),
            (3, hyper::Method::GET),
            (4, hyper::Method::HEAD),
            (5, hyper::Method::OPTIONS),
            (6, hyper::Method::PATCH),
            (7, hyper::Method::POST),
            (8, hyper::Method::PUT),
            (9, hyper::Method::TRACE),
        ];
        for (tag, method) in expected {
            // Only the extension tag reads `method_ext`.
            assert_eq!(as_hyper_method(tag, "IGNORED"), Some(method));
        }
        assert_eq!(
            as_hyper_method(2, "QUERY")
                .as_ref()
                .map(hyper::Method::as_str),
            Some("QUERY")
        );
        assert_eq!(as_hyper_method(2, "not a token"), None);
        assert_eq!(as_hyper_method(2, ""), None);
        assert_eq!(as_hyper_method(10, "GET"), None);
    }

    #[test]
    fn requests_carry_the_headers_roc_resolved_and_no_default() {
        let uri = "http://example.invalid/";
        let request = built(7, "", uri, &[("Accept", "*/*")]).unwrap();
        assert_eq!(request.headers().len(), 1);
        let request = built(7, "", uri, &[("content-TYPE", "application/json")]).unwrap();
        assert_eq!(request.headers()["content-type"], "application/json");
        assert_eq!(built(2, "QUERY", uri, &[]).unwrap().method(), "QUERY");
    }

    #[test]
    fn unbuildable_requests_report_why() {
        let uri = "http://example.invalid/";
        let rejects = |method, method_ext, uri, headers| {
            assert!(!built(method, method_ext, uri, headers)
                .unwrap_err()
                .is_empty());
        };
        rejects(10, "", uri, &[]);
        rejects(2, "not a token", uri, &[]);
        rejects(3, "", "http://exa mple.invalid/", &[]);
        rejects(3, "", uri, &[("bad name", "value")]);
    }

    #[test]
    fn hop_by_hop_headers_are_not_sent() {
        let mut headers = vec![
            ("X-First", "1"),
            ("CONNECTION", "X-Hop , x-other"),
            ("connection", "X-Third"),
            ("x-hop", "private"),
            ("X-Other", "private"),
            ("X-Third", "private"),
            ("X-Last", "2"),
            ("x-first", "3"),
        ];
        // Even one that could not be sent does no harm.
        headers.extend(HOP_BY_HOP.map(|name| (name, "not\na value")));
        let request = built(3, "", "http://example.invalid/", &headers).unwrap();
        let sent: Vec<_> = request
            .headers()
            .iter()
            .map(|(name, value)| (name.as_str(), value.to_str().unwrap()))
            .collect();
        assert_eq!(sent, [("x-first", "1"), ("x-first", "3"), ("x-last", "2")]);
    }

    #[test]
    fn every_entry_point_puts_the_same_request_on_the_wire() {
        let server = Server::http(|_, stream| ok(stream));
        let uri = server.uri("/path?query=1");
        for options in entry_points(1) {
            let request = built(7, "", &uri, &[("X-A", "b")]).unwrap();
            let config = crate::tls::bundled_config();
            let sent = Exchange::start(Pool::leaked(1), request, Ok(config), options);
            assert_eq!(fetched(sent), Ok((200, b"ok".to_vec())));
        }
        for seen in server.seen() {
            assert_eq!(
                (seen.method.as_str(), seen.target.as_str()),
                ("POST", "/path?query=1")
            );
            assert_eq!(seen.body, b"payload");
            let mut headers = seen.headers;
            headers.sort();
            let host = format!("127.0.0.1:{}", server.port);
            let expected = [("content-length", "7"), ("host", &host), ("x-a", "b")];
            assert_eq!(
                headers,
                expected.map(|(n, v)| (n.to_string(), v.to_string()))
            );
        }
        assert_eq!(server.seen().len(), 4);
    }

    #[test]
    fn a_body_that_ends_early_is_bad_and_a_refused_connection_says_so() {
        let (uri, server) = local_server(|mut stream| {
            stream
                .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 10\r\n\r\nhi")
                .unwrap();
        });
        let sent = start(Pool::leaked(1), &uri, COLLECT);
        assert_eq!(fetched(sent), Err(Failure::BadBody));
        server.join().unwrap();

        // Nobody listens there any more.
        for options in entry_points(0) {
            match fetched(start(Pool::leaked(1), &uri, options)) {
                Err(Failure::Network { kind, message }) => {
                    assert_eq!(kind, std::io::ErrorKind::ConnectionRefused);
                    assert!(message.contains("os error"), "{message}");
                }
                other => panic!("expected a connection error, got {other:?}"),
            }
        }
    }

    #[test]
    fn an_error_is_described_with_its_causes_once() {
        #[derive(Debug)]
        struct Outer(&'static str, std::io::Error);
        impl std::fmt::Display for Outer {
            fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str(self.0)
            }
        }
        impl std::error::Error for Outer {
            fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
                Some(&self.1)
            }
        }
        let cause = || std::io::Error::other("the cause");
        assert_eq!(
            describe(&Outer("it failed", cause())),
            "it failed: the cause"
        );
        assert_eq!(
            describe(&Outer("it failed: the cause", cause())),
            "it failed: the cause"
        );
    }

    // ---- Exchanges ------------------------------------------------------------

    /// A server whose `/hold…` answers wait until the returned sender is dropped, and whose others
    /// come at once.
    fn holding_server() -> (Server, mpsc::Sender<()>) {
        let (release, held) = mpsc::channel::<()>();
        let held = std::sync::Mutex::new(held);
        let server = Server::http(move |seen, stream| {
            if seen.target.starts_with("/hold") {
                let _ = held.lock().unwrap().recv();
            }
            ok(stream)
        });
        (server, release)
    }

    #[test]
    fn a_request_finishes_while_nobody_waits() {
        for options in entry_points(1) {
            let server = Server::http(|seen, stream| match seen.target.as_str() {
                "/a" => answer(stream, 302, "Location: /b\r\n", b""),
                _ => ok(stream),
            });
            let exchange = start(Pool::leaked(1), &server.uri("/a"), options);
            // No hosted call in between: a redirect is followed and the response taken in.
            eventually("both hops", || server.seen().len() == 2);
            eventually("the task ends", || match &*exchange.state() {
                State::Running(task) => task.is_finished(),
                _ => panic!("nothing polled it"),
            });
            assert!(poll_once(|cx| exchange.poll_ready(cx)));
            assert_eq!(fetched(exchange), Ok((200, b"ok".to_vec())));
        }
    }

    #[test]
    fn poll_ready_reports_the_outcome_and_consumes_nothing() {
        let (server, release) = holding_server();
        let exchange = start(Pool::leaked(1), &server.uri("/hold"), COLLECT);
        eventually("the request arrives", || server.seen().len() == 1);
        assert!(!poll_once(|cx| exchange.poll_ready(cx)));
        drop(release);
        // The waker of the last poll is what ends this wait.
        runtime::handle().block_on(poll_fn(|cx| exchange.poll_ready(cx)));
        assert!(poll_once(|cx| exchange.poll_ready(cx)));
        assert_eq!(fetched(exchange), Ok((200, b"ok".to_vec())));

        let failed = start(Pool::leaked(1), "http://127.0.0.1:1/", COLLECT);
        runtime::handle().block_on(poll_fn(|cx| failed.poll_ready(cx)));
        assert!(poll_once(|cx| failed.poll_ready(cx)));
        assert!(poll_once(
            |cx| Exchange::failed(Failure::Timeout).poll_ready(cx)
        ));
    }

    #[test]
    fn background_requests_queue_in_order_and_a_request_waited_for_passes_them() {
        let (server, release) = holding_server();
        let pool = Pool::leaked(1);
        let queued = |path: &str| {
            let options = Options {
                queue: true,
                ..COLLECT
            };
            start(pool, &server.uri(path), options)
        };
        let holder = queued("/hold");
        eventually("the first is sent", || server.seen().len() == 1);
        assert!(!holder.is_queued());
        let waiting: Vec<_> = (0..5).map(|n| queued(&format!("/{n}"))).collect();
        let cancelled = queued("/cancelled");

        // What `send!` does.
        assert!(fetched(start(pool, &server.uri("/now"), COLLECT)).is_ok());
        // What `response!` does for one that is queued.
        let urgent = queued("/urgent");
        assert!(urgent.is_queued());
        assert!(fetched(urgent).is_ok());
        // What `wait_any!` does.
        let skipping = queued("/skipping");
        skipping.skip_queue();
        eventually("it is sent", || !skipping.is_queued());
        assert!(fetched(skipping).is_ok());

        assert!(waiting.iter().all(Exchange::is_queued));
        assert!(cancelled.is_queued());
        drop(cancelled);
        drop(release);
        eventually("the queue is empty", || server.seen().len() == 9);
        for exchange in waiting {
            assert!(!exchange.is_queued());
            assert!(fetched(exchange).is_ok());
        }
        assert!(fetched(holder).is_ok());
        let paths: Vec<_> = server
            .seen()
            .iter()
            .map(|seen| seen.target.clone())
            .collect();
        let expected = [
            "/hold",
            "/now",
            "/urgent",
            "/skipping",
            "/0",
            "/1",
            "/2",
            "/3",
            "/4",
        ];
        assert_eq!(paths, expected);
        eventually("every place is free", || pool.free_slots() == 1);
    }

    #[test]
    fn unread_streams_take_places_but_block_nothing_the_app_waits_for() {
        const COUNT: usize = 40;
        let server = Server::http(|seen, stream| {
            // Far more than the sockets' buffers hold.
            let body = vec![seen.target.len() as u8; 8_000_000];
            answer(stream, 200, "", &body)
        });
        let pool = Pool::leaked(4);
        let mut exchanges: Vec<_> = (0..COUNT)
            .map(|_| {
                start(
                    pool,
                    &server.uri("/"),
                    Options {
                        queue: true,
                        ..STREAM
                    },
                )
            })
            .collect();
        eventually("the places are taken", || server.seen().len() == 4);
        thread::sleep(Duration::from_millis(50));
        assert_eq!(server.seen().len(), 4);
        assert_eq!(pool.free_slots(), 0);

        // The last one first; then all are held at once, and each can still be read.
        let last = opened(exchanges.pop().unwrap()).unwrap();
        let mut held: Vec<_> = exchanges.into_iter().map(|e| opened(e).unwrap()).collect();
        held.push(last);
        for (_, body) in &held {
            assert_eq!(body.read_to_end(u64::MAX).unwrap().len(), 8_000_000);
        }
        eventually("every place is free", || pool.free_slots() == 4);
    }

    #[test]
    fn cancelling_closes_the_connection_and_frees_the_place() {
        let (server, _release) = holding_server();
        let pool = Pool::leaked(1);
        let options = || Options {
            queue: true,
            ..COLLECT
        };
        let running = start(pool, &server.uri("/hold"), options());
        eventually("it is sent", || server.seen().len() == 1);
        let next = start(pool, &server.uri("/next"), options());
        assert!(next.is_queued());
        drop(running);
        eventually("the next gets the place", || server.seen().len() == 2);
        assert!(fetched(next).is_ok());
        eventually("only the finished one is kept", || {
            pool.idle() == 1 && pool.sockets().now() == 1 && pool.free_slots() == 1
        });
        assert_eq!(server.connections(), 2);
    }

    #[test]
    fn the_timeouts_do_not_count_time_in_the_queue() {
        const LIMIT: Duration = Duration::from_millis(400);
        let (server, release) = holding_server();
        let pool = Pool::leaked(1);
        let options = |queue| Options {
            timeout: Some(LIMIT),
            queue,
            ..COLLECT
        };
        let holder = start(
            pool,
            &server.uri("/hold"),
            Options {
                queue: true,
                ..COLLECT
            },
        );
        eventually("the first is sent", || server.seen().len() == 1);
        let queued = start(pool, &server.uri("/queued"), options(true));
        thread::sleep(LIMIT * 2);
        assert!(queued.is_queued());
        drop(release);
        eventually("it is sent", || server.seen().len() == 2);
        assert!(fetched(queued).is_ok());
        assert!(fetched(holder).is_ok());

        // From then on they do.
        let (server, _release) = holding_server();
        for queue in [false, true] {
            let sent = start(pool, &server.uri("/hold"), options(queue));
            assert_eq!(fetched(sent), Err(Failure::Timeout));
        }
        // A response that came in time is not lost by asking for it late.
        let sent = start(pool, &server.uri("/"), options(true));
        thread::sleep(LIMIT * 2);
        assert!(fetched(sent).is_ok());
    }

    #[test]
    fn one_deadline_covers_every_hop_and_the_body() {
        // Each part takes less than the deadline, and no two fit in it.
        const PART: Duration = Duration::from_millis(500);
        for slow_parts in [["/a", "/b"], ["/b", "/body"], ["/a", "/body"]] {
            let server = Server::http(move |seen, stream| {
                let nap = |part| {
                    if slow_parts.contains(&part) {
                        thread::sleep(PART);
                    }
                };
                nap(seen.target.as_str());
                if seen.target == "/a" {
                    return answer(stream, 302, "Location: /b\r\n", b"");
                }
                let head = b"HTTP/1.1 200 OK\r\nContent-Length: 4\r\n\r\nha";
                let sent = stream.write_all(head).and_then(|()| stream.flush());
                nap("/body");
                sent.is_ok() && stream.write_all(b"lf").is_ok()
            });
            for options in entry_points(1) {
                let deadline = Options {
                    timeout: Some(PART * 8 / 5),
                    ..options
                };
                let sent = start(Pool::leaked(1), &server.uri("/a"), deadline);
                if slow_parts == ["/a", "/b"] {
                    // The second hop itself is cut short, before there is a body.
                    sent.wait().unwrap();
                    assert!(matches!(*sent.state(), State::Failed(Failure::Timeout)));
                }
                assert_eq!(fetched(sent), Err(Failure::Timeout), "{slow_parts:?}");
            }
            let enough = Options {
                max_redirects: 1,
                ..COLLECT
            };
            let sent = start(Pool::leaked(1), &server.uri("/a"), enough);
            assert_eq!(fetched(sent), Ok((200, b"half".to_vec())));
        }
    }

    #[test]
    fn the_idle_timeout_counts_from_the_start_of_each_hop() {
        const NAP: Duration = Duration::from_millis(400);
        let server = Server::http(|seen, stream| {
            thread::sleep(NAP);
            match seen.target.as_str() {
                "/a" => answer(stream, 302, "Location: /b\r\n", b""),
                _ => ok(stream),
            }
        });
        let get = |idle_timeout| {
            let options = Options {
                idle_timeout: Some(idle_timeout),
                max_redirects: 1,
                ..STREAM
            };
            fetched(start(Pool::leaked(1), &server.uri("/a"), options))
        };
        // Longer than one hop takes, and shorter than both.
        assert_eq!(get(NAP * 7 / 4), Ok((200, b"ok".to_vec())));
        assert_eq!(get(NAP / 4), Err(Failure::Timeout));
    }

    #[test]
    fn a_signal_ends_the_wait_and_not_the_request() {
        for options in entry_points(0) {
            let (server, release) = holding_server();
            let exchange = start(Pool::leaked(1), &server.uri("/hold"), options);
            {
                let _signal = PendingSignal::new();
                assert_eq!(exchange.wait(), Err(Failure::Interrupted));
            }
            drop(release);
            exchange.wait().unwrap();
            {
                // Also once the response is there.
                let _signal = PendingSignal::new();
                assert_eq!(exchange.wait(), Err(Failure::Interrupted));
            }
            assert_eq!(fetched(exchange), Ok((200, b"ok".to_vec())));
            assert_eq!(server.log(), ["GET /hold 0"]);
        }
    }

    // ---- Redirects ------------------------------------------------------------

    /// What came of following redirects, from every entry point: they must agree.
    fn follow(
        max_redirects: u64,
        config: Arc<rustls::ClientConfig>,
        request: impl Fn() -> HyperRequest,
    ) -> Result<(u16, Vec<u8>), Failure> {
        let mut outcomes = entry_points(max_redirects).map(|options| {
            // A pool each, so that no entry point finds the connections of another.
            let pool = Pool::leaked(1);
            let outcome = fetched(Exchange::start(
                pool,
                request(),
                Ok(config.clone()),
                options,
            ));
            eventually("the place is free", || pool.free_slots() == 1);
            outcome
        });
        let last = outcomes[3].clone();
        assert!(
            outcomes.iter_mut().all(|outcome| *outcome == last),
            "{outcomes:?}"
        );
        last
    }

    fn redirect_to(status: u16, location: impl AsRef<[u8]>) -> Server {
        let location = location.as_ref().to_vec();
        Server::http(move |seen, stream| {
            if seen.target != "/start" {
                return ok(stream);
            }
            let mut head = format!("HTTP/1.1 {status} Moved\r\nContent-Length: 0\r\n").into_bytes();
            head.extend(b"Location: ");
            head.extend(&location);
            head.extend(b"\r\n\r\n");
            stream.write_all(&head).is_ok()
        })
    }

    const SECRETS: [&str; 3] = ["authorization", "cookie", "proxy-authorization"];
    const ABOUT_THE_BODY: [&str; 5] = [
        "content-type",
        "content-language",
        "content-md5",
        "digest",
        "expect",
    ];

    /// A request with a body, credentials and headers about the body.
    fn loaded(method: &str, uri: &str) -> HyperRequest {
        let mut request = get(uri);
        *request.method_mut() = method.parse().unwrap();
        *request.body_mut() = Full::from("payload");
        for name in SECRETS.iter().chain(&ABOUT_THE_BODY).chain(&["x-public"]) {
            request
                .headers_mut()
                .insert(*name, hyper::header::HeaderValue::from_static("v"));
        }
        request
    }

    fn follow_once(server: &Server, method: &str) -> Vec<crate::http_pool::testing::Seen> {
        let before = server.seen().len();
        let config = crate::tls::bundled_config();
        let uri = server.uri("/start");
        let followed = follow(1, config, || loaded(method, &uri));
        // A HEAD response has no body.
        assert_eq!(followed.unwrap().0, 200);
        server.seen()[before..].to_vec()
    }

    #[test]
    fn a_redirect_changes_the_method_and_drops_the_body_by_status() {
        for (status, method, next) in [
            (301, "POST", "GET"),
            (302, "POST", "GET"),
            (303, "POST", "GET"),
            (307, "POST", "POST"),
            (308, "POST", "POST"),
            (301, "PUT", "PUT"),
            (302, "PUT", "PUT"),
            (303, "PUT", "GET"),
            (307, "PUT", "PUT"),
            (303, "DELETE", "GET"),
            (303, "HEAD", "HEAD"),
            (302, "HEAD", "HEAD"),
        ] {
            let server = Server::http(move |seen, stream| {
                let status = if seen.target == "/start" { status } else { 200 };
                answer(stream, status, "Location: /next\r\n", b"")
            });
            for hops in follow_once(&server, method).chunks(2) {
                let [first, second] = hops else {
                    panic!("one request was not followed");
                };
                let case = format!("{status} of {method}");
                assert_eq!((&*first.method, &*first.body), (method, &b"payload"[..]));
                assert_eq!(second.method, next, "{case}");
                let rewritten = method != next;
                let body: &[u8] = if rewritten { b"" } else { b"payload" };
                assert_eq!(second.body, body, "{case}");
                for name in ABOUT_THE_BODY {
                    assert_eq!(second.header(name).is_none(), rewritten, "{name} on {case}");
                }
                assert_eq!(second.header("content-length").is_none(), rewritten);
                for name in SECRETS.iter().chain(&["x-public"]) {
                    assert_eq!(second.header(name), Some("v"), "{name} on {case}");
                }
            }
        }
    }

    #[test]
    fn credentials_do_not_cross_origins_nor_come_back() {
        let home = Arc::new(std::sync::Mutex::new(String::new()));
        let back = home.clone();
        let other = Server::http(move |_, stream| {
            let location = format!("Location: {}\r\n", back.lock().unwrap());
            answer(stream, 307, &location, b"")
        });
        let server = redirect_to(307, other.uri("/elsewhere"));
        *home.lock().unwrap() = server.uri("/end");
        let config = crate::tls::bundled_config();
        follow(2, config, || loaded("POST", &server.uri("/start"))).unwrap();

        let (first, last): (Vec<_>, Vec<_>) = server
            .seen()
            .into_iter()
            .partition(|r| r.target == "/start");
        assert_eq!((first.len(), other.seen().len(), last.len()), (4, 4, 4));
        for name in SECRETS {
            assert!(first.iter().all(|r| r.header(name) == Some("v")));
            assert!(
                other.seen().iter().all(|r| r.header(name).is_none()),
                "{name} leaked"
            );
            assert!(
                last.iter().all(|r| r.header(name).is_none()),
                "{name} came back"
            );
        }
        for request in other.seen().iter().chain(&last) {
            assert_eq!(request.body, b"payload");
            assert_eq!(request.header("x-public"), Some("v"));
            assert_eq!(request.header("content-type"), Some("v"));
        }
        // `Host` is that of each hop.
        let host = format!("127.0.0.1:{}", other.port);
        assert!(other.seen().iter().all(|r| r.header("host") == Some(&host)));

        // Another name for the same server is another origin.
        let port = server.port;
        let renamed = redirect_to(307, format!("http://localhost:{port}/end"));
        follow_once(&renamed, "GET");
        assert!(server
            .seen()
            .iter()
            .rev()
            .take(4)
            .all(|r| r.header("cookie").is_none()));
    }

    #[test]
    fn redirects_are_followed_up_to_the_limit() {
        // `/3` redirects three times.
        let server = Server::http(|seen, stream| {
            let left: u32 = seen.target[1..].parse().unwrap();
            if left == 0 {
                return ok(stream);
            }
            answer(
                stream,
                302,
                &format!("Location: /{}\r\n", left - 1),
                b"moved",
            )
        });
        let config = crate::tls::bundled_config();
        let get = |max| follow(max, config.clone(), || get(&server.uri("/3")));
        // Without redirects the first response is the result, body included.
        assert_eq!(get(0), Ok((302, b"moved".to_vec())));
        assert_eq!(get(1), Err(Failure::RedirectLimitExceeded(1)));
        assert_eq!(get(2), Err(Failure::RedirectLimitExceeded(2)));
        assert_eq!(get(3), Ok((200, b"ok".to_vec())));
        assert_eq!(get(u64::MAX), Ok((200, b"ok".to_vec())));
        assert_eq!(server.seen().len(), 4 * (1 + 2 + 3 + 4 + 4));
        // The hops of each of these GETs share one connection.
        assert_eq!(server.connections(), 4 * 5);
    }

    #[test]
    fn refused_redirects_send_nothing_more() {
        let refused = |server: Server, max| {
            let outcome = follow(max, crate::tls::bundled_config(), || {
                get(&server.uri("/start"))
            });
            assert_eq!(server.seen().len(), 4, "it was followed");
            outcome
        };
        let invalid = |error| Err(Failure::InvalidRedirectUrl(error));
        for (location, error) in [
            (&b"http://[::1"[..], ParseErr::InvalidIpv6("[::1".into())),
            (
                b"ftp://127.0.0.1/",
                ParseErr::UnsupportedScheme("ftp".into()),
            ),
            (b"http://u:p@127.0.0.1/", ParseErr::CredentialsNotAllowed),
            (b"/caf\xff", ParseErr::InvalidCharacter(255)),
            (
                b"http://h:99999999999999999999999/",
                ParseErr::PortOutOfRange(u64::MAX),
            ),
        ] {
            assert_eq!(refused(redirect_to(302, location), 1), invalid(error));
        }
        // Two locations are ambiguous even if they agree, and even past the limit.
        let two = || redirect_to(302, "/a\r\nLocation: /a");
        assert_eq!(refused(two(), 1), Err(Failure::AmbiguousRedirectLocation));
        // None, and a status that is no redirect, are the response.
        let without = Server::http(|_, stream| answer(stream, 302, "", b"here"));
        assert_eq!(refused(without, 1), Ok((302, b"here".to_vec())));
        assert_eq!(refused(redirect_to(304, "/a"), 1).unwrap().0, 304);
        assert_eq!(refused(redirect_to(300, "/a"), 1).unwrap().0, 300);
        assert_eq!(refused(redirect_to(201, "/a"), 1).unwrap().0, 201);
        // Nothing is wrong with any of them when redirects are off.
        assert_eq!(refused(two(), 0).unwrap().0, 302);
        assert_eq!(refused(redirect_to(302, b"/caf\xff"), 0).unwrap().0, 302);
    }

    #[test]
    fn the_checks_of_a_redirect_come_in_order() {
        // The limit comes before the validity of the location, and after ambiguity.
        let chain = |second: &'static str| {
            Server::http(move |seen, stream| {
                let location = if seen.target == "/start" {
                    "/next"
                } else {
                    second
                };
                answer(stream, 302, &format!("Location: {location}\r\n"), b"")
            })
        };
        let get = |server: Server| {
            follow(1, crate::tls::bundled_config(), || {
                get(&server.uri("/start"))
            })
        };
        let limit = Err(Failure::RedirectLimitExceeded(1));
        assert_eq!(get(chain("http://[::1")), limit);
        assert_eq!(
            get(chain("/a\r\nLocation: /b")),
            Err(Failure::AmbiguousRedirectLocation)
        );
    }

    #[test]
    fn https_is_never_left_for_http() {
        let plain = Server::http(|_, stream| ok(stream));
        let location = format!("Location: {}\r\n", plain.uri("/"));
        let secure = Server::https(move |_, stream| answer(stream, 307, &location, b""));
        let config = client_config(&Trust::AddPem(LOCALHOST_PEM.to_vec())).unwrap();
        let sent = follow(5, config, || get(&secure.uri("/")));
        assert_eq!(sent, Err(Failure::InsecureRedirect));
        assert_eq!((secure.seen().len(), plain.seen().len()), (4, 0));
    }

    #[test]
    fn the_trust_applies_to_every_hop() {
        let target = Arc::new(Server::https(|_, stream| ok(stream)));
        let uri = target.uri("/end");
        let hop = redirect_to(302, &uri);
        let pem = client_config(&Trust::AddPem(LOCALHOST_PEM.to_vec())).unwrap();
        let sent = follow(1, pem.clone(), || get(&hop.uri("/start")));
        assert_eq!(sent, Ok((200, b"ok".to_vec())));

        // The certificate is not trusted by default, and not for another name.
        let by_address = redirect_to(302, uri.replace("localhost", "127.0.0.1"));
        for (hop, config, host, reason) in [
            (
                &hop,
                crate::tls::bundled_config(),
                "localhost",
                Reason::UnknownIssuer,
            ),
            (&by_address, pem, "127.0.0.1", Reason::NameMismatch),
        ] {
            match follow(1, config, || get(&hop.uri("/start"))) {
                Err(Failure::Tls {
                    host: failed,
                    reason: why,
                    ..
                }) => {
                    assert_eq!((failed.as_str(), why), (host, reason));
                }
                other => panic!("expected a TLS failure, got {other:?}"),
            }
        }
        assert_eq!(target.seen().len(), 4);
    }

    // ---- Response bodies ------------------------------------------------------

    /// An idle timeout for tests that wait for it to expire. Long enough that
    /// a loaded machine still delivers a local response inside it.
    const IDLE: Duration = Duration::from_millis(250);

    fn pattern(len: usize) -> Vec<u8> {
        (0..len).map(|i| (i % 251) as u8).collect()
    }

    fn chunked(parts: &[&[u8]]) -> Vec<u8> {
        let mut encoded = Vec::new();
        for part in parts {
            encoded.extend(format!("{:x}\r\n", part.len()).as_bytes());
            encoded.extend(*part);
            encoded.extend(b"\r\n");
        }
        encoded.extend(b"0\r\n\r\n");
        encoded
    }

    /// Read chunks to the end of the body, checking the size rule on each.
    fn drain(body: &StreamingBody) -> Vec<u8> {
        let mut bytes = Vec::new();
        while let Some(chunk) = body.read_chunk().unwrap() {
            assert!(!chunk.is_empty() && chunk.len() <= MAX_CHUNK_BYTES);
            bytes.extend(chunk);
        }
        bytes
    }

    /// Whether the peer closes or resets the connection within the read timeout.
    fn peer_closed(stream: &mut TcpStream) -> bool {
        stream
            .set_read_timeout(Some(Duration::from_secs(5)))
            .unwrap();
        let mut sink = [0u8; 64];
        loop {
            match stream.read(&mut sink) {
                Ok(0) => return true,
                Ok(_) => continue,
                Err(error) => {
                    return !matches!(
                        error.kind(),
                        std::io::ErrorKind::WouldBlock | std::io::ErrorKind::TimedOut
                    )
                }
            }
        }
    }

    #[test]
    fn wait_budget_is_the_idle_timeout_cut_short_by_the_deadline() {
        let now = Instant::now();
        let secs = Duration::from_secs;
        assert_eq!(wait_budget(None, None, now), Ok(None));
        assert_eq!(wait_budget(Some(secs(3)), None, now), Ok(Some(secs(3))));
        assert_eq!(
            wait_budget(None, Some(now + secs(9)), now),
            Ok(Some(secs(9)))
        );
        assert_eq!(
            wait_budget(Some(secs(3)), Some(now + secs(9)), now),
            Ok(Some(secs(3)))
        );
        assert_eq!(
            wait_budget(Some(secs(30)), Some(now + secs(9)), now),
            Ok(Some(secs(9)))
        );
        // A deadline that has arrived leaves no time, whatever the idle timeout.
        assert_eq!(wait_budget(Some(secs(3)), Some(now), now), Err(()));
        assert_eq!(wait_budget(None, Some(now), now + secs(1)), Err(()));
    }

    #[test]
    fn content_length_comes_from_the_header_unless_the_body_is_encoded() {
        let headers = |pairs: &[(&'static str, &'static str)]| {
            let mut map = hyper::HeaderMap::new();
            for (name, value) in pairs {
                map.append(*name, hyper::header::HeaderValue::from_static(value));
            }
            map
        };
        assert_eq!(declared_content_length(&headers(&[])), None);
        assert_eq!(
            declared_content_length(&headers(&[("content-length", "0")])),
            Some(0)
        );
        assert_eq!(
            declared_content_length(&headers(&[("Content-Length", " 1048576 ")])),
            Some(1_048_576)
        );
        assert_eq!(
            declared_content_length(&headers(&[
                ("content-length", "7"),
                ("content-length", "7")
            ])),
            Some(7)
        );
        for unusable in [
            &[("content-length", "7"), ("content-length", "8")][..],
            &[("content-length", "seven")],
            &[("content-length", "-1")],
            &[("content-length", "7"), ("transfer-encoding", "chunked")],
            &[("transfer-encoding", "chunked")],
        ] {
            assert_eq!(declared_content_length(&headers(unusable)), None);
        }
    }

    #[test]
    fn streaming_returns_the_head_before_the_body_has_been_sent() {
        let body = pattern(200_000);
        let sent = body.clone();
        let (send_rest_tx, send_rest_rx) = mpsc::channel::<()>();
        let (uri, server) = local_server(move |mut stream| {
            stream
                .write_all(
                    format!(
                        "HTTP/1.1 404 Not Found\r\nX-Test: yes\r\nContent-Length: {}\r\n\r\n",
                        sent.len()
                    )
                    .as_bytes(),
                )
                .unwrap();
            stream.write_all(&sent[..10]).unwrap();
            // Nothing more until the client has looked at the head.
            send_rest_rx.recv().unwrap();
            stream.write_all(&sent[10..]).unwrap();
        });

        let (head, stream) = open_stream(&uri, 0, Some(Duration::from_secs(5))).unwrap();
        // Any status is a response, and its head is here while the body is not.
        assert_eq!(head.status, 404);
        assert_eq!(head.content_length, Some(200_000));
        assert!(head
            .headers
            .iter()
            .any(|(name, value)| name == "x-test" && value == "yes"));
        assert_eq!(&stream.read_chunk().unwrap().unwrap()[..], &body[..10]);
        send_rest_tx.send(()).unwrap();

        let mut received = body[..10].to_vec();
        received.extend(drain(&stream));
        assert_eq!(received, body);
        // The end is reported again, by both kinds of read.
        assert_eq!(stream.read_chunk(), Ok(None));
        assert_eq!(stream.read_to_end(0), Ok(bytes::Bytes::new()));
        server.join().unwrap();
    }

    #[test]
    fn chunks_are_never_empty_or_larger_than_64_kib() {
        let body = pattern(300_000);
        // One encoded chunk far larger than 64 KiB between two small ones.
        let wire = chunked(&[&body[..1], &body[1..250_000], &body[250_000..]]);
        let (uri, server) = local_server(move |mut stream| {
            stream
                .write_all(b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n")
                .unwrap();
            stream.write_all(&wire).unwrap();
        });

        let (head, stream) = open_stream(&uri, 0, Some(Duration::from_secs(5))).unwrap();
        assert_eq!(head.status, 200);
        assert_eq!(head.content_length, None);
        assert_eq!(drain(&stream), body);
        assert_eq!(stream.read_chunk(), Ok(None));
        server.join().unwrap();
    }

    #[test]
    fn an_idle_timeout_leaves_the_response_usable() {
        let (resume_tx, resume_rx) = mpsc::channel::<()>();
        let (uri, server) = local_server(move |mut stream| {
            stream
                .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 11\r\n\r\nhello")
                .unwrap();
            resume_rx.recv().unwrap();
            stream.write_all(b" ").unwrap();
            resume_rx.recv().unwrap();
            stream.write_all(b"world").unwrap();
        });

        let (_, stream) = open_stream(&uri, 0, Some(IDLE)).unwrap();
        assert_eq!(&stream.read_chunk().unwrap().unwrap()[..], b"hello");
        let started = Instant::now();
        assert_eq!(stream.read_chunk(), Err(Failure::Timeout));
        assert!(started.elapsed() >= IDLE);
        // Not final: the same wait can be repeated, and times out again.
        assert_eq!(stream.read_chunk(), Err(Failure::Timeout));
        assert!(matches!(reader(&stream).state, BodyState::Open(_)));

        resume_tx.send(()).unwrap();
        assert_eq!(&stream.read_chunk().unwrap().unwrap()[..], b" ");
        // `read_to_end` keeps what it has when it times out ...
        assert_eq!(
            stream.read_to_end(u64::MAX),
            Err(ReadToEndErr::Failed(Failure::Timeout))
        );
        resume_tx.send(()).unwrap();
        // ... so nothing is lost by asking again.
        assert_eq!(&stream.read_to_end(u64::MAX).unwrap()[..], b"world");
        assert_eq!(stream.read_chunk(), Ok(None));
        server.join().unwrap();
    }

    #[test]
    fn read_to_end_keeps_collected_bytes_across_an_idle_timeout() {
        let (resume_tx, resume_rx) = mpsc::channel::<()>();
        let (uri, server) = local_server(move |mut stream| {
            stream
                .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 8\r\n\r\nhalf")
                .unwrap();
            resume_rx.recv().unwrap();
            stream.write_all(b"time").unwrap();
        });

        let (_, stream) = open_stream(&uri, 0, Some(IDLE)).unwrap();
        assert_eq!(
            stream.read_to_end(u64::MAX),
            Err(ReadToEndErr::Failed(Failure::Timeout))
        );
        resume_tx.send(()).unwrap();
        assert_eq!(&stream.read_to_end(u64::MAX).unwrap()[..], b"halftime");
        server.join().unwrap();
    }

    #[test]
    fn an_expired_wait_does_not_poll_ready_io() {
        let mut polled = false;
        let result = runtime::handle().block_on(await_io(Some(Instant::now()), async {
            polled = true;
        }));
        assert_eq!(result, Err(Failure::Timeout));
        assert!(!polled);
    }

    #[test]
    fn interrupted_body_reads_keep_the_cursor_and_collected_prefix() {
        let (resume_tx, resume_rx) = mpsc::channel::<()>();
        let (uri, server) = local_server(move |mut stream| {
            stream
                .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 8\r\n\r\nhalf")
                .unwrap();
            resume_rx.recv().unwrap();
            stream.write_all(b"time").unwrap();
        });
        let (_, stream) = open_stream(&uri, 0, Some(IDLE)).unwrap();
        assert_eq!(
            stream.read_to_end(u64::MAX),
            Err(ReadToEndErr::Failed(Failure::Timeout))
        );
        assert_eq!(&reader(&stream).pending[..], b"half");
        let signal = PendingSignal::new();
        assert_eq!(stream.read_chunk(), Err(Failure::Interrupted));
        assert_eq!(
            stream.read_to_end(u64::MAX),
            Err(ReadToEndErr::Failed(Failure::Interrupted))
        );
        assert_eq!(&reader(&stream).pending[..], b"half");
        assert!(matches!(reader(&stream).state, BodyState::Open(_)));
        drop(signal);
        resume_tx.send(()).unwrap();
        assert_eq!(&stream.read_to_end(u64::MAX).unwrap()[..], b"halftime");
        server.join().unwrap();
    }

    #[test]
    fn an_expired_deadline_prevents_consuming_buffered_body_bytes() {
        let (resume_tx, resume_rx) = mpsc::channel::<()>();
        let (uri, server) = local_server(move |mut stream| {
            stream
                .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 8\r\n\r\nhalf")
                .unwrap();
            let _ = resume_rx.recv();
        });
        let (_, stream) = open_stream(&uri, 0, Some(IDLE)).unwrap();
        assert_eq!(
            stream.read_to_end(u64::MAX),
            Err(ReadToEndErr::Failed(Failure::Timeout))
        );
        assert_eq!(&reader(&stream).pending[..], b"half");
        reader(&stream).limits.deadline = Some(Instant::now());
        assert_eq!(stream.read_chunk(), Err(Failure::Timeout));
        assert!(matches!(
            reader(&stream).state,
            BodyState::Failed(Failure::Timeout)
        ));
        drop(resume_tx);
        server.join().unwrap();
    }

    #[test]
    fn read_to_end_returns_the_remainder_and_enforces_its_limit() {
        let body = pattern(100_000);
        let sent = body.clone();
        let (uri, server) = local_server(move |mut stream| {
            stream
                .write_all(
                    format!("HTTP/1.1 200 OK\r\nContent-Length: {}\r\n\r\n", sent.len()).as_bytes(),
                )
                .unwrap();
            stream.write_all(&sent).unwrap();
        });

        let (_, stream) = open_stream(&uri, 0, Some(Duration::from_secs(5))).unwrap();
        let first = stream.read_chunk().unwrap().unwrap();
        let unread = body.len() - first.len();

        // Fails once more than the limit has arrived, however often it is asked.
        assert_eq!(stream.read_to_end(10), Err(ReadToEndErr::LimitExceeded));
        assert_eq!(stream.read_to_end(10), Err(ReadToEndErr::LimitExceeded));
        assert_eq!(
            stream.read_to_end(unread as u64 - 1),
            Err(ReadToEndErr::LimitExceeded)
        );
        // The limit consumed nothing: chunks and a large enough limit see the
        // same bytes, in order, from the one cursor.
        let second = stream.read_chunk().unwrap().unwrap();
        assert!(!second.is_empty() && second.len() <= MAX_CHUNK_BYTES);
        let unread = unread - second.len();
        let rest = stream.read_to_end(unread as u64).unwrap();
        assert_eq!(rest.len(), unread);
        assert_eq!([&first[..], &second[..], &rest[..]].concat(), body);
        assert_eq!(stream.read_to_end(0), Ok(bytes::Bytes::new()));
        assert_eq!(stream.read_chunk(), Ok(None));
        server.join().unwrap();
    }

    #[test]
    fn the_request_timeout_is_a_deadline_for_the_whole_body_and_is_final() {
        let (release_tx, release_rx) = mpsc::channel::<()>();
        let (uri, server) = local_server(move |mut stream| {
            stream
                .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 10\r\n\r\nhello")
                .unwrap();
            // The client gives the connection up when the deadline passes.
            assert!(peer_closed(&mut stream));
            let _ = release_rx.recv();
        });

        // No idle timeout: only the deadline can end the wait.
        let (_, stream) = open_stream(&uri, 400, None).unwrap();
        assert_eq!(&stream.read_chunk().unwrap().unwrap()[..], b"hello");
        let started = Instant::now();
        assert_eq!(stream.read_chunk(), Err(Failure::Timeout));
        assert!(started.elapsed() < Duration::from_secs(5));
        // Final: every later read reports it again, without waiting.
        assert!(matches!(
            reader(&stream).state,
            BodyState::Failed(Failure::Timeout)
        ));
        assert_eq!(stream.read_chunk(), Err(Failure::Timeout));
        assert_eq!(
            stream.read_to_end(u64::MAX),
            Err(ReadToEndErr::Failed(Failure::Timeout))
        );
        drop(release_tx);
        server.join().unwrap();

        // An idle timeout longer than what is left of the deadline is cut short
        // by it, and the failure is the deadline's, so it is final too.
        let (release_tx, release_rx) = mpsc::channel::<()>();
        let (uri, server) = local_server(move |mut stream| {
            stream
                .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 10\r\n\r\n")
                .unwrap();
            let _ = release_rx.recv();
        });
        let (_, stream) = open_stream(&uri, 400, Some(Duration::from_secs(60))).unwrap();
        assert_eq!(stream.read_chunk(), Err(Failure::Timeout));
        assert!(matches!(
            reader(&stream).state,
            BodyState::Failed(Failure::Timeout)
        ));
        drop(release_tx);
        server.join().unwrap();
    }

    #[test]
    fn waiting_for_the_head_is_bounded_by_both_timeouts() {
        for (timeout_ms, idle_timeout) in [
            (0, Some(Duration::from_millis(50))),
            (50, None),
            (50, Some(Duration::from_secs(60))),
        ] {
            let (release_tx, release_rx) = mpsc::channel::<()>();
            let (uri, server) = local_server(move |_stream| {
                let _ = release_rx.recv();
            });
            let result = open_stream(&uri, timeout_ms, idle_timeout);
            assert_eq!(result.err(), Some(Failure::Timeout));
            drop(release_tx);
            server.join().unwrap();
        }
    }

    #[test]
    fn a_zero_idle_timeout_expires_before_anything_is_sent() {
        let listener = TcpListener::bind(("127.0.0.1", 0)).unwrap();
        listener.set_nonblocking(true).unwrap();
        let uri = format!(
            "http://127.0.0.1:{}/",
            listener.local_addr().unwrap().port()
        );
        let result = open_stream(&uri, 0, Some(Duration::ZERO));
        assert_eq!(result.err(), Some(Failure::Timeout));
        // Nobody connected.
        assert_eq!(
            listener.accept().unwrap_err().kind(),
            std::io::ErrorKind::WouldBlock
        );
        // A zero `Request` timeout, by contrast, means no deadline.
        drop(listener);
        let (uri, server) = local_server(|mut stream| {
            stream
                .write_all(b"HTTP/1.1 204 No Content\r\n\r\n")
                .unwrap();
        });
        let (head, stream) = open_stream(&uri, 0, None).unwrap();
        assert_eq!(head.status, 204);
        assert_eq!(head.content_length, None);
        assert_eq!(stream.read_chunk(), Ok(None));
        server.join().unwrap();
    }

    #[test]
    fn a_broken_body_is_reported_by_every_later_read() {
        let (uri, server) = local_server(|mut stream| {
            stream
                .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 10\r\n\r\nhi")
                .unwrap();
        });
        let (head, stream) = open_stream(&uri, 0, Some(Duration::from_secs(5))).unwrap();
        server.join().unwrap();
        assert_eq!(head.content_length, Some(10));
        assert_eq!(&stream.read_chunk().unwrap().unwrap()[..], b"hi");
        assert_eq!(stream.read_chunk(), Err(Failure::BadBody));
        assert_eq!(stream.read_chunk(), Err(Failure::BadBody));
        assert_eq!(
            stream.read_to_end(u64::MAX),
            Err(ReadToEndErr::Failed(Failure::BadBody))
        );
    }

    // Both ways of giving a body up before its end must close the socket
    // without another hosted call: dropping the resource directly, and
    // releasing the last reference to its handle through the allocator.
    #[test]
    fn dropping_an_unread_response_closes_its_connection() {
        for through_handle in [false, true] {
            let (closed_tx, closed_rx) = mpsc::channel::<bool>();
            let (uri, server) = local_server(move |mut stream| {
                stream
                    .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 1000000\r\n\r\npart")
                    .unwrap();
                closed_tx.send(peer_closed(&mut stream)).unwrap();
            });

            let (_, stream) = open_stream(&uri, 0, None).unwrap();
            assert_eq!(&stream.read_chunk().unwrap().unwrap()[..], b"part");
            if through_handle {
                let host = crate::resources::make_host();
                let handle = crate::resources::box_resource(stream, &host).unwrap();
                crate::resources::release(handle, &host);
            } else {
                drop(stream);
            }
            assert_eq!(
                closed_rx.recv_timeout(Duration::from_secs(10)),
                Ok(true),
                "the connection stayed open (through_handle: {through_handle})"
            );
            server.join().unwrap();
        }
    }

    #[test]
    fn a_body_is_ready_for_a_chunk_its_end_a_failure_and_the_deadline() {
        let (resume_tx, resume_rx) = mpsc::channel::<()>();
        let (uri, server) = local_server(move |mut stream| {
            stream
                .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 4\r\n\r\n")
                .unwrap();
            for part in [b"ab", b"cd"] {
                resume_rx.recv().unwrap();
                stream.write_all(part).unwrap();
            }
        });
        let (_, body) = open_stream(&uri, 0, None).unwrap();
        assert!(!poll_once(|cx| body.poll_ready(cx)));
        let ready = |body: &StreamingBody| {
            runtime::handle().block_on(poll_fn(|cx| body.poll_ready(cx)));
            // It stays ready, and says so without the network.
            assert!(poll_once(|cx| body.poll_ready(cx)));
        };
        for part in [b"ab", b"cd"] {
            resume_tx.send(()).unwrap();
            ready(&body);
            assert_eq!(body.read_chunk().unwrap().unwrap(), &part[..]);
        }
        ready(&body);
        assert!(matches!(reader(&body).state, BodyState::Ended));
        assert_eq!(body.read_chunk(), Ok(None));
        server.join().unwrap();

        // A failure, which the read then reports, after the bytes before it.
        let (uri, server) = local_server(|mut stream| {
            stream
                .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 4\r\n\r\nab")
                .unwrap();
        });
        let (_, body) = open_stream(&uri, 0, None).unwrap();
        server.join().unwrap();
        ready(&body);
        assert_eq!(body.read_chunk().unwrap().unwrap(), "ab");
        ready(&body);
        assert_eq!(body.read_chunk(), Err(Failure::BadBody));

        // The deadline, for which the waiter needs a timer.
        let (release_tx, release_rx) = mpsc::channel::<()>();
        let (uri, server) = local_server(move |mut stream| {
            stream
                .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 4\r\n\r\n")
                .unwrap();
            let _ = release_rx.recv();
        });
        let (_, body) = open_stream(&uri, 300, None).unwrap();
        assert!(!poll_once(|cx| body.poll_ready(cx)));
        let deadline = body.deadline().unwrap();
        thread::sleep(deadline.saturating_duration_since(Instant::now()));
        ready(&body);
        assert_eq!(body.read_chunk(), Err(Failure::Timeout));
        drop(release_tx);
        server.join().unwrap();
        assert!(poll_once(
            |cx| StreamingBody::whole(Bytes::new()).poll_ready(cx)
        ));
    }

    // ---- Several tasks -------------------------------------------------------

    /// Wait as `wait_any!` does, but not for ever.
    fn await_ready(poll: impl Fn(&mut Context<'_>) -> Poll<()>) {
        let deadline = Some(Instant::now() + Duration::from_secs(10));
        let ready = crate::park::block_on(deadline, poll_fn(poll));
        ready.expect("nobody woke this waiter");
    }

    /// Stop `token` after a moment, from a thread of `scope`.
    fn stop_soon<'s>(scope: &'s thread::Scope<'s, '_>, token: &Arc<crate::signals::Token>) {
        let token = token.clone();
        scope.spawn(move || {
            thread::sleep(Duration::from_millis(100));
            token.mark();
            token.wake();
        });
    }

    #[test]
    fn every_task_that_waits_for_a_request_gets_its_outcome() {
        let (server, release) = holding_server();
        let exchange = start(Pool::leaked(1), &server.uri("/hold"), COLLECT);
        thread::scope(|scope| {
            for _ in 0..4 {
                scope.spawn(|| await_ready(|cx| exchange.poll_ready(cx)));
                scope.spawn(|| assert_eq!(exchange.wait(), Ok(())));
            }
            // Stopping one of them is nothing to the others.
            let token = crate::signals::Token::new();
            stop_soon(scope, &token);
            let stopped = crate::signals::with_token(token, || exchange.wait());
            assert_eq!(stopped, Err(Failure::Interrupted));
            drop(release);
        });
        assert_eq!(fetched(exchange), Ok((200, b"ok".to_vec())));
    }

    #[test]
    fn tasks_that_read_one_body_share_its_bytes() {
        let body = pattern(4_000_000);
        let sent = body.clone();
        let server = Server::http(move |_, stream| answer(stream, 200, "", &sent));
        let (_, stream) = open_stream(&server.uri("/"), 0, FIVE_SECONDS).unwrap();
        let read = thread::scope(|scope| {
            let readers: Vec<_> = (0..4).map(|_| scope.spawn(|| drain(&stream))).collect();
            let read = readers
                .into_iter()
                .flat_map(|reader| reader.join().unwrap());
            read.collect::<Vec<_>>()
        });
        assert_eq!(read.len(), body.len());
        let sum = |bytes: &[u8]| bytes.iter().map(|&byte| u64::from(byte)).sum::<u64>();
        assert_eq!(sum(&read), sum(&body));
    }

    #[test]
    fn waiting_for_the_turn_to_read_ends_like_any_wait() {
        const PARTS: usize = 6;
        let (uri, server) = local_server(|mut stream| {
            let head = format!("HTTP/1.1 200 OK\r\nContent-Length: {PARTS}\r\n\r\n");
            stream.write_all(head.as_bytes()).unwrap();
            for _ in 0..PARTS {
                thread::sleep(IDLE / 2);
                stream.write_all(b"x").unwrap();
            }
        });
        let (_, body) = open_stream(&uri, 0, Some(IDLE)).unwrap();
        thread::scope(|scope| {
            // It never waits long for one part, so it does not time out.
            let reading = scope.spawn(|| body.read_to_end(u64::MAX));
            eventually("it has the turn", || body.0.reader.try_take().is_none());
            let started = Instant::now();
            assert_eq!(body.read_chunk(), Err(Failure::Timeout));
            assert!(started.elapsed() >= IDLE);

            let token = crate::signals::Token::new();
            stop_soon(scope, &token);
            let stopped = crate::signals::with_token(token, || body.read_to_end(1));
            assert_eq!(stopped, Err(ReadToEndErr::Failed(Failure::Interrupted)));
            assert!(!reading.is_finished());
            assert_eq!(reading.join().unwrap().unwrap().len(), PARTS);
        });
        assert_eq!(body.read_chunk(), Ok(None));
        server.join().unwrap();
    }

    #[test]
    fn a_server_that_closes_in_place_of_an_answer_resets_the_connection() {
        // With and without a reset: unread bytes at the close make the system send one.
        for reads in [true, false] {
            let (uri, server) = if reads {
                local_server(drop)
            } else {
                let listener = TcpListener::bind(("127.0.0.1", 0)).unwrap();
                let uri = format!("http://{}/", listener.local_addr().unwrap());
                let server = thread::spawn(move || {
                    let (stream, _) = listener.accept().unwrap();
                    // Once the request is there, and unread.
                    stream.peek(&mut [0]).unwrap();
                });
                (uri, server)
            };
            match fetched(start(Pool::leaked(1), &uri, COLLECT)) {
                Err(Failure::Network { kind, .. }) => {
                    assert_eq!(kind, std::io::ErrorKind::ConnectionReset);
                }
                other => panic!("expected a reset, got {other:?}"),
            }
            server.join().unwrap();
        }
    }

    #[derive(Default)]
    struct Count(std::sync::atomic::AtomicUsize);
    impl Wake for Count {
        fn wake(self: Arc<Self>) {
            self.0.fetch_add(1, Ordering::SeqCst);
        }
    }

    #[test]
    fn a_wait_for_a_body_outlasts_the_reads_of_other_tasks() {
        let (resume_tx, resume_rx) = mpsc::channel::<()>();
        let (uri, server) = local_server(move |mut stream| {
            stream
                .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 4\r\n\r\n")
                .unwrap();
            while let Ok(()) = resume_rx.recv() {
                stream.write_all(b"x").unwrap();
            }
        });
        let (_, body) = open_stream(&uri, 0, FIVE_SECONDS).unwrap();
        let count = Arc::new(Count::default());
        let waker = Waker::from(count.clone());
        let is_ready = || {
            let mut context = Context::from_waker(&waker);
            body.poll_ready(&mut context).is_ready()
        };
        let woken = || count.0.load(Ordering::SeqCst);

        // Another waiter does not take the place of the first.
        assert!(!is_ready());
        assert!(!poll_once(|cx| body.poll_ready(cx)));
        resume_tx.send(()).unwrap();
        eventually("the first is woken", || woken() == 1);
        assert!(is_ready());
        assert_eq!(body.read_chunk().unwrap().unwrap(), "x");

        // Nor does a read, whether it began after the wait or before it.
        assert!(!is_ready());
        thread::scope(|scope| {
            let reading = scope.spawn(|| body.read_chunk());
            eventually("it has the turn", || body.0.reader.try_take().is_none());
            let before = woken();
            assert!(!is_ready());
            resume_tx.send(()).unwrap();
            assert_eq!(reading.join().unwrap().unwrap().unwrap(), "x");
            eventually("the end of the read wakes", || woken() > before);
        });
        assert!(!is_ready());
        let before = woken();
        resume_tx.send(()).unwrap();
        eventually("the next part wakes", || woken() > before);
        assert!(is_ready());
        drop(resume_tx);
        server.join().unwrap();
    }

    // ---- `wait_any!` ---------------------------------------------------------

    #[test]
    fn a_wait_for_queued_requests_alone_sends_the_first() {
        use crate::wait::testing::first_of;
        const SHORT: Duration = Duration::from_millis(100);
        const LONG: Duration = Duration::from_secs(10);
        let host = resources::make_host();
        let (server, release) = holding_server();
        let pool = Pool::leaked(1);
        let queued = |path: &str| {
            let options = Options {
                queue: true,
                ..COLLECT
            };
            resources::box_resource(start(pool, &server.uri(path), options), &host).unwrap()
        };
        let holder = queued("/hold");
        eventually("the first is sent", || server.seen().len() == 1);
        let (a, b) = (queued("/a"), queued("/b"));
        // One of these is under way, so the others keep their turn.
        assert_eq!(first_of(&[a, holder, b], &[], SHORT), 3);
        assert_eq!(server.seen().len(), 1);
        // These would wait for a request that is not in the list.
        assert_eq!(first_of(&[b, a], &[], LONG), 0);
        assert_eq!(first_of(&[a], &[], LONG), 0);
        let paths: Vec<_> = server
            .seen()
            .iter()
            .map(|seen| seen.target.clone())
            .collect();
        assert_eq!(paths, ["/hold", "/b", "/a"]);
        drop(release);
        for request in [holder, a, b] {
            resources::release(request, &host);
        }
    }

    #[test]
    fn a_wait_ends_at_the_deadline_of_a_body() {
        use crate::wait::testing::first_of;
        let host = resources::make_host();
        let (release_tx, release_rx) = mpsc::channel::<()>();
        let (uri, server) = local_server(move |mut stream| {
            stream
                .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 4\r\n\r\n")
                .unwrap();
            let _ = release_rx.recv();
        });
        let (_, body) = open_stream(&uri, 300, None).unwrap();
        let deadline = body.deadline().unwrap();
        let body = resources::box_resource(body, &host).unwrap();
        assert_eq!(first_of(&[], &[body], Duration::from_millis(20)), 1);
        assert_eq!(first_of(&[], &[body], Duration::from_secs(10)), 0);
        assert!(Instant::now() >= deadline);
        resources::release(body, &host);
        drop(release_tx);
        server.join().unwrap();
    }

    // ---- TLS trust -----------------------------------------------------------

    /// An HTTPS server for one connection, bound to `host`. It answers any
    /// request with `200` and `ok`. A client that rejects the certificate ends
    /// the connection during the handshake, which the server tolerates.
    fn https_server(host: &str) -> (u16, thread::JoinHandle<()>) {
        let listener = TcpListener::bind((host, 0)).unwrap();
        let port = listener.local_addr().unwrap().port();
        let server = thread::spawn(move || {
            let (socket, _) = listener.accept().unwrap();
            socket
                .set_read_timeout(Some(Duration::from_secs(5)))
                .unwrap();
            socket
                .set_write_timeout(Some(Duration::from_secs(5)))
                .unwrap();
            let connection = rustls::ServerConnection::new(server_config()).unwrap();
            let mut tls = rustls::StreamOwned::new(connection, socket);
            let mut head = Vec::new();
            let mut byte = [0u8];
            while !head.ends_with(b"\r\n\r\n") {
                match tls.read(&mut byte) {
                    Ok(1) => head.push(byte[0]),
                    _ => return,
                }
            }
            let _ = tls
                .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\nok");
            let _ = tls.flush();
            tls.conn.send_close_notify();
            let _ = tls.flush();
        });
        (port, server)
    }

    /// Send one request with `trust` to a fresh HTTPS server at `host`.
    fn https_get(host: &str, trust: &Trust) -> Result<(Head, StreamingBody), Failure> {
        let (port, server) = https_server(host);
        let options = Options {
            timeout: Some(Duration::from_secs(10)),
            ..STREAM
        };
        let request = get(&format!("https://{host}:{port}/"));
        let config = client_config(trust).unwrap();
        let sent = opened(Exchange::start(
            Pool::leaked(1),
            request,
            Ok(config),
            options,
        ));
        // A rejected certificate may leave the server without a request to read.
        let sent = sent.map(|(head, body)| {
            assert_eq!(drain(&body), b"ok");
            (head, body)
        });
        server.join().unwrap();
        sent
    }

    /// The host and reason of a failed handshake.
    fn failure_of(result: Result<(Head, StreamingBody), Failure>) -> (String, Reason) {
        match result {
            Err(Failure::Tls { host, reason, .. }) => (host, reason),
            Err(Failure::Other(message)) => panic!("expected a TLS failure, got Other({message})"),
            Err(_) => panic!("expected a TLS failure, got another failure"),
            Ok((head, _)) => panic!("expected a TLS failure, got status {}", head.status),
        }
    }

    #[test]
    fn https_uses_the_requested_trust() {
        // Added roots trust the localhost certificate.
        let (head, _) = https_get("localhost", &Trust::AddPem(LOCALHOST_PEM.to_vec())).unwrap();
        assert_eq!(head.status, 200);

        // The default roots do not, and the failure names its cause rather
        // than arriving as `Failure::Other`.
        assert_eq!(
            failure_of(https_get("localhost", &Trust::Bundled)),
            ("localhost".to_string(), Reason::UnknownIssuer)
        );

        let (head, _) = https_get("localhost", &Trust::DangerAcceptInvalidCerts).unwrap();
        assert_eq!(head.status, 200);
    }

    #[test]
    fn https_checks_the_name_the_url_gives() {
        // The certificate is for `localhost` only, so its address does not match,
        // however much the roots are trusted.
        let pem = Trust::AddPem(LOCALHOST_PEM.to_vec());
        assert_eq!(
            failure_of(https_get("127.0.0.1", &pem)),
            ("127.0.0.1".to_string(), Reason::NameMismatch)
        );
        let (head, _) = https_get("127.0.0.1", &Trust::DangerAcceptInvalidCerts).unwrap();
        assert_eq!(head.status, 200);
    }

    #[test]
    fn tls_failures_cross_as_transport_tls_err_or_bad_pem() {
        let host = crate::resources::make_host();

        let error = Failure::Tls {
            host: "::1".into(),
            reason: Reason::Expired,
            detail: "certificate expired".into(),
        }
        .to_roc(&host);
        assert_eq!(error.tag, HttpErrTag::TlsErr);
        let tls_err = unsafe { ManuallyDrop::into_inner(error.payload.tls_err) };
        assert_eq!(tls_err.host.as_str(), "::1");
        assert_eq!(tls_err.reason, TlsReason::Expired);
        assert_eq!(tls_err.detail.as_str(), "certificate expired");
        unsafe {
            tls_err.host.decref(&host);
            tls_err.detail.decref(&host);
        }

        let error = Failure::BadPem("no CERTIFICATE section found".into()).to_roc(&host);
        assert_eq!(error.tag, HttpErrTag::BadPem);
        let message = unsafe { ManuallyDrop::into_inner(error.payload.bad_pem) };
        assert_eq!(message.as_str(), "no CERTIFICATE section found");
        unsafe { message.decref(&host) };

        // The URI's brackets are not part of an IPv6 host.
        let request = |uri: &str| hyper::Request::get(uri).body(Default::default()).unwrap();
        assert_eq!(request_host(&request("https://[::1]:9443/")), "::1");
        assert_eq!(request_host(&request("https://localhost/")), "localhost");
    }

    #[test]
    fn redirect_failures_cross_with_their_payloads() {
        let host = resources::make_host();
        let limit = Failure::RedirectLimitExceeded(7).to_roc(&host);
        assert_eq!(limit.tag, HttpErrTag::RedirectLimitExceeded);
        assert_eq!(unsafe { *limit.payload.redirect_limit_exceeded }, 7);
        let invalid = Failure::InvalidRedirectUrl(ParseErr::PortOutOfRange(70_000)).to_roc(&host);
        assert_eq!(invalid.tag, HttpErrTag::InvalidRedirectUrl);
        let url = unsafe { &invalid.payload.invalid_redirect_url };
        assert_eq!(unsafe { *url.payload.port_out_of_range }, 70_000);
        for (failure, tag) in [
            (
                Failure::AmbiguousRedirectLocation,
                HttpErrTag::AmbiguousRedirectLocation,
            ),
            (Failure::InsecureRedirect, HttpErrTag::InsecureRedirect),
        ] {
            assert_eq!(failure.to_roc(&host).tag, tag);
        }
    }

    // ---- Hosted functions -----------------------------------------------------

    /// Call `http_start` with a GET of `uri` and no timeouts.
    fn hosted_start(
        uri: &str,
        body: CollectOrStream,
        queue: bool,
        trust: Trust,
        host: &RocHost,
    ) -> HostHttpStartResult {
        type TrustTag = AddPemOrBundledOrDangerAcceptInvalidCertsOrSystemTag;
        type TrustPayload = AddPemOrBundledOrDangerAcceptInvalidCertsOrSystemPayload;
        let (tag, payload) = match trust {
            Trust::System => (TrustTag::System, TrustPayload { system: [] }),
            Trust::AddPem(pem) => (
                TrustTag::AddPem,
                TrustPayload {
                    add_pem: ManuallyDrop::new(roc_u8_list_from_slice(&pem, host)),
                },
            ),
            Trust::DangerAcceptInvalidCerts => (
                TrustTag::DangerAcceptInvalidCerts,
                TrustPayload {
                    danger_accept_invalid_certs: [],
                },
            ),
            Trust::Bundled => (TrustTag::Bundled, TrustPayload { bundled: [] }),
        };
        http_start(
            roc_request(3, "", uri, &[], host),
            HostHttpStartArg1 {
                idle_timeout: AfterOrNoTimeout {
                    payload: AfterOrNoTimeoutPayload { no_timeout: [] },
                    tag: AfterOrNoTimeoutTag::NoTimeout,
                },
                max_redirects: 0,
                trust: AddPemOrBundledOrDangerAcceptInvalidCertsOrSystem { payload, tag },
                body,
                queue,
            },
            host,
        )
    }

    fn started(result: HostHttpStartResult) -> *mut u64 {
        assert_eq!(result.tag, HostHttpStartResultTag::Ok);
        unsafe { *result.payload.ok }
    }

    /// The outcome of `handle`, keeping the caller's reference to it.
    fn hosted_result(
        handle: *mut u64,
        host: &RocHost,
    ) -> Result<HostHttpPendingResultOk, HttpErrTag> {
        unsafe { incref_box(handle.cast(), 1) };
        let result = unsafe { http_pending_result(handle, host) };
        match result.tag {
            HostHttpPendingResultResultTag::Ok => Ok(unsafe { *result.payload.ok }),
            HostHttpPendingResultResultTag::Err => {
                let tag = unsafe { result.payload.err.tag };
                unsafe { result.decref(host) };
                Err(tag)
            }
        }
    }

    fn body_of(response: &HostHttpPendingResultOk) -> &'static StreamingBody {
        unsafe { resources::resource_ref::<StreamingBody>(response.body) }
    }

    #[test]
    fn a_whole_response_can_be_asked_for_again() {
        let host = resources::make_host();
        let server = Server::http(|_, stream| answer(stream, 404, "X-Test: yes\r\n", b"body"));
        for queue in [false, true] {
            let uri = server.uri("/");
            let started_result =
                hosted_start(&uri, CollectOrStream::Collect, queue, Trust::Bundled, &host);
            let handle = started(started_result);
            for _ in 0..2 {
                let response = hosted_result(handle, &host).unwrap_or_else(|e| panic!("{e:?}"));
                assert_eq!(response.status, 404);
                assert_eq!(unsafe { *response.content_length.payload.known }, 4);
                let headers = response.headers.as_slice();
                assert!(headers
                    .iter()
                    .any(|header| header._0.as_str() == "x-test" && header._1.as_str() == "yes"));
                assert_eq!(body_of(&response).read_to_end(u64::MAX).unwrap(), "body");
                unsafe { response.decref(&host) };
            }
            resources::release(handle, &host);
        }
        assert_eq!(server.seen().len(), 2);
    }

    #[test]
    fn a_streamed_response_is_one_body_that_outlives_the_request() {
        let host = resources::make_host();
        let (uri, server) = local_server(|mut stream| {
            stream
                .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 1000000\r\n\r\npart")
                .unwrap();
            assert!(peer_closed(&mut stream));
        });
        let start = hosted_start(&uri, CollectOrStream::Stream, true, Trust::Bundled, &host);
        let handle = started(start);
        let first = hosted_result(handle, &host).unwrap_or_else(|e| panic!("{e:?}"));
        let second = hosted_result(handle, &host).unwrap_or_else(|e| panic!("{e:?}"));
        // Neither the request nor the first copy is what keeps it open.
        resources::release(handle, &host);
        unsafe { first.decref(&host) };
        assert_eq!(body_of(&second).read_chunk().unwrap().unwrap(), "part");
        assert!(matches!(reader(body_of(&second)).state, BodyState::Open(_)));
        unsafe { second.decref(&host) };
        server.join().unwrap();

        // A response nobody asked for goes with the request.
        let (uri, server) = local_server(|mut stream| {
            stream
                .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 1000000\r\n\r\npart")
                .unwrap();
            assert!(peer_closed(&mut stream));
        });
        let start = hosted_start(&uri, CollectOrStream::Stream, true, Trust::Bundled, &host);
        let handle = started(start);
        let exchange = unsafe { resources::resource_ref::<Exchange>(handle) };
        runtime::handle().block_on(poll_fn(|cx| exchange.poll_ready(cx)));
        resources::release(handle, &host);
        server.join().unwrap();
    }

    #[test]
    fn a_pending_signal_stops_a_blocking_send_before_it_starts() {
        let host = resources::make_host();
        let server = Server::http(|_, stream| ok(stream));
        let uri = server.uri("/");
        let signal = PendingSignal::new();
        let blocking = hosted_start(&uri, CollectOrStream::Collect, false, Trust::Bundled, &host);
        assert_eq!(blocking.tag, HostHttpStartResultTag::Err);
        assert_eq!(unsafe { blocking.payload.err.tag }, HttpErrTag::Interrupted);
        thread::sleep(Duration::from_millis(50));
        assert_eq!(server.connections(), 0);

        // `start!` sends, and only its wait is interrupted.
        let start = hosted_start(&uri, CollectOrStream::Collect, true, Trust::Bundled, &host);
        let handle = started(start);
        assert_eq!(
            hosted_result(handle, &host).err(),
            Some(HttpErrTag::Interrupted)
        );
        drop(signal);
        let response = hosted_result(handle, &host).unwrap_or_else(|e| panic!("{e:?}"));
        unsafe { response.decref(&host) };
        resources::release(handle, &host);
        assert_eq!(server.log(), ["GET / 0"]);
    }

    #[test]
    fn the_trust_reaches_the_connection_and_a_bad_pem_reaches_none() {
        let host = resources::make_host();
        let server = Server::https(|_, stream| ok(stream));
        let pem = || Trust::AddPem(LOCALHOST_PEM.to_vec());
        let bad = || Trust::AddPem(b"not a certificate".to_vec());
        // The PEM is reported for plain HTTP too, so a bad CA file does not hide behind it.
        for (uri, trust, expected) in [
            (server.uri("/"), pem(), None),
            (server.uri("/"), Trust::Bundled, Some(HttpErrTag::TlsErr)),
            (server.uri("/"), bad(), Some(HttpErrTag::BadPem)),
            (
                "http://127.0.0.1:1/".into(),
                bad(),
                Some(HttpErrTag::BadPem),
            ),
        ] {
            for queue in [false, true] {
                let connections = server.connections();
                let trust = trust.clone();
                let start = hosted_start(&uri, CollectOrStream::Stream, queue, trust, &host);
                let handle = started(start);
                for _ in 0..2 {
                    match hosted_result(handle, &host) {
                        Ok(response) => {
                            assert_eq!((response.status, expected), (200, None));
                            unsafe { response.decref(&host) };
                        }
                        Err(tag) => assert_eq!(Some(tag), expected),
                    }
                }
                resources::release(handle, &host);
                if expected == Some(HttpErrTag::BadPem) {
                    assert_eq!(server.connections(), connections);
                }
            }
        }
    }
}
