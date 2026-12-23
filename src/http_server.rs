//! The HTTP server behind `HttpServer`.
//!
//! One background thread runs every connection as a task: it accepts, reads
//! whole requests, and sends responses and files. Roc runs on its own thread
//! and meets the connections at a queue. `next` takes one complete request,
//! `reply` hands the answer back to the connection waiting for it. A client
//! can therefore only ever hold up its own task.
use crate::roc_platform_abi::*;
use crate::static_files::{self, Lookup};
use crate::{resources, roc_host, roc_u8_list_from_slice};
use bytes::{Bytes, BytesMut};
use core::mem::ManuallyDrop;
use http_body_util::BodyExt;
use hyper::header::{self, HeaderName, HeaderValue};
use hyper::{Method, StatusCode};
use hyper_util::rt::{TokioIo, TokioTimer};
use std::collections::VecDeque;
use std::convert::Infallible;
use std::fs::File;
use std::future::Future;
use std::io::{self, Read, Seek, SeekFrom};
use std::path::PathBuf;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, OnceLock, PoisonError};
use std::task::{ready, Context, Poll};
use std::time::Duration;
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{oneshot, watch, Notify};
use tokio::task::{JoinHandle, JoinSet};

type ListenOk = HostHttpServerListenOk;
type RocRequest = HostHttpServerNextOk;
type RocResponse = AnonStructBe6bcbc15f8a1360;
type RocHeader = HostHttpStartArg0Headers;

/// The most connections open at once, where descriptors allow.
const MAX_CONNECTIONS: u64 = 512;
/// Where hyper stops reading an incomplete head, request line included. A
/// little more passes if it arrives complete in one read. The number of fields
/// has hyper's own limit, 100.
const MAX_HEADER_BYTES: usize = 64 * 1024;
/// How long a caught signal lets an error message wait for a blocked stderr.
const LOG_GRACE: Duration = Duration::from_secs(1);
/// How long resolving and binding the address may take.
const BIND_TIMEOUT_NANOS: u64 = 10_000_000_000;
/// How long responses being sent may take to finish once the server stops.
const STOP_GRACE: Duration = Duration::from_secs(1);
/// How long to wait for the client to close after a response that ended the
/// connection.
const LINGER: Duration = Duration::from_secs(1);
/// How much the system may buffer for one client. `ClientIo` sees progress only
/// when a good part of this has drained, so with the megabytes some systems
/// grow it to, a slow but steady client would look stalled.
const SEND_BUFFER: usize = 128 * 1024;
/// How much of a file is read, and held for a slow client, at a time.
const FILE_CHUNK: u64 = 128 * 1024;

type Response = hyper::Response<Body>;

/// The runtime every server shares. Its thread is never joined, for the
/// reasons given on `TOKIO_RUNTIME` in `src/http.rs`; dropping a `Server` waits
/// for that server's own tasks instead.
fn runtime() -> io::Result<&'static tokio::runtime::Handle> {
    static HANDLE: OnceLock<tokio::runtime::Handle> = OnceLock::new();
    if let Some(handle) = HANDLE.get() {
        return Ok(handle);
    }
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_io()
        .enable_time()
        // For file work only.
        .max_blocking_threads(32)
        .build()?;
    let handle = runtime.handle().clone();
    std::thread::Builder::new()
        .name("roc-http-server".into())
        .spawn(move || runtime.block_on(std::future::pending::<()>()))?;
    Ok(HANDLE.get_or_init(|| handle))
}

#[derive(Clone, Copy)]
struct Limits {
    client_timeout: Duration,
    max_body_bytes: u64,
    connections: usize,
}

/// How many connections to accept when the process may have `descriptors` open.
/// A connection sending a file has two. So the server takes at most half of
/// them and leaves the rest to the program, which may be an HTTP client too.
fn connections_for(descriptors: u64) -> usize {
    (descriptors.saturating_sub(64) / 4).clamp(1, MAX_CONNECTIONS) as usize
}

#[cfg(unix)]
fn max_descriptors() -> u64 {
    let mut limit = libc::rlimit {
        rlim_cur: 0,
        rlim_max: 0,
    };
    match unsafe { libc::getrlimit(libc::RLIMIT_NOFILE, &mut limit) } {
        0 => limit.rlim_cur,
        _ => 256,
    }
}

/// Windows has no such limit for sockets and file handles.
#[cfg(windows)]
fn max_descriptors() -> u64 {
    u64::MAX
}

/// A request that has arrived in full.
#[derive(Debug)]
struct Request {
    method: String,
    /// The path and query, normalized by `normalize_target`.
    target: String,
    headers: Vec<(String, String)>,
    body: Bytes,
}

enum Reply {
    Respond(Response),
    ServeDir(PathBuf),
}

/// A request and where its answer goes. Dropping it unanswered is a `503`.
pub(crate) struct Exchange {
    request: Request,
    reply: oneshot::Sender<Reply>,
}

/// Complete requests waiting for Roc. A connection has at most one, and its
/// `Place` takes it out again if the connection ends first, so the queue and
/// the bodies in it are bounded by the connections that are open.
#[derive(Default)]
struct Queue {
    waiting: Mutex<Waiting>,
    arrived: Notify,
}

#[derive(Default)]
struct Waiting {
    exchanges: VecDeque<(u64, Exchange)>,
    next_id: u64,
    closed: bool,
}

/// A connection's place in the queue, given up when this is dropped.
struct Place<'a> {
    queue: &'a Queue,
    id: u64,
}

impl Queue {
    fn waiting(&self) -> MutexGuard<'_, Waiting> {
        self.waiting.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn push(&self, exchange: Exchange) -> Place<'_> {
        let mut waiting = self.waiting();
        let id = waiting.next_id;
        waiting.next_id += 1;
        if !waiting.closed {
            waiting.exchanges.push_back((id, exchange));
        }
        drop(waiting);
        self.arrived.notify_one();
        Place { queue: self, id }
    }

    /// Only one task may wait at a time.
    async fn pop(&self) -> Exchange {
        loop {
            let first = self.waiting().exchanges.pop_front();
            if let Some((_, exchange)) = first {
                return exchange;
            }
            self.arrived.notified().await;
        }
    }

    /// Leave every waiting and later request unanswered.
    fn close(&self) {
        let mut waiting = self.waiting();
        waiting.closed = true;
        waiting.exchanges.clear();
    }
}

impl Drop for Place<'_> {
    fn drop(&mut self) {
        let mut waiting = self.queue.waiting();
        waiting.exchanges.retain(|(id, _)| *id != self.id);
    }
}

/// The resource behind a `Resource.HttpServer` handle.
pub(crate) struct Server {
    port: u16,
    queue: Arc<Queue>,
    /// The request that `next` returned last: where its answer goes, and its
    /// method and path for an error message.
    current: Option<(oneshot::Sender<Reply>, String)>,
    /// Dropping it tells every task to stop.
    stop: Option<watch::Sender<()>>,
    /// Ends once every task of this server has.
    acceptor: Option<JoinHandle<()>>,
}

impl Server {
    fn listen(host: String, port: u16, limits: Limits) -> io::Result<Self> {
        let listener = crate::listener::bind(host, port, BIND_TIMEOUT_NANOS)?;
        let port = listener.local_addr()?.port();
        let runtime = runtime()?;
        let listener = {
            let _context = runtime.enter();
            TcpListener::from_std(listener)?
        };
        let queue = Arc::new(Queue::default());
        let (stop, stopped) = watch::channel(());
        Ok(Self {
            port,
            queue: queue.clone(),
            current: None,
            stop: Some(stop),
            acceptor: Some(runtime.spawn(accept(listener, queue, limits, stopped))),
        })
    }

    /// Wait for a request, or `None` once a caught signal is pending.
    fn next(&mut self) -> Option<Request> {
        self.current = None;
        let runtime = runtime().expect("the runtime started with the server");
        let Exchange { request, reply } = runtime.block_on(async {
            tokio::select! {
                biased;
                _ = crate::signals::cancelled() => None,
                exchange = self.queue.pop() => Some(exchange),
            }
        })?;
        let path = request.target.split('?').next().unwrap_or_default();
        self.current = Some((reply, format!("{} {path}", request.method)));
        Some(request)
    }

    /// Answer the request that `next` returned last.
    fn reply(&mut self, reply: Reply) {
        if let Some((sender, _)) = self.current.take() {
            // An error means the client has gone.
            let _ = sender.send(reply);
        }
    }

    /// Answer it with a bare `500`, and describe the problem on stderr.
    fn fail(&mut self, problem: &str) {
        let Some((sender, request)) = self.current.take() else {
            return;
        };
        let _ = sender.send(Reply::Respond(plain(StatusCode::INTERNAL_SERVER_ERROR)));
        // Nowhere is left to report that stderr does not work.
        let _ = crate::native_stdio::line_despite_signal(
            crate::native_stdio::Stream::Stderr,
            printable(&format!("{request} failed: {problem}")).as_bytes(),
            LOG_GRACE,
        );
    }
}

/// Keep text from a client, which an error can quote, from starting a new line
/// or controlling the terminal.
fn printable(text: &str) -> String {
    let mut printable = String::with_capacity(text.len());
    for character in text.chars() {
        if character.is_control() {
            printable.extend(character.escape_default());
        } else {
            printable.push(character);
        }
    }
    printable
}

impl Drop for Server {
    fn drop(&mut self) {
        self.stop = None;
        self.current = None;
        self.queue.close();
        // Afterwards the port is free and nothing is written any more. The
        // acceptor bounds this wait by `STOP_GRACE`.
        if let (Some(acceptor), Ok(runtime)) = (self.acceptor.take(), runtime()) {
            let _ = runtime.block_on(acceptor);
        }
    }
}

async fn accept(
    listener: TcpListener,
    queue: Arc<Queue>,
    limits: Limits,
    mut stopped: watch::Receiver<()>,
) {
    let mut connections = JoinSet::new();
    loop {
        tokio::select! {
            biased;
            _ = stopped.changed() => break,
            Some(_) = connections.join_next() => {}
            accepted = listener.accept(), if connections.len() < limits.connections => match accepted {
                Ok((stream, _)) => {
                    connections.spawn(serve(stream, queue.clone(), limits, stopped.clone()));
                }
                // Either one client gave up early or the process is out of
                // descriptors, which a retry at once would only spin on.
                Err(_) => tokio::time::sleep(Duration::from_millis(50)).await,
            },
        }
    }
    drop(listener);
    let _ = tokio::time::timeout(STOP_GRACE, async {
        while connections.join_next().await.is_some() {}
    })
    .await;
    connections.shutdown().await;
}

/// Run one connection until either side closes it or the server stops.
async fn serve(
    stream: TcpStream,
    queue: Arc<Queue>,
    limits: Limits,
    mut stopped: watch::Receiver<()>,
) {
    let _ = stream.set_nodelay(true);
    let _ = socket2::SockRef::from(&stream).set_send_buffer_size(SEND_BUFFER);
    let used = Arc::new(AtomicBool::new(false));
    let service = hyper::service::service_fn({
        let used = used.clone();
        move |request| {
            used.store(true, Ordering::Relaxed);
            let queue = queue.clone();
            Box::pin(async move { Ok::<_, Infallible>(answer(request, &queue, limits).await) })
        }
    });
    let mut connection = hyper::server::conn::http1::Builder::new()
        .timer(TokioTimer::new())
        .header_read_timeout(limits.client_timeout)
        .max_buf_size(MAX_HEADER_BYTES)
        .serve_connection(
            ClientIo {
                io: TokioIo::new(stream),
                timeout: limits.client_timeout,
                blocked: None,
            },
            service,
        );

    let finished = tokio::select! {
        result = std::future::poll_fn(|cx| connection.poll_without_shutdown(cx)) => Some(result),
        _ = stopped.changed() => None,
    };
    let result = match finished {
        Some(result) => result,
        // Browsers open connections ahead of need. One that never sent a
        // request has nothing to finish.
        None if !used.load(Ordering::Relaxed) => return,
        None => {
            Pin::new(&mut connection).graceful_shutdown();
            std::future::poll_fn(|cx| connection.poll_without_shutdown(cx)).await
        }
    };
    if result.is_err_and(|error| !error.is_parse() && !error.is_timeout()) {
        return;
    }

    // Closing a socket that has unread input, such as the body of a rejected
    // upload, resets it, and the client can lose the response. So announce the
    // end and discard input until the client closes.
    let mut stream = connection.into_parts().io.io.into_inner();
    if tokio::io::AsyncWriteExt::shutdown(&mut stream)
        .await
        .is_ok()
    {
        let discard = async {
            let mut buffer = [0; 4096];
            while let Ok(1..) = tokio::io::AsyncReadExt::read(&mut stream, &mut buffer).await {}
        };
        tokio::select! {
            _ = tokio::time::timeout(LINGER, discard) => {}
            _ = stopped.changed() => {}
        }
    }
}

/// A socket on which writing fails once the client has accepted nothing for
/// `timeout`. Hyper bounds reading the headers and `read_body` the body.
struct ClientIo {
    io: TokioIo<TcpStream>,
    timeout: Duration,
    blocked: Option<Pin<Box<tokio::time::Sleep>>>,
}

impl ClientIo {
    fn bounded<T>(
        &mut self,
        cx: &mut Context<'_>,
        progress: Poll<io::Result<T>>,
    ) -> Poll<io::Result<T>> {
        if progress.is_ready() {
            self.blocked = None;
            return progress;
        }
        let timeout = self.timeout;
        let blocked = self
            .blocked
            .get_or_insert_with(|| Box::pin(tokio::time::sleep(timeout)));
        ready!(blocked.as_mut().poll(cx));
        Poll::Ready(Err(io::ErrorKind::TimedOut.into()))
    }
}

impl hyper::rt::Read for ClientIo {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buffer: hyper::rt::ReadBufCursor<'_>,
    ) -> Poll<io::Result<()>> {
        Pin::new(&mut self.io).poll_read(cx, buffer)
    }
}

impl hyper::rt::Write for ClientIo {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buffer: &[u8],
    ) -> Poll<io::Result<usize>> {
        let progress = Pin::new(&mut self.io).poll_write(cx, buffer);
        self.bounded(cx, progress)
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.io).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.io).poll_shutdown(cx)
    }

    fn is_write_vectored(&self) -> bool {
        self.io.is_write_vectored()
    }

    fn poll_write_vectored(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buffers: &[io::IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        let progress = Pin::new(&mut self.io).poll_write_vectored(cx, buffers);
        self.bounded(cx, progress)
    }
}

/// Answer one request: read it, pass it to Roc, and carry out the reply.
async fn answer(
    request: hyper::Request<hyper::body::Incoming>,
    queue: &Queue,
    limits: Limits,
) -> Response {
    let (parts, body) = request.into_parts();
    let Some(framing) = framing(&parts) else {
        let mut response = plain(StatusCode::BAD_REQUEST);
        close_after(&mut response);
        return response;
    };
    let mut response = answer_framed(parts, body, queue, limits).await;
    if framing == Framing::Chunked {
        close_after(&mut response);
    }
    response
}

#[derive(PartialEq, Eq)]
enum Framing {
    Plain,
    Chunked,
}

/// Refuse (`None`) a request that a proxy in front could understand differently,
/// and with it where the next one starts or which site it is for.
///
/// Hyper drops a `Content-Length` that follows a `Transfer-Encoding`, so having
/// both cannot always be told. A chunked request is therefore always the last
/// on its connection, which leaves nothing to disagree about.
fn framing(parts: &hyper::http::request::Parts) -> Option<Framing> {
    let hosts = parts.headers.get_all(header::HOST).iter().count();
    if hosts > 1 || (hosts == 0 && parts.version == hyper::Version::HTTP_11) {
        return None;
    }
    if !parts.headers.contains_key(header::TRANSFER_ENCODING) {
        return Some(Framing::Plain);
    }
    (!parts.headers.contains_key(header::CONTENT_LENGTH)).then_some(Framing::Chunked)
}

fn close_after(response: &mut Response) {
    let close = HeaderValue::from_static("close");
    response.headers_mut().insert(header::CONNECTION, close);
}

async fn answer_framed(
    parts: hyper::http::request::Parts,
    body: hyper::body::Incoming,
    queue: &Queue,
    limits: Limits,
) -> Response {
    let target = parts
        .uri
        .path_and_query()
        .and_then(|target| normalize_target(target.as_str()));
    let Some(target) = target else {
        return plain(StatusCode::BAD_REQUEST);
    };
    let body = match read_body(body, limits).await {
        Ok(body) => body,
        Err(status) => return plain(status),
    };
    let headers = parts
        .headers
        .iter()
        .map(|(name, value)| {
            let value = String::from_utf8_lossy(value.as_bytes());
            (name.as_str().to_owned(), value.into_owned())
        })
        .collect();
    let request = Request {
        method: parts.method.as_str().to_owned(),
        target: target.clone(),
        headers,
        body,
    };

    let (sender, reply) = oneshot::channel();
    let place = queue.push(Exchange {
        request,
        reply: sender,
    });
    let reply = reply.await;
    drop(place);
    match reply {
        Ok(Reply::Respond(response)) => response,
        Ok(Reply::ServeDir(directory)) => {
            serve_dir(directory, &parts.method, target, &parts.headers).await
        }
        // The server is stopping.
        Err(_) => plain(StatusCode::SERVICE_UNAVAILABLE),
    }
}

async fn read_body(
    mut body: impl hyper::body::Body<Data = Bytes> + Unpin,
    limits: Limits,
) -> Result<Bytes, StatusCode> {
    // A declared length needs no reading to be too large.
    if body.size_hint().lower() > limits.max_body_bytes {
        return Err(StatusCode::PAYLOAD_TOO_LARGE);
    }
    // One buffer, because keeping the frames would cost far more than their
    // contents when a client sends them a byte at a time.
    let read = async {
        let mut bytes = BytesMut::new();
        while let Some(frame) = body.frame().await {
            let frame = frame.map_err(|_| StatusCode::BAD_REQUEST)?;
            let Ok(data) = frame.into_data() else {
                continue;
            };
            if (bytes.len() + data.len()) as u64 > limits.max_body_bytes {
                return Err(StatusCode::PAYLOAD_TOO_LARGE);
            }
            bytes.extend_from_slice(&data);
        }
        Ok(bytes.freeze())
    };
    tokio::time::timeout(limits.client_timeout, read)
        .await
        .unwrap_or(Err(StatusCode::REQUEST_TIMEOUT))
}

/// Give every spelling of a path one form, so that a handler can compare it:
/// a byte is literal if a path may hold it so (RFC 3986 `pchar`), and
/// otherwise escaped with uppercase digits. An escaped `/` stays escaped, since
/// it is not a separator.
///
/// The query keeps its escapes, which its own syntax gives meaning (`%26` is not
/// `&`). Only what `Url` would reject is escaped, including a `%` that starts no
/// escape.
///
/// `None` if the target is not an absolute path or an escape in it is malformed.
fn normalize_target(target: &str) -> Option<String> {
    if !target.starts_with('/') {
        return None;
    }
    let (path, query) = match target.split_once('?') {
        Some((path, query)) => (path, Some(query)),
        None => (target, None),
    };
    let mut normalized = String::with_capacity(target.len());
    for (index, name) in path.split('/').enumerate() {
        if index > 0 {
            normalized.push('/');
        }
        for byte in static_files::percent_decode(name)? {
            let literal = byte.is_ascii_alphanumeric() || b"-._~!$&'()*+,;=:@".contains(&byte);
            push_byte(&mut normalized, byte, literal);
        }
    }
    if let Some(query) = query {
        normalized.push('?');
        let bytes = query.as_bytes();
        for (index, &byte) in bytes.iter().enumerate() {
            let literal = match byte {
                b'%' => matches!(bytes.get(index + 1..index + 3), Some(digits)
                    if digits.iter().all(u8::is_ascii_hexdigit)),
                _ => byte.is_ascii_graphic() && !b"\"<>\\^`{|}#".contains(&byte),
            };
            push_byte(&mut normalized, byte, literal);
        }
    }
    Some(normalized)
}

fn push_byte(target: &mut String, byte: u8, literal: bool) {
    use std::fmt::Write;
    if literal {
        target.push(char::from(byte));
    } else {
        let _ = write!(target, "%{byte:02X}");
    }
}

async fn serve_dir(
    directory: PathBuf,
    method: &Method,
    target: String,
    headers: &hyper::HeaderMap,
) -> Response {
    if method != Method::GET && method != Method::HEAD {
        let mut response = plain(StatusCode::METHOD_NOT_ALLOWED);
        let allow = HeaderValue::from_static("GET, HEAD");
        response.headers_mut().insert(header::ALLOW, allow);
        return response;
    }
    let path_len = target.find('?').unwrap_or(target.len());
    let looked_up = tokio::task::spawn_blocking({
        let path = target[..path_len].to_owned();
        move || static_files::lookup(&directory, &path)
    })
    .await;
    match looked_up {
        Ok(Ok(Lookup::File(found))) => file_response(found, method, headers),
        Ok(Ok(Lookup::MissingSlash)) => {
            let location = format!("{}/{}", &target[..path_len], &target[path_len..]);
            let mut response = plain(StatusCode::MOVED_PERMANENTLY);
            match HeaderValue::from_str(&location) {
                Ok(location) => response.headers_mut().insert(header::LOCATION, location),
                Err(_) => return plain(StatusCode::BAD_REQUEST),
            };
            response
        }
        Ok(Ok(Lookup::NotFound)) => plain(StatusCode::NOT_FOUND),
        Ok(Err(_)) | Err(_) => plain(StatusCode::INTERNAL_SERVER_ERROR),
    }
}

fn file_response(
    mut found: static_files::Found,
    method: &Method,
    request: &hyper::HeaderMap,
) -> Response {
    let builder = hyper::Response::builder()
        .header(header::CACHE_CONTROL, "no-cache")
        .header(header::ACCEPT_RANGES, "bytes")
        .header(header::X_CONTENT_TYPE_OPTIONS, "nosniff");
    let builder = match &found.etag {
        Some(etag) => builder.header(header::ETAG, etag),
        None => builder,
    };
    let sent = |name| request.get(name).and_then(|value| value.to_str().ok());

    if let Some(etag) = &found.etag {
        let same = |tag: &str| tag == "*" || tag.trim_start_matches("W/") == etag;
        let mut known = request
            .get_all(header::IF_NONE_MATCH)
            .iter()
            .filter_map(|line| line.to_str().ok())
            .flat_map(|line| line.split(','));
        if known.any(|tag| same(tag.trim())) {
            return builder
                .status(StatusCode::NOT_MODIFIED)
                .body(Body::Empty)
                .expect("constant headers");
        }
    }

    let builder = builder.header(header::CONTENT_TYPE, found.content_type);
    // A range of a file that has changed since the client saw it would not fit
    // the parts it already has.
    let current = sent(header::IF_RANGE).is_none_or(|tag| Some(tag) == found.etag.as_deref());
    let range = sent(header::RANGE)
        // Ranges are defined for GET only.
        .filter(|_| current && method == Method::GET)
        .map_or(Range::Whole, |range| parse_range(range, found.len));
    let len = found.len;
    let (builder, start, left) = match range {
        Range::Whole => (builder, 0, len),
        Range::Part { first, last } => (
            builder
                .status(StatusCode::PARTIAL_CONTENT)
                .header(header::CONTENT_RANGE, format!("bytes {first}-{last}/{len}")),
            first,
            last - first + 1,
        ),
        Range::Unsatisfiable => {
            let mut response = plain(StatusCode::RANGE_NOT_SATISFIABLE);
            if let Ok(range) = HeaderValue::from_str(&format!("bytes */{len}")) {
                response.headers_mut().insert(header::CONTENT_RANGE, range);
            }
            return response;
        }
    };
    // Sets the position only; it does not read.
    if start > 0 && found.file.seek(SeekFrom::Start(start)).is_err() {
        return plain(StatusCode::INTERNAL_SERVER_ERROR);
    }
    builder
        .body(Body::File(FileBody {
            source: Some(found.file),
            reading: None,
            left,
        }))
        .expect("generated headers are valid")
}

#[derive(Debug, PartialEq, Eq)]
enum Range {
    Whole,
    /// Both ends included.
    Part {
        first: u64,
        last: u64,
    },
    Unsatisfiable,
}

/// A header that is malformed or asks for several ranges is ignored, as HTTP
/// allows.
fn parse_range(range: &str, len: u64) -> Range {
    let parse = || {
        let (first, last) = range.strip_prefix("bytes=")?.trim().split_once('-')?;
        let number = |text: &str| {
            let digits = !text.is_empty() && text.bytes().all(|byte| byte.is_ascii_digit());
            digits.then(|| text.parse().unwrap_or(u64::MAX))
        };
        Some(match (number(first), number(last)) {
            (Some(first), Some(last)) if first <= last => (first, last.min(len.saturating_sub(1))),
            (Some(first), None) if last.is_empty() => (first, len.saturating_sub(1)),
            // The final `last` bytes. Zero of them start at the end.
            (None, Some(last)) if first.is_empty() => {
                (len.saturating_sub(last), len.saturating_sub(1))
            }
            _ => return None,
        })
    };
    match parse() {
        None => Range::Whole,
        Some((first, _)) if first >= len => Range::Unsatisfiable,
        Some((first, last)) => Range::Part { first, last },
    }
}

/// A response the server makes itself.
fn plain(status: StatusCode) -> Response {
    hyper::Response::builder()
        .status(status)
        .header(header::CONTENT_TYPE, "text/plain; charset=utf-8")
        .body(Body::Bytes(Bytes::from(format!("{status}\n"))))
        .expect("constant headers")
}

/// Check and convert a response made in Roc. `Err` says what is wrong with it.
fn custom_response<'a>(
    status: u16,
    headers: impl Iterator<Item = (&'a str, &'a str)>,
    body: &[u8],
) -> Result<Response, String> {
    let status = StatusCode::from_u16(status)
        .ok()
        .filter(|status| !status.is_informational())
        .ok_or_else(|| format!("the response has the invalid status {status}"))?;
    let bodiless = matches!(
        status,
        StatusCode::NO_CONTENT | StatusCode::RESET_CONTENT | StatusCode::NOT_MODIFIED
    );
    let mut response = hyper::Response::new(if body.is_empty() || bodiless {
        Body::Empty
    } else {
        Body::Bytes(Bytes::copy_from_slice(body))
    });
    *response.status_mut() = status;
    for (name, value) in headers {
        let invalid = || format!("the response has the invalid header {name:?}: {value:?}");
        let name = HeaderName::from_bytes(name.as_bytes()).map_err(|_| invalid())?;
        let value = HeaderValue::from_str(value).map_err(|_| invalid())?;
        // How the body is framed is up to hyper.
        let framing = [
            header::CONTENT_LENGTH,
            header::TRANSFER_ENCODING,
            header::CONNECTION,
        ];
        if !framing.contains(&name) {
            response.headers_mut().append(name, value);
        }
    }
    if matches!(response.body(), Body::Bytes(_)) {
        response
            .headers_mut()
            .entry(header::CONTENT_TYPE)
            .or_insert(HeaderValue::from_static("text/plain; charset=utf-8"));
    }
    Ok(response)
}

enum Body {
    Empty,
    Bytes(Bytes),
    File(FileBody),
}

/// The file, handed back, and what was read from it.
type FileChunk = (File, Vec<u8>);

/// A file sent in chunks, each read once the client has room for it.
struct FileBody {
    /// `None` while `reading` has it.
    source: Option<File>,
    reading: Option<JoinHandle<io::Result<FileChunk>>>,
    /// How much of the response is still to come, including `reading`.
    left: u64,
}

impl hyper::body::Body for Body {
    type Data = Bytes;
    type Error = io::Error;

    fn poll_frame(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<io::Result<hyper::body::Frame<Bytes>>>> {
        let this = self.get_mut();
        let chunk = match this {
            Body::Empty => return Poll::Ready(None),
            Body::Bytes(bytes) => std::mem::take(bytes),
            Body::File(file) => match ready!(file.poll_chunk(cx)) {
                Ok(chunk) => chunk,
                Err(error) => {
                    // The promised length cannot be met, so the error makes
                    // hyper drop the connection.
                    *this = Body::Empty;
                    return Poll::Ready(Some(Err(error)));
                }
            },
        };
        Poll::Ready((!chunk.is_empty()).then(|| Ok(hyper::body::Frame::data(chunk))))
    }

    fn is_end_stream(&self) -> bool {
        self.size_hint().exact() == Some(0)
    }

    fn size_hint(&self) -> hyper::body::SizeHint {
        hyper::body::SizeHint::with_exact(match self {
            Body::Empty => 0,
            Body::Bytes(bytes) => bytes.len() as u64,
            Body::File(file) => file.left,
        })
    }
}

impl FileBody {
    /// The next chunk, empty at the end.
    fn poll_chunk(&mut self, cx: &mut Context<'_>) -> Poll<io::Result<Bytes>> {
        if let Some(mut file) = self.source.take_if(|_| self.left > 0) {
            let size = self.left.min(FILE_CHUNK) as usize;
            self.reading = Some(tokio::task::spawn_blocking(move || {
                let mut chunk = vec![0; size];
                // Fails if the file has become shorter.
                file.read_exact(&mut chunk)?;
                Ok((file, chunk))
            }));
        }
        let Some(reading) = &mut self.reading else {
            return Poll::Ready(Ok(Bytes::new()));
        };
        let (file, chunk) = ready!(Pin::new(reading).poll(cx)).map_err(io::Error::other)??;
        self.reading = None;
        self.source = Some(file);
        self.left -= chunk.len() as u64;
        Poll::Ready(Ok(chunk.into()))
    }
}

#[no_mangle]
pub extern "C" fn hosted_http_server_listen(
    address: RocStr,
    port: u16,
    client_timeout_nanos: u64,
    max_body_bytes: u64,
) -> HostHttpServerListenResult {
    let roc_host = roc_host();
    let name = address.as_str().to_owned();
    unsafe { address.decref(roc_host) };
    let limits = Limits {
        // Far enough away, and safe to add to any clock.
        client_timeout: Duration::from_nanos(client_timeout_nanos)
            .min(Duration::from_secs(365 * 24 * 60 * 60)),
        max_body_bytes,
        connections: connections_for(max_descriptors()),
    };
    let listening = Server::listen(name, port, limits).and_then(|server| {
        let port = server.port;
        Ok((resources::box_resource(server, roc_host)?, port))
    });
    match listening {
        Ok((server, port)) => HostHttpServerListenResult {
            tag: HostHttpServerListenResultTag::Ok,
            payload: HostHttpServerListenResultPayload {
                ok: ManuallyDrop::new(ListenOk { server, port }),
            },
        },
        Err(error) => HostHttpServerListenResult {
            tag: HostHttpServerListenResultTag::Err,
            payload: HostHttpServerListenResultPayload {
                err: ManuallyDrop::new(crate::tcp::tcp_io_err(error, roc_host)),
            },
        },
    }
}

/// TODO(server): the body of a `Stream` reply.
pub(crate) struct BodyWriter;

#[no_mangle]
pub extern "C" fn hosted_http_server_next(handle: *mut u64) -> HostHttpServerNextResult {
    let roc_host = roc_host();
    let _ = (handle, roc_host);
    todo!("exchanges")
}

#[no_mangle]
pub extern "C" fn hosted_http_exchange_reply(_handle: *mut u64, _reply: FailOrRespondOrServeDir) {
    todo!("exchanges")
}

#[no_mangle]
pub extern "C" fn hosted_http_exchange_spawn(
    _scope: *mut u64,
    _handle: *mut u64,
    _body: RocErasedCallable,
) {
    todo!("HttpServer.start!: use `crate::task::spawn`")
}

#[no_mangle]
pub extern "C" fn hosted_http_exchange_stream(
    _handle: *mut u64,
    _response: RocResponse,
) -> HostHttpExchangeStreamResult {
    todo!("Stream")
}

#[no_mangle]
pub extern "C" fn hosted_http_exchange_upgrade(
    _handle: *mut u64,
    _response: RocResponse,
) -> HostHttpExchangeUpgradeResult {
    todo!("Upgrade")
}

#[no_mangle]
pub extern "C" fn hosted_http_body_write(
    _handle: *mut u64,
    _bytes: RocListWith<u8, false>,
) -> HostHttpBodyWriteResult {
    todo!("Stream")
}

#[no_mangle]
pub extern "C" fn hosted_http_body_end(_handle: *mut u64, _end: CompleteOrCut) {
    todo!("Stream")
}

/* TODO(server): the parts of the former hosted functions, to reuse.
    let request = unsafe { resources::resource_mut::<Server>(handle) }.next();
    resources::release(handle, roc_host);
    let Some(request) = request else {
        return HostHttpServerNextResult {
            tag: HostHttpServerNextResultTag::Err,
            payload: HostHttpServerNextResultPayload { err: [] },
        };
    };
    let headers = unsafe { RocList::<RocHeader>::allocate(request.headers.len(), roc_host) };
    for (index, (name, value)) in request.headers.iter().enumerate() {
        let header = RocHeader {
            _0: RocStr::from_str(name, roc_host),
            _1: RocStr::from_str(value, roc_host),
        };
        unsafe { headers.elements.add(index).write(header) };
    }
    HostHttpServerNextResult {
        tag: HostHttpServerNextResultTag::Ok,
        payload: HostHttpServerNextResultPayload {
            ok: ManuallyDrop::new(RocRequest {
                body: roc_u8_list_from_slice(&request.body, roc_host),
                headers,
                method: RocStr::from_str(&request.method, roc_host),
                uri: RocStr::from_str(&request.target, roc_host),
            }),
        },
    }
}

/// Convert a reply made in Roc. If it is unusable, the `Err` says why.
fn convert_reply(reply: FailOrRespondOrServeDir, roc_host: &RocHost) -> Result<Reply, String> {
    match reply.tag {
        FailOrRespondOrServeDirTag::Fail => {
            let error = ManuallyDrop::into_inner(unsafe { reply.payload.fail });
            let problem = error.as_str().to_owned();
            unsafe { error.decref(roc_host) };
            Err(problem)
        }
        FailOrRespondOrServeDirTag::Respond => {
            let response: RocResponse = ManuallyDrop::into_inner(unsafe { reply.payload.respond });
            let headers = response.headers.as_slice().iter();
            let converted = custom_response(
                response.status,
                headers.map(|header| (header._0.as_str(), header._1.as_str())),
                response.body.as_slice(),
            );
            unsafe { response.decref(roc_host) };
            converted.map(Reply::Respond)
        }
        FailOrRespondOrServeDirTag::ServeDir => {
            let directory = ManuallyDrop::into_inner(unsafe { reply.payload.serve_dir });
            crate::path_from_native(directory, roc_host)
                .map(Reply::ServeDir)
                .map_err(|error| error.to_string())
        }
    }
}

#[no_mangle]
pub extern "C" fn hosted_http_server_reply(handle: *mut u64, reply: FailOrRespondOrServeDir) {
    let roc_host = roc_host();
    let server = unsafe { resources::resource_mut::<Server>(handle) };
    match convert_reply(reply, roc_host) {
        Ok(reply) => server.reply(reply),
        Err(problem) => server.fail(&problem),
    }
    resources::release(handle, roc_host);
}

*/

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Write;
    use std::net::TcpStream;
    use std::time::Instant;

    const LIMITS: Limits = Limits {
        client_timeout: Duration::from_secs(30),
        max_body_bytes: 1000,
        connections: 512,
    };
    /// Far above any expected wait and far below `LIMITS.client_timeout`.
    const SOON: Duration = Duration::from_secs(5);

    /// Far more than the socket buffers hold.
    const BIG: u64 = 1 << 26;

    fn start(limits: Limits) -> Server {
        Server::listen("127.0.0.1".into(), 0, limits).unwrap()
    }

    fn connect(server: &Server) -> TcpStream {
        let stream = TcpStream::connect(("127.0.0.1", server.port)).unwrap();
        stream.set_read_timeout(Some(SOON)).unwrap();
        stream
    }

    fn send(server: &Server, request: &str) -> TcpStream {
        let mut stream = connect(server);
        stream.write_all(request.as_bytes()).unwrap();
        stream
    }

    fn get(server: &Server, path: &str, extra: &str) -> TcpStream {
        send(
            server,
            &format!("GET {path} HTTP/1.1\r\nHost: test\r\nConnection: close\r\n{extra}\r\n"),
        )
    }

    /// Everything until the server closes, split into head and body.
    fn finish(mut stream: TcpStream) -> (String, Vec<u8>) {
        let mut bytes = Vec::new();
        stream.read_to_end(&mut bytes).unwrap();
        let split = bytes
            .windows(4)
            .position(|end| end == b"\r\n\r\n")
            .unwrap_or_else(|| panic!("no response head in {bytes:?}"));
        let body = bytes.split_off(split + 4);
        (String::from_utf8(bytes).unwrap(), body)
    }

    fn eventually(condition: impl Fn() -> bool) {
        let started = Instant::now();
        while !condition() {
            assert!(started.elapsed() < SOON, "still waiting");
            std::thread::sleep(Duration::from_millis(5));
        }
    }

    fn text(body: &str) -> Reply {
        Reply::Respond(custom_response(200, std::iter::empty(), body.as_bytes()).unwrap())
    }

    fn next(server: &mut Server) -> Request {
        server.next().expect("no signal is pending")
    }

    /// What a handler that serves `directory` answers to one GET.
    fn fetch(
        server: &mut Server,
        directory: &std::path::Path,
        path: &str,
        extra: &str,
    ) -> (String, Vec<u8>) {
        let stream = get(server, path, extra);
        next(server);
        server.reply(Reply::ServeDir(directory.into()));
        finish(stream)
    }

    #[test]
    fn a_request_reaches_the_handler_and_its_reply_the_client() {
        let mut server = start(LIMITS);
        let stream = send(
            &server,
            "PURGE /%61pi/caf%c3%a9?q=%2f HTTP/1.1\r\nHost: test\r\nX-A: 1\r\nX-A: 2\r\nConnection: close\r\nContent-Length: 4\r\n\r\nbody",
        );
        let request = next(&mut server);
        assert_eq!(request.method, "PURGE");
        assert_eq!(request.target, "/api/caf%C3%A9?q=%2f");
        assert_eq!(request.body, "body");
        let repeated: Vec<_> = request
            .headers
            .iter()
            .filter(|(name, _)| name == "x-a")
            .collect();
        assert_eq!(repeated.len(), 2);
        server.reply(text("answer"));
        let (head, body) = finish(stream);
        assert!(head.starts_with("HTTP/1.1 200 OK\r\n"), "{head}");
        assert!(head.contains("content-length: 6\r\n"), "{head}");
        assert_eq!(body, b"answer");
    }

    #[test]
    fn idle_slow_and_stalled_clients_do_not_block_others() {
        let directory = tempfile::tempdir().unwrap();
        let big = File::create(directory.path().join("big")).unwrap();
        big.set_len(BIG).unwrap();
        let mut server = start(LIMITS);

        let idle: Vec<_> = (0..50).map(|_| connect(&server)).collect();
        let half_head = send(&server, "GET / HTTP/1.1\r\nHost:");
        let half_body = send(
            &server,
            "POST / HTTP/1.1\r\nHost: test\r\nContent-Length: 9\r\n\r\nhalf",
        );
        // Asks for a gigabyte and never reads it.
        let stalled = get(&server, "/big", "");
        assert_eq!(next(&mut server).target, "/big");
        server.reply(Reply::ServeDir(directory.path().into()));

        let started = Instant::now();
        for _ in 0..20 {
            let quick = get(&server, "/quick", "");
            assert_eq!(next(&mut server).target, "/quick");
            server.reply(text("quick"));
            assert_eq!(finish(quick).1, b"quick");
        }
        assert!(started.elapsed() < SOON);
        drop((idle, half_head, half_body, stalled));
    }

    #[test]
    fn oversized_requests_are_refused_before_the_handler() {
        let mut server = start(LIMITS);
        let too_long = "x".repeat(1001);
        let declared =
            format!("POST / HTTP/1.1\r\nHost: test\r\nContent-Length: 1001\r\n\r\n{too_long}");
        let chunked = format!("POST / HTTP/1.1\r\nHost: test\r\nTransfer-Encoding: chunked\r\n\r\n3e9\r\n{too_long}\r\n0\r\n\r\n");
        for request in [declared, chunked] {
            let (head, _) = finish(send(
                &server,
                &request.replace("Host: test", "Host: test\r\nConnection: close"),
            ));
            assert!(head.starts_with("HTTP/1.1 413 "), "{head}");
        }
        // A client that sends its whole upload before it looks for the response,
        // which is long there by then, still gets it.
        let mut upload = send(
            &server,
            "POST / HTTP/1.1\r\nHost: test\r\nContent-Length: 5000000\r\n\r\n",
        );
        std::thread::sleep(Duration::from_millis(100));
        upload.write_all(&vec![0; 5_000_000]).unwrap();
        let (head, _) = finish(upload);
        assert!(head.starts_with("HTTP/1.1 413 "), "{head}");

        let long_header = format!("X-Long: {}\r\n", "x".repeat(4 * MAX_HEADER_BYTES));
        let (head, _) = finish(get(&server, "/", &long_header));
        assert!(head.starts_with("HTTP/1.1 431 "), "{head}");
        let (head, _) = finish(get(&server, "/%zz", ""));
        assert!(head.starts_with("HTTP/1.1 400 "), "{head}");

        // The limit itself is allowed, and is the first the handler hears of.
        let allowed = send(
            &server,
            &format!("POST /ok HTTP/1.1\r\nHost: test\r\nConnection: close\r\nContent-Length: 1000\r\n\r\n{}", &too_long[1..]),
        );
        let request = next(&mut server);
        assert_eq!((request.target.as_str(), request.body.len()), ("/ok", 1000));
        server.reply(text(""));
        finish(allowed);
    }

    #[test]
    fn slow_clients_are_cut_off() {
        let directory = tempfile::tempdir().unwrap();
        let big = File::create(directory.path().join("big")).unwrap();
        big.set_len(BIG).unwrap();
        let mut server = start(Limits {
            client_timeout: Duration::from_millis(300),
            ..LIMITS
        });

        let mut unread = get(&server, "/big", "");
        next(&mut server);
        server.reply(Reply::ServeDir(directory.path().into()));

        let mut silent = connect(&server);
        assert_eq!(silent.read(&mut [0]).unwrap(), 0);
        let mut half_head = send(&server, "GET / HTTP/1.1\r\nHost:");
        let mut rest = Vec::new();
        half_head.read_to_end(&mut rest).unwrap();
        assert!(!rest.starts_with(b"HTTP/1.1 200"));
        let half_body =
            "POST / HTTP/1.1\r\nHost: test\r\nConnection: close\r\nContent-Length: 9\r\n\r\nhalf";
        let (head, _) = finish(send(&server, half_body));
        assert!(head.starts_with("HTTP/1.1 408 "), "{head}");

        // The download that nobody read stops far short of its length.
        std::thread::sleep(Duration::from_millis(500));
        let mut received = 0;
        let mut buffer = vec![0; 1 << 20];
        while let Ok(count @ 1..) = unread.read(&mut buffer) {
            received += count;
        }
        assert!(received < BIG as usize, "{received}");
    }

    #[test]
    fn files_are_streamed_whole_in_part_or_not_at_all() {
        let directory = tempfile::tempdir().unwrap();
        // Several chunks and a remainder, in a pattern that shows misplacement.
        let bytes: Vec<u8> = (0..1_000_003u32).map(|i| (i * 7 / 5) as u8).collect();
        std::fs::write(directory.path().join("data.PNG"), &bytes).unwrap();
        std::fs::create_dir(directory.path().join("sub")).unwrap();
        let mut server = start(LIMITS);
        let mut fetch = |path: &str, extra: &str| fetch(&mut server, directory.path(), path, extra);

        let (head, body) = fetch("/data.PNG?v=1", "");
        assert!(head.starts_with("HTTP/1.1 200 "), "{head}");
        for header in [
            "content-type: image/png\r\n",
            "content-length: 1000003\r\n",
            "x-content-type-options: nosniff\r\n",
        ] {
            assert!(head.contains(header), "{head}");
        }
        assert!(body == bytes);
        let etag = head
            .split("etag: ")
            .nth(1)
            .unwrap()
            .split("\r\n")
            .next()
            .unwrap()
            .to_owned();

        let (head, body) = fetch("/data.PNG", &format!("If-None-Match: \"x\", W/{etag}\r\n"));
        assert!(
            head.starts_with("HTTP/1.1 304 ") && body.is_empty(),
            "{head}"
        );
        let two_lines = format!("If-None-Match: \"x\"\r\nIf-None-Match: {etag}\r\n");
        let (head, _) = fetch("/data.PNG", &two_lines);
        assert!(head.starts_with("HTTP/1.1 304 "), "{head}");
        let (head, body) = fetch("/data.PNG", "If-None-Match: \"x\"\r\n");
        assert!(head.starts_with("HTTP/1.1 200 ") && body == bytes, "{head}");

        let (head, body) = fetch(
            "/data.PNG",
            &format!("Range: bytes=200000-500000\r\nIf-Range: {etag}\r\n"),
        );
        assert!(head.starts_with("HTTP/1.1 206 "), "{head}");
        assert!(
            head.contains("content-range: bytes 200000-500000/1000003\r\n"),
            "{head}"
        );
        assert!(body == bytes[200_000..=500_000]);
        let (head, body) = fetch("/data.PNG", "Range: bytes=0-1\r\nIf-Range: \"old\"\r\n");
        assert!(head.starts_with("HTTP/1.1 200 ") && body == bytes, "{head}");
        let (head, _) = fetch("/data.PNG", "Range: bytes=1000003-\r\n");
        assert!(head.starts_with("HTTP/1.1 416 "), "{head}");
        assert!(
            head.contains("content-range: bytes */1000003\r\n"),
            "{head}"
        );

        let (head, _) = fetch("/sub?a=1", "");
        assert!(head.starts_with("HTTP/1.1 301 "), "{head}");
        assert!(head.contains("location: /sub/?a=1\r\n"), "{head}");
        let (head, _) = fetch("/../x", "");
        assert!(head.starts_with("HTTP/1.1 404 "), "{head}");
    }

    #[test]
    fn head_has_the_headers_of_get_and_other_methods_are_refused() {
        let directory = tempfile::tempdir().unwrap();
        std::fs::write(directory.path().join("a.txt"), "hello").unwrap();
        let mut server = start(LIMITS);
        for (method, reply, expected) in [
            ("HEAD", Reply::ServeDir(directory.path().into()), "200"),
            ("HEAD", text("hello"), "200"),
            ("POST", Reply::ServeDir(directory.path().into()), "405"),
        ] {
            let stream = send(
                &server,
                &format!("{method} /a.txt HTTP/1.1\r\nHost: test\r\nRange: bytes=0-1\r\nConnection: close\r\n\r\n"),
            );
            assert_eq!(next(&mut server).method, method);
            server.reply(reply);
            let (head, body) = finish(stream);
            assert!(head.starts_with(&format!("HTTP/1.1 {expected} ")), "{head}");
            if method == "HEAD" {
                assert!(
                    head.contains("content-length: 5\r\n") && body.is_empty(),
                    "{head}"
                );
            } else {
                assert!(head.contains("allow: GET, HEAD\r\n"), "{head}");
            }
        }
    }

    #[test]
    fn a_file_that_shrinks_ends_the_connection_early() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("big");
        File::create(&path).unwrap().set_len(BIG).unwrap();
        let mut server = start(LIMITS);
        let mut stream = get(&server, "/big", "");
        next(&mut server);
        server.reply(Reply::ServeDir(directory.path().into()));
        let mut first = [0; 100];
        stream.read_exact(&mut first).unwrap();
        File::options()
            .write(true)
            .open(&path)
            .unwrap()
            .set_len(10)
            .unwrap();
        let mut rest = Vec::new();
        let _ = stream.read_to_end(&mut rest);
        assert!(rest.len() < BIG as usize / 2, "{}", rest.len());
    }

    #[test]
    fn stopping_finishes_responses_and_frees_the_port() {
        let directory = tempfile::tempdir().unwrap();
        let big = File::create(directory.path().join("big")).unwrap();
        big.set_len(20_000_000).unwrap();
        let mut server = start(LIMITS);
        let port = server.port;

        let mut unused = connect(&server);
        // Kept open by the client after a complete exchange.
        let mut idle = send(&server, "GET / HTTP/1.1\r\nHost: test\r\n\r\n");
        next(&mut server);
        server.reply(text("."));
        let mut received = Vec::new();
        while !received.ends_with(b"\r\n\r\n.") {
            let mut byte = [0];
            idle.read_exact(&mut byte).unwrap();
            received.extend(byte);
        }
        let download = get(&server, "/big", "");
        next(&mut server);
        server.reply(Reply::ServeDir(directory.path().into()));
        let queued = get(&server, "/queued", "");
        // The download is far from sent when the server stops.
        let reader = std::thread::spawn(move || {
            std::thread::sleep(Duration::from_millis(400));
            finish(download)
        });
        std::thread::sleep(Duration::from_millis(100));

        let started = Instant::now();
        drop(server);
        assert!(started.elapsed() < STOP_GRACE + Duration::from_secs(1));
        assert!(TcpStream::connect(("127.0.0.1", port)).is_err());
        assert_eq!(reader.join().unwrap().1.len(), 20_000_000);
        assert!(finish(queued).0.starts_with("HTTP/1.1 503 "));
        assert_eq!(unused.read(&mut [0]).unwrap_or(0), 0);
        assert_eq!(idle.read(&mut [0]).unwrap_or(0), 0);
    }

    #[test]
    fn stopping_does_not_wait_for_a_stalled_client() {
        let directory = tempfile::tempdir().unwrap();
        let big = File::create(directory.path().join("big")).unwrap();
        big.set_len(BIG).unwrap();
        let mut server = start(LIMITS);
        let _stalled = get(&server, "/big", "");
        next(&mut server);
        server.reply(Reply::ServeDir(directory.path().into()));
        std::thread::sleep(Duration::from_millis(100));
        let started = Instant::now();
        drop(server);
        assert!(started.elapsed() < STOP_GRACE + Duration::from_secs(1));
    }

    #[test]
    fn stopping_is_quick_without_requests_in_progress() {
        let server = start(LIMITS);
        let _unused: Vec<_> = (0..5).map(|_| connect(&server)).collect();
        std::thread::sleep(Duration::from_millis(100));
        let started = Instant::now();
        drop(server);
        assert!(started.elapsed() < STOP_GRACE / 2);
    }

    #[test]
    fn a_request_whose_client_left_is_skipped() {
        let mut server = start(LIMITS);
        drop(get(&server, "/gone", ""));
        std::thread::sleep(Duration::from_millis(200));
        let stream = get(&server, "/here", "");
        assert_eq!(next(&mut server).target, "/here");
        server.reply(text("ok"));
        assert_eq!(finish(stream).1, b"ok");
    }

    #[test]
    fn a_target_has_one_spelling() {
        for (target, expected) in [
            ("/", Some("/")),
            ("/%61%2D%2e%7E", Some("/a-.~")),
            ("/%40admin/%21%24%2b%3A", Some("/@admin/!$+:")),
            ("/a%2fb%5c", Some("/a%2Fb%5C")),
            ("/\\a\"{}[]", Some("/%5Ca%22%7B%7D%5B%5D")),
            ("/\u{e9}\u{20ac}/%c3%A9", Some("/%C3%A9%E2%82%AC/%C3%A9")),
            ("//a/", Some("//a/")),
            // The query stays as sent, but for what `Url` rejects.
            (
                "/a?b=%26&d=/?:@!$'()*+,;%c3%a9",
                Some("/a?b=%26&d=/?:@!$'()*+,;%c3%a9"),
            ),
            ("/a?q=100%", Some("/a?q=100%25")),
            ("/a?q=%zz%4%41", Some("/a?q=%25zz%254%41")),
            ("/a?\"\u{e9}", Some("/a?%22%C3%A9")),
            ("/%", None),
            ("/%4", None),
            ("/%+1", None),
            ("/%\u{e9}", None),
            ("*", None),
            ("", None),
        ] {
            assert_eq!(normalize_target(target).as_deref(), expected, "{target}");
        }
        for byte in 0..=127u8 {
            let literal = format!("/x{}y", char::from(byte));
            let escapes = [format!("/x%{byte:02X}y"), format!("/x%{byte:02x}y")];
            assert_eq!(normalize_target(&escapes[0]), normalize_target(&escapes[1]));
            // These three mean something else when they are not escaped.
            if !b"/?%".contains(&byte) {
                assert_eq!(
                    normalize_target(&escapes[0]),
                    normalize_target(&literal),
                    "{literal:?}"
                );
            }
        }
    }

    #[test]
    fn requests_of_departed_clients_do_not_pile_up() {
        let mut server = start(LIMITS);
        let waiting = |server: &Server| server.queue.waiting().exchanges.len();
        let post = format!(
            "POST / HTTP/1.1\r\nHost: test\r\nContent-Length: 1000\r\n\r\n{}",
            "x".repeat(1000)
        );
        let uploads: Vec<_> = (0..20).map(|_| send(&server, &post)).collect();
        eventually(|| waiting(&server) == 20);
        drop(uploads);
        eventually(|| waiting(&server) == 0);
        // The queue still works.
        let stream = get(&server, "/", "");
        assert_eq!(next(&mut server).target, "/");
        server.reply(text("ok"));
        assert_eq!(finish(stream).1, b"ok");
    }

    #[test]
    fn a_body_in_small_frames_is_held_as_one() {
        /// One byte in memory that knows how many like it exist.
        struct Byte {
            _alive: Arc<()>,
        }
        impl AsRef<[u8]> for Byte {
            fn as_ref(&self) -> &[u8] {
                b"x"
            }
        }
        struct Frames {
            left: usize,
            alive: Arc<()>,
        }
        impl hyper::body::Body for Frames {
            type Data = Bytes;
            type Error = Infallible;
            fn poll_frame(
                mut self: Pin<&mut Self>,
                _: &mut Context<'_>,
            ) -> Poll<Option<Result<hyper::body::Frame<Bytes>, Infallible>>> {
                // The body's own and at most the frame before this one.
                assert!(Arc::strong_count(&self.alive) <= 2, "frames are kept");
                if self.left == 0 {
                    return Poll::Ready(None);
                }
                self.left -= 1;
                let byte = Bytes::from_owner(Byte {
                    _alive: self.alive.clone(),
                });
                Poll::Ready(Some(Ok(hyper::body::Frame::data(byte))))
            }
        }
        let read = |left| {
            let alive = Arc::new(());
            runtime()
                .unwrap()
                .block_on(read_body(Frames { left, alive }, LIMITS))
        };
        assert_eq!(read(1000).unwrap(), "x".repeat(1000));
        assert_eq!(read(1001), Err(StatusCode::PAYLOAD_TOO_LARGE));
    }

    #[test]
    fn a_slow_but_steady_client_is_not_cut_off() {
        const TIMEOUT: Duration = Duration::from_millis(750);
        const BYTES_PER_SECOND: f64 = 800_000.0;

        let directory = tempfile::tempdir().unwrap();
        let big = File::create(directory.path().join("big")).unwrap();
        big.set_len(BIG).unwrap();
        let mut server = start(Limits {
            client_timeout: TIMEOUT,
            ..LIMITS
        });
        // A client's system reports reading in steps that grow with its receive
        // buffer, so keep that small: this is about the server's send buffer.
        // Even so, macOS reports about 260 KB at a time over loopback, a third
        // of a second at this rate. A send buffer that Linux may grow makes the
        // steps longer than a second.
        let socket =
            socket2::Socket::new(socket2::Domain::IPV4, socket2::Type::STREAM, None).unwrap();
        socket.set_recv_buffer_size(32 * 1024).unwrap();
        let address = std::net::SocketAddr::from(([127, 0, 0, 1], server.port));
        socket.connect(&address.into()).unwrap();
        let mut stream = TcpStream::from(socket);
        stream
            .write_all(b"GET /big HTTP/1.1\r\nHost: test\r\nConnection: close\r\n\r\n")
            .unwrap();
        next(&mut server);
        server.reply(Reply::ServeDir(directory.path().into()));

        let started = Instant::now();
        let mut buffer = vec![0; 40_000];
        let mut received = 0;
        while started.elapsed() < 4 * TIMEOUT {
            stream.read_exact(&mut buffer).unwrap();
            received += buffer.len();
            // By the clock, so that long sleeps do not lower the rate.
            let due = Duration::from_secs_f64(received as f64 / BYTES_PER_SECOND);
            std::thread::sleep(due.saturating_sub(started.elapsed()));
        }
        // What had been buffered hides a cut until the rest is read.
        let mut rest = Vec::new();
        let _ = stream.read_to_end(&mut rest);
        assert!(
            (received + rest.len()) as u64 > BIG,
            "cut off after {} bytes",
            received + rest.len()
        );
    }

    #[test]
    fn connections_leave_descriptors_for_the_program() {
        for (descriptors, expected) in
            [(0, 1), (256, 48), (1024, 240), (4096, 512), (u64::MAX, 512)]
        {
            assert_eq!(connections_for(descriptors), expected, "{descriptors}");
        }
        assert!(max_descriptors() > 0);
    }

    #[test]
    fn ambiguous_requests_are_refused_and_end_the_connection() {
        let mut server = start(LIMITS);
        let smuggled = "0\r\n\r\nGET /smuggled HTTP/1.1\r\nHost: test\r\n\r\n";
        for head in [
            "Host: test\r\nContent-Length: 5\r\nTransfer-Encoding: chunked",
            "X: no host",
            "Host: a\r\nHost: b",
        ] {
            let (head, _) = finish(send(
                &server,
                &format!("POST / HTTP/1.1\r\n{head}\r\n\r\n{smuggled}"),
            ));
            assert!(head.starts_with("HTTP/1.1 400 "), "{head}");
            assert!(head.contains("connection: close\r\n"), "{head}");
        }
        // Hyper hides the length here, so the request is answered as chunked,
        // but nothing after it is.
        let stream = send(
            &server,
            &format!("POST /first HTTP/1.1\r\nHost: test\r\nTransfer-Encoding: chunked\r\nContent-Length: 5\r\n\r\n{smuggled}"),
        );
        assert_eq!(next(&mut server).target, "/first");
        server.reply(text("ok"));
        let (head, body) = finish(stream);
        assert!(head.contains("connection: close\r\n"), "{head}");
        assert_eq!(body, b"ok");
        assert!(server.queue.waiting().exchanges.is_empty());

        // HTTP/1.0 had no `Host`.
        let stream = send(&server, "GET /old HTTP/1.0\r\n\r\n");
        assert_eq!(next(&mut server).target, "/old");
        server.reply(text("ok"));
        assert_eq!(finish(stream).1, b"ok");
    }

    #[test]
    fn errors_cannot_control_the_terminal() {
        assert_eq!(printable("caf\u{e9} \"a\" \\"), "caf\u{e9} \"a\" \\");
        assert_eq!(
            printable("a\r\nb\t\u{1b}[31m\u{7f}\u{9b}2J"),
            "a\\r\\nb\\t\\u{1b}[31m\\u{7f}\\u{9b}2J"
        );
    }

    #[test]
    fn ranges_follow_the_rules_for_one_range() {
        let part = |first, last| Range::Part { first, last };
        for (range, len, expected) in [
            ("bytes=0-0", 10, part(0, 0)),
            ("bytes=2-", 10, part(2, 9)),
            ("bytes=2-100", 10, part(2, 9)),
            ("bytes=-3", 10, part(7, 9)),
            ("bytes=-30", 10, part(0, 9)),
            ("bytes=0-99999999999999999999999", 10, part(0, 9)),
            ("bytes=10-", 10, Range::Unsatisfiable),
            ("bytes=-0", 10, Range::Unsatisfiable),
            ("bytes=0-", 0, Range::Unsatisfiable),
            ("bytes=5-2", 10, Range::Whole),
            ("bytes=0-1,3-4", 10, Range::Whole),
            ("bytes=-", 10, Range::Whole),
            ("bytes=+1-2", 10, Range::Whole),
            ("lines=0-1", 10, Range::Whole),
        ] {
            assert_eq!(parse_range(range, len), expected, "{range} of {len}");
        }
    }

    #[test]
    fn custom_responses_are_checked() {
        let headers = |response: &Response| format!("{:?}", response.headers());
        let ok = custom_response(
            200,
            [("Content-Length", "99"), ("X-A", "1"), ("x-a", "2")].into_iter(),
            b"hi",
        )
        .unwrap();
        assert!(!headers(&ok).contains("content-length"));
        assert_eq!(ok.headers().get_all("x-a").iter().count(), 2);
        assert_eq!(ok.headers()["content-type"], "text/plain; charset=utf-8");
        let typed = custom_response(200, [("Content-Type", "a/b")].into_iter(), b"hi").unwrap();
        assert_eq!(typed.headers()["content-type"], "a/b");
        for status in [204, 205, 304] {
            let response = custom_response(status, std::iter::empty(), b"hi").unwrap();
            assert!(matches!(response.body(), Body::Empty), "{status}");
        }
        for status in [0, 99, 100, 101, 1000] {
            assert!(
                custom_response(status, std::iter::empty(), b"").is_err(),
                "{status}"
            );
        }
        for header in [("X", "a\r\nSet-Cookie: b"), ("a b", "c"), ("", "c")] {
            assert!(
                custom_response(200, [header].into_iter(), b"").is_err(),
                "{header:?}"
            );
        }
    }
}
