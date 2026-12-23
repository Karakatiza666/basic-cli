//! The HTTP server behind `HttpServer`.
//!
//! One background thread runs every connection as a task: it accepts, reads
//! whole requests, and sends responses and files. Threads that run Roc meet the
//! connections at a queue. `Server::next` takes one complete request and the
//! `Exchange` that its answer goes to, so many can be answered at the same time.
//! A client can only ever hold up its own connection and its own handler.
//!
//! # When the client goes
//!
//! The connection side holds a `Waiting` for as long as a handler works for its
//! client. Dropped before the answer is complete, it cancels the task of the
//! handler. That happens when the connection ends for whatever reason, so all
//! that is needed is to notice the end while there is nothing to read or write:
//! hyper and `Client::poll_gone` do.
//!
//! No Roc value ever reaches the background thread.
use crate::park::{block_on, Turn, Wakers};
use crate::resources::{self, resource_ref};
use crate::roc_platform_abi::*;
use crate::static_files::{self, Lookup};
use crate::task::{Closure, ScopeHandle, Task};
use crate::{roc_host, roc_u8_list_from_slice, signals};
use bytes::{Bytes, BytesMut};
use core::mem::ManuallyDrop;
use http_body_util::BodyExt;
use hyper::header::{self, HeaderName, HeaderValue};
use hyper::{HeaderMap, Method, StatusCode, Version};
use hyper_util::rt::TokioTimer;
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
use std::time::{Duration, Instant};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{oneshot, watch, Notify};
use tokio::task::{JoinHandle, JoinSet};

type ListenOk = HostHttpServerListenOk;
type RocRequest = HostHttpServerNextOkRequest;
type RocResponse = AnonStructBe6bcbc15f8a1360;
type RocHeader = HostHttpServerNextOkRequestHeaders;

/// The most connections open at once, where descriptors allow.
const MAX_CONNECTIONS: u64 = 512;
/// Where hyper stops reading an incomplete head, request line included. A
/// little more passes if it arrives complete in one read. The number of fields
/// has hyper's own limit, 100.
const MAX_HEADER_BYTES: usize = 64 * 1024;
/// How long a caught signal lets an error message wait for a blocked stderr.
const LOG_GRACE: Duration = Duration::from_secs(1);
/// How long a new connection may take to send the head of its first request.
/// One that says nothing costs a connection that others may need.
const FIRST_HEAD: Duration = Duration::from_secs(5);
/// How long resolving and binding the address may take.
const BIND_TIMEOUT_NANOS: u64 = 10_000_000_000;
/// How long responses being sent may take to finish once the server stops. The
/// last reference often goes with the task of `start!`, and a scope that waits a
/// second for its tasks reports them as slow, so this is a little less.
const STOP_GRACE: Duration = Duration::from_millis(900);
/// How much of that a handler may take to answer. Then the client gets a `503`.
const ANSWER_GRACE: Duration = Duration::from_millis(500);
/// How long to wait for the client to close after a response that ended the
/// connection.
const LINGER: Duration = Duration::from_secs(1);
/// How much the system may buffer for one client. `ClientIo` sees progress only
/// when a good part of this has drained, so with the megabytes some systems
/// grow it to, a slow but steady client would look stalled.
const SEND_BUFFER: usize = 128 * 1024;
/// How much of a file is read, and held for a slow client, at a time.
const FILE_CHUNK: u64 = 128 * 1024;
/// How much of a streamed body may wait for a slow client. A single piece may
/// be larger, if nothing else waits.
const STREAM_QUEUE: usize = 256 * 1024;
/// How much input is held that a client sends while its request is answered.
const MAX_AHEAD: usize = 64 * 1024;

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
    first_head: Duration,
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
    /// The headers are added to every response.
    ServeDir(PathBuf, HeaderMap),
    /// The head, and the body that a `BodyWriter` is about to write.
    Stream(Response, Outlet),
    /// The head, and who takes the connection over once it has been sent.
    Upgrade(Response, oneshot::Sender<Upgraded>),
}

/// A connection that no longer speaks HTTP.
struct Upgraded {
    stream: std::net::TcpStream,
    /// What the client sent after its request.
    early: Vec<u8>,
}

/// The task that works on a request, and whether anybody waits for it.
#[derive(Default)]
struct Handler(Mutex<HandlerState>);

#[derive(Default)]
struct HandlerState {
    /// `None` before `start!` has made it, and always under `serve!`.
    task: Option<Arc<Task>>,
    /// There is a complete answer: the end of the connection is no news.
    answered: bool,
    /// Nobody waits for the answer any more.
    canceled: bool,
}

impl Handler {
    fn state(&self) -> MutexGuard<'_, HandlerState> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn bind(&self, task: &Arc<Task>) {
        let mut state = self.state();
        state.task = Some(task.clone());
        if state.canceled {
            drop(state);
            task.cancel();
        }
    }

    fn answered(&self) {
        self.state().answered = true;
    }

    fn task(&self) -> Option<Arc<Task>> {
        self.state().task.clone()
    }

    /// Stop the task, now or as soon as there is one.
    fn cancel(&self) {
        let task = {
            let mut state = self.state();
            if state.answered {
                return;
            }
            state.canceled = true;
            state.task.clone()
        };
        if let Some(task) = task {
            task.cancel();
        }
    }

    fn is_canceled(&self) -> bool {
        let state = self.state();
        state.canceled || state.task.as_ref().is_some_and(|task| task.is_canceled())
    }
}

/// A connection waits for the answer of a handler. Dropping this says that it
/// no longer does.
struct Waiting(Arc<Handler>);

impl Drop for Waiting {
    fn drop(&mut self) {
        self.0.cancel();
    }
}

/// What a client asked for, as far as it limits the answer.
struct Asked {
    /// The method and path, for error messages.
    name: String,
    head_only: bool,
    version: Version,
    upgrade: bool,
}

/// The resource behind a `Resource.HttpExchange` handle: where the answer to one
/// request goes. Dropped without an answer, it gives a bare error.
pub(crate) struct Exchange {
    asked: Asked,
    /// `None` once there is an answer.
    reply: Mutex<Option<oneshot::Sender<Reply>>>,
    handler: Arc<Handler>,
    stopping: Arc<AtomicBool>,
}

impl Exchange {
    /// Only the first answer counts. False if nobody waits for it.
    fn answer(&self, reply: Reply) -> bool {
        let mut sender = self.reply.lock().unwrap_or_else(PoisonError::into_inner);
        let Some(sender) = sender.take() else {
            return false;
        };
        // The connection still waits for the rest of a stream.
        if !matches!(reply, Reply::Stream(..)) {
            self.handler.answered();
        }
        sender.send(reply).is_ok()
    }

    fn refuse(&self, status: StatusCode) {
        self.answer(Reply::Respond(plain(status)));
    }

    /// Answer with a bare `500`, and describe the problem on stderr. A handler
    /// that was told to stop has only done so, which is no problem.
    fn fail(&self, problem: &str) {
        if signals::in_task() && signals::is_pending() {
            return self.refuse(StatusCode::SERVICE_UNAVAILABLE);
        }
        self.refuse(StatusCode::INTERNAL_SERVER_ERROR);
        self.log(problem);
    }

    fn log(&self, problem: &str) {
        // Nowhere is left to report that stderr does not work.
        let _ = crate::native_stdio::line_despite_signal(
            crate::native_stdio::Stream::Stderr,
            printable(&format!("{} failed: {problem}", self.asked.name)).as_bytes(),
            LOG_GRACE,
        );
    }

    /// Send the head, and give what writes the body. `None` if there is nobody
    /// to write to.
    fn stream(&self, response: Result<Response, String>, first: Bytes) -> Option<BodyWriter> {
        let mut response = match response {
            Ok(response) => response,
            Err(problem) => {
                self.fail(&problem);
                return None;
            }
        };
        if signals::is_pending() {
            // An honest refusal is better than a body that is cut at once.
            self.refuse(StatusCode::SERVICE_UNAVAILABLE);
            return None;
        }
        if self.asked.head_only {
            *response.body_mut() = Body::Unsized;
            self.answer(Reply::Respond(response));
            return None;
        }
        let pipe = Arc::new(Pipe::new(first));
        self.answer(Reply::Stream(response, Outlet(pipe.clone())))
            .then(|| BodyWriter {
                pipe,
                handler: self.handler.clone(),
            })
    }

    /// Send the head, and wait for the connection. `None` if there is none.
    fn upgrade(&self, response: Result<Response, String>) -> Option<Upgraded> {
        let response = response.and_then(|response| {
            if self.asked.upgrade {
                Ok(response)
            } else {
                Err("the client did not ask for an upgrade".to_owned())
            }
        });
        let response = match response {
            Ok(response) => response,
            Err(problem) => {
                self.fail(&problem);
                return None;
            }
        };
        if signals::is_pending() {
            self.refuse(StatusCode::SERVICE_UNAVAILABLE);
            return None;
        }
        let (sender, upgraded) = oneshot::channel();
        self.answer(Reply::Upgrade(response, sender));
        block_on(None, async {
            tokio::select! {
                biased;
                _ = signals::cancelled() => None,
                upgraded = upgraded => upgraded.ok(),
            }
        })
        .flatten()
    }
}

impl Drop for Exchange {
    fn drop(&mut self) {
        let stopped = self.stopping.load(Ordering::Acquire) || self.handler.is_canceled();
        self.refuse(match stopped {
            true => StatusCode::SERVICE_UNAVAILABLE,
            false => StatusCode::INTERNAL_SERVER_ERROR,
        });
    }
}

/// The body of a stream between the handler that writes it and the connection
/// that sends it.
struct Pipe {
    state: Mutex<PipeState>,
    /// There is a piece to send, or the body has ended.
    filled: Wakers,
    /// There is room, or nobody sends any more.
    drained: Wakers,
    /// Writes of several tasks go in the order they came.
    writing: Turn<()>,
}

#[derive(Default)]
struct PipeState {
    pieces: VecDeque<Bytes>,
    /// The length of all `pieces`.
    bytes: usize,
    end: Option<CompleteOrCut>,
    /// The connection has let go of the body.
    gone: bool,
}

impl Pipe {
    fn new(first: Bytes) -> Self {
        let mut state = PipeState::default();
        state.push(first);
        Self {
            state: Mutex::new(state),
            filled: Wakers::new(),
            drained: Wakers::new(),
            writing: Turn::new(()),
        }
    }

    fn state(&self) -> MutexGuard<'_, PipeState> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Queue a piece once there is room. `Err` if it will not be sent: the
    /// body has ended, the client has gone or the caller has to stop.
    fn write(&self, piece: &[u8]) -> Result<(), ()> {
        let _turn = self.writing.take(None).map_err(|_| ())?;
        let queued = self.drained.wait(|| {
            let mut state = self.state();
            if state.gone || state.end.is_some() {
                return Poll::Ready(Err(()));
            }
            if state.bytes > 0 && state.bytes + piece.len() > STREAM_QUEUE {
                return Poll::Pending;
            }
            state.push(Bytes::copy_from_slice(piece));
            Poll::Ready(Ok(()))
        });
        block_on(None, async {
            tokio::select! {
                biased;
                _ = signals::cancelled() => Err(()),
                queued = queued => queued,
            }
        })
        .expect("no deadline")?;
        self.filled.wake();
        Ok(())
    }

    /// Only the first end counts.
    fn end(&self, end: CompleteOrCut) {
        self.state().end.get_or_insert(end);
        self.filled.wake();
        self.drained.wake();
    }

    /// The next piece, or how the body ended.
    fn poll_next(&self, cx: &mut Context<'_>) -> Poll<Result<Bytes, CompleteOrCut>> {
        let next = ready!(self.filled.poll(cx, || {
            let mut state = self.state();
            match (state.pieces.pop_front(), state.end) {
                (Some(piece), _) => {
                    state.bytes -= piece.len();
                    Poll::Ready(Ok(piece))
                }
                (None, Some(end)) => Poll::Ready(Err(end)),
                (None, None) => Poll::Pending,
            }
        }));
        self.drained.wake();
        Poll::Ready(next)
    }
}

/// The end that sends. Dropping it ends the writing.
struct Outlet(Arc<Pipe>);

impl Drop for Outlet {
    fn drop(&mut self) {
        self.0.state().gone = true;
        self.0.drained.wake();
    }
}

impl PipeState {
    fn push(&mut self, piece: Bytes) {
        if !piece.is_empty() {
            self.bytes += piece.len();
            self.pieces.push_back(piece);
        }
    }
}

/// The resource behind a `Resource.HttpBodyWriter` handle. A body whose writer
/// goes without a word is incomplete.
pub(crate) struct BodyWriter {
    pipe: Arc<Pipe>,
    handler: Arc<Handler>,
}

impl BodyWriter {
    fn end(&self, end: CompleteOrCut) {
        self.handler.answered();
        self.pipe.end(end);
    }
}

impl Drop for BodyWriter {
    fn drop(&mut self) {
        self.end(CompleteOrCut::Cut);
    }
}

/// Complete requests waiting for a handler. A connection has at most one, and its
/// `Place` takes it out again if the connection ends first, so the queue and
/// the bodies in it are bounded by the connections that are open.
#[derive(Default)]
struct Queue {
    waiting: Mutex<Requests>,
    arrived: Wakers,
    /// Read by exchanges that are dropped, also while `waiting` is locked.
    stopping: Arc<AtomicBool>,
}

#[derive(Default)]
struct Requests {
    exchanges: VecDeque<(u64, Request, Exchange)>,
    next_id: u64,
    closed: bool,
}

/// A connection's place in the queue, given up when this is dropped.
struct Place<'a> {
    queue: &'a Queue,
    id: u64,
}

impl Queue {
    fn waiting(&self) -> MutexGuard<'_, Requests> {
        self.waiting.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn push(&self, request: Request, exchange: Exchange) -> Place<'_> {
        let mut waiting = self.waiting();
        let id = waiting.next_id;
        waiting.next_id += 1;
        if !waiting.closed {
            waiting.exchanges.push_back((id, request, exchange));
        }
        drop(waiting);
        self.arrived.wake();
        Place { queue: self, id }
    }

    /// Several tasks may wait. Each request goes to one of them.
    async fn pop(&self) -> (Request, Exchange) {
        self.arrived
            .wait(|| match self.waiting().exchanges.pop_front() {
                Some((_, request, exchange)) => Poll::Ready((request, exchange)),
                None => Poll::Pending,
            })
            .await
    }

    /// Refuse every waiting and later request.
    fn close(&self) {
        self.stopping.store(true, Ordering::Release);
        let mut waiting = self.waiting();
        waiting.closed = true;
        waiting.exchanges.clear();
    }
}

impl Drop for Place<'_> {
    fn drop(&mut self) {
        let mut waiting = self.queue.waiting();
        waiting.exchanges.retain(|(id, ..)| *id != self.id);
    }
}

/// The resource behind a `Resource.HttpServer` handle.
pub(crate) struct Server {
    port: u16,
    queue: Arc<Queue>,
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
            stop: Some(stop),
            acceptor: Some(runtime.spawn(accept(listener, queue, limits, stopped))),
        })
    }

    /// Wait for a request, or `None` once the caller has to stop.
    fn next(&self) -> Option<(Request, Exchange)> {
        block_on(None, async {
            tokio::select! {
                biased;
                _ = signals::cancelled() => None,
                next = self.queue.pop() => Some(next),
            }
        })
        .expect("no deadline")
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
        self.queue.close();
        // Afterwards the port is free and nothing is written any more. The
        // acceptor bounds this wait by `STOP_GRACE`.
        if let (Some(acceptor), Ok(runtime)) = (self.acceptor.take(), runtime()) {
            let _ = runtime.block_on(acceptor);
        }
    }
}

/// What the acceptor knows of a connection.
#[derive(Default)]
struct Activity {
    used: AtomicBool,
    /// Since when a kept-alive connection has had nothing to do. `None` for one
    /// that has never sent a request, which `FIRST_HEAD` ends soon.
    idle_since: Mutex<Option<Instant>>,
    /// Another client needs the place.
    evicted: Notify,
}

impl Activity {
    fn idle_since(&self) -> MutexGuard<'_, Option<Instant>> {
        self.idle_since
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }
}

/// Close the connection that has been idle longest. False if none is.
fn evict_idle(open: &mut Vec<Arc<Activity>>) -> bool {
    let oldest = open
        .iter()
        .enumerate()
        .filter_map(|(index, activity)| Some(((*activity.idle_since())?, index)))
        .min();
    if let Some((_, index)) = oldest {
        open.swap_remove(index).evicted.notify_one();
    }
    oldest.is_some()
}

async fn accept(
    listener: TcpListener,
    queue: Arc<Queue>,
    limits: Limits,
    mut stopped: watch::Receiver<()>,
) {
    let mut connections = JoinSet::new();
    let mut open: Vec<Arc<Activity>> = Vec::new();
    // Tells that a connection has become idle.
    let idle = Arc::new(Notify::new());
    // Accepted, but without a place yet.
    let mut client = None;
    loop {
        // Which connection is idle can change while this waits for a client, so
        // it is decided once there is one.
        let mut has_place = || connections.len() < limits.connections || evict_idle(&mut open);
        if let Some(stream) = client.take_if(|_| has_place()) {
            // The others belong to connections that have ended.
            if open.len() > 2 * connections.len() {
                open.retain(|activity| Arc::strong_count(activity) > 1);
            }
            let activity = Arc::new(Activity::default());
            open.push(activity.clone());
            connections.spawn(serve(
                stream,
                queue.clone(),
                limits,
                stopped.clone(),
                activity,
                idle.clone(),
            ));
        }
        tokio::select! {
            biased;
            _ = stopped.changed() => break,
            Some(_) = connections.join_next() => {}
            _ = idle.notified(), if client.is_some() => {}
            accepted = listener.accept(), if client.is_none() => match accepted {
                Ok((stream, _)) => client = Some(stream),
                // Either one client gave up early or the process is out of
                // descriptors, which a retry at once would only spin on.
                Err(_) => tokio::time::sleep(Duration::from_millis(50)).await,
            },
        }
    }
    drop(client);
    drop(listener);
    let _ = tokio::time::timeout(STOP_GRACE, async {
        while connections.join_next().await.is_some() {}
    })
    .await;
    connections.shutdown().await;
}

/// A connection that is about to change its protocol: who gets it, and the
/// handler that will use it.
type Handover = Arc<Mutex<Option<(oneshot::Sender<Upgraded>, Arc<Handler>)>>>;

/// Run one connection until either side closes it or the server stops.
async fn serve(
    stream: TcpStream,
    queue: Arc<Queue>,
    limits: Limits,
    mut stopped: watch::Receiver<()>,
    activity: Arc<Activity>,
    idle: Arc<Notify>,
) {
    let _ = stream.set_nodelay(true);
    let _ = socket2::SockRef::from(&stream).set_send_buffer_size(SEND_BUFFER);
    let client = Arc::new(Client {
        stream,
        state: Mutex::default(),
    });
    let handover = Handover::default();
    let stopping = stopped.clone();
    let service = hyper::service::service_fn(|request| {
        activity.used.store(true, Ordering::Relaxed);
        *activity.idle_since() = None;
        let answering = Answering {
            client: client.clone(),
        };
        client.state().answered = false;
        let (client, queue, handover) = (client.clone(), queue.clone(), handover.clone());
        let stopped = stopping.clone();
        Box::pin(async move {
            let response = answer(request, &client, &queue, limits, stopped, &handover).await;
            Ok::<_, Infallible>(response.map(|body| Sent { body, answering }))
        })
    });
    let mut connection = hyper::server::conn::http1::Builder::new()
        .timer(TokioTimer::new())
        .header_read_timeout(limits.client_timeout)
        .max_buf_size(MAX_HEADER_BYTES)
        .serve_connection(
            ClientIo {
                client: client.clone(),
                timeout: limits.client_timeout,
                blocked: None,
                activity: activity.clone(),
                idle,
            },
            service,
        );

    let first_head = tokio::time::sleep(limits.first_head.min(limits.client_timeout));
    let mut first_head = std::pin::pin!(first_head);
    let mut run = async |stopping: bool| {
        if stopping {
            Pin::new(&mut connection).graceful_shutdown();
        }
        std::future::poll_fn(|cx| {
            if let Poll::Ready(result) = connection.poll_without_shutdown(cx) {
                return Poll::Ready(Some(result));
            }
            let silent = !activity.used.load(Ordering::Relaxed);
            if silent && first_head.as_mut().poll(cx).is_ready() {
                return Poll::Ready(None);
            }
            client.poll_gone(cx).map(|()| None)
        })
        .await
    };
    let mut evicted = false;
    let finished = tokio::select! {
        result = run(false) => Some(result),
        _ = stopped.changed() => None,
        _ = activity.evicted.notified() => {
            evicted = true;
            None
        }
    };
    let result = match finished {
        Some(result) => result,
        // Browsers open connections ahead of need. One that never sent a
        // request has nothing to finish.
        None if !activity.used.load(Ordering::Relaxed) => return,
        None => run(true).await,
    };
    let Some(result) = result else {
        return;
    };
    let broken = result.is_err_and(|error| !error.is_parse() && !error.is_timeout());
    if broken || evicted {
        return;
    }

    let received = connection.into_parts().read_buf;
    // Nothing below ends for another client.
    *activity.idle_since() = None;
    let Some(client) = Arc::into_inner(client) else {
        // Only a request that is being answered holds it too.
        return;
    };
    let handover = handover
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .take();
    if let Some((taker, handler)) = handover {
        let mut early = received.to_vec();
        early.extend_from_slice(&client.state().ahead);
        // An error means that the handler was canceled.
        if let Ok(stream) = client.stream.into_std() {
            let _ = taker.send(Upgraded { stream, early });
        }
        // The place stays taken for as long as the handler can use it.
        if let Some(task) = handler.task() {
            tokio::select! {
                _ = std::future::poll_fn(|cx| task.poll_ended(cx)) => {}
                _ = stopped.changed() => task.cancel(),
            }
        }
        return;
    }

    // Closing a socket that has unread input, such as the body of a rejected
    // upload, resets it, and the client can lose the response. So announce the
    // end and discard input until the client closes.
    let mut stream = client.stream;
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

/// The socket of a connection, and the input that hyper has not asked for.
///
/// While a request is answered, hyper notices that the client closes only if the
/// client has sent nothing after the request. So then this reads ahead.
struct Client {
    stream: TcpStream,
    state: Mutex<ClientState>,
}

#[derive(Default)]
struct ClientState {
    /// Input for hyper's next read.
    ahead: BytesMut,
    /// The request has been read in full and is being answered.
    watched: bool,
    /// Hyper has the whole response, but may not have sent it yet.
    answered: bool,
    /// Hyper may believe that only the socket can bring more input. Wake it
    /// once it has sent the response.
    unannounced: bool,
    flush: Flush,
}

/// Whether everything given to hyper has reached the socket.
#[derive(Clone, Copy, Default, PartialEq, Eq)]
enum Flush {
    #[default]
    Unasked,
    Asked,
    Done,
}

impl Client {
    fn state(&self) -> MutexGuard<'_, ClientState> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn poll_read(&self, cx: &mut Context<'_>, buffer: &mut [u8]) -> Poll<io::Result<usize>> {
        loop {
            ready!(self.stream.poll_read_ready(cx))?;
            match self.stream.try_read(buffer) {
                Err(error) if error.kind() == io::ErrorKind::WouldBlock => {}
                result => return Poll::Ready(result),
            }
        }
    }

    fn poll_write(
        &self,
        cx: &mut Context<'_>,
        write: impl Fn(&TcpStream) -> io::Result<usize>,
    ) -> Poll<io::Result<usize>> {
        loop {
            ready!(self.stream.poll_write_ready(cx))?;
            match write(&self.stream) {
                Err(error) if error.kind() == io::ErrorKind::WouldBlock => {}
                result => return Poll::Ready(result),
            }
        }
    }

    /// Ready once the client has closed the connection while it is being
    /// answered. A client that sends more than `MAX_AHEAD` meanwhile is only
    /// noticed when something is written to it.
    fn poll_gone(&self, cx: &mut Context<'_>) -> Poll<()> {
        let mut state = self.state();
        let mut buffer = [0; 4096];
        while state.watched && state.ahead.len() < MAX_AHEAD {
            match ready!(self.poll_read(cx, &mut buffer)) {
                Ok(count @ 1..) => {
                    state.ahead.extend_from_slice(&buffer[..count]);
                    state.unannounced = true;
                }
                Ok(0) | Err(_) => return Poll::Ready(()),
            }
        }
        Poll::Pending
    }

    /// Ready once the client's system has everything that was written so far.
    /// Called by a body, which hyper polls before it flushes.
    fn poll_flushed(&self, cx: &mut Context<'_>) -> Poll<()> {
        let mut state = self.state();
        match state.flush {
            Flush::Done => return Poll::Ready(()),
            Flush::Asked => {}
            Flush::Unasked => {
                state.flush = Flush::Asked;
                cx.waker().wake_by_ref();
            }
        }
        Poll::Pending
    }
}

/// How hyper uses a `Client`. Writing fails once the client has accepted
/// nothing for `timeout`. Hyper bounds reading the headers and `read_body` the
/// body.
struct ClientIo {
    client: Arc<Client>,
    timeout: Duration,
    blocked: Option<Pin<Box<tokio::time::Sleep>>>,
    activity: Arc<Activity>,
    /// Told when `activity` becomes idle.
    idle: Arc<Notify>,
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
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        mut buffer: hyper::rt::ReadBufCursor<'_>,
    ) -> Poll<io::Result<()>> {
        let mut state = self.client.state();
        if !state.ahead.is_empty() {
            let count = state.ahead.len().min(buffer.remaining());
            buffer.put_slice(&state.ahead.split_to(count));
            return Poll::Ready(Ok(()));
        }
        let mut chunk = [0; 16 * 1024];
        let limit = chunk.len().min(buffer.remaining());
        let count = ready!(self.client.poll_read(cx, &mut chunk[..limit]))?;
        buffer.put_slice(&chunk[..count]);
        Poll::Ready(Ok(()))
    }
}

impl hyper::rt::Write for ClientIo {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buffer: &[u8],
    ) -> Poll<io::Result<usize>> {
        let progress = self
            .client
            .poll_write(cx, |stream| stream.try_write(buffer));
        self.bounded(cx, progress)
    }

    /// Hyper calls this when it has written everything. The socket itself holds
    /// nothing back.
    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        let mut state = self.client.state();
        let mut wake = false;
        if state.flush == Flush::Asked {
            state.flush = Flush::Done;
            wake = true;
        }
        // Not sooner: a client that does not read its response still has a place.
        if std::mem::take(&mut state.answered) {
            *self.activity.idle_since() = Some(Instant::now());
            self.idle.notify_one();
        }
        if !state.watched && state.unannounced {
            state.unannounced = false;
            wake = true;
        }
        if wake {
            cx.waker().wake_by_ref();
        }
        Poll::Ready(Ok(()))
    }

    /// `serve` closes the connection itself.
    fn poll_shutdown(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> {
        Poll::Ready(Ok(()))
    }

    fn is_write_vectored(&self) -> bool {
        true
    }

    fn poll_write_vectored(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buffers: &[io::IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        // Windows takes any amount at once, however slowly the client reads. Then
        // nothing would limit the memory for it, or the time.
        #[cfg(windows)]
        let buffers = &start_of(buffers, SEND_BUFFER);
        let write = |stream: &TcpStream| stream.try_write_vectored(buffers);
        let progress = self.client.poll_write(cx, write);
        self.bounded(cx, progress)
    }
}

/// The first `limit` bytes.
#[cfg(any(windows, test))]
fn start_of<'a>(buffers: &'a [io::IoSlice<'_>], mut limit: usize) -> Vec<io::IoSlice<'a>> {
    let mut start = Vec::new();
    for buffer in buffers {
        let length = buffer.len().min(limit);
        start.push(io::IoSlice::new(&buffer[..length]));
        limit -= length;
        if limit == 0 {
            break;
        }
    }
    start
}

/// A request is being answered. Dropped with its future or with the body of the
/// response, which hyper lets go of after it has taken the last of it.
struct Answering {
    client: Arc<Client>,
}

impl Drop for Answering {
    fn drop(&mut self) {
        let mut state = self.client.state();
        state.watched = false;
        state.answered = true;
    }
}

/// A body on its way to the client.
struct Sent {
    body: Body,
    #[expect(dead_code, reason = "tells by its end")]
    answering: Answering,
}

impl hyper::body::Body for Sent {
    type Data = Bytes;
    type Error = io::Error;

    fn poll_frame(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<io::Result<hyper::body::Frame<Bytes>>>> {
        Pin::new(&mut self.get_mut().body).poll_frame(cx)
    }

    fn is_end_stream(&self) -> bool {
        self.body.is_end_stream()
    }

    fn size_hint(&self) -> hyper::body::SizeHint {
        self.body.size_hint()
    }
}

/// Answer one request: read it, pass it to Roc, and carry out the reply.
async fn answer(
    request: hyper::Request<hyper::body::Incoming>,
    client: &Arc<Client>,
    queue: &Queue,
    limits: Limits,
    stopped: watch::Receiver<()>,
    handover: &Handover,
) -> Response {
    let (parts, body) = request.into_parts();
    let Some(framing) = framing(&parts) else {
        let mut response = plain(StatusCode::BAD_REQUEST);
        close_after(&mut response);
        return response;
    };
    let mut response = answer_framed(parts, body, client, queue, limits, stopped, handover).await;
    if framing == Framing::Chunked && response.status() != StatusCode::SWITCHING_PROTOCOLS {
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
    client: &Arc<Client>,
    queue: &Queue,
    limits: Limits,
    mut stopped: watch::Receiver<()>,
    handover: &Handover,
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

    let path = target.split('?').next().unwrap_or_default();
    let asked = Asked {
        name: format!("{} {path}", parts.method),
        head_only: parts.method == Method::HEAD,
        version: parts.version,
        upgrade: parts.version == Version::HTTP_11 && parts.headers.contains_key(header::UPGRADE),
    };
    let version = asked.version;

    let (sender, mut reply) = oneshot::channel();
    let handler = Arc::new(Handler::default());
    let waiting = Waiting(handler.clone());
    let place = queue.push(
        request,
        Exchange {
            asked,
            reply: Mutex::new(Some(sender)),
            handler: handler.clone(),
            stopping: queue.stopping.clone(),
        },
    );
    client.state().watched = true;
    let reply = tokio::select! {
        biased;
        reply = &mut reply => reply,
        _ = stopped.changed() => {
            handler.cancel();
            match tokio::time::timeout(ANSWER_GRACE, reply).await {
                Ok(reply) => reply,
                Err(_) => return plain(StatusCode::SERVICE_UNAVAILABLE),
            }
        }
    };
    drop(place);
    match reply {
        Ok(Reply::Respond(response)) => response,
        Ok(Reply::ServeDir(directory, extra)) => {
            let mut response = serve_dir(directory, &parts.method, target, &parts.headers).await;
            replace_headers(response.headers_mut(), extra);
            response
        }
        Ok(Reply::Stream(mut response, outlet)) => {
            *response.body_mut() = Body::Stream(StreamBody {
                outlet,
                client: client.clone(),
                chunked: version == Version::HTTP_11,
                waiting,
            });
            response
        }
        Ok(Reply::Upgrade(response, taker)) => {
            *handover.lock().unwrap_or_else(PoisonError::into_inner) = Some((taker, handler));
            response
        }
        // The queue was closed.
        Err(_) => plain(StatusCode::SERVICE_UNAVAILABLE),
    }
}

/// Add headers to a response of the server. They replace its own of that name.
fn replace_headers(headers: &mut HeaderMap, extra: HeaderMap) {
    for name in extra.keys() {
        headers.remove(name);
    }
    for (name, value) in &extra {
        headers.append(name, value.clone());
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
    headers: &HeaderMap,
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

fn file_response(mut found: static_files::Found, method: &Method, request: &HeaderMap) -> Response {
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

/// What a response made in Roc is for.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Purpose {
    Respond,
    Stream,
    Upgrade,
}

/// Whether hyper decides on a header, as it frames the body.
fn is_framing(name: &HeaderName) -> bool {
    [
        header::CONTENT_LENGTH,
        header::TRANSFER_ENCODING,
        header::CONNECTION,
    ]
    .contains(name)
}

/// Check and convert headers made in Roc. `Err` says what is wrong with them.
fn custom_headers<'a>(
    headers: impl Iterator<Item = (&'a str, &'a str)>,
) -> Result<HeaderMap, String> {
    let mut converted = HeaderMap::new();
    for (name, value) in headers {
        let invalid = || format!("the response has the invalid header {name:?}: {value:?}");
        let name = HeaderName::from_bytes(name.as_bytes()).map_err(|_| invalid())?;
        let value = HeaderValue::from_str(value).map_err(|_| invalid())?;
        converted.append(name, value);
    }
    Ok(converted)
}

/// Check and convert a response made in Roc. `Err` says what is wrong with it.
/// The body of a stream comes later.
fn custom_response<'a>(
    purpose: Purpose,
    status: u16,
    headers: impl Iterator<Item = (&'a str, &'a str)>,
    body: &[u8],
) -> Result<Response, String> {
    let upgrade = purpose == Purpose::Upgrade;
    let status = StatusCode::from_u16(status)
        .ok()
        .filter(|status| match upgrade {
            true => *status == StatusCode::SWITCHING_PROTOCOLS,
            false => !status.is_informational(),
        })
        .ok_or_else(|| match upgrade {
            true => format!("an upgrade needs the status 101, not {status}"),
            false => format!("the response has the invalid status {status}"),
        })?;
    let bodiless = matches!(
        status,
        StatusCode::NO_CONTENT | StatusCode::RESET_CONTENT | StatusCode::NOT_MODIFIED
    );
    if bodiless && purpose == Purpose::Stream {
        return Err(format!(
            "a response with the status {status} has no body to stream"
        ));
    }
    if upgrade && !body.is_empty() {
        return Err("a response with the status 101 has no body".to_owned());
    }
    let mut response = hyper::Response::new(match purpose {
        Purpose::Respond if !body.is_empty() && !bodiless => {
            Body::Bytes(Bytes::copy_from_slice(body))
        }
        _ => Body::Empty,
    });
    *response.status_mut() = status;
    let mut headers = custom_headers(headers)?;
    if purpose != Purpose::Respond {
        // Whoever sets one of these expects a body that this one is not.
        for name in [header::CONTENT_LENGTH, header::TRANSFER_ENCODING] {
            if headers.contains_key(&name) {
                return Err(format!("the server itself has to set the header {name:?}"));
            }
        }
    }
    for name in headers
        .keys()
        .filter(|name| is_framing(name))
        .cloned()
        .collect::<Vec<_>>()
    {
        headers.remove(name);
    }
    if upgrade {
        headers.insert(header::CONNECTION, HeaderValue::from_static("upgrade"));
    }
    if purpose == Purpose::Stream || matches!(response.body(), Body::Bytes(_)) {
        headers
            .entry(header::CONTENT_TYPE)
            .or_insert(HeaderValue::from_static("text/plain; charset=utf-8"));
    }
    *response.headers_mut() = headers;
    Ok(response)
}

enum Body {
    Empty,
    /// The answer to `HEAD` for a body whose length nobody knows.
    Unsized,
    Bytes(Bytes),
    File(FileBody),
    Stream(StreamBody),
}

/// A body that a handler writes meanwhile.
struct StreamBody {
    outlet: Outlet,
    client: Arc<Client>,
    /// Otherwise only the end of the connection ends the body.
    chunked: bool,
    waiting: Waiting,
}

impl StreamBody {
    /// The next piece, empty at the end.
    fn poll_chunk(&mut self, cx: &mut Context<'_>) -> Poll<io::Result<Bytes>> {
        match ready!(self.outlet.0.poll_next(cx)) {
            Ok(piece) => Poll::Ready(Ok(piece)),
            Err(CompleteOrCut::Complete) => Poll::Ready(Ok(Bytes::new())),
            Err(CompleteOrCut::Cut) => {
                // The error makes hyper drop the connection, with what it has
                // not sent yet. The end of the chunks is then missing.
                ready!(self.client.poll_flushed(cx));
                if !self.chunked {
                    // Only a reset differs from the end of a whole body.
                    let socket = socket2::SockRef::from(&self.client.stream);
                    let _ = socket.set_linger(Some(Duration::ZERO));
                }
                Poll::Ready(Err(io::ErrorKind::ConnectionAborted.into()))
            }
        }
    }
}

impl Drop for StreamBody {
    fn drop(&mut self) {
        // Before `outlet` goes, so that a handler whose write fails for that
        // reason finds itself canceled.
        self.waiting.0.cancel();
    }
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
            Body::Empty | Body::Unsized => return Poll::Ready(None),
            Body::Bytes(bytes) => Ok(std::mem::take(bytes)),
            Body::File(file) => ready!(file.poll_chunk(cx)),
            Body::Stream(stream) => ready!(stream.poll_chunk(cx)),
        };
        let chunk = match chunk {
            Ok(chunk) => chunk,
            Err(error) => {
                // The body cannot be completed, so the error makes hyper drop
                // the connection.
                *this = Body::Empty;
                return Poll::Ready(Some(Err(error)));
            }
        };
        Poll::Ready((!chunk.is_empty()).then(|| Ok(hyper::body::Frame::data(chunk))))
    }

    fn is_end_stream(&self) -> bool {
        self.size_hint().exact() == Some(0)
    }

    fn size_hint(&self) -> hyper::body::SizeHint {
        hyper::body::SizeHint::with_exact(match self {
            Body::Unsized | Body::Stream(_) => return hyper::body::SizeHint::default(),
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
        first_head: FIRST_HEAD,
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

#[no_mangle]
pub extern "C" fn hosted_http_server_next(handle: *mut u64) -> HostHttpServerNextResult {
    let roc_host = roc_host();
    let next = unsafe { resource_ref::<Server>(handle) }.next();
    resources::release(handle, roc_host);
    let Some((request, exchange)) = next else {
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
            ok: ManuallyDrop::new(HostHttpServerNextOk {
                exchange: new_handle(exchange, "take a request"),
                request: RocRequest {
                    body: roc_u8_list_from_slice(&request.body, roc_host),
                    headers,
                    method: RocStr::from_str(&request.method, roc_host),
                    uri: RocStr::from_str(&request.target, roc_host),
                },
            }),
        },
    }
}

/// Like running out of memory, failing here leaves an app nothing to go on with.
fn new_handle<T: resources::Resource>(value: T, what: &str) -> *mut u64 {
    resources::box_resource(value, roc_host())
        .unwrap_or_else(|error| crate::crash(&format!("could not {what}: {error}")))
}

fn header_pairs(headers: &RocList<RocHeader>) -> impl Iterator<Item = (&str, &str)> {
    let headers = headers.as_slice().iter();
    headers.map(|header| (header._0.as_str(), header._1.as_str()))
}

/// Convert a response made in Roc. If it is unusable, the `Err` says why.
fn convert_response(
    purpose: Purpose,
    response: RocResponse,
    roc_host: &RocHost,
) -> Result<Response, String> {
    let converted = custom_response(
        purpose,
        response.status,
        header_pairs(&response.headers),
        response.body.as_slice(),
    );
    unsafe { response.decref(roc_host) };
    converted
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
            let response = ManuallyDrop::into_inner(unsafe { reply.payload.respond });
            convert_response(Purpose::Respond, response, roc_host).map(Reply::Respond)
        }
        FailOrRespondOrServeDirTag::ServeDir => {
            let serve = ManuallyDrop::into_inner(unsafe { reply.payload.serve_dir });
            let headers = custom_headers(header_pairs(&serve.headers));
            unsafe { decref_list_of_anon_struct77eaba63dfee299d(serve.headers, roc_host) };
            let directory = crate::path_from_native(serve.directory, roc_host);
            let mut headers = headers?;
            for name in [
                header::CONTENT_LENGTH,
                header::TRANSFER_ENCODING,
                header::CONNECTION,
                header::CONTENT_RANGE,
            ] {
                headers.remove(name);
            }
            let directory = directory.map_err(|error| error.to_string())?;
            Ok(Reply::ServeDir(directory, headers))
        }
    }
}

#[no_mangle]
pub extern "C" fn hosted_http_exchange_reply(handle: *mut u64, reply: FailOrRespondOrServeDir) {
    let roc_host = roc_host();
    let exchange = unsafe { resource_ref::<Exchange>(handle) };
    match convert_reply(reply, roc_host) {
        // `false` means that the client has gone.
        Ok(reply) => drop(exchange.answer(reply)),
        Err(problem) => exchange.fail(&problem),
    }
    resources::release(handle, roc_host);
}

#[no_mangle]
pub extern "C" fn hosted_http_exchange_spawn(
    scope: *mut u64,
    handle: *mut u64,
    body: RocErasedCallable,
) {
    let roc_host = roc_host();
    let exchange = unsafe { resource_ref::<Exchange>(handle) };
    let scope_handle = unsafe { resource_ref::<ScopeHandle>(scope) };
    let prepare = |task: &Arc<Task>| exchange.handler.bind(task);
    if let Err(error) = crate::task::spawn(scope_handle, Closure::new(body), prepare) {
        exchange.refuse(StatusCode::SERVICE_UNAVAILABLE);
        exchange.log(&format!("no thread for its handler: {error}"));
    }
    resources::release(handle, roc_host);
    resources::release(scope, roc_host);
}

#[no_mangle]
pub extern "C" fn hosted_http_exchange_stream(
    handle: *mut u64,
    response: RocResponse,
) -> HostHttpExchangeStreamResult {
    let roc_host = roc_host();
    let first = Bytes::copy_from_slice(response.body.as_slice());
    let response = convert_response(Purpose::Stream, response, roc_host);
    let writer = unsafe { resource_ref::<Exchange>(handle) }.stream(response, first);
    resources::release(handle, roc_host);
    match writer {
        Some(writer) => HostHttpExchangeStreamResult {
            tag: HostHttpExchangeStreamResultTag::Ok,
            payload: HostHttpExchangeStreamResultPayload {
                ok: ManuallyDrop::new(new_handle(writer, "stream a response")),
            },
        },
        None => HostHttpExchangeStreamResult {
            tag: HostHttpExchangeStreamResultTag::Err,
            payload: HostHttpExchangeStreamResultPayload { err: [] },
        },
    }
}

#[no_mangle]
pub extern "C" fn hosted_http_exchange_upgrade(
    handle: *mut u64,
    response: RocResponse,
) -> HostHttpExchangeUpgradeResult {
    let roc_host = roc_host();
    let response = convert_response(Purpose::Upgrade, response, roc_host);
    let upgraded = unsafe { resource_ref::<Exchange>(handle) }.upgrade(response);
    resources::release(handle, roc_host);
    let connection = upgraded.and_then(|Upgraded { stream, early }| {
        // Fails only if the socket is of no use any more.
        crate::tcp::Connection::upgraded(stream, early).ok()
    });
    match connection {
        Some(connection) => HostHttpExchangeUpgradeResult {
            tag: HostHttpExchangeUpgradeResultTag::Ok,
            payload: HostHttpExchangeUpgradeResultPayload {
                ok: ManuallyDrop::new(new_handle(connection, "upgrade a connection")),
            },
        },
        None => HostHttpExchangeUpgradeResult {
            tag: HostHttpExchangeUpgradeResultTag::Err,
            payload: HostHttpExchangeUpgradeResultPayload { err: [] },
        },
    }
}

#[no_mangle]
pub extern "C" fn hosted_http_body_write(
    handle: *mut u64,
    bytes: RocListWith<u8, false>,
) -> HostHttpBodyWriteResult {
    let roc_host = roc_host();
    let writer = unsafe { resource_ref::<BodyWriter>(handle) };
    let written = writer.pipe.write(bytes.as_slice());
    unsafe { bytes.decref(roc_host) };
    resources::release(handle, roc_host);
    match written {
        Ok(()) => HostHttpBodyWriteResult::Ok,
        Err(()) => HostHttpBodyWriteResult::Err,
    }
}

#[no_mangle]
pub extern "C" fn hosted_http_body_end(handle: *mut u64, end: CompleteOrCut) {
    unsafe { resource_ref::<BodyWriter>(handle) }.end(end);
    resources::release(handle, roc_host());
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Write;
    use std::net::TcpStream;
    use std::time::Instant;

    const LIMITS: Limits = Limits {
        first_head: Duration::from_secs(30),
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

    fn respond(status: u16, headers: &[(&str, &str)], body: &[u8]) -> Result<Response, String> {
        custom_response(Purpose::Respond, status, headers.iter().copied(), body)
    }

    fn text(body: &str) -> Reply {
        Reply::Respond(respond(200, &[], body.as_bytes()).unwrap())
    }

    fn next(server: &Server) -> (Request, Exchange) {
        server.next().expect("no signal is pending")
    }

    fn files(path: &std::path::Path) -> Reply {
        Reply::ServeDir(path.into(), HeaderMap::new())
    }

    /// What a handler that serves `directory` answers to one GET.
    fn fetch(
        server: &Server,
        directory: &std::path::Path,
        path: &str,
        extra: &str,
    ) -> (String, Vec<u8>) {
        let stream = get(server, path, extra);
        let (_, exchange) = next(server);
        exchange.answer(files(directory));
        finish(stream)
    }

    #[test]
    fn a_request_reaches_the_handler_and_its_reply_the_client() {
        let server = start(LIMITS);
        let stream = send(
            &server,
            "PURGE /%61pi/caf%c3%a9?q=%2f HTTP/1.1\r\nHost: test\r\nX-A: 1\r\nX-A: 2\r\nConnection: close\r\nContent-Length: 4\r\n\r\nbody",
        );
        let (request, exchange) = next(&server);
        assert_eq!(request.method, "PURGE");
        assert_eq!(request.target, "/api/caf%C3%A9?q=%2f");
        assert_eq!(request.body, "body");
        let repeated: Vec<_> = request
            .headers
            .iter()
            .filter(|(name, _)| name == "x-a")
            .collect();
        assert_eq!(repeated.len(), 2);
        exchange.answer(text("answer"));
        let (head, body) = finish(stream);
        assert!(head.starts_with("HTTP/1.1 200 OK\r\n"), "{head}");
        assert!(head.contains("content-length: 6\r\n"), "{head}");
        assert_eq!(body, b"answer");
    }

    /// The chunks of a body, and whether it ended as it should.
    fn chunks(mut body: &[u8]) -> (Vec<Vec<u8>>, bool) {
        let mut chunks = Vec::new();
        while let Some(end) = body.windows(2).position(|end| end == b"\r\n") {
            let size = std::str::from_utf8(&body[..end]).unwrap();
            let size = usize::from_str_radix(size, 16).unwrap();
            if size == 0 {
                return (chunks, true);
            }
            chunks.push(body[end + 2..][..size].to_vec());
            body = &body[end + 2 + size + 2..];
        }
        (chunks, false)
    }

    fn stream_head(status: u16, headers: &[(&str, &str)]) -> Result<Response, String> {
        custom_response(Purpose::Stream, status, headers.iter().copied(), b"")
    }

    fn stream(exchange: &Exchange, first: &'static [u8]) -> BodyWriter {
        let head = stream_head(200, &[]);
        exchange
            .stream(head, Bytes::from_static(first))
            .expect("a client waits")
    }

    /// Run `f` as in a task that is canceled after a while.
    fn canceled_soon<T>(f: impl FnOnce() -> T) -> T {
        let token = signals::Token::new();
        std::thread::scope(|scope| {
            scope.spawn(|| {
                std::thread::sleep(Duration::from_millis(50));
                token.mark();
                token.wake();
            });
            signals::with_token(token.clone(), f)
        })
    }

    #[test]
    fn many_requests_are_answered_in_any_order() {
        let server = start(LIMITS);
        let clients: Vec<_> = (0..20)
            .map(|id| get(&server, &format!("/{id}"), ""))
            .collect();
        // Each on a thread of its own, none of which goes on before all have one.
        let all = std::sync::Barrier::new(clients.len());
        std::thread::scope(|scope| {
            for _ in &clients {
                scope.spawn(|| {
                    let (request, exchange) = next(&server);
                    all.wait();
                    exchange.answer(text(&request.target));
                });
            }
        });
        for (id, client) in clients.into_iter().enumerate() {
            assert_eq!(finish(client).1, format!("/{id}").as_bytes());
        }
    }

    #[test]
    fn waiting_for_a_request_ends_when_the_caller_has_to_stop() {
        let server = start(LIMITS);
        assert!(canceled_soon(|| server.next()).is_none());
    }

    #[test]
    fn a_request_without_an_answer_gets_an_error() {
        let server = start(LIMITS);
        let forgotten = get(&server, "/", "");
        drop(next(&server));
        assert!(finish(forgotten).0.starts_with("HTTP/1.1 500 "));

        // The handler has been told to stop.
        let stopped = get(&server, "/", "");
        let (_, exchange) = next(&server);
        canceled_soon(|| {
            assert!(!signals::wait_for(SOON));
            exchange.fail("Interrupted");
        });
        assert!(finish(stopped).0.starts_with("HTTP/1.1 503 "));

        // The server stops, and this handler takes no notice.
        let open = get(&server, "/", "");
        let kept = next(&server);
        let started = Instant::now();
        drop(server);
        assert!(started.elapsed() < STOP_GRACE + Duration::from_secs(1));
        assert!(finish(open).0.starts_with("HTTP/1.1 503 "));
        assert!(kept.1.handler.is_canceled());
    }

    #[test]
    fn a_client_that_leaves_cancels_its_handler() {
        let server = start(LIMITS);
        let body = "Host: test\r\nContent-Length: 4\r\n\r\nbody";
        for request in [
            "GET / HTTP/1.1\r\nHost: test\r\n\r\n".to_owned(),
            format!("POST / HTTP/1.1\r\n{body}"),
            // Input that hyper leaves alone hides the end from it.
            format!("POST / HTTP/1.1\r\n{body}\r\n"),
            format!("POST / HTTP/1.1\r\n{body}GET /2 HTTP/1.1\r\nHost: test\r\n\r\n"),
        ] {
            let client = send(&server, &request);
            let (_, exchange) = next(&server);
            std::thread::sleep(Duration::from_millis(20));
            assert!(!exchange.handler.is_canceled(), "{request}");
            drop(client);
            eventually(|| exchange.handler.is_canceled());
            assert!(!exchange.answer(text("late")));
        }

        // After the answer, the client may go.
        let client = get(&server, "/", "");
        let (_, exchange) = next(&server);
        exchange.answer(text("done"));
        finish(client);
        std::thread::sleep(Duration::from_millis(20));
        assert!(!exchange.handler.is_canceled());
    }

    #[test]
    fn requests_sent_ahead_are_answered_in_turn() {
        let server = start(LIMITS);
        let one = "POST / HTTP/1.1\r\nHost: test\r\nContent-Length: 1\r\n\r\nx";
        let mut client = send(&server, one);
        let first = next(&server);
        // Arrives in two parts while the first request is being answered.
        for part in [&one[..10], &one[10..]] {
            client.write_all(part.as_bytes()).unwrap();
            std::thread::sleep(Duration::from_millis(30));
        }
        first.1.answer(text("first"));
        next(&server).1.answer(text("second"));
        client
            .write_all(b"GET / HTTP/1.1\r\nHost: test\r\nConnection: close\r\n\r\n")
            .unwrap();
        next(&server).1.answer(text("third"));
        let (_, rest) = finish(client);
        let rest = String::from_utf8(rest).unwrap();
        assert!(rest.contains("second") && rest.ends_with("third"), "{rest}");
    }

    #[test]
    fn a_stream_is_sent_piece_by_piece() {
        let server = start(LIMITS);
        let mut client = get(&server, "/", "");
        let writer = stream(&next(&server).1, b"head");
        let mut received = Vec::new();
        let mut buffer = [0; 1000];
        // Nothing is held back until the next piece.
        for piece in ["head", "one", "two"] {
            if piece != "head" {
                writer.pipe.write(piece.as_bytes()).unwrap();
            }
            while !received.ends_with(format!("{piece}\r\n").as_bytes()) {
                let count = client.read(&mut buffer).unwrap();
                assert!(count > 0);
                received.extend_from_slice(&buffer[..count]);
            }
        }
        let head = String::from_utf8(received).unwrap();
        assert!(head.contains("transfer-encoding: chunked\r\n"), "{head}");
        assert!(head.contains("content-type: text/plain"), "{head}");
        writer.pipe.write(b"").unwrap();
        writer.pipe.write(b"last").unwrap();
        writer.end(CompleteOrCut::Complete);
        assert!(writer.pipe.write(b"late").is_err());
        let mut rest = Vec::new();
        client.read_to_end(&mut rest).unwrap();
        assert_eq!(chunks(&rest), (vec![b"last".to_vec()], true));
        assert!(!writer.handler.is_canceled());
    }

    #[test]
    fn a_stream_waits_for_a_slow_client() {
        let server = start(LIMITS);
        let client = get(&server, "/", "");
        let writer = stream(&next(&server).1, b"");
        let written = std::sync::atomic::AtomicUsize::new(0);
        let pieces = 500;
        std::thread::scope(|scope| {
            scope.spawn(|| {
                // Larger than the queue, which is empty.
                writer.pipe.write(&vec![0; 2 * STREAM_QUEUE]).unwrap();
                for piece in 1..=pieces {
                    writer.pipe.write(&vec![piece as u8; 100_000]).unwrap();
                    written.store(piece, Ordering::Relaxed);
                }
                writer.end(CompleteOrCut::Complete);
            });
            std::thread::sleep(Duration::from_millis(300));
            // The systems of both sides hold a few megabytes.
            let before = written.load(Ordering::Relaxed);
            assert!(before < pieces / 2, "{before}");
            assert!(writer.pipe.state().bytes <= STREAM_QUEUE);
            let (chunks, complete) = chunks(&finish(client).1);
            assert!(complete);
            assert_eq!(chunks.len(), pieces + 1);
            assert!(chunks[1..]
                .iter()
                .enumerate()
                .all(|(index, chunk)| *chunk == vec![(index + 1) as u8; 100_000]));
        });
    }

    #[test]
    fn a_cut_stream_is_not_mistaken_for_a_whole_one() {
        let server = start(LIMITS);
        // Far more than one write takes, all of which arrives.
        let client = get(&server, "/", "");
        let writer = stream(&next(&server).1, b"");
        writer.pipe.write(&vec![1; 3_000_000]).unwrap();
        drop(writer);
        let (sent, complete) = chunks(&finish(client).1);
        assert_eq!((sent[0].len(), complete), (3_000_000, false));

        // Without chunks only a reset can tell.
        for (end, whole) in [(CompleteOrCut::Complete, true), (CompleteOrCut::Cut, false)] {
            let mut client = send(&server, "GET / HTTP/1.0\r\n\r\n");
            stream(&next(&server).1, b"some").end(end);
            let mut received = Vec::new();
            assert_eq!(client.read_to_end(&mut received).is_ok(), whole);
            assert!(!whole || received.ends_with(b"\r\n\r\nsome"));
        }
    }

    #[test]
    fn writing_a_stream_ends_with_its_client_or_its_task() {
        let server = start(Limits {
            client_timeout: Duration::from_millis(500),
            ..LIMITS
        });
        let fill = |writer: &BodyWriter| while writer.pipe.write(&[0; 50_000]).is_ok() {};

        // One closes, one no longer reads.
        for closes in [true, false] {
            let client = get(&server, "/", "");
            let writer = stream(&next(&server).1, b"");
            let started = Instant::now();
            let client = (!closes).then_some(client);
            fill(&writer);
            assert!(started.elapsed() < SOON);
            assert!(writer.handler.is_canceled());
            drop(client);
        }

        let client = get(&server, "/", "");
        let writer = stream(&next(&server).1, b"");
        canceled_soon(|| fill(&writer));
        drop((client, writer));

        // Nothing is being written when this one leaves.
        let client = get(&server, "/", "");
        let writer = stream(&next(&server).1, b"");
        drop(client);
        eventually(|| writer.handler.is_canceled());
    }

    #[test]
    fn some_requests_and_responses_have_no_stream() {
        let server = start(LIMITS);
        let client = send(
            &server,
            "HEAD / HTTP/1.1\r\nHost: test\r\nConnection: close\r\n\r\n",
        );
        let (_, exchange) = next(&server);
        let head = stream_head(200, &[("X-A", "1")]);
        assert!(exchange.stream(head, Bytes::from_static(b"x")).is_none());
        let (head, body) = finish(client);
        assert!(head.starts_with("HTTP/1.1 200 "), "{head}");
        assert!(head.contains("x-a: 1\r\n"), "{head}");
        assert!(!head.contains("content-length"), "{head}");
        assert_eq!(body, b"");

        for (status, headers) in [
            (204, &[][..]),
            (304, &[]),
            (101, &[]),
            (200, &[("Content-Length", "3")]),
            (200, &[("transfer-encoding", "chunked")]),
            (200, &[("a b", "c")]),
        ] {
            let client = get(&server, "/bad", "");
            let head = stream_head(status, headers);
            assert!(next(&server).1.stream(head, Bytes::new()).is_none());
            let (head, _) = finish(client);
            assert!(
                head.starts_with("HTTP/1.1 500 "),
                "{status} {headers:?} {head}"
            );
        }
    }

    #[test]
    fn an_upgraded_connection_first_gives_what_came_early() {
        const ASK: &str =
            "GET /ws HTTP/1.1\r\nHost: test\r\nConnection: Upgrade\r\nUpgrade: echo\r\n\r\n";
        let switch = |status, headers: &[(&str, &str)], body: &[u8]| {
            custom_response(Purpose::Upgrade, status, headers.iter().copied(), body)
        };
        let server = start(LIMITS);
        let mut client = send(&server, &format!("{ASK}early"));
        let (_, exchange) = next(&server);
        client.write_all(b" and later").unwrap();
        std::thread::sleep(Duration::from_millis(30));
        let upgraded = exchange
            .upgrade(switch(101, &[("Upgrade", "echo")], b""))
            .unwrap();
        assert_eq!(upgraded.early, b"early and later");
        let mut stream = upgraded.stream;
        stream.set_nonblocking(false).unwrap();
        stream.write_all(b"raw").unwrap();
        client.write_all(b"more").unwrap();
        let mut more = [0; 4];
        stream.read_exact(&mut more).unwrap();
        assert_eq!(&more, b"more");
        drop(stream);
        let (head, body) = finish(client);
        assert!(head.starts_with("HTTP/1.1 101 "), "{head}");
        assert!(head.contains("connection: upgrade\r\n"), "{head}");
        assert!(head.contains("upgrade: echo\r\n"), "{head}");
        assert_eq!(body, b"raw");

        let plain = "GET / HTTP/1.1\r\nHost: test\r\n\r\n";
        for (request, response) in [
            (ASK, switch(200, &[], b"")),
            (ASK, switch(101, &[], b"x")),
            (ASK, switch(101, &[("Content-Length", "0")], b"")),
            (plain, switch(101, &[], b"")),
        ] {
            let mut client = send(&server, request);
            assert!(next(&server).1.upgrade(response).is_none());
            let mut start = [0; 13];
            client.read_exact(&mut start).unwrap();
            assert_eq!(&start, b"HTTP/1.1 500 ");
        }
    }

    #[test]
    fn a_full_server_closes_the_connection_that_was_idle_longest() {
        let server = start(Limits {
            connections: 3,
            ..LIMITS
        });
        let kept = |id: usize| {
            let mut client = send(
                &server,
                &format!("GET /{id} HTTP/1.1\r\nHost: test\r\n\r\n"),
            );
            next(&server).1.answer(text("."));
            let mut received = Vec::new();
            while !received.ends_with(b"\r\n\r\n.") {
                let mut byte = [0];
                client.read_exact(&mut byte).unwrap();
                received.extend(byte);
            }
            client
        };
        let (mut first, mut second) = (kept(1), kept(2));
        let busy = get(&server, "/busy", "");
        let (_, exchange) = next(&server);
        // Full now. The next one takes the place of the first.
        let another = get(&server, "/another", "");
        let (request, answer) = next(&server);
        assert_eq!(request.target, "/another");
        assert_eq!(first.read(&mut [0]).unwrap(), 0);
        second
            .set_read_timeout(Some(Duration::from_millis(50)))
            .unwrap();
        assert!(second.read(&mut [0]).is_err(), "still open");
        answer.answer(text("another"));
        assert_eq!(finish(another).1, b"another");
        exchange.answer(text("busy"));
        assert_eq!(finish(busy).1, b"busy");
    }

    #[test]
    fn the_start_of_buffers_ends_at_the_limit() {
        let buffers = [&b"head"[..], b"", b"body"].map(io::IoSlice::new);
        let start = |limit| {
            let start = start_of(&buffers, limit);
            start.iter().map(|part| part.to_vec()).collect::<Vec<_>>()
        };
        assert_eq!(start(3), [b"hea"]);
        assert_eq!(start(6).concat(), b"headbo");
        assert_eq!(start(100).concat(), b"headbody");
    }

    #[test]
    fn only_an_idle_connection_makes_room_for_another() {
        const PLAIN: &str = "GET / HTTP/1.1\r\nHost: test\r\n\r\n";
        const ASK: &str =
            "GET / HTTP/1.1\r\nHost: test\r\nConnection: Upgrade\r\nUpgrade: echo\r\n\r\n";
        let limits = Limits {
            connections: 1,
            client_timeout: Duration::from_millis(500),
            ..LIMITS
        };
        let waits = |server: &Server, what: &str| {
            let _next = send(server, PLAIN);
            let started = Instant::now();
            next(server);
            let took = started.elapsed();
            assert!(took > Duration::from_millis(200), "{what}: {took:?}");
        };

        // Its response has not been sent yet.
        let server = start(limits);
        let _stalled = send(&server, PLAIN);
        let big = Bytes::from(vec![0; BIG as usize]);
        let response = hyper::Response::new(Body::Bytes(big));
        next(&server).1.answer(Reply::Respond(response));
        std::thread::sleep(Duration::from_millis(50));
        waits(&server, "unread response");

        // The server has ended it, but the client has not.
        let server = start(limits);
        let mut refused = send(&server, "GET / HTTP/1.1\r\n\r\n");
        refused.read_exact(&mut [0; 12]).unwrap();
        waits(&server, "open client");

        // It belongs to a handler.
        let server = start(limits);
        let _upgraded = send(&server, ASK);
        let (_, exchange) = next(&server);
        let task = Task::new();
        exchange.handler.bind(&task);
        let switch = custom_response(Purpose::Upgrade, 101, std::iter::empty(), b"");
        let _stream = exchange.upgrade(switch).unwrap();
        std::thread::scope(|scope| {
            scope.spawn(|| {
                std::thread::sleep(Duration::from_millis(400));
                task.end(crate::task::State::Ended);
            });
            waits(&server, "upgraded");
        });
    }

    #[test]
    fn a_new_connection_has_to_say_something_soon() {
        let server = start(Limits {
            first_head: Duration::from_millis(200),
            ..LIMITS
        });
        let mut used = send(&server, "GET / HTTP/1.1\r\nHost: test\r\n\r\n");
        next(&server).1.answer(text("."));
        for start in ["", "GET / HTTP/1.1\r\nHost:"] {
            let mut client = send(&server, start);
            let started = Instant::now();
            assert_eq!(client.read(&mut [0]).unwrap_or(0), 0, "{start}");
            assert!(started.elapsed() < SOON / 2, "{start}");
        }
        // The limit is for the first request only.
        used.write_all(b"GET /2 HTTP/1.1\r\nHost: test\r\nConnection: close\r\n\r\n")
            .unwrap();
        assert_eq!(next(&server).0.target, "/2");
    }

    #[test]
    fn extra_headers_join_those_of_a_file() {
        let directory = tempfile::tempdir().unwrap();
        std::fs::write(directory.path().join("a.txt"), "hello").unwrap();
        let server = start(LIMITS);
        for (path, status) in [("/a.txt", "200"), ("/missing", "404")] {
            let client = get(&server, path, "");
            let extra = [("Cache-Control", "max-age=9"), ("X-A", "1"), ("X-A", "2")];
            let headers = custom_headers(extra.into_iter()).unwrap();
            next(&server)
                .1
                .answer(Reply::ServeDir(directory.path().into(), headers));
            let (head, _) = finish(client);
            assert!(head.starts_with(&format!("HTTP/1.1 {status} ")), "{head}");
            assert!(head.contains("cache-control: max-age=9\r\n"), "{head}");
            assert!(!head.contains("no-cache"), "{head}");
            assert!(head.contains("x-a: 1\r\nx-a: 2\r\n"), "{head}");
        }
    }

    #[test]
    fn idle_slow_and_stalled_clients_do_not_block_others() {
        let directory = tempfile::tempdir().unwrap();
        let big = File::create(directory.path().join("big")).unwrap();
        big.set_len(BIG).unwrap();
        let server = start(LIMITS);

        let idle: Vec<_> = (0..50).map(|_| connect(&server)).collect();
        let half_head = send(&server, "GET / HTTP/1.1\r\nHost:");
        let half_body = send(
            &server,
            "POST / HTTP/1.1\r\nHost: test\r\nContent-Length: 9\r\n\r\nhalf",
        );
        // Asks for a gigabyte and never reads it.
        let stalled = get(&server, "/big", "");
        let (request, exchange) = next(&server);
        assert_eq!(request.target, "/big");
        exchange.answer(files(directory.path()));

        let started = Instant::now();
        for _ in 0..20 {
            let quick = get(&server, "/quick", "");
            let (request, exchange) = next(&server);
            assert_eq!(request.target, "/quick");
            exchange.answer(text("quick"));
            assert_eq!(finish(quick).1, b"quick");
        }
        assert!(started.elapsed() < SOON);
        drop((idle, half_head, half_body, stalled));
    }

    #[test]
    fn oversized_requests_are_refused_before_the_handler() {
        let server = start(LIMITS);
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
        let (request, exchange) = next(&server);
        assert_eq!((request.target.as_str(), request.body.len()), ("/ok", 1000));
        exchange.answer(text(""));
        finish(allowed);
    }

    #[test]
    fn slow_clients_are_cut_off() {
        let directory = tempfile::tempdir().unwrap();
        let big = File::create(directory.path().join("big")).unwrap();
        big.set_len(BIG).unwrap();
        let server = start(Limits {
            client_timeout: Duration::from_millis(300),
            ..LIMITS
        });

        let mut unread = get(&server, "/big", "");
        let (_, exchange) = next(&server);
        exchange.answer(files(directory.path()));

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
        let server = start(LIMITS);
        let fetch = |path: &str, extra: &str| fetch(&server, directory.path(), path, extra);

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
        let server = start(LIMITS);
        for (method, reply, expected) in [
            ("HEAD", files(directory.path()), "200"),
            ("HEAD", text("hello"), "200"),
            ("POST", files(directory.path()), "405"),
        ] {
            let stream = send(
                &server,
                &format!("{method} /a.txt HTTP/1.1\r\nHost: test\r\nRange: bytes=0-1\r\nConnection: close\r\n\r\n"),
            );
            let (request, exchange) = next(&server);
            assert_eq!(request.method, method);
            exchange.answer(reply);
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
        let server = start(LIMITS);
        let mut stream = get(&server, "/big", "");
        let (_, exchange) = next(&server);
        exchange.answer(files(directory.path()));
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
        let server = start(LIMITS);
        let port = server.port;

        let mut unused = connect(&server);
        // Kept open by the client after a complete exchange.
        let mut idle = send(&server, "GET / HTTP/1.1\r\nHost: test\r\n\r\n");
        let (_, exchange) = next(&server);
        exchange.answer(text("."));
        let mut received = Vec::new();
        while !received.ends_with(b"\r\n\r\n.") {
            let mut byte = [0];
            idle.read_exact(&mut byte).unwrap();
            received.extend(byte);
        }
        let download = get(&server, "/big", "");
        let (_, exchange) = next(&server);
        exchange.answer(files(directory.path()));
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
        let server = start(LIMITS);
        let _stalled = get(&server, "/big", "");
        let (_, exchange) = next(&server);
        exchange.answer(files(directory.path()));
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
        let server = start(LIMITS);
        drop(get(&server, "/gone", ""));
        std::thread::sleep(Duration::from_millis(200));
        let stream = get(&server, "/here", "");
        let (request, exchange) = next(&server);
        assert_eq!(request.target, "/here");
        exchange.answer(text("ok"));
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
        let server = start(LIMITS);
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
        let (request, exchange) = next(&server);
        assert_eq!(request.target, "/");
        exchange.answer(text("ok"));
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
        let server = start(Limits {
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
        let (_, exchange) = next(&server);
        exchange.answer(files(directory.path()));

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
        let server = start(LIMITS);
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
        let (request, exchange) = next(&server);
        assert_eq!(request.target, "/first");
        exchange.answer(text("ok"));
        let (head, body) = finish(stream);
        assert!(head.contains("connection: close\r\n"), "{head}");
        assert_eq!(body, b"ok");
        assert!(server.queue.waiting().exchanges.is_empty());

        // HTTP/1.0 had no `Host`.
        let stream = send(&server, "GET /old HTTP/1.0\r\n\r\n");
        let (request, exchange) = next(&server);
        assert_eq!(request.target, "/old");
        exchange.answer(text("ok"));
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
        let ok = respond(
            200,
            &[("Content-Length", "99"), ("X-A", "1"), ("x-a", "2")],
            b"hi",
        )
        .unwrap();
        assert!(!headers(&ok).contains("content-length"));
        assert_eq!(ok.headers().get_all("x-a").iter().count(), 2);
        assert_eq!(ok.headers()["content-type"], "text/plain; charset=utf-8");
        let typed = respond(200, &[("Content-Type", "a/b")], b"hi").unwrap();
        assert_eq!(typed.headers()["content-type"], "a/b");
        for status in [204, 205, 304] {
            let response = respond(status, &[], b"hi").unwrap();
            assert!(matches!(response.body(), Body::Empty), "{status}");
        }
        for status in [0, 99, 100, 101, 1000] {
            assert!(respond(status, &[], b"").is_err(), "{status}");
        }
        for header in [("X", "a\r\nSet-Cookie: b"), ("a b", "c"), ("", "c")] {
            assert!(respond(200, &[header], b"").is_err(), "{header:?}");
        }
    }
}
