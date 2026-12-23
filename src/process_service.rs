//! Rust-owned process supervision. No Roc allocations cross the service boundary.
//!
//! One thread, the service, starts every child and follows it in `supervise`.
//! The threads that run Roc change a child's `State`, which tells the supervisor
//! what they want, and wait for a later one.
use crate::park::{block_on, Wakers};
use process_wrap::tokio::*;
use std::{
    collections::VecDeque,
    io,
    process::Stdio,
    sync::{Arc, Mutex, MutexGuard, OnceLock, Weak},
    task::{Context, Poll},
    time::{Duration, Instant},
};
use tokio::{
    io::{AsyncRead, AsyncReadExt, AsyncWriteExt},
    sync::Mutex as AsyncMutex,
};

/// How a child ended. A signal is reported on Unix only.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Status {
    Exited(i32),
    #[cfg_attr(not(unix), allow(dead_code))]
    Signaled(i32),
}
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Output {
    pub status: Status,
    pub stdout: Vec<u8>,
    pub stderr: Vec<u8>,
}
/// Output captured before a deadline or a limit stopped the command.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Partial {
    pub stdout: Vec<u8>,
    pub stderr: Vec<u8>,
}
/// Why a command did not start or did not run to completion.
#[derive(Debug)]
pub enum Error {
    /// A caught application interrupt canceled this operation.
    Interrupted,
    /// No process exists: the program, its pipes or its supervisor failed.
    Start(io::Error),
    /// The command's own deadline expired and it was killed.
    TimedOut(Partial),
    /// A capture or pending-output limit was exceeded and it was killed.
    OutputLimitExceeded(Partial),
    /// An operating-system failure while the command ran, or an expired wait
    /// of one `read` or `write` (`io::ErrorKind::TimedOut`).
    Io(io::Error),
}
/// A failed operation on a child handle.
#[derive(Debug)]
pub enum ChildError {
    /// The handle was closed with `close`.
    Closed,
    Cmd(Error),
}
impl From<Error> for ChildError {
    fn from(error: Error) -> Self {
        ChildError::Cmd(error)
    }
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Stream {
    Stdout,
    Stderr,
}
#[derive(Clone, Debug)]
pub struct Event {
    pub stream: Stream,
    pub bytes: Vec<u8>,
}
pub enum StdinMode {
    Inherit,
    Null,
    /// Written to the child and closed by the supervisor.
    Bytes(Vec<u8>),
    /// Written with `Child::write` and closed with `Child::close_stdin`.
    Pipe,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum OutputMode {
    Inherit,
    /// Inherit the parent's standard error without capturing output.
    InheritStderr,
    /// Write through a file descriptor installed before spawning.
    File,
    Null,
    Capture,
    /// Captured and forwarded to the parent's stream.
    Tee,
    /// Queued as events for `Child::read`.
    Pipe,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum StderrMode {
    Separate(OutputMode),
    /// Share stdout's OS pipe, mode and budget; reported as stdout.
    MergeWithStdout,
}
pub struct Config {
    pub command: std::process::Command,
    pub stdin: StdinMode,
    pub stdout: OutputMode,
    pub stderr: StderrMode,
    pub stdout_file: Option<std::fs::File>,
    pub stderr_file: Option<std::fs::File>,
    /// `None` is no deadline; zero expires immediately.
    pub timeout: Option<Duration>,
    /// Combined capture budget; `None` is unlimited.
    pub output_limit: Option<usize>,
    pub pending_limit: usize,
    /// Stop reading at `pending_limit`, in place of killing the command.
    pub pause_when_full: bool,
    pub manage_tree: bool,
    /// Only Linux can do this.
    #[cfg_attr(not(target_os = "linux"), allow(dead_code))]
    pub end_with_parent: bool,
}
/// What stopped a command before it finished on its own.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Stop {
    TimedOut,
    OutputLimit,
}
/// How long `stop` still reads the output of a child that has ended, when
/// something else keeps the pipe open.
const DRAIN: Duration = Duration::from_secs(1);
/// What `stop` may queue beyond the pending limit: the largest pipe that Linux
/// gives an ordinary user. Nobody may ever read it, so a paused reader cannot
/// wait for room then.
const DRAIN_BYTES: usize = 1024 * 1024;
/// How long a killed child may take to end. One that waits for a device that
/// does not answer takes longer, and nothing can end it.
const KILL_PATIENCE: Duration = Duration::from_secs(if cfg!(test) { 1 } else { 5 });

type StoredError = (io::ErrorKind, String);

#[derive(Default)]
struct State {
    stdout: Vec<u8>,
    stderr: Vec<u8>,
    /// How the process ended, once `done`.
    status: Option<Status>,
    events: VecDeque<Event>,
    /// Bytes in `events`.
    pending: usize,
    /// The reads that wait, in the order they came. Each gets the event at its
    /// own place in `events`.
    reads: VecDeque<u64>,
    next_read: u64,
    /// Transfers between the child's pipes and the host that still run.
    transfers: usize,
    /// No more output will come and the result is known. The child has ended, or
    /// it could not be killed and nobody waits for it any more.
    done: bool,
    /// The process is reaped. Only the leader of a group stays unreaped after
    /// `done`, which keeps the number of its group from being used again.
    reaped: bool,
    stop: Option<Stop>,
    error: Option<StoredError>,
    /// The error is from reaping the process, not from one of its pipes.
    reap_failed: bool,
    /// What the system said to the last kill.
    sent: Option<Result<(), StoredError>>,
    /// Why the child still runs after a `stop` or `close`.
    not_ended: Option<StoredError>,

    // What the supervisor has been asked for.
    /// Kill the child now, unless it has ended.
    kill: bool,
    /// Ask it to end, and kill it at this time.
    stop_by: Option<Instant>,
    /// Kill what is left of its group, also when it is done.
    sweep: bool,
    /// The last handle is gone, or the program ends.
    dropped: bool,
    /// `close` was called.
    closed: bool,

    // What the supervisor tells the transfers.
    /// Writes to stdin end now.
    input_cut: bool,
    /// The child has ended: take what is left in its pipes.
    draining: bool,
}
impl State {
    fn ask_to_kill(&mut self) {
        self.kill = true;
        self.sent = None;
    }
    /// What a read gets that has `ahead` others before it; `None` if it has to
    /// wait.
    fn next_event(&mut self, ahead: usize) -> Option<Result<Option<Event>, ChildError>> {
        if self.closed {
            return Some(Err(ChildError::Closed));
        }
        if let Some(event) = self.events.remove(ahead) {
            self.pending -= event.bytes.len();
            return Some(Ok(Some(event)));
        }
        self.done.then(|| match (&self.error, self.stop) {
            (Some(error), None) => Err(Error::Io(stored_error(error)).into()),
            _ => Ok(None),
        })
    }
}
struct Shared {
    forwarding: crate::native_stdio::Owner,
    state: Mutex<State>,
    /// For everyone but the supervisor.
    changed: Wakers,
    /// For the supervisor.
    asked: Wakers,
}
impl Shared {
    fn state(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap()
    }
    fn change<T>(&self, change: impl FnOnce(&mut State) -> T) -> T {
        let value = change(&mut self.state());
        self.changed.wake();
        value
    }
    fn ask(&self, ask: impl FnOnce(&mut State)) {
        self.change(ask);
        self.asked.wake();
    }
    /// Wait, without holding the state, until `check` gives a value.
    async fn when<T>(&self, mut check: impl FnMut(&mut State) -> Option<T>) -> T {
        self.changed.wait(|| poll(check(&mut self.state()))).await
    }
    async fn when_asked<T>(&self, mut check: impl FnMut(&mut State) -> Option<T>) -> T {
        self.asked.wait(|| poll(check(&mut self.state()))).await
    }
    /// `when` for a thread that runs Roc.
    fn wait_for<T>(
        &self,
        deadline: Option<Instant>,
        check: impl FnMut(&mut State) -> Option<T>,
    ) -> io::Result<T> {
        let value = async {
            tokio::select! {
                biased;
                _ = crate::signals::cancelled() => Err(io::ErrorKind::Interrupted.into()),
                value = self.when(check) => Ok(value),
            }
        };
        block_on(deadline, value).unwrap_or_else(|| Err(io::ErrorKind::TimedOut.into()))
    }
    /// The same for cleanup, which nothing interrupts.
    fn wait_always<T>(&self, check: impl FnMut(&mut State) -> Option<T>) -> T {
        block_on(None, self.when(check)).expect("no deadline")
    }
}
fn poll<T>(value: Option<T>) -> Poll<T> {
    match value {
        Some(value) => Poll::Ready(value),
        None => Poll::Pending,
    }
}
/// A child process. Several threads may use it at the same time. No call holds
/// a lock while it waits, except that writes take turns on `stdin`.
pub struct Child {
    pid: u32,
    shared: Arc<Shared>,
    stdin: Arc<AsyncMutex<Option<tokio::process::ChildStdin>>>,
}
const _: () = {
    const fn shared_by_threads<T: Send + Sync>() {}
    shared_by_threads::<Child>();
};
#[derive(Default)]
struct Registry {
    /// The program ends: no child starts any more.
    closed: bool,
    children: Vec<Weak<Shared>>,
}
fn registry() -> MutexGuard<'static, Registry> {
    static REGISTRY: OnceLock<Mutex<Registry>> = OnceLock::new();
    REGISTRY.get_or_init(Mutex::default).lock().unwrap()
}
/// Terminate and reap children before the host exits normally. Tasks may still
/// run, and start no more. A child that cannot be killed is left behind.
pub fn shutdown() {
    let children: Vec<_> = {
        let mut registry = registry();
        registry.closed = true;
        registry.children.iter().filter_map(Weak::upgrade).collect()
    };
    for child in &children {
        child.ask(|state| {
            state.dropped = true;
            state.ask_to_kill();
        });
    }
    for child in children {
        child.wait_always(|state| state.done.then_some(()));
    }
}
/// The runtime of the thread that starts and supervises every child. The thread
/// lives as long as the program, which `end_with_parent` relies on.
fn service() -> &'static tokio::runtime::Handle {
    static HANDLE: OnceLock<tokio::runtime::Handle> = OnceLock::new();
    HANDLE.get_or_init(|| {
        let (tx, rx) = std::sync::mpsc::sync_channel(1);
        std::thread::Builder::new()
            .name("roc-process-service".into())
            .spawn(move || {
                #[cfg(unix)]
                crate::runtime::block_signals();
                let runtime = tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                    .expect("process runtime");
                tx.send(runtime.handle().clone()).unwrap();
                runtime.block_on(std::future::pending::<()>());
            })
            .expect("process service thread");
        rx.recv().unwrap()
    })
}
fn sync_task<T: Send + 'static>(
    future: impl std::future::Future<Output = T> + Send + 'static,
) -> T {
    let (tx, rx) = std::sync::mpsc::sync_channel(1);
    service().spawn(async move {
        let value = future.await;
        let _ = tx.send(value);
    });
    rx.recv().expect("process task stopped")
}
fn output_stdio(mode: OutputMode) -> Stdio {
    match mode {
        OutputMode::Inherit => Stdio::inherit(),
        OutputMode::InheritStderr => Stdio::from(std::io::stderr()),
        OutputMode::Null | OutputMode::File => Stdio::null(),
        OutputMode::Capture | OutputMode::Tee | OutputMode::Pipe => Stdio::piped(),
    }
}
fn stored_error(error: &StoredError) -> io::Error {
    io::Error::new(error.0, error.1.clone())
}
fn wait_timed_out(what: &str) -> Error {
    Error::Io(io::Error::new(io::ErrorKind::TimedOut, what))
}
fn stdin_not_open() -> Error {
    Error::Io(io::Error::new(
        io::ErrorKind::BrokenPipe,
        "Child stdin is not open",
    ))
}
/// The error of a `Shared::wait_for` that did not get its value.
fn wait_error(error: io::Error, what: &str) -> Error {
    match error.kind() {
        io::ErrorKind::Interrupted => Error::Interrupted,
        _ => wait_timed_out(what),
    }
}
impl Child {
    pub fn spawn(config: Config) -> Result<Self, Error> {
        if crate::signals::is_pending() {
            return Err(Error::Interrupted);
        }
        sync_task(async move { spawn(config) })
    }
    fn check_open(&self) -> Result<(), ChildError> {
        if self.shared.state().closed {
            Err(ChildError::Closed)
        } else {
            Ok(())
        }
    }
    /// The process ID the child was started with. It stays readable after
    /// `close`, when the operating system may have reused it.
    pub fn pid(&self) -> u32 {
        self.pid
    }
    pub fn wait(&self) -> Result<Output, ChildError> {
        self.check_open()?;
        if crate::signals::is_pending() {
            return Err(Error::Interrupted.into());
        }
        self.close_stdin()?;
        self.shared
            .wait_for(None, |state| {
                if state.closed {
                    return Some(Err(ChildError::Closed));
                }
                state.done.then(|| Ok(result(state)?))
            })
            .map_err(|error| wait_error(error, "Child wait timed out"))?
    }
    /// Foreground operations own the child and finish cleanup before returning
    /// an interruption. Waiting on a caller-owned Child leaves it running.
    pub fn wait_foreground(&self) -> Result<Output, ChildError> {
        match self.wait() {
            Err(ChildError::Cmd(Error::Interrupted)) => {
                // Why the caller stops matters more than a child that cannot
                // be ended.
                let _ = self.close();
                Err(Error::Interrupted.into())
            }
            result => result,
        }
    }
    /// `None` while the child is running or its output is still being read.
    pub fn poll(&self) -> Result<Option<Output>, ChildError> {
        self.check_open()?;
        let state = self.shared.state();
        if state.done {
            Ok(Some(result(&state)?))
        } else {
            Ok(None)
        }
    }
    /// Ready when `read` would not wait. This takes nothing.
    pub(crate) fn poll_readable(&self, cx: &mut Context<'_>) -> Poll<()> {
        self.shared.changed.poll(cx, || {
            let state = self.shared.state();
            // Those who already wait have the first events.
            let ready = state.closed || state.done || state.events.len() > state.reads.len();
            poll(ready.then_some(()))
        })
    }
    /// Waits for the system's answer, which comes at once, not for the end.
    pub fn kill(&self) -> Result<(), ChildError> {
        self.check_open()?;
        self.shared.ask(State::ask_to_kill);
        let sent = self.shared.wait_always(|state| match state.reaped {
            true => Some(Ok(())),
            false => state.sent.clone(),
        });
        Ok(sent.map_err(|error| Error::Io(stored_error(&error)))?)
    }
    /// Close stdin, ask the child to end, and kill it after `grace`. Returns
    /// when it has ended and been reaped, also if the caller has to stop
    /// meanwhile, or fails if it cannot be killed. What it had written stays
    /// readable.
    pub fn stop(&self, grace: Duration) -> Result<(), ChildError> {
        self.check_open()?;
        let now = Instant::now();
        // A time the clock cannot represent never comes.
        let by = now
            .checked_add(grace)
            .unwrap_or_else(|| now + Duration::from_secs(365 * 24 * 60 * 60));
        self.shared.ask(|state| {
            // Several calls: the earliest time counts.
            state.stop_by = Some(state.stop_by.map_or(by, |former| former.min(by)));
            state.sweep = true;
            state.not_ended = None;
        });
        Ok(self.wait_reaped()?)
    }
    /// Kill and reap the child. Only a failure to do so is an error: a pipe that
    /// broke because the child was killed is not.
    pub fn close(&self) -> Result<(), Error> {
        self.shared.forwarding.cancel();
        self.shared.ask(|state| {
            state.closed = true;
            // At once, so that a write does not see the pipe break first.
            state.input_cut = true;
            state.sweep = true;
            state.not_ended = None;
            state.ask_to_kill();
        });
        self.wait_reaped()
    }
    fn wait_reaped(&self) -> Result<(), Error> {
        self.shared.wait_always(|state| {
            let error = match state.reaped {
                true if state.reap_failed => state.error.as_ref(),
                true => return Some(Ok(())),
                false => state.not_ended.as_ref(),
            };
            error.map(|error| Err(Error::Io(stored_error(error))))
        })
    }
    /// Does not wait: writes of other threads that have begun are completed
    /// first, and later ones fail.
    pub fn close_stdin(&self) -> Result<(), ChildError> {
        self.check_open()?;
        match self.stdin.try_lock() {
            Ok(mut stdin) => {
                stdin.take();
            }
            // Turns are given in order, so this closes it after those writes.
            Err(_) => {
                let stdin = self.stdin.clone();
                service().spawn(async move {
                    stdin.lock().await.take();
                });
            }
        }
        Ok(())
    }
    /// Write all of `bytes` to a piped stdin within `wait`. A zero wait makes
    /// one attempt that does not block. A timed-out write may have delivered a
    /// prefix.
    pub fn write(&self, bytes: Vec<u8>, wait: Duration) -> Result<(), ChildError> {
        self.check_open()?;
        if crate::signals::is_pending() {
            return Err(Error::Interrupted.into());
        }
        let stdin = self.stdin.clone();
        let shared = self.shared.clone();
        // Why this thread has to stop, not the one that polls the future.
        let cancelled = crate::signals::cancelled();
        sync_task(async move {
            let write = async {
                let mut input = stdin.lock().await;
                let input = input.as_mut().ok_or_else(stdin_not_open)?;
                input.write_all(&bytes).await.map_err(Error::Io)
            };
            let bounded = async {
                // A wait too long to represent as a deadline never expires.
                match tokio::time::Instant::now().checked_add(wait) {
                    Some(deadline) => tokio::time::timeout_at(deadline, write)
                        .await
                        .map_err(|_| wait_timed_out("Child stdin write timed out"))?,
                    None => write.await,
                }
            };
            tokio::select! {
                biased;
                _ = cancelled => Err(Error::Interrupted.into()),
                // Something other than the child may hold the other end, so
                // the pipe does not always break when the child ends.
                closed = shared.when(|state| state.input_cut.then_some(state.closed)) => {
                    Err(if closed { ChildError::Closed } else { stdin_not_open().into() })
                }
                result = bounded => Ok(result?),
            }
        })
    }
    /// The next queued chunk of piped output, waiting up to `wait` for one. A
    /// zero wait returns a chunk that is ready and otherwise times out. `None`
    /// once the child is done and every chunk has been returned.
    pub fn read(&self, wait: Duration) -> Result<Option<Event>, ChildError> {
        self.check_open()?;
        if crate::signals::is_pending() {
            return Err(Error::Interrupted.into());
        }
        // A wait too long to represent as a deadline never expires.
        let deadline = Instant::now().checked_add(wait);
        let read = {
            let mut state = self.shared.state();
            let ahead = state.reads.len();
            match state.next_event(ahead) {
                Some(event) => Err(event),
                None => {
                    let read = state.next_read;
                    state.next_read += 1;
                    state.reads.push_back(read);
                    Ok(read)
                }
            }
        };
        let event = match read {
            Err(event) => event,
            Ok(read) => {
                let next = self.shared.wait_for(deadline, |state| {
                    let ahead = state.reads.iter().position(|&other| other == read)?;
                    let event = state.next_event(ahead)?;
                    state.reads.remove(ahead);
                    Some(event)
                });
                next.unwrap_or_else(|error| {
                    // Those behind it move up.
                    self.shared
                        .change(|state| state.reads.retain(|&other| other != read));
                    Err(wait_error(error, "Child output read timed out").into())
                })
            }
        };
        // There is room for a paused pump.
        self.shared.changed.wake();
        event
    }
}
impl Drop for Child {
    fn drop(&mut self) {
        self.shared.forwarding.cancel();
        self.shared.ask(|state| {
            state.ask_to_kill();
            state.dropped = true;
        });
    }
}
/// The outcome of a finished command. A deadline or limit that stopped it
/// outranks an I/O error, which is then a consequence of the kill.
fn result(state: &State) -> Result<Output, Error> {
    let partial = || Partial {
        stdout: state.stdout.clone(),
        stderr: state.stderr.clone(),
    };
    match (state.stop, &state.error) {
        (Some(Stop::TimedOut), _) => Err(Error::TimedOut(partial())),
        (Some(Stop::OutputLimit), _) => Err(Error::OutputLimitExceeded(partial())),
        (None, Some(error)) => Err(Error::Io(stored_error(error))),
        (None, None) => match state.status {
            Some(status) => Ok(Output {
                status,
                stdout: state.stdout.clone(),
                stderr: state.stderr.clone(),
            }),
            // Only while the program ends.
            None => Err(Error::Io(io::Error::other("Child could not be killed"))),
        },
    }
}
/// Kill the command because of `reason`. The first one is reported.
fn stop(shared: &Shared, reason: Stop) {
    shared.ask(|state| {
        state.stop.get_or_insert(reason);
        state.ask_to_kill();
    });
}
/// Counts in `State::transfers` as long as it lives, so also until an aborted
/// transfer is gone.
struct Running(Arc<Shared>);
impl Drop for Running {
    fn drop(&mut self) {
        self.0.ask(|state| state.transfers -= 1);
    }
}
/// Run a transfer to or from one of the child's pipes. The command fails if it
/// does.
fn transfer(
    shared: &Arc<Shared>,
    run: impl std::future::Future<Output = io::Result<()>> + Send + 'static,
) -> tokio::task::JoinHandle<()> {
    shared.state().transfers += 1;
    let running = Running(shared.clone());
    tokio::spawn(async move {
        let shared = &running.0;
        if let Err(error) = run.await {
            if error.kind() == io::ErrorKind::Interrupted && shared.forwarding.is_cancelled() {
                return;
            }
            shared.ask(|state| {
                state
                    .error
                    .get_or_insert_with(|| (error.kind(), error.to_string()));
                state.ask_to_kill();
            });
        }
    })
}
struct Pump {
    shared: Arc<Shared>,
    stream: Stream,
    mode: OutputMode,
    output_limit: usize,
    pending_limit: usize,
    pause_when_full: bool,
}
impl Pump {
    async fn run<R: AsyncRead + Unpin>(self, mut reader: R) -> io::Result<()> {
        let mut buffer = [0u8; 8192];
        loop {
            let count = reader.read(&mut buffer).await?;
            if count == 0 {
                return Ok(());
            }
            let bytes = &buffer[..count];
            match self.mode {
                OutputMode::Pipe => self.queue(bytes).await,
                OutputMode::Capture | OutputMode::Tee => self.capture(bytes),
                OutputMode::Inherit
                | OutputMode::InheritStderr
                | OutputMode::Null
                | OutputMode::File => {}
            }
            // `Inherit` is pumped only for a merged stream, which has to pass
            // through the shared pipe to keep its order.
            if matches!(
                self.mode,
                OutputMode::Tee | OutputMode::Inherit | OutputMode::InheritStderr
            ) {
                let target = match (self.stream, self.mode) {
                    (_, OutputMode::InheritStderr) | (Stream::Stderr, _) => {
                        crate::native_stdio::Stream::Stderr
                    }
                    (Stream::Stdout, _) => crate::native_stdio::Stream::Stdout,
                };
                crate::native_stdio::forward(target, bytes.to_vec(), &self.shared.forwarding)
                    .await?;
            }
        }
    }
    fn capture(&self, bytes: &[u8]) {
        let kept = self.shared.change(|state| {
            let used = state.stdout.len() + state.stderr.len();
            let keep = bytes.len().min(self.output_limit.saturating_sub(used));
            match self.stream {
                Stream::Stdout => state.stdout.extend_from_slice(&bytes[..keep]),
                Stream::Stderr => state.stderr.extend_from_slice(&bytes[..keep]),
            }
            keep
        });
        if kept != bytes.len() {
            stop(&self.shared, Stop::OutputLimit);
        }
    }
    /// Queue `bytes` for `read`. While this waits for room the pipe fills, and
    /// then the child waits too.
    async fn queue(&self, mut bytes: &[u8]) {
        while !bytes.is_empty() {
            let kept = self
                .shared
                .when(|state| {
                    let mut room = self.pending_limit.saturating_sub(state.pending);
                    if self.pause_when_full {
                        if state.draining {
                            room = room.max(
                                self.pending_limit
                                    .saturating_add(DRAIN_BYTES)
                                    .saturating_sub(state.pending),
                            );
                        }
                        if room == 0 && state.pending == 0 {
                            // A limit of zero: one byte for each read.
                            room = 1;
                        }
                        if room == 0 {
                            return None;
                        }
                    }
                    let keep = bytes.len().min(room);
                    if keep != 0 {
                        state.events.push_back(Event {
                            stream: self.stream,
                            bytes: bytes[..keep].to_vec(),
                        });
                        state.pending += keep;
                    }
                    Some(keep)
                })
                .await;
            self.shared.changed.wake();
            bytes = &bytes[kept..];
            if !self.pause_when_full && !bytes.is_empty() {
                stop(&self.shared, Stop::OutputLimit);
                return;
            }
        }
    }
}
/// The process of a child, and with `manage_tree` its group.
struct Process {
    child: Box<dyn ChildWrapper>,
    #[cfg(unix)]
    group: Option<Group>,
}
/// A process group whose leader is not reaped before the end. The system could
/// otherwise give its number to a new group, which would then be killed.
#[cfg(unix)]
struct Group {
    id: libc::pid_t,
    outcome: Option<Result<Status, StoredError>>,
    ended: tokio::sync::oneshot::Receiver<io::Result<Status>>,
}
impl Process {
    #[cfg(unix)]
    fn new(mut child: Box<dyn ChildWrapper>, pid: u32, manage_tree: bool) -> io::Result<Self> {
        let mut group = None;
        if manage_tree {
            let id = pid as libc::pid_t;
            let (sender, ended) = tokio::sync::oneshot::channel();
            // Tokio can only wait and reap in one step.
            let watch = std::thread::Builder::new()
                .name("roc-child-exit".into())
                .stack_size(128 * 1024)
                .spawn(move || {
                    let _ = sender.send(wait_without_reaping(id));
                });
            if let Err(error) = watch {
                let _ = signal(-id, libc::SIGKILL);
                let _ = child.start_kill();
                return Err(error);
            }
            group = Some(Group {
                id,
                outcome: None,
                ended,
            });
        }
        Ok(Self { child, group })
    }
    #[cfg(windows)]
    fn new(child: Box<dyn ChildWrapper>, _pid: u32, _manage_tree: bool) -> io::Result<Self> {
        Ok(Self { child })
    }
    /// Whether the process itself stays unreaped until `reap`.
    fn is_kept(&self) -> bool {
        #[cfg(unix)]
        return self.group.is_some();
        #[cfg(windows)]
        false
    }
    /// How the process ended, once it has. May be dropped and called again.
    async fn ended(&mut self) -> io::Result<Status> {
        #[cfg(unix)]
        if let Some(group) = &mut self.group {
            if group.outcome.is_none() {
                let ended = (&mut group.ended)
                    .await
                    .unwrap_or_else(|_| Err(io::Error::other("lost track of the child")));
                group.outcome = Some(ended.map_err(|error| (error.kind(), error.to_string())));
            }
            let outcome = group.outcome.as_ref().expect("it was just set");
            return outcome.as_ref().copied().map_err(stored_error);
        }
        let status = self.child.wait().await?;
        #[cfg(unix)]
        if let Some(signal) = std::os::unix::process::ExitStatusExt::signal(&status) {
            return Ok(Status::Signaled(signal));
        }
        Ok(Status::Exited(status.code().unwrap_or(-1)))
    }
    /// Ask it to end. Windows has no way to do that. If this is refused, so is
    /// the kill that follows.
    fn terminate(&mut self) {
        #[cfg(unix)]
        let _ = self.signal(libc::SIGTERM);
        #[cfg(windows)]
        let _ = self.kill();
    }
    /// Kill it if it still runs, and what is left of its group. Fails if the
    /// system refuses that, as for a program that runs as another user.
    fn kill(&mut self) -> io::Result<()> {
        #[cfg(unix)]
        return self.signal(libc::SIGKILL);
        #[cfg(windows)]
        self.child.start_kill()
    }
    #[cfg(unix)]
    fn signal(&self, number: libc::c_int) -> io::Result<()> {
        let leader = match &self.group {
            Some(group) => {
                // This succeeds if any member gets the signal, so it does not
                // tell about the leader.
                let _ = signal(-group.id, number);
                group.id
            }
            None => match self.child.id() {
                Some(pid) => pid as libc::pid_t,
                // It is reaped.
                None => return Ok(()),
            },
        };
        match signal(leader, number) {
            Err(error) if error.raw_os_error() == Some(libc::ESRCH) => Ok(()),
            result => result,
        }
    }
    async fn reap(mut self) {
        // `ended` had the status, and any error.
        let _ = self.child.wait().await;
    }
}
#[cfg(unix)]
fn signal(target: libc::pid_t, signal: libc::c_int) -> io::Result<()> {
    #[cfg(test)]
    if let Some(pretended) = tests::pretended(target) {
        return pretended;
    }
    match unsafe { libc::kill(target, signal) } {
        0 => Ok(()),
        _ => Err(io::Error::last_os_error()),
    }
}
#[cfg(unix)]
fn wait_without_reaping(pid: libc::pid_t) -> io::Result<Status> {
    loop {
        // SAFETY: `info` is plain data, which `waitid` fills if it succeeds.
        let mut info = unsafe { std::mem::zeroed::<libc::siginfo_t>() };
        let flags = libc::WEXITED | libc::WNOWAIT;
        if unsafe { libc::waitid(libc::P_PID, pid as libc::id_t, &mut info, flags) } == 0 {
            let status = unsafe { info.si_status() };
            return Ok(match info.si_code {
                libc::CLD_EXITED => Status::Exited(status),
                _ => Status::Signaled(status),
            });
        }
        let error = io::Error::last_os_error();
        if error.kind() != io::ErrorKind::Interrupted {
            return Err(error);
        }
    }
}
/// Have the system kill the child when this program ends in any way.
#[cfg(target_os = "linux")]
fn end_with_parent(command: &mut std::process::Command) {
    use std::os::unix::process::CommandExt;
    let parent = std::process::id();
    let request = move || {
        // It belongs to the thread that starts the child: see `service`.
        let signal = libc::SIGKILL as libc::c_ulong;
        if unsafe { libc::prctl(libc::PR_SET_PDEATHSIG, signal) } != 0 {
            return Err(io::Error::last_os_error());
        }
        // The program may have ended before the request.
        if unsafe { libc::getppid() } as u32 != parent {
            unsafe { libc::_exit(1) };
        }
        Ok(())
    };
    // SAFETY: this runs between `fork` and `exec`, and only makes system calls.
    unsafe { command.pre_exec(request) };
}
fn spawn(mut config: Config) -> Result<Child, Error> {
    // A deadline too far away to represent never expires.
    let deadline = config
        .timeout
        .and_then(|timeout| tokio::time::Instant::now().checked_add(timeout));
    config.command.stdin(match config.stdin {
        StdinMode::Inherit => Stdio::inherit(),
        StdinMode::Null => Stdio::null(),
        StdinMode::Bytes(_) | StdinMode::Pipe => Stdio::piped(),
    });
    let merged = connect_output(&mut config).map_err(Error::Start)?;
    let merge = config.stderr == StderrMode::MergeWithStdout;
    let stderr_mode = match config.stderr {
        StderrMode::Separate(mode) => mode,
        StderrMode::MergeWithStdout => config.stdout,
    };
    #[cfg(target_os = "linux")]
    if config.end_with_parent {
        end_with_parent(&mut config.command);
    }
    #[cfg(unix)]
    if config.manage_tree {
        std::os::unix::process::CommandExt::process_group(&mut config.command, 0);
    }
    let mut command = CommandWrap::from(tokio::process::Command::from(config.command));
    command.wrap(KillOnDrop);
    #[cfg(windows)]
    if config.manage_tree {
        command.wrap(JobObject);
    }
    let shared = Arc::new(Shared {
        forwarding: crate::native_stdio::Owner::default(),
        state: Mutex::default(),
        changed: Wakers::new(),
        asked: Wakers::new(),
    });
    let mut child = {
        // Held for the start too, so that `shutdown` misses no child.
        let mut registry = registry();
        if registry.closed {
            return Err(Error::Interrupted);
        }
        #[cfg(unix)]
        let child = crate::runtime::with_original_signals(|| command.spawn());
        #[cfg(windows)]
        let child = command.spawn();
        let child = child.map_err(Error::Start)?;
        registry.children.retain(|entry| entry.strong_count() > 0);
        registry.children.push(Arc::downgrade(&shared));
        child
    };
    let stdout = merged.or_else(|| child.stdout().take());
    let stderr = child.stderr().take();
    let mut input_pipe = child.stdin().take();
    let pid = child
        .id()
        .ok_or_else(|| Error::Start(io::Error::other("Child has no process ID")))?;
    let process = Process::new(child, pid, config.manage_tree).map_err(Error::Start)?;

    let mut transfers = Vec::new();
    let pump = |stream, mode| Pump {
        shared: shared.clone(),
        stream,
        mode,
        output_limit: config.output_limit.unwrap_or(usize::MAX),
        pending_limit: config.pending_limit,
        pause_when_full: config.pause_when_full,
    };
    if let Some(pipe) = stdout {
        let pump = pump(Stream::Stdout, config.stdout);
        transfers.push(transfer(&shared, pump.run(pipe)));
    }
    if let Some(pipe) = stderr {
        let stream = if merge {
            Stream::Stdout
        } else {
            Stream::Stderr
        };
        transfers.push(transfer(&shared, pump(stream, stderr_mode).run(pipe)));
    }
    let mut writer = None;
    if let StdinMode::Bytes(input) = config.stdin {
        if let Some(mut pipe) = input_pipe.take() {
            writer = Some(transfer(
                &shared,
                async move { pipe.write_all(&input).await },
            ));
        }
    }
    let stdin = Arc::new(AsyncMutex::new(input_pipe));
    let handle = Child {
        pid,
        shared: shared.clone(),
        stdin: stdin.clone(),
    };
    tokio::spawn(supervise(
        process, shared, stdin, transfers, writer, deadline,
    ));
    Ok(handle)
}
/// Set where the child's output goes. A merged stream gives the end to read.
fn connect_output(config: &mut Config) -> io::Result<Option<tokio::process::ChildStdout>> {
    let stdout_file = config.stdout_file.take();
    if config.stdout == OutputMode::File {
        let file = stdout_file.ok_or_else(|| io::Error::other("missing stdout file"))?;
        if config.stderr == StderrMode::MergeWithStdout {
            // Duplicate the same open file description: offset and O_APPEND are
            // shared, so stderr cannot reopen/truncate the stdout destination.
            config.command.stderr(Stdio::from(file.try_clone()?));
        }
        config.command.stdout(Stdio::from(file));
    } else {
        config.command.stdout(output_stdio(config.stdout));
    }
    // Both descriptors share one kernel pipe, preserving their actual write ordering.
    Ok(match config.stderr {
        StderrMode::Separate(OutputMode::File) => {
            let file = config
                .stderr_file
                .take()
                .ok_or_else(|| io::Error::other("missing stderr file"))?;
            config.command.stderr(Stdio::from(file));
            None
        }
        StderrMode::Separate(mode) => {
            config.command.stderr(output_stdio(mode));
            None
        }
        StderrMode::MergeWithStdout if config.stdout == OutputMode::File => None,
        StderrMode::MergeWithStdout if config.stdout == OutputMode::Null => {
            config.command.stderr(Stdio::null());
            None
        }
        StderrMode::MergeWithStdout => {
            let (reader, writer) = std::io::pipe()?;
            config.command.stdout(Stdio::from(writer.try_clone()?));
            config.command.stderr(Stdio::from(writer));
            #[cfg(unix)]
            let reader = std::process::ChildStdout::from(std::os::fd::OwnedFd::from(reader));
            #[cfg(windows)]
            let reader =
                std::process::ChildStdout::from(std::os::windows::io::OwnedHandle::from(reader));
            Some(tokio::process::ChildStdout::from_std(reader)?)
        }
    })
}
/// Follow one child from its start until it is reaped.
async fn supervise(
    mut process: Process,
    shared: Arc<Shared>,
    stdin: Arc<AsyncMutex<Option<tokio::process::ChildStdin>>>,
    transfers: Vec<tokio::task::JoinHandle<()>>,
    writer: Option<tokio::task::JoinHandle<()>>,
    deadline: Option<tokio::time::Instant>,
) {
    enum Next {
        Ended(io::Result<Status>),
        Stop,
        Kill,
        Expired,
        GraceOver,
    }
    let transferred = || shared.when_asked(|state| (state.transfers == 0).then_some(()));
    let end_transfers = || {
        for transfer in transfers.iter().chain(&writer) {
            transfer.abort();
        }
    };
    let expiry = async {
        match deadline {
            // The timer rounds up to its next tick, so a deadline that
            // has already passed is decided here and not by a sleep the
            // command could finish before.
            Some(deadline) if deadline <= tokio::time::Instant::now() => {}
            Some(deadline) => tokio::time::sleep_until(deadline).await,
            None => std::future::pending::<()>().await,
        }
    };
    tokio::pin!(expiry);
    let mut expired = false;
    // Between the request of `stop` and the end of its grace.
    let mut stopping = false;
    // It could not be killed, and nobody waits for it.
    let mut given_up = false;
    let (ended, sweep, drain) = loop {
        // Polled in this order, so a deadline that has already passed (a zero
        // timeout) stops the command even if it would also have finished.
        let next = tokio::select! {
            biased;
            next = shared.when_asked(|state| match std::mem::take(&mut state.kill) {
                true => Some(Next::Kill),
                false => (!stopping && state.stop_by.is_some()).then_some(Next::Stop),
            }) => next,
            _ = &mut expiry, if !expired => Next::Expired,
            ended = async {
                let status = process.ended().await?;
                if !stopping {
                    transferred().await;
                }
                Ok(status)
            } => Next::Ended(ended),
            _ = stop_time(&shared), if stopping => Next::GraceOver,
        };
        let grace_over = matches!(next, Next::GraceOver);
        match next {
            Next::Expired => {
                expired = true;
                // This asks for the kill.
                stop(&shared, Stop::TimedOut);
            }
            Next::Stop => {
                stopping = true;
                shared.change(|state| state.input_cut = true);
                // It may end without reading all of its input, which is no
                // error now.
                if let Some(writer) = &writer {
                    writer.abort();
                }
                stdin.lock().await.take();
                process.terminate();
            }
            Next::Ended(ended) => {
                // A program may leave a daemon behind on purpose, so its own
                // end does not touch the rest of its group.
                let sweep = stopping || given_up || ended.is_err();
                if sweep {
                    let _ = process.kill();
                }
                break (ended, sweep, stopping);
            }
            Next::Kill | Next::GraceOver => match kill(&mut process, &shared).await {
                Ok(ended) => break (ended, true, grace_over),
                // The child goes on. So does a grace, unless it is over.
                Err(error) => {
                    given_up = shared.change(|state| {
                        // The result is known, or nobody asks for it.
                        let give_up = state.closed
                            || state.dropped
                            || state.stop.is_some()
                            || state.error.is_some();
                        if give_up || grace_over {
                            state.not_ended = Some((error.kind(), error.to_string()));
                            state.stop_by = None;
                            state.sweep = false;
                        }
                        state.done |= give_up;
                        state.input_cut |= give_up;
                        give_up
                    });
                    if given_up {
                        shared.forwarding.cancel();
                        end_transfers();
                        stdin.lock().await.take();
                    }
                    if given_up || grace_over {
                        stopping = false;
                    }
                }
            },
        }
    };
    if drain {
        // Its last output. Processes that are not in its group may keep the
        // pipes open, and a kill asks for no output.
        shared.change(|state| state.draining = true);
        tokio::select! {
            biased;
            _ = shared.when_asked(|state| state.kill.then_some(())) => {}
            _ = tokio::time::timeout(DRAIN, transferred()) => {}
        }
    }
    shared.forwarding.cancel();
    end_transfers();
    shared.forwarding.cancel_and_wait().await;
    shared.change(|state| state.input_cut = true);
    stdin.lock().await.take();
    let done = |state: &mut State| {
        match ended {
            Ok(status) => state.status = Some(status),
            // A pipe failure was recorded when it happened; anything else
            // here is a failure to wait for the process itself.
            Err(error) if state.error.is_none() => {
                state.error = Some((error.kind(), error.to_string()));
                state.reap_failed = true;
            }
            Err(_) => {}
        }
        state.done = true;
    };
    if sweep || !process.is_kept() {
        process.reap().await;
        shared.change(|state| {
            done(state);
            state.reaped = true;
        });
        return;
    }
    shared.change(done);
    // `stop` and `close` end the rest of the group, also now.
    let sweep = loop {
        let sweep = shared
            .when_asked(|state| match state.sweep {
                true => Some(Some(true)),
                false if state.dropped => Some(Some(false)),
                // `kill` alone does nothing to a child that has ended.
                false => std::mem::take(&mut state.kill).then_some(None),
            })
            .await;
        match sweep {
            Some(sweep) => break sweep,
            None => shared.change(|state| state.sent = Some(Ok(()))),
        }
    };
    if sweep {
        let _ = process.kill();
    }
    process.reap().await;
    shared.change(|state| state.reaped = true);
}
/// Kill the child and wait for its end. Fails if the system refuses the kill, or
/// if the child does not end.
async fn kill(process: &mut Process, shared: &Shared) -> io::Result<io::Result<Status>> {
    let patience = tokio::time::sleep(KILL_PATIENCE);
    tokio::pin!(patience);
    loop {
        let sent = process.kill();
        let answer = sent.as_ref().copied();
        let answer = answer.map_err(|error| (error.kind(), error.to_string()));
        shared.change(|state| state.sent = Some(answer));
        sent?;
        tokio::select! {
            biased;
            ended = process.ended() => return Ok(ended),
            _ = &mut patience => {
                return Err(io::Error::new(
                    io::ErrorKind::TimedOut,
                    "Child was killed but does not end",
                ));
            }
            // Another call waits for its answer.
            _ = shared.when_asked(|state| std::mem::take(&mut state.kill).then_some(())) => {}
        }
    }
}
/// The end of the grace that `stop` gave, which a later call can shorten.
async fn stop_time(shared: &Shared) {
    loop {
        let Some(by) = shared.state().stop_by else {
            return std::future::pending().await;
        };
        tokio::select! {
            _ = tokio::time::sleep_until(by.into()) => return,
            _ = shared.when_asked(|state| (state.stop_by != Some(by)).then_some(())) => {}
        }
    }
}

#[cfg(all(test, unix))]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};
    const SECOND: Duration = Duration::from_secs(1);

    #[test]
    fn pending_interruption_prevents_start_and_keeps_cleanup_available() {
        struct Pending;
        impl Drop for Pending {
            fn drop(&mut self) {
                crate::signals::set_test_pending(false);
            }
        }
        let child = Child::spawn(shell("sleep 30")).unwrap();
        crate::signals::set_test_pending(true);
        let _pending = Pending;
        assert!(matches!(
            Child::spawn(shell("exit 0")),
            Err(Error::Interrupted)
        ));
        assert!(matches!(
            child.wait(),
            Err(ChildError::Cmd(Error::Interrupted))
        ));
        assert!(matches!(
            child.read(SECOND),
            Err(ChildError::Cmd(Error::Interrupted))
        ));
        assert!(matches!(
            child.write(vec![1], SECOND),
            Err(ChildError::Cmd(Error::Interrupted))
        ));
        assert!(child.poll().unwrap().is_none());
        child.kill().unwrap();
        child.close_stdin().unwrap();
        child.close().unwrap();
        child.close().unwrap();
    }
    fn shell(script: &str) -> Config {
        let mut command = std::process::Command::new("sh");
        command.args(["-c", script]);
        Config {
            command,
            stdin: StdinMode::Null,
            stdout: OutputMode::Capture,
            stderr: StderrMode::Separate(OutputMode::Capture),
            stdout_file: None,
            stderr_file: None,
            timeout: Some(Duration::from_secs(3)),
            output_limit: Some(16 * 1024 * 1024),
            pending_limit: 1024 * 1024,
            pause_when_full: false,
            manage_tree: true,
            end_with_parent: false,
        }
    }
    fn run(config: Config) -> Result<Output, ChildError> {
        Child::spawn(config).unwrap().wait()
    }
    fn timed_out(result: Result<Output, ChildError>) -> Partial {
        match result {
            Err(ChildError::Cmd(Error::TimedOut(partial))) => partial,
            other => panic!("expected a timeout, got {other:?}"),
        }
    }
    fn limit_exceeded(result: Result<Output, ChildError>) -> Partial {
        match result {
            Err(ChildError::Cmd(Error::OutputLimitExceeded(partial))) => partial,
            other => panic!("expected an exceeded limit, got {other:?}"),
        }
    }
    fn io_kind<T: std::fmt::Debug>(result: Result<T, ChildError>) -> io::ErrorKind {
        match result {
            Err(ChildError::Cmd(Error::Io(error))) => error.kind(),
            other => panic!("expected an I/O error, got {other:?}"),
        }
    }
    #[test]
    fn nonzero_and_bytes() {
        let child = Child::spawn(shell("printf '\\377'; printf err >&2; exit 7")).unwrap();
        let output = child.wait().unwrap();
        assert_eq!(output.status, Status::Exited(7));
        assert_eq!(output.stdout, [255]);
        assert_eq!(output.stderr, b"err");
        assert_eq!(child.wait().unwrap().status, Status::Exited(7));
    }
    #[test]
    fn simultaneous_output_cannot_deadlock() {
        let output = run(shell(
            "(head -c 200000 /dev/zero >&2) & head -c 200000 /dev/zero; wait",
        ))
        .unwrap();
        assert_eq!(output.stdout.len(), 200000);
        assert_eq!(output.stderr.len(), 200000);
        assert_eq!(output.status, Status::Exited(0));
    }
    #[test]
    fn capture_limit_retains_bounded_partial_output() {
        let mut config = shell("printf err >&2; sleep 0.2; head -c 200000 /dev/zero");
        config.output_limit = Some(1000);
        let partial = limit_exceeded(run(config));
        assert_eq!(partial.stderr, b"err");
        assert_eq!(partial.stdout, vec![0; 997]);
    }
    #[test]
    fn zero_capture_limit_allows_no_output() {
        let mut config = shell("printf x");
        config.output_limit = Some(0);
        assert_eq!(limit_exceeded(run(config)), Partial::default());
    }
    #[test]
    fn no_capture_limit_keeps_everything() {
        let mut config = shell("head -c 200000 /dev/zero");
        config.output_limit = None;
        assert_eq!(run(config).unwrap().stdout.len(), 200000);
    }
    #[test]
    fn deadline_includes_descendant_pipe_ownership() {
        let mut config = shell("sleep 30 & exit 0");
        config.timeout = Some(Duration::from_millis(60));
        let before = Instant::now();
        timed_out(run(config));
        assert!(before.elapsed() < Duration::from_secs(2));
    }
    #[test]
    fn deadline_kills_and_returns_partial_output() {
        let mut config = shell("echo Hi; printf warn >&2; sleep 30");
        config.timeout = Some(Duration::from_millis(500));
        let before = Instant::now();
        let child = Child::spawn(config).unwrap();
        let partial = timed_out(child.wait());
        assert!(before.elapsed() < Duration::from_secs(5));
        assert_eq!(partial.stdout, b"Hi\n");
        assert_eq!(partial.stderr, b"warn");
        // The result is stable, and polling reports the same thing.
        assert_eq!(timed_out(child.wait()), partial);
        assert_eq!(timed_out(child.poll().map(Option::unwrap)), partial);
        // The process is gone: nothing answers to its ID.
        assert_eq!(unsafe { libc::kill(child.pid() as i32, 0) }, -1);
    }
    #[test]
    fn deadline_kills_a_spawned_child_nobody_waits_on() {
        let mut config = shell("sleep 30");
        config.timeout = Some(Duration::from_millis(100));
        let child = Child::spawn(config).unwrap();
        let before = Instant::now();
        loop {
            match child.poll() {
                Ok(None) => {
                    assert!(before.elapsed() < Duration::from_secs(5));
                    std::thread::sleep(Duration::from_millis(10));
                }
                other => {
                    assert_eq!(timed_out(other.map(Option::unwrap)), Partial::default());
                    break;
                }
            }
        }
    }
    #[test]
    fn zero_timeout_expires_immediately() {
        // The command would succeed at once; a zero deadline still wins.
        let mut config = shell("exit 0");
        config.timeout = Some(Duration::ZERO);
        let before = Instant::now();
        assert_eq!(timed_out(run(config)), Partial::default());
        let mut config = shell("sleep 30");
        config.timeout = Some(Duration::ZERO);
        assert_eq!(timed_out(run(config)), Partial::default());
        assert!(before.elapsed() < Duration::from_secs(5));
    }
    #[test]
    fn no_timeout_and_unrepresentable_timeout_do_not_expire() {
        let mut config = shell("sleep 0.2; echo done");
        config.timeout = None;
        assert_eq!(run(config).unwrap().stdout, b"done\n");
        let mut config = shell("echo done");
        config.timeout = Some(Duration::MAX);
        assert_eq!(run(config).unwrap().stdout, b"done\n");
    }
    #[test]
    fn interactive_stdin_and_chunked_output() {
        let mut config = shell("cat");
        config.stdin = StdinMode::Pipe;
        config.stdout = OutputMode::Pipe;
        let child = Child::spawn(config).unwrap();
        assert!(child.poll().unwrap().is_none());
        child.write(b"hello".to_vec(), SECOND).unwrap();
        child.close_stdin().unwrap();
        let mut bytes = Vec::new();
        while let Some(event) = child.read(SECOND).unwrap() {
            assert_eq!(event.stream, Stream::Stdout);
            bytes.extend(event.bytes);
        }
        assert_eq!(bytes, b"hello");
        // The end is reported again on every later read.
        assert!(child.read(Duration::ZERO).unwrap().is_none());
        assert_eq!(child.wait().unwrap().status, Status::Exited(0));
        child.close().unwrap();
        child.close().unwrap();
    }
    #[test]
    fn use_after_close_is_closed() {
        let mut config = shell("cat");
        config.stdin = StdinMode::Pipe;
        config.stdout = OutputMode::Pipe;
        let child = Child::spawn(config).unwrap();
        let pid = child.pid();
        child.close().unwrap();
        assert!(matches!(child.read(SECOND), Err(ChildError::Closed)));
        assert!(matches!(
            child.read(Duration::ZERO),
            Err(ChildError::Closed)
        ));
        assert!(matches!(
            child.write(b"x".to_vec(), SECOND),
            Err(ChildError::Closed)
        ));
        assert!(matches!(child.wait(), Err(ChildError::Closed)));
        assert!(matches!(child.poll(), Err(ChildError::Closed)));
        assert!(matches!(child.kill(), Err(ChildError::Closed)));
        assert!(matches!(child.close_stdin(), Err(ChildError::Closed)));
        // Closing again succeeds, and the process ID stays readable.
        child.close().unwrap();
        assert_eq!(child.pid(), pid);
    }
    #[test]
    fn close_kills_and_reaps_a_running_child() {
        let mut config = shell("sleep 30");
        config.stdin = StdinMode::Bytes(vec![1; 200000]);
        let child = Child::spawn(config).unwrap();
        let before = Instant::now();
        // The unread input pipe breaks when the child dies; that is not a
        // failure to close.
        child.close().unwrap();
        assert!(before.elapsed() < Duration::from_secs(2));
        assert_eq!(unsafe { libc::kill(child.pid() as i32, 0) }, -1);
    }
    #[test]
    fn zero_wait_read_returns_what_is_ready_or_times_out() {
        let mut config = shell("read line; echo \"$line\"; read line");
        config.stdin = StdinMode::Pipe;
        config.stdout = OutputMode::Pipe;
        let child = Child::spawn(config).unwrap();
        // Nothing has been written yet, and a zero wait does not block.
        let before = Instant::now();
        assert_eq!(io_kind(child.read(Duration::ZERO)), io::ErrorKind::TimedOut);
        assert!(before.elapsed() < Duration::from_millis(500));
        child.write(b"ping\n".to_vec(), SECOND).unwrap();
        // Wait for the reply to be queued, then take it without waiting.
        let deadline = Instant::now() + Duration::from_secs(5);
        let event = loop {
            match child.read(Duration::ZERO) {
                Ok(event) => break event.unwrap(),
                Err(error) => {
                    assert_eq!(io_kind::<()>(Err(error)), io::ErrorKind::TimedOut);
                    assert!(Instant::now() < deadline);
                    std::thread::sleep(Duration::from_millis(5));
                }
            }
        };
        assert_eq!(event.bytes, b"ping\n");
        // The child is still running, so a timed-out read is not the end.
        assert_eq!(
            io_kind(child.read(Duration::from_millis(20))),
            io::ErrorKind::TimedOut
        );
        assert!(child.poll().unwrap().is_none());
        child.close_stdin().unwrap();
        assert!(child.read(SECOND).unwrap().is_none());
    }
    #[test]
    fn write_without_a_pipe_is_broken_pipe_and_a_full_pipe_times_out() {
        let child = Child::spawn(shell("sleep 30")).unwrap();
        assert_eq!(
            io_kind(child.write(b"x".to_vec(), SECOND)),
            io::ErrorKind::BrokenPipe
        );
        let mut config = shell("sleep 30");
        config.stdin = StdinMode::Pipe;
        let child = Child::spawn(config).unwrap();
        // More than a pipe holds, to a child that never reads.
        let input = vec![7; 4 * 1024 * 1024];
        assert_eq!(
            io_kind(child.write(input.clone(), Duration::ZERO)),
            io::ErrorKind::TimedOut
        );
        assert_eq!(
            io_kind(child.write(input, Duration::from_millis(50))),
            io::ErrorKind::TimedOut
        );
        child.close_stdin().unwrap();
        assert_eq!(
            io_kind(child.write(b"x".to_vec(), SECOND)),
            io::ErrorKind::BrokenPipe
        );
    }
    #[test]
    fn cwd_does_not_change_parent() {
        let original = std::env::current_dir().unwrap();
        let tmp = tempfile::tempdir().unwrap();
        let mut config = shell("pwd");
        config.command.current_dir(tmp.path());
        let child = Child::spawn(config).unwrap();
        let output = child.wait().unwrap();
        assert_eq!(
            std::path::Path::new(String::from_utf8(output.stdout).unwrap().trim()),
            std::fs::canonicalize(tmp.path()).unwrap()
        );
        assert_eq!(std::env::current_dir().unwrap(), original);
    }
    #[test]
    fn drop_terminates_and_reaps() {
        let child = Child::spawn(shell("sleep 30")).unwrap();
        let shared = child.shared.clone();
        drop(child);
        let soon = Some(Instant::now() + Duration::from_secs(2));
        shared
            .wait_for(soon, |state| state.reaped.then_some(()))
            .unwrap();
    }
    #[test]
    fn repeated_file_writes_share_offsets_without_using_capture_budgets() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("child.log");
        let mut config =
            shell("i=0; while [ $i -lt 4096 ]; do printf out; printf err >&2; i=$((i+1)); done");
        config.stdout = OutputMode::File;
        config.stdout_file = Some(std::fs::File::create(&path).unwrap());
        config.stderr = StderrMode::MergeWithStdout;
        config.output_limit = Some(1);
        config.pending_limit = 1;
        let output = run(config).unwrap();
        assert_eq!(output.status, Status::Exited(0));
        assert!(output.stdout.is_empty() && output.stderr.is_empty());
        assert_eq!(std::fs::read(path).unwrap(), b"outerr".repeat(4096));
    }

    #[test]
    fn merged_output_preserves_kernel_pipe_order() {
        let mut config = shell("printf a; printf b >&2; printf c; printf d >&2");
        config.stderr = StderrMode::MergeWithStdout;
        let output = run(config).unwrap();
        assert_eq!(output.stdout, b"abcd");
        assert!(output.stderr.is_empty());
    }
    #[test]
    fn merged_output_follows_a_piped_or_null_stdout() {
        let mut config = shell("printf a; printf b >&2");
        config.stdout = OutputMode::Pipe;
        config.stderr = StderrMode::MergeWithStdout;
        let child = Child::spawn(config).unwrap();
        let mut bytes = Vec::new();
        while let Some(event) = child.read(SECOND).unwrap() {
            assert_eq!(event.stream, Stream::Stdout);
            bytes.extend(event.bytes);
        }
        assert_eq!(bytes, b"ab");
        let mut config = shell("printf a; printf b >&2");
        config.stdout = OutputMode::Null;
        config.stderr = StderrMode::MergeWithStdout;
        let output = run(config).unwrap();
        assert!(output.stdout.is_empty() && output.stderr.is_empty());
    }
    #[test]
    fn separate_pipes_are_tagged_by_stream() {
        let mut config = shell("printf out; sleep 0.2; printf err >&2");
        config.stdout = OutputMode::Pipe;
        config.stderr = StderrMode::Separate(OutputMode::Pipe);
        let child = Child::spawn(config).unwrap();
        let mut events = Vec::new();
        while let Some(event) = child.read(SECOND).unwrap() {
            events.push((event.stream, event.bytes));
        }
        assert_eq!(
            events,
            [
                (Stream::Stdout, b"out".to_vec()),
                (Stream::Stderr, b"err".to_vec())
            ]
        );
    }
    #[test]
    fn automatic_input_is_not_lost_by_wait() {
        let mut config = shell("cat");
        config.stdin = StdinMode::Bytes(vec![42; 200000]);
        let output = run(config).unwrap();
        assert_eq!(output.stdout, vec![42; 200000]);
    }
    #[test]
    fn wait_closes_interactive_stdin() {
        let mut config = shell("cat");
        config.stdin = StdinMode::Pipe;
        let child = Child::spawn(config).unwrap();
        assert_eq!(child.wait().unwrap().status, Status::Exited(0));
    }
    #[test]
    fn signal_status_and_kill() {
        let child = Child::spawn(shell("sleep 30")).unwrap();
        child.kill().unwrap();
        // A kill the caller asked for is a status, not an error.
        let output = child.wait().unwrap();
        assert_eq!(output.status, Status::Signaled(libc::SIGKILL));
        // Killing a child that is gone does nothing.
        child.kill().unwrap();
        assert_eq!(child.wait().unwrap(), output);
    }
    #[test]
    fn signal_a_child_sends_itself_is_its_status() {
        let output = run(shell("kill -TERM $$")).unwrap();
        assert_eq!(output.status, Status::Signaled(libc::SIGTERM));
    }
    #[test]
    fn pending_output_limit_is_bounded() {
        let mut config = shell("head -c 200000 /dev/zero");
        config.stdout = OutputMode::Pipe;
        config.pending_limit = 1000;
        let child = Child::spawn(config).unwrap();
        // Piped output is not captured, so the partial output is empty.
        assert_eq!(limit_exceeded(child.wait()), Partial::default());
        let mut pending = 0;
        while let Some(event) = child.read(SECOND).unwrap() {
            pending += event.bytes.len();
        }
        assert_eq!(pending, 1000);
    }
    #[test]
    fn native_arguments_survive_without_utf8_conversion() {
        use std::os::unix::ffi::OsStringExt;
        let mut config = shell("printf '%s' \"$1\"");
        config
            .command
            .arg("script")
            .arg(std::ffi::OsString::from_vec(vec![255, 42]));
        let output = run(config).unwrap();
        assert_eq!(output.stdout, [255, 42]);
    }
    #[test]
    fn missing_program_is_a_start_failure() {
        let mut config = shell("");
        config.command = std::process::Command::new("/does/not/exist/basic-cli");
        // Even a zero deadline does not hide that nothing was started.
        config.timeout = Some(Duration::ZERO);
        match Child::spawn(config) {
            Err(Error::Start(error)) => assert_eq!(error.kind(), io::ErrorKind::NotFound),
            Err(other) => panic!("expected a start failure, got {other:?}"),
            Ok(_) => panic!("expected a start failure, got a child"),
        }
    }
    #[test]
    fn unstartable_program_is_a_start_failure() {
        let tmp = tempfile::tempdir().unwrap();
        let mut config = shell("");
        config.command = std::process::Command::new(tmp.path());
        match Child::spawn(config) {
            Err(Error::Start(error)) => {
                assert_eq!(error.kind(), io::ErrorKind::PermissionDenied)
            }
            Err(other) => panic!("expected a start failure, got {other:?}"),
            Ok(_) => panic!("expected a start failure, got a child"),
        }
    }
    /// The process IDs that a script printed, one on each line.
    fn pids(output: &[u8]) -> Vec<i32> {
        let lines = std::str::from_utf8(output).unwrap().lines();
        lines.map(|line| line.trim().parse().unwrap()).collect()
    }
    /// Whether a process ends soon. Nobody may reap one that is not ours.
    fn ends(pid: i32) -> bool {
        let soon = Instant::now() + Duration::from_secs(5);
        while Instant::now() < soon {
            let state = std::process::Command::new("ps")
                .args(["-o", "stat=", "-p", &pid.to_string()])
                .output()
                .unwrap()
                .stdout;
            if state.is_empty() || state.starts_with(b"Z") {
                return true;
            }
            std::thread::sleep(Duration::from_millis(10));
        }
        false
    }
    fn piped(script: &str) -> Config {
        let mut config = shell(script);
        config.stdin = StdinMode::Pipe;
        config.stdout = OutputMode::Pipe;
        config.timeout = Some(Duration::from_secs(20));
        config
    }
    /// All that is left to read.
    fn rest(child: &Child) -> Vec<u8> {
        let mut bytes = Vec::new();
        while let Some(event) = child.read(Duration::from_secs(5)).unwrap() {
            bytes.extend(event.bytes);
        }
        bytes
    }
    /// Run `f` like a task that is canceled `after` it began.
    fn canceled<T>(after: Duration, f: impl FnOnce() -> T) -> T {
        let token = crate::signals::Token::new();
        std::thread::scope(|scope| {
            scope.spawn(|| {
                std::thread::sleep(after);
                token.mark();
                token.wake();
            });
            crate::signals::with_token(token.clone(), f)
        })
    }
    /// Until another thread writes.
    fn write_begun<T>(child: &Child, writer: &std::thread::ScopedJoinHandle<T>) {
        while child.stdin.try_lock().is_ok() && !writer.is_finished() {
            std::thread::sleep(Duration::from_millis(1));
        }
    }
    const MOMENT: Duration = Duration::from_millis(50);

    #[test]
    fn threads_read_write_wait_and_stop_at_the_same_time() {
        let mut config = piped("cat; echo; exec sleep 30");
        // The reader may fall behind.
        config.pause_when_full = true;
        let child = Child::spawn(config).unwrap();
        let all = AtomicUsize::new(0);
        std::thread::scope(|scope| {
            scope.spawn(|| {
                while let Some(event) = child.read(SECOND * 10).unwrap() {
                    all.fetch_add(event.bytes.len(), Ordering::Relaxed);
                }
            });
            let writer = scope.spawn(|| child.write(vec![b'x'; 4 << 20], SECOND * 10));
            write_begun(&child, &writer);
            // This closes stdin, so the last line shows that it waits.
            let waiter = scope.spawn(|| child.wait().unwrap().status);
            writer.join().unwrap().unwrap();
            while all.load(Ordering::Relaxed) != (4 << 20) + 1 {
                std::thread::sleep(Duration::from_millis(1));
            }
            child.stop(SECOND * 10).unwrap();
            assert_eq!(waiter.join().unwrap(), Status::Signaled(libc::SIGTERM));
        });
    }
    #[test]
    fn close_ends_the_calls_of_other_threads() {
        let child = Child::spawn(piped("sleep 30")).unwrap();
        std::thread::scope(|scope| {
            let read = scope.spawn(|| child.read(SECOND * 10));
            let wrote = scope.spawn(|| child.write(vec![0; 4 << 20], SECOND * 10));
            write_begun(&child, &wrote);
            let queued = scope.spawn(|| child.write(vec![0; 4 << 20], SECOND * 10));
            std::thread::sleep(MOMENT);
            let waited = scope.spawn(|| child.wait());
            std::thread::sleep(MOMENT);
            child.close().unwrap();
            assert!(matches!(read.join().unwrap(), Err(ChildError::Closed)));
            assert!(matches!(wrote.join().unwrap(), Err(ChildError::Closed)));
            assert!(matches!(queued.join().unwrap(), Err(ChildError::Closed)));
            assert!(matches!(waited.join().unwrap(), Err(ChildError::Closed)));
        });
    }
    #[test]
    fn a_write_ends_with_the_child_although_a_daemon_holds_the_pipe() {
        let mut config = piped("sleep 3 <&0 >/dev/null 2>&1 & echo $!; exec sleep 30");
        config.manage_tree = false;
        let child = Child::spawn(config).unwrap();
        let daemon = pids(&child.read(SECOND * 5).unwrap().unwrap().bytes)[0];
        let before = Instant::now();
        std::thread::scope(|scope| {
            let wrote = scope.spawn(|| child.write(vec![0; 4 << 20], SECOND * 10));
            std::thread::sleep(MOMENT);
            child.stop(SECOND * 10).unwrap();
            assert_eq!(io_kind(wrote.join().unwrap()), io::ErrorKind::BrokenPipe);
        });
        assert!(before.elapsed() < SECOND * 2);
        unsafe { libc::kill(daemon, libc::SIGKILL) };
    }
    #[test]
    fn closing_stdin_does_not_wait_for_a_write_and_does_not_cut_it() {
        let child = Child::spawn(piped("sleep 0.3; wc -c")).unwrap();
        std::thread::scope(|scope| {
            let wrote = scope.spawn(|| child.write(vec![0; 1 << 20], SECOND * 10));
            write_begun(&child, &wrote);
            let before = Instant::now();
            child.close_stdin().unwrap();
            assert!(before.elapsed() < Duration::from_millis(200));
            assert_eq!(
                io_kind(child.write(vec![0], SECOND * 5)),
                io::ErrorKind::BrokenPipe
            );
            wrote.join().unwrap().unwrap();
        });
        assert_eq!(pids(&rest(&child)), [1 << 20]);
    }
    #[test]
    fn reads_get_the_chunks_in_the_order_they_came() {
        let child = Child::spawn(piped("while read line; do echo $line; done")).unwrap();
        std::thread::scope(|scope| {
            let mut reads = Vec::new();
            for patience in [SECOND * 10, MOMENT * 5, SECOND * 10] {
                let child = &child;
                reads.push(scope.spawn(move || child.read(patience)));
                std::thread::sleep(MOMENT);
            }
            // The second one gives up, and the third takes its place.
            std::thread::sleep(MOMENT * 5);
            child.write(b"1\n".to_vec(), SECOND).unwrap();
            std::thread::sleep(MOMENT);
            child.write(b"2\n".to_vec(), SECOND).unwrap();
            let mut reads = reads.into_iter().map(|read| read.join().unwrap());
            assert_eq!(reads.next().unwrap().unwrap().unwrap().bytes, b"1\n");
            assert_eq!(io_kind(reads.next().unwrap()), io::ErrorKind::TimedOut);
            assert_eq!(reads.next().unwrap().unwrap().unwrap().bytes, b"2\n");
        });
    }
    #[test]
    fn a_canceled_caller_stops_waiting_and_the_child_goes_on() {
        let child = Child::spawn(piped("sleep 30")).unwrap();
        let before = Instant::now();
        let interrupted = |error| matches!(error, ChildError::Cmd(Error::Interrupted));
        let read = canceled(MOMENT, || child.read(SECOND * 10));
        assert!(interrupted(read.unwrap_err()));
        let wrote = canceled(MOMENT, || child.write(vec![0; 4 << 20], SECOND * 10));
        assert!(interrupted(wrote.unwrap_err()));
        let waited = canceled(MOMENT, || child.wait());
        assert!(interrupted(waited.unwrap_err()));
        assert!(child.poll().unwrap().is_none());
        // Cleanup works all the same.
        canceled(Duration::ZERO, || {
            std::thread::sleep(MOMENT);
            child.stop(SECOND * 10).unwrap();
            child.close().unwrap();
        });
        assert!(before.elapsed() < SECOND * 5);
    }
    #[test]
    fn a_canceled_caller_ends_its_foreground_command() {
        let mut config = shell("sleep 30 & echo $!; wait");
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("pid");
        config.stdout = OutputMode::File;
        config.stdout_file = Some(std::fs::File::create(&path).unwrap());
        let child = Child::spawn(config).unwrap();
        let ran = canceled(MOMENT * 4, || child.wait_foreground());
        assert!(matches!(ran, Err(ChildError::Cmd(Error::Interrupted))));
        assert_eq!(unsafe { libc::kill(child.pid() as i32, 0) }, -1);
        assert!(ends(pids(&std::fs::read(path).unwrap())[0]));
    }
    #[test]
    fn stop_lets_the_child_write_its_last_line() {
        for manage_tree in [true, false] {
            let script = "trap 'echo last; exit 3' TERM; echo ready; while :; do sleep 0.02; done";
            let mut config = piped(script);
            config.manage_tree = manage_tree;
            let child = Child::spawn(config).unwrap();
            assert_eq!(child.read(SECOND * 5).unwrap().unwrap().bytes, b"ready\n");
            let before = Instant::now();
            child.stop(SECOND * 10).unwrap();
            assert!(before.elapsed() < SECOND * 5);
            assert_eq!(rest(&child), b"last\n");
            assert_eq!(child.wait().unwrap().status, Status::Exited(3));
            // Again, and in any state.
            child.stop(SECOND * 10).unwrap();
            child.kill().unwrap();
            assert_eq!(child.wait().unwrap().status, Status::Exited(3));
            child.close().unwrap();
            assert!(matches!(child.stop(SECOND), Err(ChildError::Closed)));
        }
    }
    #[test]
    fn stop_closes_stdin_first() {
        let script = "trap '' TERM; echo ready; cat; echo end of input";
        let child = Child::spawn(piped(script)).unwrap();
        assert_eq!(child.read(SECOND * 5).unwrap().unwrap().bytes, b"ready\n");
        child.stop(SECOND * 10).unwrap();
        assert_eq!(rest(&child), b"end of input\n");
        assert_eq!(child.wait().unwrap().status, Status::Exited(0));
    }
    #[test]
    fn stop_is_no_error_for_a_child_that_has_not_read_its_input() {
        let mut config = piped(
            "trap 'exec <&-; sleep 0.1; exit 4' TERM; echo ready; while :; do sleep 0.02; done",
        );
        config.stdin = StdinMode::Bytes(vec![0; 1 << 20]);
        let child = Child::spawn(config).unwrap();
        assert_eq!(child.read(SECOND * 5).unwrap().unwrap().bytes, b"ready\n");
        child.stop(SECOND * 10).unwrap();
        assert_eq!(child.wait().unwrap().status, Status::Exited(4));
    }
    #[test]
    fn stop_kills_what_ignores_it_after_the_grace() {
        let script = "trap '' TERM; echo ready; while :; do sleep 0.02; done";
        let child = Child::spawn(piped(script)).unwrap();
        assert_eq!(child.read(SECOND * 5).unwrap().unwrap().bytes, b"ready\n");
        let before = Instant::now();
        std::thread::scope(|scope| {
            // The earliest end counts.
            scope.spawn(|| child.stop(SECOND * 15).unwrap());
            std::thread::sleep(MOMENT);
            child.stop(MOMENT * 4).unwrap();
        });
        assert!(before.elapsed() >= MOMENT * 5);
        assert!(before.elapsed() < SECOND * 5);
        let status = child.wait().unwrap().status;
        assert_eq!(status, Status::Signaled(libc::SIGKILL));
    }
    #[test]
    fn stop_and_close_end_the_group_of_a_leader_that_has_exited() {
        // Nothing is left that holds the pipe, so the child counts as done.
        let script = "sleep 30 </dev/null >/dev/null 2>&1 & echo $!";
        type End = fn(&Child);
        let ends_group: [End; 2] = [
            |child| child.stop(SECOND).unwrap(),
            |child| child.close().unwrap(),
        ];
        for end in ends_group {
            let child = Child::spawn(piped(script)).unwrap();
            let left = pids(&rest(&child))[0];
            assert_eq!(child.wait().unwrap().status, Status::Exited(0));
            // It still has its number, and the rest of the group runs.
            assert_eq!(unsafe { libc::kill(child.pid() as i32, 0) }, 0);
            assert_eq!(unsafe { libc::kill(left, 0) }, 0);
            end(&child);
            assert_eq!(unsafe { libc::kill(child.pid() as i32, 0) }, -1);
            assert!(ends(left));
        }
        // A leader that ends in time does not wait for the others either.
        let child = Child::spawn(piped("(trap '' TERM; sleep 30) & echo $!; wait")).unwrap();
        let left = pids(&child.read(SECOND * 5).unwrap().unwrap().bytes)[0];
        std::thread::sleep(MOMENT * 2);
        let before = Instant::now();
        child.stop(SECOND * 15).unwrap();
        assert!(before.elapsed() < SECOND * 5);
        assert!(ends(left));
    }
    #[test]
    fn a_daemon_outlives_a_leader_that_exits_by_itself() {
        let child = Child::spawn(piped("sleep 30 </dev/null >/dev/null 2>&1 & echo $!")).unwrap();
        let daemon = pids(&rest(&child))[0];
        let shared = child.shared.clone();
        drop(child);
        let soon = Some(Instant::now() + SECOND * 5);
        shared
            .wait_for(soon, |state| state.reaped.then_some(()))
            .unwrap();
        std::thread::sleep(MOMENT);
        assert_eq!(unsafe { libc::kill(daemon, 0) }, 0);
        unsafe { libc::kill(daemon, libc::SIGKILL) };
        assert!(ends(daemon));
    }
    #[test]
    fn a_full_queue_makes_the_child_wait() {
        for limit in [100_000, 0] {
            let bytes = if limit == 0 { 300 } else { 3_000_000 };
            let mut config = piped(&format!("head -c {bytes} /dev/zero; echo x"));
            config.pending_limit = limit;
            config.pause_when_full = true;
            let child = Child::spawn(config).unwrap();
            std::thread::sleep(MOMENT * 4);
            assert!(child.shared.state().pending <= limit.max(1));
            assert!(limit == 0 || child.poll().unwrap().is_none());
            let output = rest(&child);
            assert_eq!(output.len(), bytes + 2);
            assert!(output.ends_with(b"\0x\n"));
            assert_eq!(child.wait().unwrap().status, Status::Exited(0));
        }
    }
    #[test]
    fn stop_reads_what_the_child_left_in_its_pipe() {
        let directory = tempfile::tempdir().unwrap();
        let written = directory.path().join("written");
        // Linux gives a user with many pipes ones of 8 KiB.
        let script = "trap 'exit 3' TERM; head -c 8000 /dev/zero; echo last; : >written; while :; do sleep 0.02; done";
        let mut config = piped(script);
        config.command.current_dir(directory.path());
        config.pending_limit = 1000;
        config.pause_when_full = true;
        let child = Child::spawn(config).unwrap();
        while !written.exists() && child.poll().unwrap().is_none() {
            std::thread::sleep(Duration::from_millis(1));
        }
        child.stop(SECOND * 10).unwrap();
        assert_eq!(child.wait().unwrap().status, Status::Exited(3));
        let output = rest(&child);
        assert_eq!(output.len(), 8005);
        assert!(output.ends_with(b"last\n"));
    }
    #[test]
    fn stop_ends_a_child_that_waits_for_its_reader() {
        let mut config = piped("trap 'echo last; exit 3' TERM; while :; do echo line; done");
        config.pending_limit = 1000;
        config.pause_when_full = true;
        let child = Child::spawn(config).unwrap();
        std::thread::sleep(MOMENT * 4);
        let before = Instant::now();
        child.stop(MOMENT * 4).unwrap();
        assert!(before.elapsed() < SECOND * 5);
        // Without a read before.
        child.wait().unwrap();
        // The queue, and what a pipe and a pump hold.
        assert!((1000 + 4096..1000 + 100_000).contains(&rest(&child).len()));

        let mut config = piped("exec yes");
        config.pending_limit = 1000;
        config.pause_when_full = true;
        let child = Child::spawn(config).unwrap();
        std::thread::sleep(MOMENT);
        child.kill().unwrap();
        assert_eq!(
            child.wait().unwrap().status,
            Status::Signaled(libc::SIGKILL)
        );
    }
    #[test]
    fn a_child_is_ready_exactly_when_a_read_would_not_wait() {
        let ready = |child: &Child, within: Duration| {
            let readable = std::future::poll_fn(|cx| child.poll_readable(cx));
            block_on(Some(Instant::now() + within), readable).is_some()
        };
        let child = Child::spawn(piped("while read line; do echo $line; done")).unwrap();
        assert!(!ready(&child, MOMENT));
        std::thread::scope(|scope| {
            scope.spawn(|| {
                std::thread::sleep(MOMENT);
                child.write(b"1\n".to_vec(), SECOND).unwrap();
            });
            assert!(ready(&child, SECOND * 5));
        });
        // It took nothing.
        assert!(ready(&child, Duration::ZERO));
        assert_eq!(child.read(Duration::ZERO).unwrap().unwrap().bytes, b"1\n");
        assert!(!ready(&child, Duration::ZERO));
        std::thread::scope(|scope| {
            scope.spawn(|| {
                std::thread::sleep(MOMENT);
                child.close_stdin().unwrap();
            });
            assert!(ready(&child, SECOND * 5));
        });
        assert!(child.read(Duration::ZERO).unwrap().is_none());
        assert!(ready(&child, Duration::ZERO));

        let child = Child::spawn(piped("sleep 30")).unwrap();
        std::thread::scope(|scope| {
            scope.spawn(|| {
                std::thread::sleep(MOMENT);
                child.close().unwrap();
            });
            assert!(ready(&child, SECOND * 5));
        });
    }
    #[test]
    fn a_child_of_a_task_gets_every_signal() {
        for (number, signal) in [
            (libc::SIGINT, "INT"),
            (libc::SIGTERM, "TERM"),
            (libc::SIGHUP, "HUP"),
            (libc::SIGUSR1, "USR1"),
            (libc::SIGUSR2, "USR2"),
        ] {
            // `nohup` and a shell's `&` have programs ignore some, and their
            // children with them.
            let mut action = unsafe { std::mem::zeroed::<libc::sigaction>() };
            unsafe { libc::sigaction(number, std::ptr::null(), &mut action) };
            if action.sa_sigaction == libc::SIG_IGN {
                continue;
            }
            let status = std::thread::spawn(move || {
                crate::runtime::block_signals();
                run(shell(&format!("kill -{signal} $$; exit 9")))
                    .unwrap()
                    .status
            });
            let status = status.join().unwrap();
            assert_eq!(status, Status::Signaled(number));
        }
    }
    /// What needs a process of its own. The test that starts it gives the mode.
    #[test]
    fn helper() {
        let kept = |script: &str, end_with_parent| {
            let mut config = piped(script);
            config.end_with_parent = end_with_parent;
            Child::spawn(config).unwrap()
        };
        match std::env::var("BASIC_CLI_CHILD_TEST").as_deref() {
            Ok("end-with-parent") => {
                let children = [kept("exec sleep 30", true), kept("exec sleep 30", false)];
                println!("\npids {} {}", children[0].pid(), children[1].pid());
                std::thread::sleep(SECOND * 30);
            }
            Ok("shutdown") => {
                let child = kept("exec sleep 30", false);
                let stubborn = Pretender::spawn(piped("exec sleep 30"), Pretend::Refused);
                within(AT_ONCE, shutdown);
                assert!(child.poll().unwrap().is_some());
                assert!(stubborn.0.poll().is_err() && stubborn.runs());
                let refused = Child::spawn(shell("exit 0"));
                assert!(matches!(refused, Err(Error::Interrupted)));
                println!("\nrefused");
            }
            _ => {}
        }
    }
    fn run_helper(mode: &str) -> std::process::Child {
        std::process::Command::new(std::env::current_exe().unwrap())
            .args(["--exact", "process_service::tests::helper", "--nocapture"])
            .env("BASIC_CLI_CHILD_TEST", mode)
            .stdout(Stdio::piped())
            .spawn()
            .unwrap()
    }
    #[cfg(target_os = "linux")]
    #[test]
    fn end_with_parent_covers_a_killed_program() {
        use std::io::BufRead;
        let mut program = run_helper("end-with-parent");
        let mut output = io::BufReader::new(program.stdout.take().unwrap()).lines();
        let pids: Vec<i32> = output
            .find_map(|line| Some(line.unwrap().strip_prefix("pids ")?.to_owned()))
            .unwrap()
            .split(' ')
            .map(|pid| pid.parse().unwrap())
            .collect();
        program.kill().unwrap();
        program.wait().unwrap();
        assert!(ends(pids[0]));
        assert_eq!(unsafe { libc::kill(pids[1], 0) }, 0);
        unsafe { libc::kill(pids[1], libc::SIGKILL) };
    }
    #[test]
    fn no_child_starts_after_the_shutdown() {
        let output = run_helper("shutdown").wait_with_output().unwrap();
        assert!(output.status.success());
        assert!(String::from_utf8_lossy(&output.stdout).contains("\nrefused\n"));
    }
    /// How the system treats the signals to some processes.
    #[derive(Clone, Copy, PartialEq)]
    enum Pretend {
        /// As for a process of another user.
        Refused,
        /// As for a process that waits for a device. Its signals stay pending.
        NotEnding,
        /// Only its leader is of another user.
        LeaderRefused,
    }
    static PRETENDED: Mutex<Vec<(libc::pid_t, Pretend)>> = Mutex::new(Vec::new());
    pub(super) fn pretended(target: libc::pid_t) -> Option<io::Result<()>> {
        let pretended = PRETENDED.lock().unwrap();
        let (_, pretend) = pretended.iter().find(|(pid, _)| *pid == target.abs())?;
        let refused = || Err(io::Error::from_raw_os_error(libc::EPERM));
        match pretend {
            Pretend::Refused => Some(refused()),
            Pretend::NotEnding => Some(Ok(())),
            Pretend::LeaderRefused => Some(if target < 0 { Ok(()) } else { refused() }),
        }
    }
    /// A child that pretends until this is dropped, which also ends it.
    struct Pretender(Child);
    impl Pretender {
        fn spawn(config: Config, pretend: Pretend) -> Self {
            let child = Child::spawn(config).unwrap();
            let pid = child.pid() as libc::pid_t;
            PRETENDED.lock().unwrap().push((pid, pretend));
            Self(child)
        }
        fn end(&self) {
            unsafe { libc::kill(-(self.0.pid() as i32), libc::SIGKILL) };
        }
        fn runs(&self) -> bool {
            !self.0.shared.state().reaped && unsafe { libc::kill(self.0.pid() as i32, 0) } == 0
        }
        fn is_reaped_once_it_ends(&self) {
            self.end();
            reaped(&self.0.shared);
            assert_eq!(unsafe { libc::kill(self.0.pid() as i32, 0) }, -1);
        }
    }
    impl Drop for Pretender {
        fn drop(&mut self) {
            if !self.0.shared.state().reaped {
                self.end();
            }
            let pid = self.0.pid() as libc::pid_t;
            PRETENDED.lock().unwrap().retain(|(other, _)| *other != pid);
        }
    }
    fn reaped(shared: &Shared) {
        let soon = Some(Instant::now() + SECOND * 5);
        shared
            .wait_for(soon, |state| state.reaped.then_some(()))
            .unwrap();
    }
    /// Run `f` and check how long it took.
    fn within<T>(times: std::ops::Range<Duration>, f: impl FnOnce() -> T) -> T {
        let before = Instant::now();
        let value = f();
        let took = before.elapsed();
        assert!(times.contains(&took), "{took:?}");
        value
    }
    const AT_ONCE: std::ops::Range<Duration> = Duration::ZERO..Duration::from_millis(700);

    #[test]
    fn a_refused_kill_is_an_error_and_the_child_goes_on() {
        for (pretend, manage_tree) in [
            (Pretend::Refused, true),
            (Pretend::Refused, false),
            (Pretend::LeaderRefused, true),
        ] {
            // Its own group in any case, for the test to end it.
            let mut config =
                piped("echo 1; while [ ! -e go ]; do sleep 0.02; done; echo 2; exec sleep 30");
            let directory = tempfile::tempdir().unwrap();
            config.command.current_dir(directory.path());
            config.manage_tree = manage_tree;
            std::os::unix::process::CommandExt::process_group(&mut config.command, 0);
            let pretender = Pretender::spawn(config, pretend);
            let child = &pretender.0;
            let refused = io::ErrorKind::PermissionDenied;
            assert_eq!(io_kind(within(AT_ONCE, || child.kill())), refused);
            assert_eq!(child.read(SECOND * 5).unwrap().unwrap().bytes, b"1\n");
            let after_grace = MOMENT * 4..SECOND * 3;
            let stopped = within(after_grace, || child.stop(MOMENT * 4));
            assert_eq!(io_kind(stopped), refused);
            // It is a child as before, whose output still comes.
            assert!(child.poll().unwrap().is_none());
            std::fs::write(directory.path().join("go"), b"").unwrap();
            assert_eq!(child.read(SECOND * 5).unwrap().unwrap().bytes, b"2\n");
            // In the grace of another call too, which goes on.
            std::thread::scope(|scope| {
                let stopped =
                    scope.spawn(|| within(MOMENT * 8..SECOND * 3, || child.stop(MOMENT * 8)));
                std::thread::sleep(MOMENT);
                assert_eq!(io_kind(within(AT_ONCE, || child.kill())), refused);
                assert_eq!(io_kind(stopped.join().unwrap()), refused);
            });
            for _ in 0..2 {
                let closed = within(AT_ONCE, || child.close());
                assert_eq!(io_kind(closed.map_err(ChildError::from)), refused);
            }
            assert!(matches!(child.wait(), Err(ChildError::Closed)));
            assert!(pretender.runs());
            pretender.is_reaped_once_it_ends();
            child.close().unwrap();
        }
    }
    #[test]
    fn a_child_that_was_refused_gives_its_own_status() {
        let pretender = Pretender::spawn(piped("read line; exit 5"), Pretend::Refused);
        let child = &pretender.0;
        assert!(child.kill().is_err());
        child.write(b"\n".to_vec(), SECOND).unwrap();
        assert_eq!(child.wait().unwrap().status, Status::Exited(5));
        child.kill().unwrap();
        child.stop(SECOND * 10).unwrap();
        child.close().unwrap();
    }
    #[test]
    fn a_child_that_does_not_end_is_given_up_after_a_while() {
        let pretender = Pretender::spawn(piped("exec sleep 30"), Pretend::NotEnding);
        let child = &pretender.0;
        let patience = KILL_PATIENCE..KILL_PATIENCE * 4;
        within(AT_ONCE, || child.kill()).unwrap();
        // The answer does not wait for the end that the first one waits for.
        within(AT_ONCE, || child.kill()).unwrap();
        let stopped = within(patience.clone(), || child.stop(Duration::ZERO));
        assert_eq!(io_kind(stopped), io::ErrorKind::TimedOut);
        let closed = within(patience, || child.close());
        assert_eq!(
            io_kind(closed.map_err(ChildError::from)),
            io::ErrorKind::TimedOut
        );
        assert!(pretender.runs());
        pretender.is_reaped_once_it_ends();
    }
    #[test]
    fn nothing_else_waits_for_a_child_that_cannot_be_killed() {
        // A command with a deadline or a limit has its result all the same.
        let mut config = piped("exec sleep 30");
        config.timeout = Some(MOMENT * 4);
        let late = Pretender::spawn(config, Pretend::Refused);
        within(MOMENT..SECOND * 3, || timed_out(late.0.wait()));
        within(AT_ONCE, || timed_out(late.0.wait()));
        assert_eq!(io_kind(late.0.kill()), io::ErrorKind::PermissionDenied);
        assert_eq!(
            io_kind(late.0.stop(MOMENT)),
            io::ErrorKind::PermissionDenied
        );
        assert!(late.runs());
        late.end();
        reaped(&late.0.shared);
        // The result stays the same.
        timed_out(late.0.wait());
        late.0.close().unwrap();

        // A canceled one.
        let run = Pretender::spawn(piped("exec sleep 30"), Pretend::Refused);
        let ran = within(MOMENT..SECOND * 3, || {
            canceled(MOMENT, || run.0.wait_foreground())
        });
        assert!(matches!(ran, Err(ChildError::Cmd(Error::Interrupted))));
        run.is_reaped_once_it_ends();
    }
    #[test]
    fn a_released_child_that_cannot_be_killed_is_reaped_when_it_ends() {
        let child = Child::spawn(piped("exec sleep 30")).unwrap();
        let pid = child.pid() as libc::pid_t;
        PRETENDED.lock().unwrap().push((pid, Pretend::Refused));
        let shared = child.shared.clone();
        within(AT_ONCE, || drop(child));
        within(AT_ONCE, || {
            shared.wait_always(|state| state.done.then_some(()))
        });
        assert_eq!(unsafe { libc::kill(pid, 0) }, 0);
        unsafe { libc::kill(pid, libc::SIGKILL) };
        reaped(&shared);
        PRETENDED.lock().unwrap().retain(|(other, _)| *other != pid);
    }
    #[test]
    fn a_write_that_close_ends_does_not_see_the_pipe_break() {
        // The kill does nothing for a while, and then the pipe breaks.
        let directory = tempfile::tempdir().unwrap();
        let mut config = piped("while [ ! -e go ]; do sleep 0.02; done; exec <&-; exec sleep 30");
        config.command.current_dir(directory.path());
        let pretender = Pretender::spawn(config, Pretend::NotEnding);
        let child = &pretender.0;
        std::thread::scope(|scope| {
            let wrote = scope.spawn(|| child.write(vec![0; 4 << 20], SECOND * 10));
            write_begun(child, &wrote);
            let closed = scope.spawn(|| child.close());
            std::thread::sleep(MOMENT * 4);
            std::fs::write(directory.path().join("go"), b"").unwrap();
            assert!(matches!(wrote.join().unwrap(), Err(ChildError::Closed)));
            closed.join().unwrap().unwrap_err();
        });
    }
}
