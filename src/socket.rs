//! Buffered, deadline-bounded, interruptible stream sockets shared by TCP (optionally over TLS)
//! and AF_UNIX.
//!
//! # Threads
//!
//! Several threads may use one socket. Reads take turns, and so do writes and
//! accepts, but a read and a write run at the same time. Over TLS both need the
//! one session of the connection. They lock it only for a step that does not
//! wait, never while they wait for the socket.
//!
//! Only the holder of the read turn receives from the socket, and rustls never
//! needs input to send, so no thread can take the event that another one waits
//! for. Everything that a session has to send may be sent by either side.
use crate::park::{Turn, Wakers};
use crate::registration::Registration;
use crate::tls::Session;
use std::io::{self, Read, Write};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::task::{ready, Context, Poll};
use std::time::{Duration, Instant};

pub(crate) fn check_interrupt() -> io::Result<()> {
    if crate::signals::is_pending() {
        Err(io::ErrorKind::Interrupted.into())
    } else {
        Ok(())
    }
}

/// Bound readiness polls so a native signal wakes every target promptly, even
/// when its console event cannot participate in the socket provider's poll set.
const POLL_SLICE: Duration = Duration::from_millis(10);

/// What `wait_for` waits for.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) enum Interest {
    Readable,
    Writable,
    /// Whichever comes first. A TLS session that must send before it can receive waits for this,
    /// so a peer that is itself blocked writing to us is noticed while our send buffer is full.
    Either,
}

pub(crate) fn wait_ready(
    socket: &socket2::Socket,
    write: bool,
    deadline: Deadline,
) -> io::Result<()> {
    wait_for(
        socket,
        if write {
            Interest::Writable
        } else {
            Interest::Readable
        },
        deadline,
    )
}

/// Wait up to `millis` milliseconds for the socket. False is a timeout.
fn poll_once(socket: &socket2::Socket, interest: Interest, millis: i32) -> io::Result<bool> {
    #[cfg(unix)]
    {
        use std::os::fd::AsRawFd;
        let mut fd = libc::pollfd {
            fd: socket.as_raw_fd(),
            events: match interest {
                Interest::Readable => libc::POLLIN,
                Interest::Writable => libc::POLLOUT,
                Interest::Either => libc::POLLIN | libc::POLLOUT,
            },
            revents: 0,
        };
        let count = unsafe { libc::poll(&mut fd, 1, millis) };
        if count < 0 {
            Err(io::Error::last_os_error())
        } else {
            Ok(count > 0)
        }
    }
    #[cfg(windows)]
    {
        use std::os::windows::io::AsRawSocket;
        use windows_sys::Win32::Networking::WinSock::{
            WSAGetLastError, WSAPoll, POLLRDNORM, POLLWRNORM, SOCKET_ERROR, WSAPOLLFD,
        };
        let mut fd = WSAPOLLFD {
            fd: socket.as_raw_socket() as _,
            events: match interest {
                Interest::Readable => POLLRDNORM,
                Interest::Writable => POLLWRNORM,
                Interest::Either => POLLRDNORM | POLLWRNORM,
            },
            revents: 0,
        };
        let count = unsafe { WSAPoll(&mut fd, 1, millis) };
        if count == SOCKET_ERROR {
            Err(io::Error::from_raw_os_error(unsafe { WSAGetLastError() }))
        } else {
            Ok(count > 0)
        }
    }
}

/// Wait for no longer than a `POLL_SLICE`. False if nothing happened by then.
/// For a caller that also has to look at what other threads do.
pub(crate) fn wait_slice(
    socket: &socket2::Socket,
    interest: Interest,
    deadline: Deadline,
) -> io::Result<bool> {
    let duration = deadline.remaining()?.unwrap_or(POLL_SLICE).min(POLL_SLICE);
    let millis = duration
        .as_millis()
        .saturating_add(u128::from(duration.subsec_nanos() % 1_000_000 != 0))
        .min(i32::MAX as u128) as i32;
    let ready = poll_once(socket, interest, millis);
    deadline.remaining()?;
    match ready {
        Err(error) if error.kind() == io::ErrorKind::Interrupted => Ok(false),
        other => other,
    }
}

pub(crate) fn wait_for(
    socket: &socket2::Socket,
    interest: Interest,
    deadline: Deadline,
) -> io::Result<()> {
    while !wait_slice(socket, interest, deadline)? {}
    Ok(())
}

pub(crate) fn connect(
    socket: &socket2::Socket,
    address: &socket2::SockAddr,
    deadline: Deadline,
) -> io::Result<()> {
    deadline.remaining()?;
    socket.set_nonblocking(true)?;
    let attempt = socket.connect(address);
    #[cfg(target_os = "linux")]
    let attempt = {
        let mut attempt = attempt;
        // Linux AF_UNIX returns EAGAIN when the listener backlog is full.
        // No connection was started: polling this unconnected socket gives
        // POLLHUP with SO_ERROR == 0, which must not count as success.
        while address.domain() == socket2::Domain::UNIX
            && attempt
                .as_ref()
                .is_err_and(|error| error.kind() == io::ErrorKind::WouldBlock)
        {
            let pause = deadline.remaining()?.unwrap_or(POLL_SLICE).min(POLL_SLICE);
            if !crate::signals::wait_for(pause) {
                return Err(io::ErrorKind::Interrupted.into());
            }
            deadline.remaining()?;
            attempt = socket.connect(address);
        }
        attempt
    };
    match attempt {
        Ok(()) => return Ok(()),
        Err(error) if error.kind() == io::ErrorKind::WouldBlock => {}
        #[cfg(unix)]
        Err(error) if error.raw_os_error() == Some(libc::EINPROGRESS) => {}
        Err(error) => return Err(error),
    }
    wait_ready(socket, true, deadline)?;
    match socket.take_error()? {
        Some(error) => Err(error),
        None => Ok(()),
    }
}

/// How much one socket read may add to a connection's buffer. Also the upper
/// bound of a `Tcp.Connection.chunks` item, which asks for this many bytes.
pub(crate) const READ_CHUNK: usize = 64 * 1024;
/// The most reads one poll of a wait makes from one connection.
const CHUNKS_PER_POLL: usize = 8;

pub(crate) fn timed_out() -> io::Error {
    io::Error::new(io::ErrorKind::TimedOut, "TCP operation timed out")
}

/// Give a socket timeout the one kind Roc sees, whichever the OS reported.
pub(crate) fn normalize(error: io::Error) -> io::Error {
    if error.kind() == io::ErrorKind::WouldBlock {
        timed_out()
    } else {
        error
    }
}

/// The instant a whole operation must finish by.
#[derive(Clone, Copy)]
pub(crate) struct Deadline(Option<Instant>);

impl Deadline {
    pub(crate) fn for_wait(nanos: Option<u64>) -> io::Result<Self> {
        match nanos {
            Some(nanos) => Self::after_nanos(nanos),
            None => {
                check_interrupt()?;
                Ok(Self(None))
            }
        }
    }
    /// A deadline `nanos` from now. Zero has already expired. A timeout too
    /// long for the clock to represent never expires.
    pub(crate) fn after_nanos(nanos: u64) -> io::Result<Self> {
        check_interrupt()?;
        if nanos == 0 {
            return Err(timed_out());
        }
        Ok(Self(
            Instant::now().checked_add(Duration::from_nanos(nanos)),
        ))
    }

    /// For `Turn::take`. Waiting for a turn counts towards the timeout.
    fn instant(self) -> Option<Instant> {
        self.0
    }

    /// The time left, or `TimedOut` once there is none. `None` is unbounded.
    pub(crate) fn remaining(self) -> io::Result<Option<Duration>> {
        check_interrupt()?;
        let Some(deadline) = self.0 else {
            return Ok(None);
        };
        match deadline.checked_duration_since(Instant::now()) {
            Some(remaining) if !remaining.is_zero() => Ok(Some(remaining)),
            _ => Err(timed_out()),
        }
    }
}

fn out_of_memory() -> io::Error {
    io::Error::new(
        io::ErrorKind::OutOfMemory,
        "could not reserve memory for TCP read",
    )
}

/// Why a delimited read returned no record.
#[derive(Debug)]
pub(crate) enum ReadUntilError {
    Io(io::Error),
    /// The record is longer than the limit. Its tail is discarded before the
    /// next read returns.
    LimitExceeded,
}

impl From<io::Error> for ReadUntilError {
    fn from(error: io::Error) -> Self {
        Self::Io(error)
    }
}

/// Bytes received and not yet returned.
#[derive(Default)]
struct Buffer {
    /// Those before `start` have been returned already.
    bytes: Vec<u8>,
    start: usize,
    /// A delimiter and how many available bytes are known not to hold it, so
    /// that a long record arriving in small pieces is searched only once.
    searched: (u8, usize),
}

impl Buffer {
    fn available(&self) -> &[u8] {
        &self.bytes[self.start..]
    }

    fn consume(&mut self, count: usize) {
        self.start += count;
        self.searched = (0, 0);
        if self.start == self.bytes.len() {
            self.bytes.clear();
            self.start = 0;
        }
    }

    /// The position of the first `delimiter` among the available bytes.
    fn find(&mut self, delimiter: u8) -> Option<usize> {
        let from = match self.searched {
            (searched, count) if searched == delimiter => count,
            _ => 0,
        };
        let found = self.available()[from..]
            .iter()
            .position(|&byte| byte == delimiter)
            .map(|index| from + index);
        self.searched = (delimiter, found.unwrap_or(self.available().len()));
        found
    }

    /// Make room for `count` available bytes in total.
    fn reserve(&mut self, count: u64) -> io::Result<()> {
        let count = usize::try_from(count).map_err(|_| out_of_memory())?;
        self.bytes
            .try_reserve(count.saturating_sub(self.available().len()))
            .map_err(|_| out_of_memory())
    }

    /// Append what one call of `read` stores, at most `READ_CHUNK` bytes. The
    /// bytes already here are kept whatever the outcome.
    fn append(&mut self, read: impl FnOnce(&mut [u8]) -> io::Result<usize>) -> io::Result<usize> {
        if self.start > 0 {
            self.bytes.drain(..self.start);
            self.start = 0;
        }
        let filled = self.bytes.len();
        self.bytes
            .try_reserve(READ_CHUNK)
            .map_err(|_| out_of_memory())?;
        self.bytes.resize(filled + READ_CHUNK, 0);
        let result = read(&mut self.bytes[filled..]);
        self.bytes.truncate(filled + *result.as_ref().unwrap_or(&0));
        result
    }
}

/// The read that `poll_ready` waits to be possible without waiting.
#[derive(Clone, Copy, Debug)]
pub(crate) enum Goal {
    /// `read_up_to`
    Bytes,
    /// `read_exactly`
    Exactly(u64),
    /// `read_until` and `read_line`
    Until { delimiter: u8, limit: u64 },
}

/// A connected socket and the bytes received from it but not yet returned.
pub(crate) struct BufferedSocket {
    /// Holds the registration, so it is declared before the socket.
    reading: Turn<Received>,
    /// Keeps the bytes of each write together.
    writing: Turn<()>,
    transport: Transport,
}

/// What the read turn guards.
#[derive(Default)]
struct Received {
    /// Created by the first wait that finds nothing to read. It must be dropped
    /// before the socket closes.
    registration: Option<Registration>,
    buffer: Buffer,
    /// The delimiter of an over-long record whose tail has not all arrived
    /// yet. The next read discards through it before doing anything else.
    discarding: Option<u8>,
    /// The error a wait found, for the next read that needs the socket. The
    /// OS reports a reset only once, and then the end of input, so the read
    /// cannot find it again by itself.
    failed: Option<io::Error>,
    /// A wait found the end of input.
    ended: bool,
}

/// The socket, which reads and writes use at the same time.
struct Transport {
    stream: socket2::Socket,
    /// The TLS session over `stream`, for a `Tcp.connect_tls!` connection. Plaintext it has
    /// decrypted is not in the buffer until `fill` takes it, which it does before any wait.
    tls: Option<Box<Session>>,
}

impl Transport {
    /// One attempt to read, which never waits.
    fn read_now(&self, dst: &mut [u8]) -> io::Result<usize> {
        match &self.tls {
            None => (&mut &self.stream).read(dst),
            Some(tls) => crate::tls::read(&mut tls.lock(), &self.stream, dst),
        }
    }

    fn write_all(&self, bytes: &[u8], deadline: Deadline) -> io::Result<()> {
        if let Some(tls) = &self.tls {
            return crate::tls::write_all(tls, &self.stream, bytes, deadline);
        }
        let mut written = 0;
        while written < bytes.len() {
            deadline.remaining()?;
            match (&mut &self.stream).write(&bytes[written..]) {
                Ok(0) => return Err(io::Error::from(io::ErrorKind::WriteZero)),
                Ok(count) => written += count,
                Err(error) if error.kind() == io::ErrorKind::Interrupted => continue,
                Err(error) if error.kind() == io::ErrorKind::WouldBlock => {
                    wait_ready(&self.stream, true, deadline)?
                }
                Err(error) => return Err(error),
            }
        }
        Ok(())
    }
}

impl Drop for Transport {
    fn drop(&mut self) {
        // Best effort and never waiting: a peer still reading sees a clean end rather than a
        // truncation.
        if let Some(tls) = &self.tls {
            crate::tls::close(&mut tls.lock(), &self.stream);
        }
    }
}

impl Received {
    fn take(&mut self, count: usize) -> io::Result<Vec<u8>> {
        check_interrupt()?;
        let bytes = self.buffer.available()[..count].to_vec();
        self.buffer.consume(count);
        Ok(bytes)
    }

    /// Wait for the socket and append what one read returns. `Ok(0)` is the
    /// end of input. Buffered bytes are kept whatever the outcome.
    fn fill(&mut self, transport: &Transport, deadline: Deadline) -> io::Result<usize> {
        loop {
            deadline.remaining()?;
            if let Some(error) = self.failed.take() {
                return Err(error);
            }
            if self.ended {
                return Ok(0);
            }
            match self.buffer.append(|dst| transport.read_now(dst)) {
                Err(error) if error.kind() == io::ErrorKind::WouldBlock => {
                    let Some(tls) = &transport.tls else {
                        wait_for(&transport.stream, Interest::Readable, deadline)?;
                        continue;
                    };
                    // A TLS session can need to send before it can receive.
                    // Then readable data must still wake us: the peer may be blocked writing to
                    // us while our send buffer is full.
                    let interest = if tls.lock().wants_write() {
                        Interest::Either
                    } else {
                        Interest::Readable
                    };
                    // Only a slice: a write that gives up meanwhile can leave part of a record
                    // in the session, which the next attempt to read then sends.
                    wait_slice(&transport.stream, interest, deadline)?;
                }
                Err(error) if error.kind() == io::ErrorKind::Interrupted => {}
                other => return other,
            }
        }
    }

    /// See `BufferedSocket::poll_ready`.
    fn poll_ready(&mut self, transport: &Transport, goal: Goal, cx: &mut Context<'_>) -> Poll<()> {
        for _ in 0..CHUNKS_PER_POLL {
            if self.is_ready(goal) {
                return Poll::Ready(());
            }
            match ready!(self.poll_fill(transport, cx)) {
                Ok(0) => self.ended = true,
                Ok(_) => {}
                Err(error) => self.failed = Some(error),
            }
        }
        if self.is_ready(goal) {
            return Poll::Ready(());
        }
        cx.waker().wake_by_ref();
        Poll::Pending
    }

    /// Whether a read with this goal is decided by what is already here.
    fn is_ready(&mut self, goal: Goal) -> bool {
        if self.ended || self.failed.is_some() || matches!(goal, Goal::Exactly(0)) {
            return true;
        }
        if !self.discard_buffered() {
            return false;
        }
        let available = self.buffer.available().len() as u64;
        match goal {
            Goal::Bytes => available > 0,
            // A count that memory cannot hold fails at once.
            Goal::Exactly(count) => available >= count || self.buffer.reserve(count).is_err(),
            Goal::Until { delimiter, limit } => {
                available > limit || self.buffer.find(delimiter).is_some()
            }
        }
    }

    /// `fill` for a wait: append what one read returns, or arrange a wake for
    /// when one can.
    fn poll_fill(
        &mut self,
        transport: &Transport,
        cx: &mut Context<'_>,
    ) -> Poll<io::Result<usize>> {
        let Self {
            registration,
            buffer,
            ..
        } = self;
        let Transport { stream, tls } = transport;
        let mut read = || buffer.append(|dst| transport.read_now(dst));
        loop {
            let attempt = match &registration {
                // A TLS session can hold a result that no socket event announces.
                Some(registration)
                    if !tls
                        .as_ref()
                        .is_some_and(|tls| crate::tls::has_result(&mut tls.lock())) =>
                {
                    if let Some(tls) = tls {
                        poll_flush(registration, stream, tls, cx);
                    }
                    ready!(registration.poll_read_ready(cx))?;
                    registration.try_read(&mut read)
                }
                // Try before registering: data which is already here is then
                // found at once, not when the runtime reports it, and a
                // connection that never has to wait is never registered.
                _ => read(),
            };
            match attempt {
                Err(error) if error.kind() == io::ErrorKind::WouldBlock => {
                    if registration.is_none() {
                        *registration = Some(Registration::new(stream)?);
                    }
                }
                Err(error) if error.kind() == io::ErrorKind::Interrupted => {}
                other => return Poll::Ready(other),
            }
        }
    }

    /// Drop the buffered part of an over-long record's tail. True if none of
    /// the tail is left to arrive.
    fn discard_buffered(&mut self) -> bool {
        let Some(delimiter) = self.discarding else {
            return true;
        };
        let found = self.buffer.find(delimiter);
        self.buffer
            .consume(found.map_or(self.buffer.available().len(), |index| index + 1));
        if found.is_some() {
            self.discarding = None;
        }
        found.is_some()
    }

    /// Drop the tail of a record that exceeded the limit, through its
    /// delimiter or to the end of input, within `deadline`. If the deadline
    /// passes first, what has arrived is dropped and the rest is left for the
    /// read after this one.
    fn finish_discard(&mut self, transport: &Transport, deadline: Deadline) -> io::Result<()> {
        while !self.discard_buffered() {
            if self.fill(transport, deadline)? == 0 {
                self.discarding = None;
            }
        }
        Ok(())
    }
}

impl BufferedSocket {
    pub(crate) fn new(stream: socket2::Socket) -> io::Result<Self> {
        stream.set_nonblocking(true)?;
        Ok(Self::over(Transport { stream, tls: None }))
    }

    /// Like `new`, for a socket of which `bytes` have been read already.
    pub(crate) fn with_received(stream: socket2::Socket, bytes: Vec<u8>) -> io::Result<Self> {
        let socket = Self::new(stream)?;
        socket.reading.take_always().buffer.bytes = bytes;
        Ok(socket)
    }

    /// Start TLS on a new connection and finish the handshake within `deadline`.
    pub(crate) fn new_tls(
        stream: socket2::Socket,
        config: Arc<rustls::ClientConfig>,
        name: rustls::pki_types::ServerName<'static>,
        deadline: Deadline,
    ) -> Result<Self, crate::tls::ConnectError> {
        let mut tls = rustls::ClientConnection::new(config, name).map_err(|error| {
            crate::tls::ConnectError::Tls(crate::tls::TlsFailure::from_rustls(&error))
        })?;
        stream.set_nonblocking(true)?;
        crate::tls::handshake(&mut tls, &stream, deadline)?;
        let tls = Some(Box::new(Session::new(tls)));
        Ok(Self::over(Transport { stream, tls }))
    }

    fn over(transport: Transport) -> Self {
        Self {
            reading: Turn::new(Received::default()),
            writing: Turn::new(()),
            transport,
        }
    }

    #[cfg(test)]
    pub(crate) fn available(&self) -> Vec<u8> {
        self.reading.take_always().buffer.available().to_vec()
    }

    /// Ready when a read with this goal would not wait: it would return data,
    /// the end of input or an error. Consumes nothing and reports nothing.
    /// While another thread reads, a read would wait for its turn.
    ///
    /// Bytes are buffered until they satisfy the goal, so data that does not,
    /// such as half a line or a TLS record without plaintext, is not ready.
    /// Never more than one chunk is buffered beyond the goal.
    ///
    /// A goal can be far away and the peer as fast as we are, so after a few
    /// chunks this lets the caller look at its other sources and comes back.
    pub(crate) fn poll_ready(&self, goal: Goal, cx: &mut Context<'_>) -> Poll<()> {
        ready!(self.reading.poll_take(cx)).poll_ready(&self.transport, goal, cx)
    }

    /// Read at most `count` bytes, as soon as any are available.
    ///
    /// `None` is the end of input. Asking for zero bytes performs no I/O and
    /// returns an empty buffer, which is data, not the end.
    pub(crate) fn read_up_to(&self, count: u64, timeout_nanos: u64) -> io::Result<Option<Vec<u8>>> {
        let deadline = Deadline::after_nanos(timeout_nanos)?;
        if count == 0 {
            return Ok(Some(Vec::new()));
        }
        let mut received = self.reading.take(deadline.instant())?;
        received.finish_discard(&self.transport, deadline)?;
        if received.buffer.available().is_empty() && received.fill(&self.transport, deadline)? == 0
        {
            return Ok(None);
        }
        let count = usize::try_from(count).unwrap_or(usize::MAX);
        let count = count.min(received.buffer.available().len());
        Ok(Some(received.take(count)?))
    }

    /// Read exactly `count` bytes.
    ///
    /// If the input ends first the error is `UnexpectedEof`. Like every
    /// failed read that consumes nothing: the bytes that did arrive stay
    /// buffered.
    pub(crate) fn read_exactly(&self, count: u64, timeout_nanos: u64) -> io::Result<Vec<u8>> {
        let deadline = Deadline::after_nanos(timeout_nanos)?;
        if count == 0 {
            return Ok(Vec::new());
        }
        let mut received = self.reading.take(deadline.instant())?;
        received.finish_discard(&self.transport, deadline)?;
        received.buffer.reserve(count)?;
        let count = usize::try_from(count).map_err(|_| out_of_memory())?;
        while received.buffer.available().len() < count {
            if received.fill(&self.transport, deadline)? == 0 {
                return Err(io::Error::new(
                    io::ErrorKind::UnexpectedEof,
                    "TCP connection ended before the requested bytes arrived",
                ));
            }
        }
        received.take(count)
    }

    /// Read bytes through and including the next `delimiter`.
    ///
    /// If the input ends first, the bytes before the end are returned without
    /// a delimiter. `None` is the end of input: no byte was left to return.
    ///
    /// A record, counting its delimiter, may be at most `limit` bytes. A
    /// longer one is `LimitExceeded`: the part already received is dropped
    /// at once, and the rest by the next read (see `finish_discard`).
    pub(crate) fn read_until(
        &self,
        delimiter: u8,
        limit: u64,
        timeout_nanos: u64,
    ) -> Result<Option<Vec<u8>>, ReadUntilError> {
        let deadline = Deadline::after_nanos(timeout_nanos)?;
        let mut received = self.reading.take(deadline.instant())?;
        received.finish_discard(&self.transport, deadline)?;
        let limit = usize::try_from(limit).unwrap_or(usize::MAX);
        loop {
            let found = received.buffer.find(delimiter);
            if let Some(index) = found.filter(|&index| index < limit) {
                return Ok(Some(received.take(index + 1)?));
            }
            check_interrupt()?;
            if received.buffer.available().len() > limit {
                received.discarding = Some(delimiter);
                received.discard_buffered();
                return Err(ReadUntilError::LimitExceeded);
            }
            if received.fill(&self.transport, deadline)? == 0 {
                // The input ended inside the limit: the tail is a record.
                let rest = received.buffer.available().len();
                return if rest > 0 {
                    Ok(Some(received.take(rest)?))
                } else {
                    Ok(None)
                };
            }
        }
    }

    /// Read one line, without its `\n` terminator and without one `\r` before
    /// it: the rule of `file_reader::read_line`. The terminator counts
    /// towards `limit`. A final unterminated line is a line.
    pub(crate) fn read_line(
        &self,
        limit: u64,
        timeout_nanos: u64,
    ) -> Result<Option<Vec<u8>>, ReadUntilError> {
        Ok(self
            .read_until(b'\n', limit, timeout_nanos)?
            .map(|mut line| {
                if line.last() == Some(&b'\n') {
                    line.pop();
                    if line.last() == Some(&b'\r') {
                        line.pop();
                    }
                }
                line
            }))
    }

    /// Write all of `bytes`. On failure any prefix may have been sent.
    pub(crate) fn write(&self, bytes: &[u8], timeout_nanos: u64) -> io::Result<()> {
        let deadline = Deadline::after_nanos(timeout_nanos)?;
        let _turn = self.writing.take(deadline.instant())?;
        self.transport.write_all(bytes, deadline)
    }
}

/// Send what a TLS session owes, or arrange a wake for when the socket takes
/// it: the peer may answer only after that. A failure is left for the read.
fn poll_flush(
    registration: &Registration,
    stream: &socket2::Socket,
    tls: &Session,
    cx: &mut Context<'_>,
) {
    let mut tls = tls.lock();
    while tls.wants_write() {
        let Poll::Ready(Ok(())) = registration.poll_write_ready(cx) else {
            return;
        };
        match registration.try_write(|| crate::tls::flush(&mut tls, stream)) {
            Err(error) if error.kind() == io::ErrorKind::WouldBlock => {}
            _ => return,
        }
    }
}

/// A bound socket that accepts connections, until it is closed.
pub(crate) struct ListeningSocket {
    address: socket2::SockAddr,
    /// `None` once the socket is closed.
    accepting: Turn<Option<Accepting>>,
    /// Set before the socket closes, so that calls which wait for a client end.
    closed: AtomicBool,
    closing: Wakers,
}

/// What the turn to accept guards.
struct Accepting {
    /// Created by the first wait that finds no client. Declared before
    /// `socket`, so that it is dropped before the socket closes.
    registration: Option<Registration>,
    socket: socket2::Socket,
    /// The error a wait found, for the next `accept` to report.
    failed: Option<io::Error>,
}

/// Why a listener operation produced no value.
#[derive(Debug)]
pub(crate) enum ListenerError {
    /// `close` released the socket.
    Closed,
    Io(io::Error),
}

impl From<io::Error> for ListenerError {
    fn from(error: io::Error) -> Self {
        Self::Io(error)
    }
}

impl ListeningSocket {
    pub(crate) fn new(socket: socket2::Socket) -> io::Result<Self> {
        socket.listen(128)?;
        socket.set_nonblocking(true)?;
        Ok(Self {
            address: socket.local_addr()?,
            accepting: Turn::new(Some(Accepting {
                registration: None,
                socket,
                failed: None,
            })),
            closed: AtomicBool::new(false),
            closing: Wakers::new(),
        })
    }

    /// The socket, for an owner that waits for clients itself.
    pub(crate) fn into_inner(self) -> socket2::Socket {
        let accepting = self.accepting.take_always().take();
        accepting.expect("it is not closed").socket
    }

    fn is_closed(&self) -> bool {
        self.closed.load(Ordering::Acquire)
    }

    pub(crate) fn local_addr(&self) -> Result<&socket2::SockAddr, ListenerError> {
        if self.is_closed() {
            return Err(ListenerError::Closed);
        }
        Ok(&self.address)
    }

    /// Wait for a client: for `Some(nanos)`, or indefinitely for `None`.
    pub(crate) fn accept(&self, wait_nanos: Option<u64>) -> Result<socket2::Socket, ListenerError> {
        if self.is_closed() {
            return Err(ListenerError::Closed);
        }
        let deadline = Deadline::for_wait(wait_nanos)?;
        let mut turn = self.accepting.take(deadline.instant())?;
        loop {
            let accepting = match &mut *turn {
                Some(accepting) if !self.is_closed() => accepting,
                _ => return Err(ListenerError::Closed),
            };
            deadline.remaining()?;
            if let Some(error) = accepting.failed.take() {
                return Err(error.into());
            }
            match accepting.socket.accept() {
                Ok((stream, _)) => return Ok(stream),
                Err(error) if error.kind() == io::ErrorKind::WouldBlock => {
                    // Only a slice, to notice `close`.
                    wait_slice(&accepting.socket, Interest::Readable, deadline)?;
                }
                Err(error) if error.kind() == io::ErrorKind::Interrupted => {}
                Err(error) => return Err(error.into()),
            }
        }
    }

    /// Release the socket. Calls that wait for a client end first, so the
    /// address is free when this returns.
    pub(crate) fn close(&self) {
        self.closed.store(true, Ordering::Release);
        self.accepting.take_always().take();
        self.closing.wake();
    }

    /// Ready when `accept` would not wait, which includes a closed listener.
    /// Accepts nothing.
    pub(crate) fn poll_ready(&self, cx: &mut Context<'_>) -> Poll<()> {
        self.closing.register(cx.waker());
        if self.is_closed() {
            return Poll::Ready(());
        }
        match &mut *ready!(self.accepting.poll_take(cx)) {
            Some(accepting) => accepting.poll_ready(cx),
            None => Poll::Ready(()),
        }
    }
}

impl Accepting {
    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<()> {
        if self.failed.is_none() {
            if let Err(error) = ready!(self.poll_client(cx)) {
                self.failed = Some(error);
            }
        }
        Poll::Ready(())
    }

    fn poll_client(&mut self, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        // The runtime's readiness can be out of date after an `accept`.
        let has_client = || match poll_once(&self.socket, Interest::Readable, 0) {
            Ok(true) => Ok(()),
            Ok(false) => Err(io::ErrorKind::WouldBlock.into()),
            Err(error) => Err(error),
        };
        loop {
            let attempt = match &self.registration {
                None => has_client(),
                Some(registration) => {
                    ready!(registration.poll_read_ready(cx))?;
                    registration.try_read(has_client)
                }
            };
            match attempt {
                Err(error) if error.kind() == io::ErrorKind::WouldBlock => {
                    if self.registration.is_none() {
                        self.registration = Some(Registration::new(&self.socket)?);
                    }
                }
                Err(error) if error.kind() == io::ErrorKind::Interrupted => {}
                other => return Poll::Ready(other),
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Write until a write blocks, and repeat until a round adds nothing. A non-blocking write
    /// takes whatever fits, so one round leaves no room by poll's measure. But data still moving
    /// to the peer can open room afterwards (on macOS it did), so one round is not enough.
    /// Bounded, so a peer that keeps taking data fails the test instead of looping.
    fn fill(socket: &socket2::Socket) {
        let chunk = [0; 64 * 1024];
        for _ in 0..100 {
            let mut wrote = false;
            loop {
                match (&*socket).write(&chunk) {
                    Ok(_) => wrote = true,
                    Err(error) if error.kind() == io::ErrorKind::WouldBlock => break,
                    Err(error) if error.kind() == io::ErrorKind::Interrupted => {}
                    Err(error) => panic!("{error}"),
                }
            }
            if !wrote {
                return;
            }
            std::thread::sleep(std::time::Duration::from_millis(50));
        }
        panic!("the send path never filled");
    }

    #[test]
    fn either_interest_wakes_for_readable_data_while_the_send_buffer_is_full() {
        use socket2::{Domain, Socket, Type};
        // Fixed buffer sizes: an explicit size turns off the kernels' buffer autotuning,
        // which would otherwise open room after the buffers have been filled.
        let listener = Socket::new(Domain::IPV4, Type::STREAM, None).unwrap();
        listener.set_recv_buffer_size(16 * 1024).unwrap();
        listener
            .bind(&std::net::SocketAddr::from(([127, 0, 0, 1], 0)).into())
            .unwrap();
        listener.listen(1).unwrap();
        let socket = Socket::new(Domain::IPV4, Type::STREAM, None).unwrap();
        socket.set_send_buffer_size(16 * 1024).unwrap();
        socket.connect(&listener.local_addr().unwrap()).unwrap();
        let (peer, _) = listener.accept().unwrap();
        socket.set_nonblocking(true).unwrap();
        // The peer reads nothing, so this ends when both socket buffers are full.
        fill(&socket);
        let short = || Deadline::after_nanos(200_000_000).unwrap();
        let wait = |interest| wait_for(&socket, interest, short()).map_err(|error| error.kind());
        // Nothing to read and no room to write.
        assert_eq!(wait(Interest::Either), Err(io::ErrorKind::TimedOut));
        assert_eq!(wait(Interest::Writable), Err(io::ErrorKind::TimedOut));
        (&peer).write_all(b"x").unwrap();
        (&peer).flush().unwrap();
        assert_eq!(wait(Interest::Either), Ok(()));
        assert_eq!(wait(Interest::Readable), Ok(()));
        // Still no room to write: a wait for that alone would stall here.
        fill(&socket);
        assert_eq!(wait(Interest::Writable), Err(io::ErrorKind::TimedOut));
    }

    // Waiting: `poll_ready` of connections and listeners.

    use crate::registration::with_each_kind;
    use crate::tcp::Connection;
    use crate::tls::testing::{tls_pair, ServerStream};
    use std::net::{Shutdown, TcpListener, TcpStream};

    const LONG: u64 = 10_000_000_000;
    const LINE: Goal = Goal::Until {
        delimiter: b'\n',
        limit: 1024,
    };

    fn pair() -> (Connection, TcpStream) {
        let listener = TcpListener::bind(("127.0.0.1", 0)).unwrap();
        let client = TcpStream::connect(listener.local_addr().unwrap()).unwrap();
        let (peer, _) = listener.accept().unwrap();
        (Connection::new(client).unwrap(), peer)
    }

    fn becomes_ready(mut poll: impl FnMut(&mut Context<'_>) -> Poll<()>, millis: u64) -> bool {
        let ready = std::future::poll_fn(|cx| poll(cx));
        let limit = Duration::from_millis(millis);
        let started = Instant::now();
        let ready = crate::runtime::handle()
            .block_on(async { tokio::time::timeout(limit, ready).await })
            .is_ok();
        // The timeout polls once more at its end, which finds what no wake told.
        ready && started.elapsed() < limit
    }

    /// Ready, with ample time for the runtime to notice.
    fn is_ready(socket: &BufferedSocket, goal: Goal) -> bool {
        becomes_ready(|cx| socket.poll_ready(goal, cx), 10_000)
    }

    /// Not ready, although the runtime had time to report what there is.
    fn is_not_ready(socket: &BufferedSocket, goal: Goal) -> bool {
        !becomes_ready(|cx| socket.poll_ready(goal, cx), 50)
    }

    /// Ready at the first poll, before the runtime can have reported anything.
    fn is_ready_at_once(socket: &BufferedSocket, goal: Goal) -> bool {
        let mut cx = Context::from_waker(std::task::Waker::noop());
        socket.poll_ready(goal, &mut cx).is_ready()
    }

    fn wait_for_data(socket: &BufferedSocket) {
        assert!(poll_once(&socket.transport.stream, Interest::Readable, 10_000).unwrap());
    }

    fn reset(peer: TcpStream) {
        let peer = socket2::Socket::from(peer);
        peer.set_linger(Some(Duration::ZERO)).unwrap();
    }

    fn line(socket: &BufferedSocket) -> Option<Vec<u8>> {
        socket.read_line(1024, LONG).unwrap()
    }

    /// The rules every transport shares.
    fn check_goals(socket: &BufferedSocket, peer: &mut impl Write) {
        let mut send = |bytes: &[u8]| {
            peer.write_all(bytes).unwrap();
            peer.flush().unwrap();
        };
        let until = |delimiter, limit| Goal::Until { delimiter, limit };
        assert!(is_not_ready(socket, Goal::Bytes));
        assert!(is_ready(socket, Goal::Exactly(0)));

        send(b"abc");
        assert!(is_ready(socket, Goal::Bytes));
        assert!(is_ready(socket, Goal::Exactly(3)));
        assert!(is_not_ready(socket, Goal::Exactly(4)));
        // Three bytes and a limit of three: a fourth byte must decide.
        assert!(is_not_ready(socket, until(b'\n', 3)));
        assert!(is_not_ready(socket, LINE));
        // Waiting consumed nothing.
        assert_eq!(socket.available(), b"abc");
        send(b"\nxyz|");
        assert!(is_ready(socket, LINE));
        assert_eq!(line(socket).unwrap(), b"abc");
        assert!(is_ready(socket, until(b'|', 1024)));
        assert!(is_not_ready(socket, LINE));

        // An over-long record is ready, because the read fails at once.
        assert!(is_ready(socket, until(b'\n', 3)));
        assert!(matches!(
            socket.read_line(3, LONG),
            Err(ReadUntilError::LimitExceeded)
        ));
        // Its tail is no data for any goal, whenever it arrives.
        assert!(is_not_ready(socket, Goal::Bytes));
        send(b"tail");
        assert!(is_not_ready(socket, Goal::Bytes));
        assert!(is_not_ready(socket, Goal::Exactly(1)));
        send(b"\nok\n");
        assert!(is_ready(socket, LINE));
        assert_eq!(line(socket).unwrap(), b"ok");

        // A count that memory cannot hold fails at once.
        assert!(is_ready(socket, Goal::Exactly(u64::MAX)));
        assert_eq!(
            socket.read_exactly(u64::MAX, LONG).unwrap_err().kind(),
            io::ErrorKind::OutOfMemory
        );
        assert!(is_not_ready(socket, Goal::Bytes));

        // Reads between waits use up what the runtime has reported.
        for round in 0..50 {
            send(b"direct\n");
            assert_eq!(line(socket).unwrap(), b"direct");
            assert!(!is_ready_at_once(socket, Goal::Bytes), "round {round}");
            send(b"waited\n");
            assert!(is_ready(socket, LINE), "round {round}");
            assert_eq!(line(socket).unwrap(), b"waited");
        }
        assert!(is_not_ready(socket, Goal::Bytes));
    }

    #[test]
    fn a_wait_is_ready_exactly_when_the_read_would_not_wait() {
        with_each_kind(|| {
            let (connection, mut peer) = pair();
            check_goals(&connection, &mut peer);
        });
    }

    #[test]
    fn a_tls_wait_is_ready_exactly_when_the_read_would_not_wait() {
        with_each_kind(|| {
            let (connection, mut peer) = tls_pair();
            check_goals(&connection, &mut peer);
        });
    }

    #[test]
    fn data_that_is_already_there_is_ready_at_the_first_poll() {
        with_each_kind(|| {
            let (connection, mut peer) = pair();
            // More than one chunk, so that one read is not enough.
            let size = READ_CHUNK + 5_000;
            let writer = std::thread::spawn(move || {
                peer.write_all(&vec![7; size]).unwrap();
                peer
            });
            wait_for_data(&connection);
            let peer = writer.join().unwrap();
            std::thread::sleep(Duration::from_millis(50));
            assert!(is_ready_at_once(&connection, Goal::Exactly(size as u64)));
            // It never had to wait, so it was never registered.
            assert!(connection.reading.take_always().registration.is_none());
            drop(peer);
        });
    }

    #[test]
    fn a_poll_reads_a_bounded_amount_and_comes_back_for_more() {
        with_each_kind(|| {
            let (connection, mut peer) = pair();
            // As much as the sockets hold, which is more than one poll reads
            // on Linux at least.
            peer.set_nonblocking(true).unwrap();
            let mut sent = 0;
            while let Ok(count) = peer.write(&[7; READ_CHUNK]) {
                sent += count;
            }
            #[cfg(target_os = "linux")]
            assert!(sent > 2 * CHUNKS_PER_POLL * READ_CHUNK, "{sent}");
            assert!(!is_ready_at_once(&connection, Goal::Exactly(1 << 30)));
            let taken = connection.available().len();
            assert!(taken <= CHUNKS_PER_POLL * READ_CHUNK, "{taken}");
            // Nothing else arrives, so only its own wake continues this.
            assert!(is_ready(&connection, Goal::Exactly(sent as u64)));
            assert_eq!(connection.available().len(), sent);
        });
    }

    #[test]
    fn a_wait_wakes_for_data_that_arrives_later() {
        with_each_kind(|| {
            let (connection, mut peer) = pair();
            let writer = std::thread::spawn(move || {
                for part in [b"one ".as_slice(), b"li", b"ne\n"] {
                    std::thread::sleep(Duration::from_millis(30));
                    peer.write_all(part).unwrap();
                }
                peer
            });
            assert!(is_ready(&connection, LINE));
            assert_eq!(line(&connection).unwrap(), b"one line");
            drop(writer.join().unwrap());
        });
    }

    #[test]
    fn an_error_found_by_a_wait_reaches_the_next_read_once() {
        with_each_kind(|| {
            let (connection, mut peer) = pair();
            peer.write_all(b"par").unwrap();
            assert!(is_ready(&connection, Goal::Exactly(3)));
            reset(peer);
            // Every goal is ready, as often as it is asked.
            assert!(is_ready(&connection, LINE));
            assert!(is_ready(&connection, Goal::Exactly(4)));
            // The bytes that arrived come first, then the error, which must
            // not look like a clean end.
            assert_eq!(connection.read_up_to(8, LONG).unwrap().unwrap(), b"par");
            assert!(is_ready(&connection, Goal::Bytes));
            assert_eq!(
                connection.read_up_to(8, LONG).unwrap_err().kind(),
                io::ErrorKind::ConnectionReset
            );
            assert!(connection.reading.take_always().failed.is_none());
            // Afterwards the socket answers for itself, still without waiting.
            assert!(is_ready(&connection, Goal::Bytes));
        });
    }

    #[test]
    fn a_timeout_or_signal_does_not_use_up_the_error() {
        struct Reset;
        impl Drop for Reset {
            fn drop(&mut self) {
                crate::signals::set_test_pending(false);
            }
        }
        let (connection, peer) = pair();
        reset(peer);
        assert!(is_ready(&connection, Goal::Bytes));
        let kind = |result: io::Result<Option<Vec<u8>>>| result.unwrap_err().kind();
        assert_eq!(kind(connection.read_up_to(1, 0)), io::ErrorKind::TimedOut);
        let pending = Reset;
        crate::signals::set_test_pending(true);
        assert_eq!(
            kind(connection.read_up_to(1, LONG)),
            io::ErrorKind::Interrupted
        );
        drop(pending);
        assert_eq!(
            kind(connection.read_up_to(1, LONG)),
            io::ErrorKind::ConnectionReset
        );
    }

    #[test]
    fn the_end_of_input_makes_every_goal_ready_for_good() {
        with_each_kind(|| {
            let (connection, mut peer) = pair();
            peer.write_all(b"last").unwrap();
            assert!(is_not_ready(&connection, LINE));
            peer.shutdown(Shutdown::Write).unwrap();
            assert!(is_ready(&connection, LINE));
            assert_eq!(line(&connection).unwrap(), b"last");
            for _ in 0..2 {
                for goal in [Goal::Bytes, Goal::Exactly(9), LINE] {
                    assert!(is_ready(&connection, goal));
                }
                assert_eq!(line(&connection), None);
            }
            // Writing the other way still works.
            connection.write(b"answer", LONG).unwrap();
            drop(connection);
            let mut answer = String::new();
            peer.read_to_string(&mut answer).unwrap();
            assert_eq!(answer, "answer");
        });
    }

    #[test]
    fn the_input_can_end_inside_a_discarded_record() {
        let (connection, mut peer) = pair();
        peer.write_all(b"too long").unwrap();
        assert!(matches!(
            connection.read_line(3, LONG),
            Err(ReadUntilError::LimitExceeded)
        ));
        assert!(is_not_ready(&connection, Goal::Bytes));
        drop(peer);
        assert!(is_ready(&connection, Goal::Bytes));
        assert_eq!(line(&connection), None);
    }

    /// Encrypt `bytes` without sending them.
    fn records(peer: &mut ServerStream, bytes: &[u8]) -> Vec<u8> {
        peer.conn.writer().write_all(bytes).unwrap();
        let mut records = Vec::new();
        while peer.conn.wants_write() {
            peer.conn.write_tls(&mut records).unwrap();
        }
        records
    }

    #[test]
    fn a_tls_record_without_plaintext_is_not_ready() {
        with_each_kind(|| {
            let (connection, mut peer) = tls_pair();
            // The server's session tickets: the socket is readable, but no
            // read could return anything.
            wait_for_data(&connection);
            assert!(is_not_ready(&connection, Goal::Bytes));

            // Neither is a part of a record.
            let record = records(&mut peer, b"hello\n");
            let (head, tail) = record.split_at(record.len() / 2);
            peer.sock.write_all(head).unwrap();
            wait_for_data(&connection);
            assert!(is_not_ready(&connection, Goal::Bytes));
            peer.sock.write_all(tail).unwrap();
            assert!(is_ready(&connection, Goal::Bytes));
            assert_eq!(line(&connection).unwrap(), b"hello");
        });
    }

    #[test]
    fn plaintext_inside_the_tls_session_is_ready_without_a_socket_event() {
        with_each_kind(|| {
            let (connection, mut peer) = tls_pair();
            assert!(is_not_ready(&connection, Goal::Bytes));
            let record = records(&mut peer, &[7; 1000]);
            peer.sock.write_all(&record).unwrap();
            // Decrypt the whole record but take only part of it.
            let socket: &BufferedSocket = &connection;
            wait_for_data(socket);
            let mut some = [0; 10];
            socket.transport.read_now(&mut some).unwrap();
            // Forget the event for this record, if it was reported already.
            std::thread::sleep(Duration::from_millis(20));
            let received = socket.reading.take_always();
            let registration = received.registration.as_ref().unwrap();
            let _ = registration.try_read(|| Err::<(), _>(io::ErrorKind::WouldBlock.into()));
            drop(received);
            assert!(is_ready_at_once(socket, Goal::Exactly(990)));
        });
    }

    #[test]
    fn a_tls_wait_sends_what_the_session_owes() {
        with_each_kind(|| {
            let (connection, mut peer) = tls_pair();
            // Nobody reads, so records stay in the session once the socket
            // refuses more.
            let socket: &BufferedSocket = &connection;
            let mut tls = socket.transport.tls.as_ref().unwrap().lock();
            while crate::tls::flush(&mut tls, &socket.transport.stream).is_ok() {
                tls.writer().write_all(&[7; 16 * 1024]).unwrap();
            }
            assert!(tls.wants_write());
            drop(tls);
            let reader = std::thread::spawn(move || {
                std::thread::sleep(Duration::from_millis(30));
                let mut bytes = vec![0; 256 * 1024];
                peer.sock
                    .set_read_timeout(Some(Duration::from_millis(500)))
                    .unwrap();
                while matches!(peer.sock.read(&mut bytes), Ok(1..)) {}
                peer
            });
            assert!(!becomes_ready(
                |cx| connection.poll_ready(Goal::Bytes, cx),
                1_000
            ));
            assert!(!connection
                .transport
                .tls
                .as_ref()
                .unwrap()
                .lock()
                .wants_write());
            drop(reader.join().unwrap());
        });
    }

    #[test]
    fn a_tls_end_found_by_a_wait_is_reported_as_a_read_reports_it() {
        with_each_kind(|| {
            // A clean end.
            let (connection, mut peer) = tls_pair();
            peer.conn.send_close_notify();
            peer.flush().unwrap();
            assert!(is_ready(&connection, LINE));
            assert_eq!(line(&connection), None);
            assert!(is_ready(&connection, LINE));

            // Without `close_notify` data may be missing, now and later.
            let (connection, peer) = tls_pair();
            peer.sock.shutdown(Shutdown::Write).unwrap();
            for _ in 0..3 {
                assert!(is_ready(&connection, LINE));
                let error = connection.read_up_to(1, LONG).unwrap_err();
                assert!(error.to_string().contains("without close_notify"));
            }

            // Bytes that are no TLS record break the session for good, also
            // when a blocking read meets them first.
            let (connection, mut peer) = tls_pair();
            assert!(is_not_ready(&connection, Goal::Bytes));
            peer.sock.write_all(&[0xff; 64]).unwrap();
            for _ in 0..3 {
                let error = connection.read_up_to(1, LONG).unwrap_err();
                assert!(error.to_string().starts_with("TLS: "), "{error}");
                assert!(is_ready(&connection, LINE));
            }
        });
    }

    #[test]
    fn a_registered_connection_closes_and_its_descriptor_can_be_reused() {
        with_each_kind(|| {
            for _ in 0..50 {
                let (connection, mut peer) = pair();
                assert!(!is_ready_at_once(&connection, Goal::Bytes));
                assert!(connection.reading.take_always().registration.is_some());
                peer.write_all(b"x").unwrap();
                assert!(is_ready(&connection, Goal::Bytes));
                connection.read_up_to(1, LONG).unwrap();
                drop(connection);
                peer.set_read_timeout(Some(Duration::from_secs(10)))
                    .unwrap();
                assert_eq!(peer.read(&mut [0]).unwrap(), 0);
            }
        });
    }

    fn check_listener(listener: &ListeningSocket, connect: impl Fn() -> socket2::Socket + Sync) {
        let ready =
            |listener: &ListeningSocket| becomes_ready(|cx| listener.poll_ready(cx), 10_000);
        let not_ready =
            |listener: &ListeningSocket| !becomes_ready(|cx| listener.poll_ready(cx), 50);
        let accept = |listener: &ListeningSocket| listener.accept(Some(LONG)).unwrap();
        // A client that is already queued is found without the runtime.
        let first = connect();
        assert!(ready(listener));
        assert!(listener
            .accepting
            .take_always()
            .as_ref()
            .unwrap()
            .registration
            .is_none());
        drop((accept(listener), first));
        assert!(not_ready(listener));
        // One event can stand for two clients, and is out of date after both.
        let clients = (connect(), connect());
        for _ in 0..2 {
            assert!(ready(listener));
            assert!(ready(listener));
            accept(listener);
        }
        assert!(not_ready(listener));
        drop(clients);
        // One that connects during the wait.
        std::thread::scope(|scope| {
            let late = scope.spawn(|| {
                std::thread::sleep(Duration::from_millis(30));
                connect()
            });
            assert!(ready(listener));
            accept(listener);
            late.join().unwrap();
        });
    }

    #[test]
    fn a_listener_is_ready_while_a_client_is_queued() {
        with_each_kind(|| {
            let socket = socket2::Socket::new(
                socket2::Domain::IPV4,
                socket2::Type::STREAM,
                Some(socket2::Protocol::TCP),
            )
            .unwrap();
            socket
                .bind(&std::net::SocketAddr::from(([127, 0, 0, 1], 0)).into())
                .unwrap();
            let listener = ListeningSocket::new(socket).unwrap();
            let address = listener.local_addr().unwrap().as_socket().unwrap();
            check_listener(&listener, || TcpStream::connect(address).unwrap().into());
        });
    }

    #[test]
    fn unix_socket_listeners_and_connections_can_be_waited_for() {
        with_each_kind(|| {
            let directory = tempfile::Builder::new().prefix("roc-").tempdir().unwrap();
            let address = socket2::SockAddr::unix(directory.path().join("s")).unwrap();
            let new_socket = || {
                socket2::Socket::new(socket2::Domain::UNIX, socket2::Type::STREAM, None).unwrap()
            };
            let socket = new_socket();
            socket.bind(&address).unwrap();
            let listener = ListeningSocket::new(socket).unwrap();
            let connect = || {
                let socket = new_socket();
                socket.connect(&address).unwrap();
                socket
            };
            check_listener(&listener, connect);
            let mut peer = connect();
            let socket = listener.accept(Some(LONG)).unwrap();
            check_goals(&BufferedSocket::new(socket).unwrap(), &mut peer);
        });
    }

    // Several threads on one socket.

    use crate::signals::{with_token, Token};
    use std::thread;

    /// Long enough for another thread to be waiting.
    fn settle() {
        thread::sleep(Duration::from_millis(50));
    }

    fn stop(token: &Token) {
        token.mark();
        token.wake();
    }

    /// Bytes in which a lost, repeated or moved part shows.
    fn pattern(size: usize) -> Vec<u8> {
        let words = (0..size as u64 / 8).map(|n| n.wrapping_mul(0x9e37_79b9_7f4a_7c15));
        words.flat_map(u64::to_le_bytes).collect()
    }

    /// Send a lot to a peer that sends it all back. The peer reads on only while
    /// we read, so each direction needs the other. In the middle the thread that
    /// reads is stopped, and another one goes on where it was.
    fn check_both_directions<P: Read + Write + Send>(
        (connection, mut peer): (Connection, P),
        between: impl Fn(&mut P) + Sync,
    ) {
        let sent = pattern(24 << 20);
        let token = Token::new();
        let received = thread::scope(|scope| {
            scope.spawn(|| {
                let mut bytes = vec![0; READ_CHUNK];
                let mut left = sent.len();
                while left > 0 {
                    let count = peer.read(&mut bytes).unwrap();
                    assert_ne!(count, 0);
                    peer.write_all(&bytes[..count]).unwrap();
                    between(&mut peer);
                    left -= count;
                }
            });
            let first = scope.spawn(|| {
                with_token(token.clone(), || {
                    let mut received = Vec::new();
                    loop {
                        match connection.read_up_to(100_000, LONG) {
                            Ok(bytes) => received.extend(bytes.unwrap()),
                            Err(error) => {
                                assert_eq!(error.kind(), io::ErrorKind::Interrupted);
                                return received;
                            }
                        }
                    }
                })
            });
            let writer = scope.spawn(|| {
                let (one, two) = sent.split_at(sent.len() / 2);
                connection.write(one, LONG).unwrap();
                stop(&token);
                connection.write(two, LONG).unwrap();
            });
            let mut received = first.join().unwrap();
            assert!(received.len() < sent.len());
            let rest = (sent.len() - received.len()) as u64;
            received.extend(connection.read_exactly(rest, LONG).unwrap());
            writer.join().unwrap();
            received
        });
        assert!(received == sent);
    }

    #[test]
    fn one_thread_reads_while_another_writes() {
        check_both_directions(pair(), |_| {});
    }

    #[test]
    fn a_tls_session_serves_a_reader_and_a_writer_at_once() {
        // Every new key asks for an answer, which only our reader can queue.
        let new_key = |peer: &mut ServerStream| peer.conn.refresh_traffic_keys().unwrap();
        check_both_directions(tls_pair(), new_key);
    }

    #[test]
    fn a_stopped_tls_write_leaves_the_session_usable() {
        let (connection, mut peer) = tls_pair();
        let sent = pattern(16 << 20);
        let token = Token::new();
        thread::scope(|scope| {
            let reader = scope.spawn(|| connection.read_exactly(8, LONG).unwrap());
            let writer = scope.spawn(|| {
                with_token(token.clone(), || {
                    connection.write(&sent, LONG).unwrap_err().kind()
                })
            });
            // The peer does not read yet, so the write blocks. The read does not,
            // because the write does not keep the session while it waits.
            settle();
            let locking = Instant::now();
            for _ in 0..200 {
                drop(connection.transport.tls.as_ref().unwrap().lock());
            }
            assert!(locking.elapsed() < POLL_SLICE * 50);
            peer.write_all(b"half").unwrap();
            settle();
            let stopped = Instant::now();
            stop(&token);
            assert_eq!(writer.join().unwrap(), io::ErrorKind::Interrupted);
            assert!(stopped.elapsed() < Duration::from_secs(2));

            // Nobody writes, but the waiting read sends the end of the last record.
            assert!(connection
                .transport
                .tls
                .as_ref()
                .unwrap()
                .lock()
                .wants_write());
            let receiver = scope.spawn(move || {
                let mut received = Vec::new();
                let mut bytes = vec![0; READ_CHUNK];
                while !received.ends_with(b"after") {
                    let count = peer.read(&mut bytes).unwrap();
                    assert_ne!(count, 0);
                    received.extend(&bytes[..count]);
                }
                peer.write_all(b"half").unwrap();
                (received, peer)
            });
            let waited = Instant::now();
            while connection
                .transport
                .tls
                .as_ref()
                .unwrap()
                .lock()
                .wants_write()
            {
                assert!(waited.elapsed() < Duration::from_secs(5));
                thread::sleep(Duration::from_millis(1));
            }
            connection.write(b"after", LONG).unwrap();
            let (received, _peer) = receiver.join().unwrap();
            let prefix = received.strip_suffix(b"after").unwrap();
            assert!(!prefix.is_empty() && sent.starts_with(prefix));
            assert_eq!(reader.join().unwrap(), b"halfhalf");
        });
    }

    #[test]
    fn reads_take_turns_and_the_wait_for_one_ends_like_any_other() {
        let (connection, mut peer) = pair();
        let token = Token::new();
        thread::scope(|scope| {
            let first = scope.spawn(|| connection.read_exactly(4, LONG).unwrap());
            settle();
            let started = Instant::now();
            let late = connection.read_up_to(1, 50_000_000).unwrap_err();
            assert_eq!(late.kind(), io::ErrorKind::TimedOut);
            assert!(started.elapsed() >= Duration::from_millis(50));
            assert!(started.elapsed() < Duration::from_secs(5));

            let second = scope.spawn(|| {
                with_token(token.clone(), || {
                    connection.read_up_to(1, LONG).unwrap_err().kind()
                })
            });
            settle();
            stop(&token);
            assert_eq!(second.join().unwrap(), io::ErrorKind::Interrupted);

            let third = scope.spawn(|| connection.read_exactly(4, LONG).unwrap());
            settle();
            peer.write_all(b"1111").unwrap();
            peer.write_all(b"2222").unwrap();
            assert_eq!(first.join().unwrap(), b"1111");
            assert_eq!(third.join().unwrap(), b"2222");
        });
    }

    #[test]
    fn the_bytes_of_one_write_stay_together() {
        let (connection, mut peer) = pair();
        // More than the system takes in one call.
        let size = 8 << 20;
        thread::scope(|scope| {
            for byte in 0..4u8 {
                let connection = &connection;
                scope.spawn(move || connection.write(&vec![byte; size], LONG).unwrap());
            }
            for _ in 0..4 {
                let mut bytes = vec![0; size];
                peer.read_exact(&mut bytes).unwrap();
                assert!(bytes.iter().all(|&byte| byte == bytes[0]));
            }
        });
    }

    #[test]
    fn a_connection_that_another_thread_reads_is_not_ready() {
        with_each_kind(|| {
            let (connection, mut peer) = pair();
            thread::scope(|scope| {
                let reader = scope.spawn(|| connection.read_exactly(4, LONG).unwrap());
                settle();
                assert!(is_not_ready(&connection, Goal::Bytes));
                // The other read takes only its part. No event follows for the
                // rest, so the end of that read has to wake us.
                let waiting = scope.spawn(|| is_ready(&connection, LINE));
                settle();
                peer.write_all(b"fourline\n").unwrap();
                assert_eq!(reader.join().unwrap(), b"four");
                assert!(waiting.join().unwrap());
                assert_eq!(line(&connection).unwrap(), b"line");
            });
        });
    }

    #[test]
    fn every_thread_that_waits_for_a_socket_wakes() {
        with_each_kind(|| {
            let (connection, mut peer) = pair();
            thread::scope(|scope| {
                let waiting: Vec<_> = (0..4)
                    .map(|_| scope.spawn(|| is_ready(&connection, Goal::Bytes)))
                    .collect();
                settle();
                peer.write_all(b"x").unwrap();
                for ready in waiting {
                    assert!(ready.join().unwrap());
                }
            });
        });
    }

    fn listener() -> ListeningSocket {
        let (listener, _) = crate::listener::testing::listen_on_loopback();
        listener.into_inner()
    }

    #[test]
    fn several_threads_accept_at_once() {
        let listener = listener();
        let address = listener.local_addr().unwrap().as_socket().unwrap();
        thread::scope(|scope| {
            let accepting: Vec<_> = (0..4)
                .map(|_| scope.spawn(|| listener.accept(Some(LONG)).unwrap().peer_addr().unwrap()))
                .collect();
            settle();
            let clients: Vec<_> = (0..4)
                .map(|_| TcpStream::connect(address).unwrap())
                .collect();
            let mut accepted: Vec<_> = accepting
                .into_iter()
                .map(|thread| thread.join().unwrap().as_socket().unwrap())
                .collect();
            let mut connected: Vec<_> = clients.iter().map(|c| c.local_addr().unwrap()).collect();
            accepted.sort();
            connected.sort();
            assert_eq!(accepted, connected);
        });
    }

    #[test]
    fn closing_a_listener_ends_every_wait_for_a_client() {
        with_each_kind(|| {
            let listener = listener();
            let address = listener.local_addr().unwrap().as_socket().unwrap();
            thread::scope(|scope| {
                let accepting: Vec<_> = (0..3)
                    .map(|_| scope.spawn(|| listener.accept(None)))
                    .collect();
                settle();
                // One waits for the turn of the others.
                let waiting = scope.spawn(|| becomes_ready(|cx| listener.poll_ready(cx), 10_000));
                settle();
                let started = Instant::now();
                listener.close();
                assert!(crate::listener::testing::becomes_free(address));
                for accept in accepting {
                    assert!(matches!(accept.join().unwrap(), Err(ListenerError::Closed)));
                }
                assert!(waiting.join().unwrap());
                assert!(started.elapsed() < Duration::from_secs(2));
            });

            // Nor does a wait that has registered the socket miss it.
            let listener = self::listener();
            thread::scope(|scope| {
                let waiting = scope.spawn(|| becomes_ready(|cx| listener.poll_ready(cx), 10_000));
                settle();
                listener.close();
                assert!(waiting.join().unwrap());
            });
            listener.close();
        });
    }

    #[test]
    fn a_delimiter_is_searched_for_once() {
        let mut buffer = Buffer::default();
        let push = |buffer: &mut Buffer, bytes: &[u8]| {
            buffer
                .append(|dst| {
                    dst[..bytes.len()].copy_from_slice(bytes);
                    Ok(bytes.len())
                })
                .unwrap();
        };
        push(&mut buffer, b"ab|cd");
        assert_eq!(buffer.find(b'\n'), None);
        assert_eq!(buffer.searched, (b'\n', 5));
        push(&mut buffer, b"ef\n");
        assert_eq!(buffer.find(b'\n'), Some(7));
        assert_eq!(buffer.find(b'\n'), Some(7));
        // Another delimiter starts over, and so does a read.
        assert_eq!(buffer.find(b'|'), Some(2));
        buffer.consume(3);
        assert_eq!(buffer.find(b'|'), None);
        assert_eq!(buffer.find(b'\n'), Some(4));
        assert_eq!(buffer.find(0), None);
    }
}
