//! Asynchronous readiness of a socket that is otherwise used with plain
//! system calls.
//!
//! The network runtime learns of new readiness as an edge and caches it, so
//! two rules keep a wake from being lost:
//!
//! - The system call that finds nothing to do must run inside `try_read` or
//!   `try_write`. Only that clears the cached readiness, and on Windows it also
//!   asks the OS for the next event. Readiness that arrives during the call is
//!   not cleared.
//! - System calls made elsewhere (the blocking reads and writes) may use up
//!   what was reported. That only leaves a cached readiness that is no longer
//!   true, so readiness is a reason to try, never a result.
//!
//! A registration must be dropped before the socket is closed.
use std::io;
use std::task::{Context, Poll};
use tokio::io::Interest;

pub(crate) enum Registration {
    /// By descriptor, without owning it: a duplicate would double the number
    /// of open files, and macOS allows 256 by default.
    #[cfg(unix)]
    Descriptor(tokio::io::unix::AsyncFd<Borrowed>),
    /// A duplicate of the socket, on Windows, where tokio has no way to
    /// register one it does not own.
    ///
    /// `TcpStream` is only a holder. Registering and polling need no more than
    /// a socket handle of the Winsock base provider, and the AFD events tokio
    /// asks for cover data, clients to accept, the end of input and resets, so
    /// listeners and AF_UNIX sockets work as well. The unit tests on Unix run
    /// with this variant too.
    #[cfg(any(windows, test))]
    Duplicate(tokio::net::TcpStream),
}

#[cfg(unix)]
pub(crate) struct Borrowed(std::os::fd::RawFd);

#[cfg(unix)]
impl std::os::fd::AsRawFd for Borrowed {
    fn as_raw_fd(&self) -> std::os::fd::RawFd {
        self.0
    }
}

#[cfg(all(unix, test))]
thread_local! { static DUPLICATE: std::cell::Cell<bool> = const { std::cell::Cell::new(false) }; }

/// Run a test with each kind of registration this target can create.
#[cfg(test)]
pub(crate) fn with_each_kind(test: impl Fn()) {
    test();
    #[cfg(unix)]
    {
        struct Reset;
        impl Drop for Reset {
            fn drop(&mut self) {
                DUPLICATE.set(false);
            }
        }
        let _reset = Reset;
        DUPLICATE.set(true);
        test();
    }
}

impl Registration {
    /// Register a nonblocking socket. Whatever it is ready for already is
    /// reported too, a moment later.
    pub(crate) fn new(socket: &socket2::Socket) -> io::Result<Self> {
        let _runtime = crate::runtime::handle().enter();
        #[cfg(all(unix, test))]
        if DUPLICATE.get() {
            return Self::duplicate(socket);
        }
        #[cfg(unix)]
        {
            use std::os::fd::AsRawFd;
            let interest = Interest::READABLE | Interest::WRITABLE;
            tokio::io::unix::AsyncFd::with_interest(Borrowed(socket.as_raw_fd()), interest)
                .map(Self::Descriptor)
        }
        #[cfg(windows)]
        Self::duplicate(socket)
    }

    #[cfg(any(windows, test))]
    fn duplicate(socket: &socket2::Socket) -> io::Result<Self> {
        tokio::net::TcpStream::from_std(socket.try_clone()?.into()).map(Self::Duplicate)
    }

    pub(crate) fn poll_read_ready(&self, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        match self {
            #[cfg(unix)]
            Self::Descriptor(fd) => fd.poll_read_ready(cx).map_ok(|_| ()),
            #[cfg(any(windows, test))]
            Self::Duplicate(stream) => stream.poll_read_ready(cx),
        }
    }

    pub(crate) fn poll_write_ready(&self, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        match self {
            #[cfg(unix)]
            Self::Descriptor(fd) => fd.poll_write_ready(cx).map_ok(|_| ()),
            #[cfg(any(windows, test))]
            Self::Duplicate(stream) => stream.poll_write_ready(cx),
        }
    }

    /// Run `read`, and forget the read readiness if it fails with
    /// `WouldBlock`.
    pub(crate) fn try_read<T>(&self, read: impl FnOnce() -> io::Result<T>) -> io::Result<T> {
        self.try_io(Interest::READABLE, read)
    }

    /// Run `write`, and forget the write readiness if it fails with
    /// `WouldBlock`.
    pub(crate) fn try_write<T>(&self, write: impl FnOnce() -> io::Result<T>) -> io::Result<T> {
        self.try_io(Interest::WRITABLE, write)
    }

    fn try_io<T>(
        &self,
        interest: Interest,
        operation: impl FnOnce() -> io::Result<T>,
    ) -> io::Result<T> {
        match self {
            #[cfg(unix)]
            Self::Descriptor(fd) => fd.try_io(interest, |_| operation()),
            #[cfg(any(windows, test))]
            Self::Duplicate(stream) => stream.try_io(interest, operation),
        }
    }
}
