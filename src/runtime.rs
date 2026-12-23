//! The tokio runtime that drives all HTTP and every wait on a socket.
//!
//! One background thread owns a current-thread runtime and never returns, so
//! work spawned on it proceeds whatever the Roc thread does. The Roc thread
//! uses [`handle`] to spawn tasks, to register sockets (`enter`), and to wait
//! (`block_on`, which polls the future on the Roc thread itself and leaves I/O
//! and timers to the background thread).
//!
//! The runtime must never be dropped, and the thread must never be stopped or
//! joined from `lib.rs`. Dropping a runtime waits for its blocking pool. On
//! Windows the main thread's thread locals are dropped during `ExitProcess`,
//! after the OS has terminated every other thread, so an owner on the main
//! thread would wait forever for a thread that no longer exists.
use std::sync::OnceLock;
use tokio::runtime::Handle;

/// The runtime's handle. The first call starts the background thread, so a
/// program that never uses the network does not have one.
pub(crate) fn handle() -> &'static Handle {
    static HANDLE: OnceLock<Handle> = OnceLock::new();
    HANDLE.get_or_init(|| {
        let (sender, receiver) = std::sync::mpsc::sync_channel(1);
        std::thread::Builder::new()
            .name("roc-network".into())
            .spawn(move || {
                #[cfg(unix)]
                block_signals();
                let runtime = tokio::runtime::Builder::new_current_thread()
                    .enable_io()
                    .enable_time()
                    .build()
                    .expect("failed to build the network runtime");
                sender
                    .send(runtime.handle().clone())
                    .expect("the starting thread waits for the handle");
                runtime.block_on(std::future::pending::<()>());
            })
            .expect("failed to start the network thread");
        receiver
            .recv()
            .expect("the network thread sends its handle")
    })
}

/// The signals that were blocked when the program started: usually none.
#[cfg(unix)]
static ORIGINAL_MASK: OnceLock<libc::sigset_t> = OnceLock::new();

/// Leave the signals an app can catch to the main thread, whose system calls
/// must return `EINTR` for them. A program that such a thread starts would
/// inherit this: see `with_original_signals`.
#[cfg(unix)]
pub(crate) fn block_signals() {
    // SAFETY: both sets are initialized before any other use, and the mask only
    // affects the calling thread.
    let former = unsafe {
        let mut signals = std::mem::zeroed();
        libc::sigemptyset(&mut signals);
        for signal in [
            libc::SIGINT,
            libc::SIGTERM,
            libc::SIGHUP,
            libc::SIGUSR1,
            libc::SIGUSR2,
            libc::SIGWINCH,
        ] {
            libc::sigaddset(&mut signals, signal);
        }
        let mut former = std::mem::zeroed();
        libc::pthread_sigmask(libc::SIG_BLOCK, &signals, &mut former);
        former
    };
    // Threads inherit the mask, but only from one that has been here.
    ORIGINAL_MASK.get_or_init(|| former);
}

/// Undo `block_signals` on this thread while `start` starts another program. The
/// system still prefers the main thread for a signal that comes meanwhile.
#[cfg(unix)]
pub(crate) fn with_original_signals<T>(start: impl FnOnce() -> T) -> T {
    let Some(original) = ORIGINAL_MASK.get() else {
        return start();
    };
    // SAFETY: as in `block_signals`.
    unsafe {
        let mut own = std::mem::zeroed();
        libc::pthread_sigmask(libc::SIG_SETMASK, original, &mut own);
        let started = start();
        libc::pthread_sigmask(libc::SIG_SETMASK, &own, std::ptr::null_mut());
        started
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    #[test]
    fn a_task_proceeds_while_no_thread_waits_for_it() {
        let (sender, receiver) = std::sync::mpsc::channel();
        handle().spawn(async move {
            tokio::time::sleep(Duration::from_millis(1)).await;
            sender.send(()).unwrap();
        });
        // A plain channel, not `block_on`: only the background thread can run the task.
        assert_eq!(receiver.recv_timeout(Duration::from_secs(10)), Ok(()));
    }
}
