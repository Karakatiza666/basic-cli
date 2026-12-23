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
// Remove this allowance with the first caller.
#[cfg_attr(not(test), allow(dead_code))]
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

/// Leave the signals an app can catch to the Roc thread, whose system calls
/// must return `EINTR` for them. This thread starts no processes, so no child
/// inherits the mask.
#[cfg(unix)]
fn block_signals() {
    // SAFETY: `signals` is initialized by `sigemptyset` before any other use,
    // and the mask only affects the calling thread.
    unsafe {
        let mut signals = std::mem::zeroed();
        libc::sigemptyset(&mut signals);
        for signal in [
            libc::SIGINT,
            libc::SIGTERM,
            libc::SIGUSR1,
            libc::SIGUSR2,
            libc::SIGWINCH,
        ] {
            libc::sigaddset(&mut signals, signal);
        }
        libc::pthread_sigmask(libc::SIG_BLOCK, &signals, std::ptr::null_mut());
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
