//! Cooperative cancellation: why a thread that runs Roc has to stop waiting.
//!
//! In a task the reason is its [`Token`], which `task` marks. On the main
//! thread it is a caught signal. Native handlers only publish bits and wake a
//! normal thread; allocation, locks and notifications happen there. Threads of
//! the host itself have neither: a wait that they do for a caller must use the
//! caller's [`cancelled`], which decides at the call and not at the first poll.
use crate::park::Wakers;
use std::cell::RefCell;
use std::future::Future;
use std::io;
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU8, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::task::Poll;
use std::time::{Duration, Instant};

pub(crate) const INTERRUPT: u8 = 1;
pub(crate) const TERMINATE: u8 = 2;
pub(crate) const USER1: u8 = 4;
pub(crate) const USER2: u8 = 8;
pub(crate) const WINDOW_RESIZE: u8 = 16;
pub(crate) const HANGUP: u8 = 32;

/// The low byte holds the pending signals. The rest counts every `Interrupt`
/// and `Terminate`, which the pending bits join. Both change in one step, so a
/// reader never sees one without the other.
static PENDING: AtomicU32 = AtomicU32::new(0);
const ONE_STOP: u32 = 1 << 8;
static CAUGHT: AtomicU8 = AtomicU8::new(0);
static CHANGED: Wakers = Wakers::new();
static SETUP: Mutex<()> = Mutex::new(());

/// Hold this to change the handlers of signals that `catch` can replace. `tty`
/// looks at a handler before it changes it, and another thread may be in
/// `catch` meanwhile.
pub(crate) fn lock_handlers() -> MutexGuard<'static, ()> {
    SETUP.lock().unwrap_or_else(PoisonError::into_inner)
}

/// Called by native handlers, so it may only touch the atomic.
fn publish(bit: u8) {
    let stop = if bit & (INTERRUPT | TERMINATE) != 0 {
        ONE_STOP
    } else {
        0
    };
    let mut old = PENDING.load(Ordering::Relaxed);
    loop {
        let new = (old | u32::from(bit)).wrapping_add(stop);
        match PENDING.compare_exchange_weak(old, new, Ordering::AcqRel, Ordering::Relaxed) {
            Ok(_) => return,
            Err(current) => old = current,
        }
    }
}

/// Told to stop, once and for good. Marking and waking are separate, so that
/// many tokens can be marked before the first waiting thread wakes.
#[derive(Default)]
pub(crate) struct Token {
    marked: AtomicBool,
    changed: Wakers,
}

impl Token {
    pub(crate) fn new() -> Arc<Self> {
        Arc::default()
    }
    pub(crate) fn mark(&self) {
        self.marked.store(true, Ordering::Release);
    }
    pub(crate) fn wake(&self) {
        self.changed.wake();
    }
    pub(crate) fn is_marked(&self) -> bool {
        self.marked.load(Ordering::Acquire)
    }
}

thread_local! { static TOKEN: RefCell<Option<Arc<Token>>> = const { RefCell::new(None) }; }

/// Run a task's code: `token` decides when this thread has to stop.
pub(crate) fn with_token<R>(token: Arc<Token>, run: impl FnOnce() -> R) -> R {
    let former = TOKEN.replace(Some(token));
    let result = run();
    TOKEN.set(former);
    result
}

fn token() -> Option<Arc<Token>> {
    TOKEN.with_borrow(Clone::clone)
}

/// Whether this thread runs a task. Otherwise it is the main thread.
pub(crate) fn in_task() -> bool {
    TOKEN.with_borrow(Option::is_some)
}

#[cfg(test)]
thread_local! { static TEST_PENDING: std::cell::Cell<bool> = const { std::cell::Cell::new(false) }; }

#[cfg(test)]
pub(crate) fn set_test_pending(value: bool) {
    TEST_PENDING.set(value);
}

pub(crate) fn is_pending() -> bool {
    #[cfg(test)]
    if TEST_PENDING.get() {
        return true;
    }
    TOKEN.with_borrow(|token| match token {
        Some(token) => token.is_marked(),
        None => signal_pending(),
    })
}

fn signal_pending() -> bool {
    PENDING.load(Ordering::Acquire) & 0xff != 0
}

/// Take the pending signals. A task has none, and leaves those of `main!`.
pub(crate) fn poll() -> u8 {
    if in_task() {
        return 0;
    }
    PENDING.fetch_and(!0xff, Ordering::AcqRel) as u8
}

pub(crate) fn interrupted_exit_code() -> i32 {
    sys::interrupted_exit_code(poll())
}

/// Notices when the user insists on stopping while `main!` cannot go on.
pub(crate) struct Insistence {
    count: u32,
    enough: u32,
}

impl Insistence {
    pub(crate) fn new() -> Self {
        let now = PENDING.load(Ordering::Acquire);
        let asked_already = now & u32::from(INTERRUPT | TERMINATE) != 0;
        Self {
            count: now / ONE_STOP,
            enough: if asked_already { 1 } else { 2 },
        }
    }

    /// Ready once a second `Interrupt` or `Terminate` has arrived.
    pub(crate) async fn second(&self) {
        CHANGED
            .wait(|| {
                let count = PENDING.load(Ordering::Acquire) / ONE_STOP;
                // The count wraps after 2^24 signals.
                let arrived = count.wrapping_sub(self.count) % (u32::MAX / ONE_STOP + 1);
                match arrived >= self.enough {
                    true => Poll::Ready(()),
                    false => Poll::Pending,
                }
            })
            .await;
    }
}

pub(crate) fn catch(requested: u8) -> io::Result<()> {
    if requested == 0 {
        return Ok(());
    }
    let _setup = lock_handlers();
    sys::initialize()?;
    let old = CAUGHT.load(Ordering::Acquire);
    let additional = requested & !old;
    if additional != 0 {
        // Publish before enabling delivery: a Windows Ctrl-C may arrive as
        // soon as SetConsoleCtrlHandler re-enables it.
        CAUGHT.store(old | additional, Ordering::Release);
        if let Err(error) = sys::install(additional) {
            CAUGHT.store(old, Ordering::Release);
            return Err(error);
        }
    }
    Ok(())
}

/// True when the duration elapsed; false when the caller has to stop.
/// No lock is held by the calling operation while waiting here.
pub(crate) fn wait_for(duration: Duration) -> bool {
    if is_pending() {
        return false;
    }
    // A time the clock cannot represent never comes.
    let deadline = Instant::now().checked_add(duration);
    crate::park::block_on(deadline, cancelled()).is_none() && !is_pending()
}

/// Ready once the thread that called this has to stop. The future may be
/// polled on another thread.
pub(crate) fn cancelled() -> impl Future<Output = ()> + Send + 'static {
    #[cfg(test)]
    let pending = TEST_PENDING.get();
    #[cfg(not(test))]
    let pending = false;
    let token = token();
    async move {
        if pending {
            return;
        }
        let ready = |stop: bool| if stop { Poll::Ready(()) } else { Poll::Pending };
        match token {
            Some(token) => token.changed.wait(|| ready(token.is_marked())).await,
            None => CHANGED.wait(|| ready(signal_pending())).await,
        }
    }
}

#[cfg(windows)]
pub(crate) fn dispatch_console_event(event: u32) -> bool {
    sys::dispatch(event)
}

#[cfg(unix)]
mod sys {
    use super::*;
    use std::os::fd::{AsRawFd, FromRawFd, OwnedFd};
    use std::sync::atomic::{AtomicI32, Ordering};
    use std::sync::OnceLock;

    static WRITE_FD: AtomicI32 = AtomicI32::new(-1);
    static PIPE: OnceLock<OwnedFd> = OnceLock::new();

    // Order also gives precedence when more than one event is pending at exit.
    const SIGNALS: [(u8, libc::c_int); 6] = [
        (TERMINATE, libc::SIGTERM),
        (INTERRUPT, libc::SIGINT),
        (HANGUP, libc::SIGHUP),
        (USER1, libc::SIGUSR1),
        (USER2, libc::SIGUSR2),
        (WINDOW_RESIZE, libc::SIGWINCH),
    ];

    pub(super) fn interrupted_exit_code(pending: u8) -> i32 {
        let signal = SIGNALS
            .iter()
            .find(|&&(bit, _)| pending & bit != 0)
            .map_or(libc::SIGINT, |&(_, signal)| signal);
        128 + signal
    }

    pub(super) fn initialize() -> io::Result<()> {
        if PIPE.get().is_some() {
            return Ok(());
        }
        let mut fds = [-1; 2];
        if unsafe { libc::pipe(fds.as_mut_ptr()) } != 0 {
            return Err(io::Error::last_os_error());
        }
        let read = unsafe { OwnedFd::from_raw_fd(fds[0]) };
        let write = unsafe { OwnedFd::from_raw_fd(fds[1]) };
        for fd in [read.as_raw_fd(), write.as_raw_fd()] {
            if unsafe { libc::fcntl(fd, libc::F_SETFD, libc::FD_CLOEXEC) } == -1 {
                return Err(io::Error::last_os_error());
            }
        }
        if unsafe { libc::fcntl(write.as_raw_fd(), libc::F_SETFL, libc::O_NONBLOCK) } == -1 {
            return Err(io::Error::last_os_error());
        }
        std::thread::Builder::new()
            .name("roc-signal-broker".into())
            .spawn(move || {
                let mut bytes = [0u8; 64];
                loop {
                    let count = unsafe {
                        libc::read(read.as_raw_fd(), bytes.as_mut_ptr().cast(), bytes.len())
                    };
                    if count > 0 {
                        CHANGED.wake();
                    } else if count == 0
                        || io::Error::last_os_error().kind() != io::ErrorKind::Interrupted
                    {
                        break;
                    }
                }
            })?;
        WRITE_FD.store(write.as_raw_fd(), Ordering::Release);
        let _ = PIPE.set(write);
        Ok(())
    }

    #[cfg(target_os = "macos")]
    unsafe fn errno() -> *mut libc::c_int {
        unsafe { libc::__error() }
    }
    #[cfg(not(target_os = "macos"))]
    unsafe fn errno() -> *mut libc::c_int {
        unsafe { libc::__errno_location() }
    }

    extern "C" fn handler(signal: libc::c_int) {
        let Some(&(bit, _)) = SIGNALS.iter().find(|&&(_, number)| number == signal) else {
            return;
        };
        unsafe {
            let saved = *errno();
            publish(bit);
            let fd = WRITE_FD.load(Ordering::Acquire);
            if fd >= 0 {
                let byte = 1u8;
                libc::write(fd, (&byte as *const u8).cast(), 1);
            }
            *errno() = saved;
        }
    }

    pub(super) fn install(additional: u8) -> io::Result<()> {
        let mut installed = Vec::new();
        for (bit, signal) in SIGNALS {
            if additional & bit == 0 {
                continue;
            }
            let mut action = unsafe { std::mem::zeroed::<libc::sigaction>() };
            action.sa_sigaction = handler as extern "C" fn(libc::c_int) as libc::sighandler_t;
            unsafe { libc::sigemptyset(&mut action.sa_mask) };
            let mut old = unsafe { std::mem::zeroed::<libc::sigaction>() };
            if bit == HANGUP {
                // `nohup` asked for a program that outlives its terminal.
                let known = unsafe { libc::sigaction(signal, std::ptr::null(), &mut old) } == 0;
                if known && old.sa_sigaction == libc::SIG_IGN {
                    continue;
                }
            }
            if unsafe { libc::sigaction(signal, &action, &mut old) } != 0 {
                let error = io::Error::last_os_error();
                for (signal, old) in installed {
                    unsafe { libc::sigaction(signal, &old, std::ptr::null_mut()) };
                }
                return Err(error);
            }
            installed.push((signal, old));
        }
        Ok(())
    }
}

#[cfg(windows)]
mod sys {
    use super::*;
    use std::sync::atomic::{AtomicPtr, Ordering};
    use windows_sys::Win32::Foundation::{FALSE, TRUE};
    use windows_sys::Win32::System::Console::{SetConsoleCtrlHandler, CTRL_C_EVENT};
    use windows_sys::Win32::System::Threading::{
        CreateEventW, SetEvent, WaitForSingleObject, INFINITE,
    };

    static EVENT: AtomicPtr<core::ffi::c_void> = AtomicPtr::new(std::ptr::null_mut());

    pub(super) fn interrupted_exit_code(_pending: u8) -> i32 {
        130
    }

    pub(super) fn initialize() -> io::Result<()> {
        if !EVENT.load(Ordering::Acquire).is_null() {
            return Ok(());
        }
        let event = unsafe { CreateEventW(std::ptr::null(), FALSE, FALSE, std::ptr::null()) };
        if event.is_null() {
            return Err(io::Error::last_os_error());
        }
        let address = event as usize;
        if let Err(error) = std::thread::Builder::new()
            .name("roc-signal-broker".into())
            .spawn(move || loop {
                if unsafe { WaitForSingleObject(address as _, INFINITE) } != 0 {
                    break;
                }
                CHANGED.wake();
            })
        {
            unsafe { windows_sys::Win32::Foundation::CloseHandle(event) };
            return Err(error);
        }
        EVENT.store(event, Ordering::Release);
        Ok(())
    }

    pub(super) fn dispatch(event: u32) -> bool {
        if event != CTRL_C_EVENT || CAUGHT.load(Ordering::Acquire) & INTERRUPT == 0 {
            return false;
        }
        publish(INTERRUPT);
        let wake = EVENT.load(Ordering::Acquire);
        if !wake.is_null() {
            unsafe { SetEvent(wake) };
        }
        true
    }

    unsafe extern "system" fn handler(event: u32) -> i32 {
        if dispatch(event) {
            TRUE
        } else {
            FALSE
        }
    }

    pub(super) fn install(additional: u8) -> io::Result<()> {
        if additional & !INTERRUPT != 0 {
            return Err(io::ErrorKind::Unsupported.into());
        }
        if unsafe { SetConsoleCtrlHandler(Some(handler), TRUE) } == 0 {
            return Err(io::Error::last_os_error());
        }
        if unsafe { SetConsoleCtrlHandler(None, FALSE) } == 0 {
            let error = io::Error::last_os_error();
            unsafe { SetConsoleCtrlHandler(Some(handler), FALSE) };
            return Err(error);
        }
        Ok(())
    }
}

#[cfg(all(test, unix))]
mod tests {
    use super::*;

    #[test]
    fn caught_events_wake_waits_and_remain_pending_until_acknowledged() {
        const CHILD: &str = "BASIC_CLI_SIGNAL_TEST_CHILD";
        if std::env::var_os(CHILD).is_none() {
            let status = std::process::Command::new(std::env::current_exe().unwrap())
                .args(["--exact", "signals::tests::caught_events_wake_waits_and_remain_pending_until_acknowledged", "--nocapture"])
                .env(CHILD, "1")
                .status()
                .unwrap();
            assert!(status.success());
            return;
        }
        crate::native_stdio::prepare().unwrap();
        for (bit, signal) in [
            (INTERRUPT, libc::SIGINT),
            (TERMINATE, libc::SIGTERM),
            (HANGUP, libc::SIGHUP),
            (USER1, libc::SIGUSR1),
            (USER2, libc::SIGUSR2),
            (WINDOW_RESIZE, libc::SIGWINCH),
        ] {
            catch(bit).unwrap();
            catch(bit).unwrap();
            let sender = std::thread::spawn(move || {
                std::thread::sleep(Duration::from_millis(30));
                unsafe { libc::raise(signal) };
            });
            let started = Instant::now();
            assert!(!wait_for(Duration::from_secs(20)));
            sender.join().unwrap();
            assert!(started.elapsed() < Duration::from_secs(2));
            unsafe { libc::raise(signal) };
            assert!(!wait_for(Duration::ZERO));
            assert_eq!(poll(), bit);
            assert_eq!(poll(), 0);
            assert!(wait_for(Duration::ZERO));
            unsafe { libc::raise(signal) };
            assert_eq!(interrupted_exit_code(), 128 + signal);
            assert_eq!(poll(), 0);
        }
        unsafe {
            libc::raise(libc::SIGINT);
            libc::raise(libc::SIGTERM);
            libc::raise(libc::SIGUSR1);
            libc::raise(libc::SIGUSR2);
            libc::raise(libc::SIGWINCH);
        }
        assert!(!wait_for(Duration::ZERO));
        assert_eq!(
            poll(),
            INTERRUPT | TERMINATE | USER1 | USER2 | WINDOW_RESIZE
        );
        assert_eq!(poll(), 0);
        assert!(wait_for(Duration::ZERO));
        catch(0).unwrap();
        unsafe {
            libc::raise(libc::SIGTERM);
        }
        assert_eq!(poll(), TERMINATE);
        assert_eq!(interrupted_exit_code(), 130);
    }
}
