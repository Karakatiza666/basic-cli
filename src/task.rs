//! `Task`: native threads that run Roc closures, and the scopes they end with.
//!
//! # Stopping
//!
//! A task has one `signals::Token`. It is marked by `cancel!`, by the end of the
//! task's scope, by the end or cancellation of anything further out, and for a
//! request also when its client goes (`Task::cancel`). Then every wait of its
//! thread ends, and nothing it starts begins.
//!
//! All tasks that one of these stops are marked in one step: [`tree`] is locked
//! for it, and a task needs the same lock to end. So a task that awaits another
//! one of its own closing scope never sees it end before it is marked itself.
//! `await!` relies on that to tell "you have to stop" from "the other one was
//! stopped". Waking comes after, and needs no lock.
//!
//! # Ending
//!
//! A task ends (`State::Ended`) after its closure returned, its own scope
//! closed, and everything the closure held was released. So once a scope has
//! closed, no thread of it touches a Roc value or a resource any more.
use crate::park::{block_on, Wakers};
use crate::resources::{self, box_resource, resource_ref};
use crate::roc_host;
use crate::roc_platform_abi::*;
use crate::signals::{self, Insistence, Token};
use core::mem::ManuallyDrop;
use std::cell::RefCell;
use std::collections::HashMap;
use std::io;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError, Weak};
use std::task::{Context, Poll};
use std::time::{Duration, Instant};

/// The usual size of a main thread's stack on Linux. Only used pages are
/// backed by memory.
const STACK_BYTES: usize = 8 * 1024 * 1024;
/// How long `main!` waits for the tasks of a scope before it says so.
const QUIET: Duration = Duration::from_secs(1);

/// An owned reference to a boxed Roc function.
pub(crate) struct Closure(RocErasedCallable);

// SAFETY: Roc counts references atomically, and the values that a closure holds
// are immutable.
unsafe impl Send for Closure {}

impl Closure {
    /// Takes over the reference that a hosted function was given.
    pub(crate) fn new(callable: RocErasedCallable) -> Self {
        Self(callable)
    }

    /// Call it with one argument, whose ownership goes with it. The function
    /// must return `{}`.
    ///
    /// # Safety
    ///
    /// `A` must be the ABI type of the function's argument.
    unsafe fn call<A>(&self, argument: A) {
        let argument = ManuallyDrop::new(argument);
        let mut nothing = 0u8;
        let mut result_descriptor: *const core::ffi::c_void = core::ptr::null();
        unsafe {
            let function = (*roc_erased_callable_payload_ptr(self.0)).callable_fn_ptr;
            function(
                core::ptr::from_ref(roc_host()).cast_mut(),
                &mut nothing,
                (&raw const argument).cast(),
                roc_erased_callable_capture_ptr(self.0),
                core::ptr::null_mut(),
                &mut result_descriptor,
            );
        }
    }

    /// Call a `{} => {}`.
    pub(crate) fn run(&self) {
        // SAFETY: `{}` is passed as no bytes.
        unsafe { self.call(()) }
    }

    /// Another reference, for Roc.
    fn share(&self) -> RocErasedCallable {
        unsafe { incref_erased_callable(self.0, 1) };
        self.0
    }
}

impl Drop for Closure {
    fn drop(&mut self) {
        unsafe { decref_erased_callable(self.0, roc_host()) };
    }
}

/// Guards which tasks belong to which scope, and the marking of tokens.
fn tree() -> MutexGuard<'static, ()> {
    static TREE: Mutex<()> = Mutex::new(());
    TREE.lock().unwrap_or_else(PoisonError::into_inner)
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

/// The value behind a `Resource.TaskScope` handle.
pub(crate) struct ScopeHandle(Arc<Scope>);

/// Lock order: `tree` first. Only its holder changes `members`.
struct Scope {
    members: Mutex<Members>,
    emptied: Wakers,
}

#[derive(Default)]
struct Members {
    /// No task begins any more.
    closed: bool,
    next_id: u64,
    running: HashMap<u64, Arc<Task>>,
}

/// The value behind a `Resource.Task` handle. Dropping it drops the result,
/// which nobody can ask for any more.
pub(crate) struct TaskHandle(Arc<Task>);

pub(crate) struct Task {
    token: Arc<Token>,
    /// The scopes that the task has open.
    scopes: Mutex<Vec<Weak<Scope>>>,
    outcome: Mutex<Outcome>,
    ended: Wakers,
}

#[derive(Default)]
struct Outcome {
    state: State,
    /// A thunk that returns what the body returned.
    result: Option<Closure>,
    /// Nobody can ask for the result.
    unwanted: bool,
}

#[derive(Clone, Copy, Default, PartialEq, Eq)]
pub(crate) enum State {
    #[default]
    Running,
    /// It returned from its closure.
    Ended,
    /// It was stopped before it started.
    NeverBegan,
}

thread_local! { static CURRENT: RefCell<Option<Arc<Task>>> = const { RefCell::new(None) }; }

fn current() -> Option<Arc<Task>> {
    CURRENT.with_borrow(Clone::clone)
}

/// The number of the task that runs on this thread, or of `main!`. Each task has
/// a thread of its own, so this counts threads. Unlike the numbers of the system,
/// none is given out twice.
pub(crate) fn current_number() -> u64 {
    static NEXT: AtomicU64 = AtomicU64::new(0);
    thread_local! { static NUMBER: u64 = NEXT.fetch_add(1, Ordering::Relaxed); }
    NUMBER.with(|number| *number)
}

impl Scope {
    /// A scope of `owner`, or of `main!`.
    fn open(owner: Option<&Task>) -> Arc<Self> {
        let scope = Arc::new(Self {
            members: Mutex::default(),
            emptied: Wakers::new(),
        });
        if let Some(task) = owner {
            let _tree = tree();
            lock(&scope.members).closed = task.token.is_marked();
            let mut scopes = lock(&task.scopes);
            scopes.retain(|scope| scope.strong_count() > 0);
            scopes.push(Arc::downgrade(&scope));
        }
        scope
    }

    /// Stop every task in it. The caller holds `tree`, and wakes the tokens
    /// after it has let go of it.
    fn mark(&self, tree: &MutexGuard<'_, ()>, marked: &mut Vec<Arc<Token>>) {
        let mut members = lock(&self.members);
        members.closed = true;
        for task in members.running.values() {
            task.mark(tree, marked);
        }
    }

    /// A task has ended. Needs `tree`, so it waits while tasks are marked.
    fn leave(&self, id: u64, state: State) {
        {
            let _tree = tree();
            let task = lock(&self.members).running.remove(&id);
            if let Some(task) = task {
                task.end(state);
            }
        }
        if self.running() == 0 {
            self.emptied.wake();
        }
    }

    fn running(&self) -> usize {
        lock(&self.members).running.len()
    }

    /// Stop the tasks that still run and wait until they have ended, whatever
    /// happens to the caller meanwhile.
    fn close(&self) {
        let mut marked = Vec::new();
        self.mark(&tree(), &mut marked);
        for token in marked {
            token.wake();
        }
        let emptied = || {
            self.emptied.wait(|| match self.running() {
                0 => Poll::Ready(()),
                _ => Poll::Pending,
            })
        };
        if signals::in_task() {
            block_on(None, emptied());
            return;
        }
        let insistence = Insistence::new();
        let emptied = || async {
            tokio::select! {
                biased;
                _ = emptied() => {}
                _ = insistence.second() => end_program(),
            }
        };
        if block_on(Instant::now().checked_add(QUIET), emptied()).is_none() {
            let tasks = match self.running() {
                // The last one ended just now.
                0 => return,
                1 => "1 task".to_owned(),
                more => format!("{more} tasks"),
            };
            let hint = match signals::is_pending() {
                true => " Press Ctrl-C again to end the program now.",
                false => "",
            };
            // Nowhere is left to report that stderr does not work.
            let _ = crate::native_stdio::line_despite_signal(
                crate::native_stdio::Stream::Stderr,
                format!("Waiting for {tasks} to stop.{hint}").as_bytes(),
                QUIET,
            );
            block_on(None, emptied());
        }
    }
}

/// The user insists, and a task does not stop. Other threads still run Roc, so
/// nothing but the terminal and the child processes can be cleaned up.
fn end_program() -> ! {
    crate::tty::restore();
    crate::process_service::shutdown();
    let code = signals::interrupted_exit_code();
    #[cfg(unix)]
    // SAFETY: this ends every thread at once and runs nothing of the program.
    unsafe {
        libc::_exit(code)
    }
    #[cfg(windows)]
    std::process::exit(code)
}

impl Task {
    pub(crate) fn new() -> Arc<Self> {
        Arc::new(Self {
            token: Token::new(),
            scopes: Mutex::default(),
            outcome: Mutex::default(),
            ended: Wakers::new(),
        })
    }

    fn mark(&self, tree: &MutexGuard<'_, ()>, marked: &mut Vec<Arc<Token>>) {
        if self.token.is_marked() {
            // So is everything below it.
            return;
        }
        self.token.mark();
        marked.push(self.token.clone());
        for scope in lock(&self.scopes).iter().filter_map(Weak::upgrade) {
            scope.mark(tree, marked);
        }
    }

    /// Stop the task and the tasks in its scopes. This does not wait, and may be
    /// called on any thread.
    pub(crate) fn cancel(&self) {
        let mut marked = Vec::new();
        self.mark(&tree(), &mut marked);
        for token in marked {
            token.wake();
        }
    }

    pub(crate) fn is_canceled(&self) -> bool {
        self.token.is_marked()
    }

    pub(crate) fn end(&self, state: State) {
        lock(&self.outcome).state = state;
        self.ended.wake();
    }

    /// Ready once the task has ended, in any way.
    pub(crate) fn poll_ended(&self, cx: &mut Context<'_>) -> Poll<()> {
        self.ended.poll(cx, || match lock(&self.outcome).state {
            State::Running => Poll::Pending,
            State::Ended | State::NeverBegan => Poll::Ready(()),
        })
    }

    /// `Err` if the caller itself has to stop, also when the task has ended.
    fn join(&self) -> Result<State, ()> {
        let ended = std::future::poll_fn(|cx| self.poll_ended(cx));
        block_on(None, async {
            tokio::select! {
                biased;
                _ = signals::cancelled() => {}
                _ = ended => {}
            }
        });
        // The caller is marked no later than a task whose end follows from the
        // same cause, so only this look, after the end, is certain.
        if signals::is_pending() {
            return Err(());
        }
        Ok(lock(&self.outcome).state)
    }
}

impl TaskHandle {
    pub(crate) fn poll_ended(&self, cx: &mut Context<'_>) -> Poll<()> {
        self.0.poll_ended(cx)
    }
}

impl Drop for TaskHandle {
    fn drop(&mut self) {
        let result = {
            let mut outcome = lock(&self.0.outcome);
            outcome.unwanted = true;
            outcome.result.take()
        };
        // Runs Roc destructors, so not under the lock.
        drop(result);
    }
}

/// Run `body` in a new task of `scope`. `prepare` sees the task before its
/// thread exists. Fails, having run nothing, if the system gives no thread.
pub(crate) fn spawn(
    scope: &ScopeHandle,
    body: Closure,
    prepare: impl FnOnce(&Arc<Task>),
) -> io::Result<Arc<Task>> {
    let scope = scope.0.clone();
    let task = Task::new();
    prepare(&task);
    let id = {
        let _tree = tree();
        let mut members = lock(&scope.members);
        if members.closed || task.token.is_marked() {
            drop(members);
            drop(_tree);
            task.end(State::NeverBegan);
            return Ok(task);
        }
        let id = members.next_id;
        members.next_id += 1;
        members.running.insert(id, task.clone());
        id
    };
    let thread = std::thread::Builder::new()
        .name("roc-task".into())
        .stack_size(STACK_BYTES)
        .spawn({
            let (scope, task) = (scope.clone(), task.clone());
            move || {
                #[cfg(unix)]
                crate::runtime::block_signals();
                crate::stack_overflow::install_for_current_thread();
                let began = !task.token.is_marked();
                if began {
                    run(&task, body);
                } else {
                    drop(body);
                }
                // The scope must not hear of the end before this thread has let
                // go of its reference, or `main!` could return meanwhile.
                drop(task);
                let state = match began {
                    true => State::Ended,
                    false => State::NeverBegan,
                };
                scope.leave(id, state);
            }
        });
    if let Err(error) = thread {
        scope.leave(id, State::NeverBegan);
        return Err(error);
    }
    Ok(task)
}

fn run(task: &Arc<Task>, body: Closure) {
    let own = Scope::open(Some(task));
    CURRENT.set(Some(task.clone()));
    signals::with_token(task.token.clone(), || {
        let handle = box_resource(ScopeHandle(own.clone()), roc_host())
            .unwrap_or_else(|error| no_resources("open a scope", &error));
        // SAFETY: the glue passes a `Box({ TaskScope => {} })`, whose argument
        // is the handle.
        unsafe { body.call(handle) };
        drop(body);
        own.close();
    });
    CURRENT.set(None);
}

/// Like running out of memory, this leaves an app nothing to go on with.
fn no_resources(what: &str, error: &io::Error) -> ! {
    crate::crash(&format!("could not {what}: {error}"))
}

#[no_mangle]
pub extern "C" fn hosted_scope_open() -> *mut u64 {
    box_resource(ScopeHandle(Scope::open(current().as_deref())), roc_host())
        .unwrap_or_else(|error| no_resources("open a scope", &error))
}

#[no_mangle]
pub extern "C" fn hosted_scope_close(handle: *mut u64) {
    unsafe { resource_ref::<ScopeHandle>(handle) }.0.close();
    resources::release(handle, roc_host());
}

#[no_mangle]
pub extern "C" fn hosted_task_spawn(scope: *mut u64, body: RocErasedCallable) -> *mut u64 {
    let handle = unsafe { resource_ref::<ScopeHandle>(scope) };
    let task = spawn(handle, Closure::new(body), |_| {})
        .unwrap_or_else(|error| no_resources("start a thread for a task", &error));
    resources::release(scope, roc_host());
    box_resource(TaskHandle(task), roc_host())
        .unwrap_or_else(|error| no_resources("start a task", &error))
}

#[no_mangle]
pub extern "C" fn hosted_task_finish(result: RocErasedCallable) {
    let result = Closure::new(result);
    let task = current().expect("only the closure of a task calls this");
    let mut outcome = lock(&task.outcome);
    if !outcome.unwanted {
        outcome.result = Some(result);
    } else {
        drop(outcome);
        drop(result);
    }
}

#[no_mangle]
pub extern "C" fn hosted_task_join(handle: *mut u64) -> HostTaskJoinResult {
    let joined = unsafe { resource_ref::<TaskHandle>(handle) }.0.join();
    resources::release(handle, roc_host());
    match joined {
        Ok(state) => HostTaskJoinResult {
            payload: HostTaskJoinResultPayload {
                ok: ManuallyDrop::new(match state {
                    State::Ended => EndedOrNeverBegan::Ended,
                    State::NeverBegan => EndedOrNeverBegan::NeverBegan,
                    State::Running => unreachable!("it has been waited for"),
                }),
            },
            tag: HostTaskJoinResultTag::Ok,
        },
        Err(()) => HostTaskJoinResult {
            payload: HostTaskJoinResultPayload { err: [] },
            tag: HostTaskJoinResultTag::Err,
        },
    }
}

#[no_mangle]
pub extern "C" fn hosted_task_result(handle: *mut u64) -> RocErasedCallable {
    let result = {
        let task = &unsafe { resource_ref::<TaskHandle>(handle) }.0;
        let outcome = lock(&task.outcome);
        let result = outcome.result.as_ref();
        result.expect("the task has ended").share()
    };
    resources::release(handle, roc_host());
    result
}

#[no_mangle]
pub extern "C" fn hosted_task_cancel(handle: *mut u64) {
    unsafe { resource_ref::<TaskHandle>(handle) }.0.cancel();
    resources::release(handle, roc_host());
}
