//! `Shared`: one Roc value that several threads change.
//!
//! `take` hands the value to a thread and leaves the cell empty until `put` or
//! `put_back` on the same thread. In between Roc runs only a pure function,
//! which cannot wait or take another cell, so waiting for an empty cell is short
//! and needs no way to be canceled.
//!
//! The host does not know the type of the value, so it cannot release one. Roc
//! gives a cell a closure for that, `release`, which asks for the value with
//! `cell_dying` and drops it.
use crate::park::{block_on, with_local, Wakers};
use crate::resources::{self, box_resource, resource_ref};
use crate::roc_host;
use crate::roc_platform_abi::*;
use crate::task::Closure;
use core::mem::ManuallyDrop;
use std::cell::Cell as LocalCell;
use std::io;
use std::sync::{Condvar, Mutex, MutexGuard, PoisonError};
use std::task::Poll;
use std::time::{Duration, Instant};

/// An owned reference to a `Box(a)`.
struct Value(RocBox);

// SAFETY: Roc counts references atomically and its values are immutable.
unsafe impl Send for Value {}

/// The value behind a `Resource.Cell` handle.
pub(crate) struct Cell {
    slot: Mutex<Slot>,
    /// The slot is no longer empty.
    filled: Condvar,
    /// The version has changed.
    changed: Wakers,
    release: Mutex<Closure>,
}

struct Slot {
    /// `None` while a thread has it.
    value: Option<Value>,
    /// Counts the changes.
    version: u64,
}

thread_local! { static DYING: LocalCell<Option<Value>> = const { LocalCell::new(None) }; }

impl Cell {
    fn new(value: Value, release: Closure) -> Self {
        Self {
            slot: Mutex::new(Slot {
                value: Some(value),
                version: 0,
            }),
            filled: Condvar::new(),
            changed: Wakers::new(),
            release: Mutex::new(release),
        }
    }

    fn slot(&self) -> MutexGuard<'_, Slot> {
        self.slot.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// The value and its version, once no other thread has it.
    fn take(&self) -> (Value, u64) {
        let mut slot = self.slot();
        loop {
            if let Some(value) = slot.value.take() {
                return (value, slot.version);
            }
            slot = self
                .filled
                .wait(slot)
                .unwrap_or_else(PoisonError::into_inner);
        }
    }

    fn put(&self, value: Value) {
        let mut slot = self.slot();
        slot.value = Some(value);
        slot.version += 1;
        drop(slot);
        self.filled.notify_one();
        self.changed.wake();
    }

    fn put_back(&self, value: Value) {
        self.slot().value = Some(value);
        self.filled.notify_one();
    }

    /// Like `take`, after waiting for a version other than `seen`.
    fn take_new(&self, seen: Option<u64>, deadline: Option<Instant>) -> io::Result<(Value, u64)> {
        if crate::signals::is_pending() {
            return Err(io::ErrorKind::Interrupted.into());
        }
        // The first look comes before the deadline, which may have passed.
        if let Some(seen) = seen {
            let changed = self.changed.wait(|| match self.slot().version == seen {
                true => Poll::Pending,
                false => Poll::Ready(()),
            });
            let waited: Option<io::Result<()>> = block_on(deadline, async {
                tokio::select! {
                    biased;
                    _ = crate::signals::cancelled() => Err(io::ErrorKind::Interrupted.into()),
                    _ = changed => Ok(()),
                }
            });
            waited.unwrap_or_else(|| Err(io::ErrorKind::TimedOut.into()))?;
        }
        Ok(self.take())
    }
}

impl Drop for Cell {
    fn drop(&mut self) {
        let slot = self.slot.get_mut().unwrap_or_else(PoisonError::into_inner);
        let value = slot.value.take().expect("a taken cell is still referenced");
        let release = self
            .release
            .get_mut()
            .unwrap_or_else(PoisonError::into_inner);
        with_local(&DYING, value, || release.run());
    }
}

#[no_mangle]
pub extern "C" fn hosted_cell_new(value: RocBox, release: RocErasedCallable) -> *mut u64 {
    box_resource(Cell::new(Value(value), Closure::new(release)), roc_host())
        .unwrap_or_else(|error| crate::crash(&format!("could not make a Shared: {error}")))
}

#[no_mangle]
pub extern "C" fn hosted_cell_dying() -> RocBox {
    DYING.take().expect("only `release` calls this").0
}

#[no_mangle]
pub extern "C" fn hosted_cell_take(handle: *mut u64) -> RocBox {
    let (value, _) = unsafe { resource_ref::<Cell>(handle) }.take();
    resources::release(handle, roc_host());
    value.0
}

#[no_mangle]
pub extern "C" fn hosted_cell_put(handle: *mut u64, value: RocBox) {
    unsafe { resource_ref::<Cell>(handle) }.put(Value(value));
    resources::release(handle, roc_host());
}

#[no_mangle]
pub extern "C" fn hosted_cell_put_back(handle: *mut u64, value: RocBox) {
    unsafe { resource_ref::<Cell>(handle) }.put_back(Value(value));
    resources::release(handle, roc_host());
}

#[no_mangle]
pub extern "C" fn hosted_cell_take_new(
    handle: *mut u64,
    seen: UnseenOrVersion,
    deadline: AtOrNever,
) -> HostCellTakeNewResult {
    let seen = match seen.tag {
        UnseenOrVersionTag::Unseen => None,
        UnseenOrVersionTag::Version => Some(unsafe { *seen.payload.version }),
    };
    let deadline = match deadline.tag {
        AtOrNeverTag::Never => None,
        // A time the clock cannot represent never comes.
        AtOrNeverTag::At => crate::monotonic_origin()
            .checked_add(Duration::from_nanos(unsafe { *deadline.payload.at })),
    };
    let taken = unsafe { resource_ref::<Cell>(handle) }.take_new(seen, deadline);
    resources::release(handle, roc_host());
    match taken {
        Ok((value, version)) => HostCellTakeNewResult {
            payload: HostCellTakeNewResultPayload {
                ok: ManuallyDrop::new(HostCellTakeNewOk {
                    value: value.0,
                    version,
                }),
            },
            tag: HostCellTakeNewResultTag::Ok,
        },
        Err(error) => HostCellTakeNewResult {
            payload: HostCellTakeNewResultPayload {
                err: ManuallyDrop::new(match error.kind() {
                    io::ErrorKind::TimedOut => InterruptedOrTimedOut::TimedOut,
                    _ => InterruptedOrTimedOut::Interrupted,
                }),
            },
            tag: HostCellTakeNewResultTag::Err,
        },
    }
}
