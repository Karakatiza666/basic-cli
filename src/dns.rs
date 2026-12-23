//! Native DNS shared by TCP and HTTP. Every lookup runs on a thread of its own, as `getaddrinfo`
//! cannot be cancelled: one that is given up finishes later without retaining any Roc values, and
//! does not delay the exit of the process. At most `MAX_LOOKUPS` run at a time; others wait.
use crate::socket::Deadline;
use std::io;
use std::net::{IpAddr, SocketAddr, ToSocketAddrs};
use std::sync::mpsc;
use std::time::Duration;
use tokio::sync::{oneshot, Semaphore, SemaphorePermit, TryAcquireError};

/// Lookups of unresponsive names take many seconds, and must not hold up those of other names.
const MAX_LOOKUPS: usize = 32;
static PLACES: Semaphore = Semaphore::const_new(MAX_LOOKUPS);

type Found = io::Result<Vec<SocketAddr>>;

/// Run `lookup` in the background, then hand its result to `deliver`.
fn start(
    place: SemaphorePermit<'static>,
    lookup: impl FnOnce() -> Found + Send + 'static,
    deliver: impl FnOnce(Found) + Send + 'static,
) -> io::Result<()> {
    std::thread::Builder::new()
        .name("threaded-cli-resolve".into())
        .spawn(move || {
            let found = lookup();
            drop(place);
            deliver(found);
        })
        .map(drop)
}

fn look_up(host: String, port: u16) -> impl FnOnce() -> Found {
    move || match (host.as_str(), port).to_socket_addrs() {
        Ok(found) => Ok(found.collect()),
        Err(error) if says_no_such_name(&error) => Err(io::ErrorKind::NotFound.into()),
        Err(error) => Err(error),
    }
}

/// Whether a lookup found out that the name does not exist or has no address. Any other failure,
/// such as a name server that does not answer, says nothing about the name.
#[cfg(unix)]
fn says_no_such_name(error: &io::Error) -> bool {
    // The standard library passes on only the text of `getaddrinfo`'s own codes.
    let text = error.to_string();
    [libc::EAI_NONAME, libc::EAI_NODATA].iter().any(|&code| {
        // SAFETY: it returns a static string for every code.
        let reason = unsafe { std::ffi::CStr::from_ptr(libc::gai_strerror(code)) };
        text.ends_with(&*reason.to_string_lossy())
    })
}

#[cfg(windows)]
fn says_no_such_name(error: &io::Error) -> bool {
    use windows_sys::Win32::Networking::WinSock::{WSAHOST_NOT_FOUND, WSANO_DATA};
    matches!(error.raw_os_error(), Some(WSAHOST_NOT_FOUND | WSANO_DATA))
}

fn stopped() -> io::Error {
    io::Error::other("DNS resolver stopped unexpectedly")
}

fn slice(deadline: Deadline) -> io::Result<Duration> {
    Ok(deadline
        .remaining()?
        .unwrap_or(Duration::from_millis(10))
        .min(Duration::from_millis(10)))
}

pub(crate) fn resolve(host: String, port: u16, deadline: Deadline) -> io::Result<Vec<SocketAddr>> {
    deadline.remaining()?;
    if let Ok(ip) = host.parse::<IpAddr>() {
        return Ok(vec![SocketAddr::new(ip, port)]);
    }
    let place = loop {
        match PLACES.try_acquire() {
            Ok(place) => break place,
            Err(TryAcquireError::NoPermits) => {
                if !crate::signals::wait_for(slice(deadline)?) {
                    return Err(io::ErrorKind::Interrupted.into());
                }
            }
            Err(TryAcquireError::Closed) => return Err(stopped()),
        }
    };
    let (sender, receiver) = mpsc::sync_channel(1);
    start(place, look_up(host, port), move |found| {
        let _ = sender.send(found);
    })?;
    loop {
        match receiver.recv_timeout(slice(deadline)?) {
            Ok(result) => {
                deadline.remaining()?;
                return result;
            }
            Err(mpsc::RecvTimeoutError::Timeout) => {}
            Err(mpsc::RecvTimeoutError::Disconnected) => return Err(stopped()),
        }
    }
}

#[derive(Clone)]
pub(crate) struct HttpResolver;
impl tower_service::Service<hyper_util::client::legacy::connect::dns::Name> for HttpResolver {
    type Response = std::vec::IntoIter<SocketAddr>;
    type Error = io::Error;
    type Future =
        std::pin::Pin<Box<dyn std::future::Future<Output = io::Result<Self::Response>> + Send>>;
    fn poll_ready(&mut self, _: &mut std::task::Context<'_>) -> std::task::Poll<io::Result<()>> {
        std::task::Poll::Ready(Ok(()))
    }
    fn call(&mut self, name: hyper_util::client::legacy::connect::dns::Name) -> Self::Future {
        let host = name.as_str().to_owned();
        Box::pin(async move {
            let place = PLACES.acquire().await.map_err(|_| stopped())?;
            let (sender, receiver) = oneshot::channel();
            start(place, look_up(host, 0), move |found| {
                let _ = sender.send(found);
            })?;
            receiver.await.map_err(|_| stopped())?.map(Vec::into_iter)
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tower_service::Service;

    #[test]
    fn stuck_lookups_do_not_hold_up_others() {
        // Leave some places to the tests that run beside this one.
        let (release, held) = mpsc::channel::<()>();
        let held = std::sync::Arc::new(std::sync::Mutex::new(held));
        for _ in 0..MAX_LOOKUPS - 8 {
            let held = held.clone();
            let place = PLACES.try_acquire().unwrap();
            let stuck = move || {
                let _ = held.lock().unwrap().recv();
                Err(stopped())
            };
            start(place, stuck, drop).unwrap();
        }
        let soon = Deadline::after_nanos(5_000_000_000).unwrap();
        assert!(resolve("localhost".into(), 80, soon).is_ok());
        let name = "localhost".parse().unwrap();
        let found = async {
            let looking = HttpResolver.call(name);
            tokio::time::timeout(Duration::from_secs(5), looking).await
        };
        assert!(crate::runtime::handle().block_on(found).unwrap().is_ok());
        drop(release);
    }

    #[test]
    fn a_name_that_does_not_exist_is_an_error() {
        let soon = Deadline::after_nanos(20_000_000_000).unwrap();
        let error = resolve("no such name".into(), 80, soon).unwrap_err();
        assert_ne!(error.kind(), io::ErrorKind::TimedOut);
    }

    #[test]
    #[cfg(unix)]
    fn a_missing_name_is_told_from_a_failed_lookup() {
        let says = |code| {
            // SAFETY: it returns a static string for every code.
            let reason = unsafe { std::ffi::CStr::from_ptr(libc::gai_strerror(code)) };
            // As the standard library builds it.
            let text = format!(
                "failed to lookup address information: {}",
                reason.to_str().unwrap()
            );
            says_no_such_name(&io::Error::other(text))
        };
        assert!(says(libc::EAI_NONAME) && says(libc::EAI_NODATA));
        assert!(!says(libc::EAI_AGAIN) && !says(libc::EAI_FAIL));
        assert!(!says_no_such_name(&io::ErrorKind::ConnectionRefused.into()));
    }
}
