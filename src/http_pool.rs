//! The connections of all HTTP requests: a process-wide pool, without settings.
//!
//! [`Pool::slot`] queues a background request until it may use the network, and [`Pool::send`] sends
//! one request on an idle or a new connection. Idle connections are closed to make room when a new
//! one is needed, so idle and busy ones together stay within one limit. A request that skips the
//! queue holds no slot and may exceed the limit by its own connection.
use bytes::Bytes;
use http_body_util::Full;
use hyper::body::Incoming;
use hyper::client::conn::http1::SendRequest;
use hyper_util::client::legacy::connect::HttpConnector;
use std::sync::{Arc, LazyLock, Mutex, MutexGuard, PoisonError};
use std::time::{Duration, Instant};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};
use tokio::task::JoinHandle;
use tower_service::Service;

pub(crate) type BoxError = Box<dyn std::error::Error + Send + Sync>;
pub(crate) type HyperRequest = hyper::Request<Full<Bytes>>;

/// How long an unused connection is kept. Longer than common servers keep one, whose own close is
/// noticed at once.
const KEEP_IDLE: Duration = Duration::from_secs(30);
const MAX_CONNECTIONS: usize = 128;

/// A background request's turn. Hold it until its response needs no more of the network.
pub(crate) type Slot = Arc<OwnedSemaphorePermit>;

pub(crate) struct Pool {
    idles: Mutex<Idles>,
    slots: Arc<Semaphore>,
    limit: usize,
    keep_idle: Duration,
    #[cfg(test)]
    sockets: testing::Sockets,
}

#[derive(Default)]
struct Idles {
    /// Oldest first.
    connections: Vec<Idle>,
    /// Whether `sweep` runs.
    sweeping: bool,
}

struct Idle {
    origin: Origin,
    connection: Connection,
    since: Instant,
}

struct Connection {
    sender: SendRequest<Full<Bytes>>,
    /// Drives the socket. Ends, closing it, once the sender and the response body are gone.
    task: JoinHandle<()>,
}

/// Who may share a connection. TLS connections are shared only under the same configuration, which
/// `tls::client_config` hands out once per `Tls.Trust`. Holding the `Arc` keeps its address unique.
#[derive(Clone)]
struct Origin {
    tls: Option<Arc<rustls::ClientConfig>>,
    authority: String,
}

impl PartialEq for Origin {
    fn eq(&self, other: &Self) -> bool {
        let same_trust = match (&self.tls, &other.tls) {
            (Some(ours), Some(theirs)) => Arc::ptr_eq(ours, theirs),
            (None, None) => true,
            _ => false,
        };
        same_trust && self.authority == other.authority
    }
}

/// The pool every request uses.
pub(crate) fn shared() -> &'static Pool {
    static SHARED: LazyLock<Pool> = LazyLock::new(|| Pool::new(connection_limit(), KEEP_IDLE));
    &SHARED
}

/// Half of the files the process may open, and at most `MAX_CONNECTIONS`.
fn connection_limit() -> usize {
    #[cfg(unix)]
    {
        let mut limits = libc::rlimit {
            rlim_cur: 0,
            rlim_max: 0,
        };
        // SAFETY: `limits` is a valid place for the result.
        if unsafe { libc::getrlimit(libc::RLIMIT_NOFILE, &mut limits) } == 0 {
            return ((limits.rlim_cur / 2) as usize).clamp(1, MAX_CONNECTIONS);
        }
    }
    MAX_CONNECTIONS
}

impl Pool {
    pub(crate) fn new(limit: usize, keep_idle: Duration) -> Self {
        Self {
            idles: Mutex::default(),
            slots: Arc::new(Semaphore::new(limit)),
            limit,
            keep_idle,
            #[cfg(test)]
            sockets: Default::default(),
        }
    }

    /// Queue for a turn, first in, first out.
    pub(crate) async fn slot(&self) -> Slot {
        let permit = self.slots.clone().acquire_owned().await;
        Arc::new(permit.expect("the semaphore is never closed"))
    }

    /// Send one request and wait for the head of its response.
    ///
    /// The task returned with it ends once the connection is back in the pool or closed, which is
    /// after the body has been read or dropped. It holds `slot` until then, so that the next request
    /// in the queue finds the connection in the pool.
    pub(crate) async fn send(
        &'static self,
        mut request: HyperRequest,
        config: Arc<rustls::ClientConfig>,
        slot: Option<Slot>,
    ) -> Result<(hyper::Response<Incoming>, JoinHandle<()>), BoxError> {
        let uri = request.uri().clone();
        let authority = uri.authority().ok_or("the URL has no host")?.to_string();
        let https = uri.scheme() == Some(&hyper::http::uri::Scheme::HTTPS);
        let origin = Origin {
            tls: https.then(|| config.clone()),
            authority: authority.clone(),
        };
        let host = authority.parse()?;
        request
            .headers_mut()
            .entry(hyper::header::HOST)
            .or_insert(host);
        *request.uri_mut() = if request.method() == hyper::Method::CONNECT {
            authority.parse()?
        } else {
            uri.path_and_query()
                .map_or("/", |path| path.as_str())
                .parse()?
        };

        // The server may close an idle connection at any moment, and then nothing tells whether it
        // has acted on the request. So only a request that may be repeated uses one (RFC 9110,
        // section 9.2.2).
        let repeatable = request.method().is_safe() || request.method().as_str() == "QUERY";
        if let Some(mut connection) = repeatable.then(|| self.take(&origin)).flatten() {
            let sent = connection.sender.try_send_request(request.clone()).await;
            if let Ok(response) = sent {
                return Ok(self.keep(origin, connection, response, slot));
            }
        }
        let mut connection = self.connect(uri, config).await?;
        match connection.sender.try_send_request(request).await {
            Ok(response) => Ok(self.keep(origin, connection, response, slot)),
            Err(error) => Err(error.into_error().into()),
        }
    }

    async fn connect(
        &self,
        uri: hyper::Uri,
        config: Arc<rustls::ClientConfig>,
    ) -> Result<Connection, BoxError> {
        self.make_room().await;
        #[cfg(test)]
        let socket = self.sockets.open();
        let mut http = HttpConnector::new_with_resolver(crate::dns::HttpResolver);
        http.enforce_http(false);
        let io = hyper_rustls::HttpsConnector::from((http, config))
            .call(uri)
            .await?;
        let (mut sender, connection) = hyper::client::conn::http1::handshake(io).await?;
        let task = tokio::spawn(async move {
            #[cfg(test)]
            let _socket = socket;
            // Its error also reaches the request or the body.
            let _ = connection.await;
        });
        sender.ready().await?;
        Ok(Connection { sender, task })
    }

    fn keep(
        &'static self,
        origin: Origin,
        mut connection: Connection,
        response: hyper::Response<Incoming>,
        slot: Option<Slot>,
    ) -> (hyper::Response<Incoming>, JoinHandle<()>) {
        let kept = tokio::spawn(async move {
            // Ready once the body has been read to its end; an error once the connection is closed.
            if connection.sender.ready().await.is_ok() {
                self.put(origin, connection, slot.is_some());
            }
            drop(slot);
        });
        (response, kept)
    }

    fn idles(&self) -> MutexGuard<'_, Idles> {
        self.idles.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn usable(&self, idle: &Idle) -> bool {
        idle.since.elapsed() < self.keep_idle && idle.connection.sender.is_ready()
    }

    /// Idle connections, and slots in use.
    fn count(&self, idles: &Idles) -> usize {
        idles.connections.len() + self.limit - self.slots.available_permits()
    }

    fn take(&self, origin: &Origin) -> Option<Connection> {
        let mut idles = self.idles();
        let index = idles
            .connections
            .iter()
            .rposition(|idle| idle.origin == *origin && self.usable(idle))?;
        Some(idles.connections.remove(index).connection)
    }

    /// Close the longest unused connection if a new one would be too many, and wait until it is
    /// closed. One is enough: every caller makes room for the one connection it opens.
    async fn make_room(&self) {
        let closing = {
            let mut idles = self.idles();
            idles.connections.retain(|idle| self.usable(idle));
            if self.count(&idles) <= self.limit || idles.connections.is_empty() {
                return;
            }
            idles.connections.remove(0).connection.task
        };
        closing.abort();
        let _ = closing.await;
    }

    fn put(&'static self, origin: Origin, connection: Connection, held_slot: bool) {
        let mut idles = self.idles();
        // A connection that was outside the count takes the place of the longest unused one.
        if !held_slot && self.count(&idles) >= self.limit {
            if idles.connections.is_empty() {
                return;
            }
            idles.connections.remove(0);
        }
        idles.connections.push(Idle {
            origin,
            connection,
            since: Instant::now(),
        });
        if !idles.sweeping {
            idles.sweeping = true;
            tokio::spawn(self.sweep());
        }
    }

    /// Close connections that were unused for too long. Runs while there are idle connections.
    async fn sweep(&self) {
        loop {
            tokio::time::sleep(self.keep_idle / 6).await;
            let mut idles = self.idles();
            idles.connections.retain(|idle| self.usable(idle));
            if idles.connections.is_empty() {
                idles.sweeping = false;
                return;
            }
        }
    }
}

/// A scripted HTTP server for the tests of this module and of `http.rs`.
#[cfg(test)]
pub(crate) mod testing {
    use super::*;
    use std::io::{BufRead, BufReader, Read, Write};
    use std::net::TcpListener;
    use std::sync::atomic::{AtomicUsize, Ordering::SeqCst};

    /// How many sockets a pool has open, and had at most.
    #[derive(Clone, Default)]
    pub(crate) struct Sockets(Arc<(AtomicUsize, AtomicUsize)>);
    pub(crate) struct Socket(Sockets);

    impl Sockets {
        pub(crate) fn open(&self) -> Socket {
            let now = self.0 .0.fetch_add(1, SeqCst) + 1;
            self.0 .1.fetch_max(now, SeqCst);
            Socket(self.clone())
        }
        pub(crate) fn now(&self) -> usize {
            self.0 .0.load(SeqCst)
        }
        pub(crate) fn peak(&self) -> usize {
            self.0 .1.load(SeqCst)
        }
    }
    impl Drop for Socket {
        fn drop(&mut self) {
            self.0 .0 .0.fetch_sub(1, SeqCst);
        }
    }

    impl Pool {
        /// A pool of its own for one test.
        pub(crate) fn leaked(limit: usize) -> &'static Self {
            Box::leak(Box::new(Self::new(limit, KEEP_IDLE)))
        }
        pub(crate) fn sockets(&self) -> &Sockets {
            &self.sockets
        }
        pub(crate) fn idle(&self) -> usize {
            self.idles().connections.len()
        }
        pub(crate) fn free_slots(&self) -> usize {
            self.slots.available_permits()
        }
    }

    /// A request as a server saw it. Header names are lowercase.
    #[derive(Clone, Debug)]
    pub(crate) struct Seen {
        /// Which of the server's connections it came on, counted from zero.
        pub(crate) connection: usize,
        pub(crate) method: String,
        pub(crate) target: String,
        pub(crate) headers: Vec<(String, String)>,
        pub(crate) body: Vec<u8>,
    }

    impl Seen {
        pub(crate) fn header(&self, name: &str) -> Option<&str> {
            let found = self.headers.iter().find(|header| header.0 == name);
            found.map(|header| header.1.as_str())
        }
    }

    pub(crate) struct Server {
        pub(crate) port: u16,
        https: bool,
        seen: Arc<Mutex<Vec<Seen>>>,
        opened: Arc<AtomicUsize>,
        closed: Arc<AtomicUsize>,
    }

    trait Duplex: Read + Write + Send {}
    impl<T: Read + Write + Send> Duplex for T {}

    impl Server {
        /// `respond` writes the response to each request and says whether the connection stays open.
        pub(crate) fn http(
            respond: impl Fn(&Seen, &mut dyn Write) -> bool + Send + Sync + 'static,
        ) -> Self {
            Self::start(false, respond)
        }

        /// The same with the certificate for `localhost` of `tls::testing`.
        pub(crate) fn https(
            respond: impl Fn(&Seen, &mut dyn Write) -> bool + Send + Sync + 'static,
        ) -> Self {
            Self::start(true, respond)
        }

        fn start(
            https: bool,
            respond: impl Fn(&Seen, &mut dyn Write) -> bool + Send + Sync + 'static,
        ) -> Self {
            let listener = TcpListener::bind(("127.0.0.1", 0)).unwrap();
            let server = Self {
                port: listener.local_addr().unwrap().port(),
                https,
                seen: Arc::default(),
                opened: Arc::default(),
                closed: Arc::default(),
            };
            let respond = Arc::new(respond);
            let (seen, opened, closed) = (
                server.seen.clone(),
                server.opened.clone(),
                server.closed.clone(),
            );
            std::thread::spawn(move || {
                for socket in listener.incoming() {
                    let socket = socket.unwrap();
                    let connection = opened.fetch_add(1, SeqCst);
                    let (seen, closed, respond) = (seen.clone(), closed.clone(), respond.clone());
                    std::thread::spawn(move || {
                        let stream: Box<dyn Duplex> = if https {
                            let config = crate::tls::testing::server_config();
                            let session = rustls::ServerConnection::new(config).unwrap();
                            Box::new(rustls::StreamOwned::new(session, socket))
                        } else {
                            Box::new(socket)
                        };
                        let mut stream = BufReader::new(stream);
                        while let Some(request) = read_request(&mut stream, connection) {
                            seen.lock().unwrap().push(request.clone());
                            if !respond(&request, stream.get_mut()) {
                                break;
                            }
                            let _ = stream.get_mut().flush();
                        }
                        drop(stream);
                        closed.fetch_add(1, SeqCst);
                    });
                }
            });
            server
        }

        pub(crate) fn uri(&self, path: &str) -> String {
            // The certificate is for the name only.
            if self.https {
                format!("https://localhost:{}{path}", self.port)
            } else {
                format!("http://127.0.0.1:{}{path}", self.port)
            }
        }

        pub(crate) fn request(&self, method: &str, path: &str) -> HyperRequest {
            hyper::Request::builder()
                .method(method)
                .uri(self.uri(path))
                .body(Full::default())
                .unwrap()
        }

        pub(crate) fn seen(&self) -> Vec<Seen> {
            self.seen.lock().unwrap().clone()
        }

        /// `<method> <path> <connection>` of each request.
        pub(crate) fn log(&self) -> Vec<String> {
            let line = |r: &Seen| format!("{} {} {}", r.method, r.target, r.connection);
            self.seen().iter().map(line).collect()
        }

        pub(crate) fn connections(&self) -> usize {
            self.opened.load(SeqCst)
        }

        pub(crate) fn closed(&self) -> usize {
            self.closed.load(SeqCst)
        }
    }

    fn read_request(stream: &mut impl BufRead, connection: usize) -> Option<Seen> {
        let mut line = || {
            let mut line = String::new();
            stream.read_line(&mut line).ok().filter(|read| *read > 0)?;
            Some(line.trim_end().to_string())
        };
        let start = line()?;
        let mut words = start.split(' ');
        let (method, target) = (words.next()?.to_string(), words.next()?.to_string());
        let mut headers = Vec::new();
        loop {
            let header = line()?;
            let Some((name, value)) = header.split_once(':') else {
                break;
            };
            headers.push((name.to_ascii_lowercase(), value.trim().to_string()));
        }
        let mut seen = Seen {
            connection,
            method,
            target,
            headers,
            body: Vec::new(),
        };
        let length = seen
            .header("content-length")
            .map_or(0, |n| n.parse().unwrap());
        seen.body = vec![0; length];
        stream.read_exact(&mut seen.body).ok()?;
        Some(seen)
    }

    /// Answer with a body of known length and keep the connection open.
    pub(crate) fn answer(stream: &mut dyn Write, status: u16, headers: &str, body: &[u8]) -> bool {
        let head = format!(
            "HTTP/1.1 {status} Test\r\n{headers}Content-Length: {}\r\n\r\n",
            body.len()
        );
        let mut response = head.into_bytes();
        response.extend(body);
        stream.write_all(&response).is_ok()
    }

    pub(crate) fn ok(stream: &mut dyn Write) -> bool {
        answer(stream, 200, "", b"ok")
    }

    /// Wait for something another thread is about to do.
    pub(crate) fn eventually(what: &str, condition: impl Fn() -> bool) {
        let started = Instant::now();
        while !condition() {
            assert!(started.elapsed() < Duration::from_secs(20), "never: {what}");
            std::thread::sleep(Duration::from_millis(2));
        }
    }
}

#[cfg(test)]
mod tests {
    use super::testing::*;
    use super::*;
    use crate::runtime;
    use crate::tls::{client_config, default_config, testing::LOCALHOST_PEM, Trust};
    use http_body_util::BodyExt;
    use std::sync::atomic::{AtomicUsize, Ordering::SeqCst};

    fn block<T>(future: impl std::future::Future<Output = T>) -> T {
        let limited = async { tokio::time::timeout(Duration::from_secs(30), future).await };
        runtime::handle().block_on(limited).expect("a test hung")
    }

    /// Send a request, read its body, and wait until the connection is back or closed.
    async fn exchange(
        pool: &'static Pool,
        request: HyperRequest,
        config: Arc<rustls::ClientConfig>,
        slot: Option<Slot>,
    ) -> Result<Bytes, BoxError> {
        let (response, released) = pool.send(request, config, slot).await?;
        let body = response.into_body().collect().await?.to_bytes();
        released.await?;
        Ok(body)
    }

    fn send(pool: &'static Pool, request: HyperRequest) -> Result<Bytes, BoxError> {
        block(exchange(pool, request, default_config(), None))
    }

    #[test]
    fn sequential_requests_share_a_connection() {
        let server = Server::http(|_, stream| ok(stream));
        let pool = Pool::leaked(8);
        for method in ["GET", "OPTIONS", "TRACE", "QUERY"].repeat(12) {
            assert_eq!(send(pool, server.request(method, "/")).unwrap(), "ok");
        }
        assert_eq!(server.connections(), 1);
        assert_eq!(pool.idle(), 1);
    }

    #[test]
    fn only_safe_methods_use_an_idle_connection() {
        let server = Server::http(|_, stream| ok(stream));
        for method in ["POST", "PUT", "DELETE", "PATCH", "query", "OTHER"] {
            let pool = Pool::leaked(8);
            let before = server.connections();
            send(pool, server.request("GET", "/")).unwrap();
            assert_eq!(pool.idle(), 1);
            send(pool, server.request(method, "/")).unwrap();
            assert_eq!(server.connections() - before, 2, "{method} reused one");
            // It returned its own connection, so there are two for the next GET.
            assert_eq!(pool.idle(), 2);
            send(pool, server.request("GET", "/")).unwrap();
            assert_eq!(server.connections() - before, 2);
        }
    }

    #[test]
    fn origins_do_not_share_connections() {
        let pool = Pool::leaked(8);
        let (one, two) = (
            Server::http(|_, stream| answer(stream, 200, "", b"one")),
            Server::http(|_, stream| answer(stream, 200, "", b"two")),
        );
        for _ in 0..3 {
            assert_eq!(send(pool, one.request("GET", "/")).unwrap(), "one");
            assert_eq!(send(pool, two.request("GET", "/")).unwrap(), "two");
        }
        assert_eq!((one.connections(), two.connections()), (1, 1));

        // The scheme counts too: plain HTTP to the port of an idle TLS connection opens its own,
        // which that server cannot understand.
        let secure = Server::https(|_, stream| ok(stream));
        let trust = client_config(&Trust::DangerAcceptInvalidCerts).unwrap();
        let sent = exchange(pool, secure.request("GET", "/"), trust.clone(), None);
        assert_eq!(block(sent).unwrap(), "ok");
        let mut plain = secure.request("GET", "/");
        *plain.uri_mut() = format!("http://localhost:{}/", secure.port)
            .parse()
            .unwrap();
        assert!(block(exchange(pool, plain, trust, None)).is_err());
        assert_eq!(secure.seen().len(), 1);
    }

    #[test]
    fn a_connection_is_shared_only_under_the_trust_it_was_opened_with() {
        let server = Server::https(|_, stream| ok(stream));
        let pool = Pool::leaked(8);
        let get = |trust: &Trust| {
            let config = client_config(trust).unwrap();
            block(exchange(pool, server.request("GET", "/"), config, None))
        };
        let rejected = |trust: &Trust| {
            let error = get(trust).unwrap_err();
            let tls = crate::tls::rustls_error_in(error.as_ref()).unwrap();
            crate::tls::TlsFailure::from_rustls(tls).reason()
                == Some(crate::tls::Reason::UnknownIssuer)
        };
        get(&Trust::DangerAcceptInvalidCerts).unwrap();
        assert_eq!(pool.idle(), 1);
        // Idle connections that were not verified, or against other roots, are there for the
        // taking, and are not taken.
        assert!(rejected(&Trust::Default));
        let pem = Trust::AddPem(LOCALHOST_PEM.to_vec());
        get(&pem).unwrap();
        assert_eq!(pool.idle(), 2);
        assert!(rejected(&Trust::Default));
        assert_eq!(server.connections(), 4);

        get(&Trust::AddPem(LOCALHOST_PEM.to_vec())).unwrap();
        get(&Trust::DangerAcceptInvalidCerts).unwrap();
        assert_eq!(server.connections(), 4);
    }

    #[test]
    fn a_server_that_closes_after_each_response_without_saying_so_fails_no_request() {
        let server = Server::http(|_, stream| {
            ok(stream);
            false
        });
        let pool = Pool::leaked(8);
        for method in ["GET", "POST"].repeat(100) {
            assert_eq!(send(pool, server.request(method, "/")).unwrap(), "ok");
        }
    }

    /// Answers the first request of each connection and drops the connection at the second.
    fn drops_second_requests() -> Server {
        let on_connection = Mutex::new(std::collections::HashSet::new());
        Server::http(move |seen, stream| {
            on_connection.lock().unwrap().insert(seen.connection) && ok(stream)
        })
    }

    #[test]
    fn a_safe_request_lost_on_a_reused_connection_is_sent_once_more() {
        for method in ["GET", "OPTIONS", "TRACE", "QUERY"] {
            let server = drops_second_requests();
            let pool = Pool::leaked(8);
            send(pool, server.request("GET", "/first")).unwrap();
            assert_eq!(send(pool, server.request(method, "/x")).unwrap(), "ok");
            let expected = [
                "GET /first 0".to_string(),
                format!("{method} /x 0"),
                format!("{method} /x 1"),
            ];
            assert_eq!(server.log(), expected);
        }
        // Not a second time: this server answers nothing but the first request of all.
        let answered = AtomicUsize::new(0);
        let server =
            Server::http(move |_, stream| answered.fetch_add(1, SeqCst) == 0 && ok(stream));
        let pool = Pool::leaked(8);
        send(pool, server.request("GET", "/first")).unwrap();
        assert!(send(pool, server.request("GET", "/x")).is_err());
        assert_eq!(server.log(), ["GET /first 0", "GET /x 0", "GET /x 1"]);
    }

    #[test]
    fn no_other_request_is_ever_sent_twice() {
        for method in ["POST", "PUT", "DELETE", "PATCH"] {
            // The connection an earlier GET left idle would be dropped; it is not used.
            let server = drops_second_requests();
            let pool = Pool::leaked(8);
            send(pool, server.request("GET", "/first")).unwrap();
            send(pool, server.request(method, "/x")).unwrap();
            assert_eq!(
                server.log(),
                ["GET /first 0".into(), format!("{method} /x 1")]
            );

            // A server that takes the request and closes: the request fails and is not repeated.
            let server = Server::http(|_, _| false);
            assert!(send(pool, server.request(method, "/x")).is_err());
            assert_eq!(server.log(), [format!("{method} /x 0")]);
        }
        // Neither is a safe one that was lost on a new connection.
        let server = Server::http(|_, _| false);
        assert!(send(Pool::leaked(8), server.request("GET", "/x")).is_err());
        assert_eq!(server.log(), ["GET /x 0"]);
    }

    #[test]
    fn the_limit_covers_busy_and_idle_connections() {
        const LIMIT: usize = 4;
        for origins in [1, 3, 20] {
            let pool = Pool::leaked(LIMIT);
            let servers: Vec<_> = (0..origins)
                .map(|_| {
                    Server::http(|_, stream| {
                        std::thread::sleep(Duration::from_millis(1));
                        ok(stream)
                    })
                })
                .collect();
            let mut tasks = Vec::new();
            for number in 0..200 {
                let server = &servers[number % origins];
                let method = if number % 5 == 0 { "POST" } else { "GET" };
                let request = server.request(method, "/");
                tasks.push(runtime::handle().spawn(async move {
                    let slot = pool.slot().await;
                    exchange(pool, request, default_config(), Some(slot)).await
                }));
            }
            for task in tasks {
                assert_eq!(block(task).unwrap().unwrap(), "ok");
            }
            let peak = pool.sockets().peak();
            assert!(peak <= LIMIT, "{peak} sockets with {origins} origins");
            assert_eq!(peak, LIMIT);
            assert_eq!(pool.free_slots(), LIMIT);
        }
    }

    #[test]
    fn a_request_without_a_slot_does_not_grow_the_pool() {
        let pool = Pool::leaked(2);
        let servers: Vec<_> = (0..6)
            .map(|_| Server::http(|_, stream| ok(stream)))
            .collect();
        for server in &servers {
            send(pool, server.request("GET", "/")).unwrap();
            assert!(pool.idle() <= 2);
        }
        // With every slot in use and nothing idle, its connection is closed instead of kept.
        let pool = Pool::leaked(2);
        let slots = [block(pool.slot()), block(pool.slot())];
        send(pool, servers[0].request("POST", "/")).unwrap();
        assert_eq!(pool.idle(), 0);
        drop(slots);
        eventually("it is closed", || pool.sockets().now() == 0);
    }

    #[test]
    fn a_body_given_up_is_drained_only_if_it_has_arrived() {
        // All of a small body is there with the head: the connection is reused.
        let server = Server::http(|_, stream| ok(stream));
        let pool = Pool::leaked(8);
        let give_up = |server: &Server| {
            block(async {
                let sent = pool.send(server.request("GET", "/"), default_config(), None);
                let (response, released) = sent.await.unwrap();
                drop(response);
                released.await.unwrap();
            });
        };
        give_up(&server);
        give_up(&server);
        assert_eq!((server.connections(), pool.idle()), (1, 1));

        // The rest of this one never comes.
        let server = Server::http(|_, stream| {
            let part = b"HTTP/1.1 200 OK\r\nContent-Length: 1000000\r\n\r\npart";
            stream.write_all(part).is_ok()
        });
        give_up(&server);
        eventually("the connection is closed", || server.closed() == 1);
        assert_eq!(pool.idle(), 1);
    }

    #[test]
    fn a_connection_the_server_will_close_is_not_kept() {
        for head in [
            "HTTP/1.1 200 OK\r\nConnection: close\r\n",
            "HTTP/1.0 200 OK\r\n",
        ] {
            let server = Server::http(move |_, stream| {
                write!(stream, "{head}Content-Length: 2\r\n\r\nok").is_ok()
            });
            let pool = Pool::leaked(8);
            for _ in 0..3 {
                assert_eq!(send(pool, server.request("GET", "/")).unwrap(), "ok");
                assert_eq!(pool.idle(), 0);
            }
            assert_eq!(server.connections(), 3);
            eventually("we close them", || server.closed() == 3);
        }
    }

    #[test]
    fn a_connection_is_closed_after_being_idle() {
        let server = Server::http(|_, stream| ok(stream));
        let keep_idle = Duration::from_millis(300);
        let pool: &'static Pool = Box::leak(Box::new(Pool::new(8, keep_idle)));
        for round in 1..=2 {
            let started = Instant::now();
            send(pool, server.request("GET", "/")).unwrap();
            eventually("the idle connection is closed", || server.closed() == round);
            assert!(started.elapsed() >= keep_idle);
            assert_eq!(pool.idle(), 0);
            eventually("the sweep ends", || !pool.idles().sweeping);
        }
    }
}
