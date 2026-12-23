//! TLS client sessions for `Tcp.connect_tls!` and HTTPS: the trust an app chose, the rustls
//! configurations built for it, the failures a handshake reports, and the non-blocking driving of a
//! session over the buffered socket.
//!
//! A session is driven step by step on the connection's non-blocking socket, so the deadline,
//! signal polling and buffer of `socket.rs` apply unchanged. Plaintext that rustls has already
//! decrypted is always taken before the socket is waited on.
use std::ffi::OsString;
use std::io::{self, Read, Write};
use std::path::Path;
use std::sync::{Arc, LazyLock, Mutex, PoisonError};

use rustls::client::danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier};
use rustls::crypto::{ring, CryptoProvider};
use rustls::pki_types::{
    pem::{self, PemObject},
    CertificateDer, ServerName, UnixTime,
};
use rustls::time_provider::{DefaultTimeProvider, TimeProvider};
use rustls::{
    CertificateError, ClientConfig, ClientConnection, DigitallySignedStruct, RootCertStore,
    SignatureScheme,
};

use crate::park::{Taken, Turn};
use crate::roc_platform_abi::*;
use crate::socket::{wait_ready, wait_slice, Deadline, Interest};

/// `Tls.Trust`, copied out of Roc.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum Trust {
    System,
    Bundled,
    AddPem(Vec<u8>),
    DangerAcceptInvalidCerts,
}

impl Trust {
    /// Copy the trust out of its Roc value and release that value.
    pub(crate) fn from_roc(
        trust: AddPemOrBundledOrDangerAcceptInvalidCertsOrSystem,
        roc_host: &RocHost,
    ) -> Self {
        let copied = match trust.tag {
            AddPemOrBundledOrDangerAcceptInvalidCertsOrSystemTag::System => Self::System,
            AddPemOrBundledOrDangerAcceptInvalidCertsOrSystemTag::Bundled => Self::Bundled,
            AddPemOrBundledOrDangerAcceptInvalidCertsOrSystemTag::AddPem => Self::AddPem(
                unsafe { trust.borrow_payload_add_pem_unchecked() }
                    .as_slice()
                    .to_vec(),
            ),
            AddPemOrBundledOrDangerAcceptInvalidCertsOrSystemTag::DangerAcceptInvalidCerts => {
                Self::DangerAcceptInvalidCerts
            }
        };
        unsafe { trust.decref(roc_host) };
        copied
    }
}

/// `Tls.Reason`: why a handshake failed.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Reason {
    UnknownIssuer,
    Expired,
    NameMismatch,
    Other,
}

impl Reason {
    fn to_roc(self) -> TlsReason {
        match self {
            Self::UnknownIssuer => TlsReason::UnknownIssuer,
            Self::Expired => TlsReason::Expired,
            Self::NameMismatch => TlsReason::NameMismatch,
            Self::Other => TlsReason::Other,
        }
    }
}

/// The `Tls.Err` record carried by `TlsErr`, as the glue names it.
pub(crate) type RocTlsErr = HostTcpConnectTlsErrTlsErr;

/// A TLS failure as the host produces it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum TlsFailure {
    /// `TlsErr`: a failed handshake. The host is added where the failure crosses to Roc, since
    /// that is where it is known (an HTTP redirect hop, or the host given to `connect_tls!`).
    Handshake { reason: Reason, detail: String },
    /// `BadPem`: roots that cannot be used, from `AddPem` or `SSL_CERT_FILE` and `SSL_CERT_DIR`,
    /// found before any network I/O.
    BadPem(String),
}

impl TlsFailure {
    /// A handshake failure without a more specific reason.
    pub(crate) fn other(detail: impl Into<String>) -> Self {
        Self::Handshake {
            reason: Reason::Other,
            detail: detail.into(),
        }
    }

    /// Name the certificate failures Roc can match on, keeping rustls's description of every
    /// one as the detail. webpki reports the `…Context` spellings, so both forms of each are
    /// named.
    pub(crate) fn from_rustls(error: &rustls::Error) -> Self {
        let reason = match error {
            rustls::Error::InvalidCertificate(CertificateError::UnknownIssuer) => {
                Reason::UnknownIssuer
            }
            rustls::Error::InvalidCertificate(
                CertificateError::Expired | CertificateError::ExpiredContext { .. },
            ) => Reason::Expired,
            rustls::Error::InvalidCertificate(
                CertificateError::NotValidForName | CertificateError::NotValidForNameContext { .. },
            ) => Reason::NameMismatch,
            _ => Reason::Other,
        };
        Self::Handshake {
            reason,
            detail: error.to_string(),
        }
    }

    /// The reason of a handshake failure; `None` for `BadPem`.
    #[cfg(test)]
    pub(crate) fn reason(&self) -> Option<Reason> {
        match self {
            Self::Handshake { reason, .. } => Some(*reason),
            Self::BadPem(_) => None,
        }
    }
}

/// The `Tls.Err` record for a handshake with `host` that failed.
pub(crate) fn tls_err_to_roc(
    host: &str,
    reason: Reason,
    detail: &str,
    roc_host: &RocHost,
) -> RocTlsErr {
    RocTlsErr {
        detail: RocStr::from_str(detail, roc_host),
        host: RocStr::from_str(host, roc_host),
        reason: reason.to_roc(),
    }
}

/// Why `Tcp.connect_tls!` failed: the connection itself, or TLS.
#[derive(Debug)]
pub(crate) enum ConnectError {
    Io(io::Error),
    Tls(TlsFailure),
}

impl From<io::Error> for ConnectError {
    fn from(error: io::Error) -> Self {
        Self::Io(error)
    }
}

/// The configurations that do not depend on the app's bytes. Making one with the bundled roots or
/// none cannot fail.
fn fixed_config(trust: Trust) -> Arc<ClientConfig> {
    let config = build_config(&trust, Arc::new(DefaultTimeProvider));
    Arc::new(config.expect("the roots are part of the host"))
}
static BUNDLED: LazyLock<Arc<ClientConfig>> = LazyLock::new(|| fixed_config(Trust::Bundled));
static ACCEPT_ANY: LazyLock<Arc<ClientConfig>> =
    LazyLock::new(|| fixed_config(Trust::DangerAcceptInvalidCerts));
static SYSTEM: LazyLock<Result<Arc<ClientConfig>, TlsFailure>> =
    LazyLock::new(|| build_config(&Trust::System, Arc::new(DefaultTimeProvider)).map(Arc::new));
/// `AddPem` configurations by their exact bytes, most recently used last.
static WITH_PEM: Mutex<Vec<(Vec<u8>, Arc<ClientConfig>)>> = Mutex::new(Vec::new());
const CACHED_PEM_CONFIGS: usize = 8;

/// The configuration for `trust`. Built once per distinct trust and shared, so connections with
/// the same trust share a session cache and can resume. The roots are looked at here, before any
/// network I/O.
pub(crate) fn client_config(trust: &Trust) -> Result<Arc<ClientConfig>, TlsFailure> {
    let pem = match trust {
        Trust::System => return SYSTEM.clone(),
        Trust::Bundled => return Ok(bundled_config()),
        Trust::DangerAcceptInvalidCerts => return Ok(ACCEPT_ANY.clone()),
        Trust::AddPem(pem) => pem,
    };
    let mut cached = WITH_PEM.lock().unwrap_or_else(PoisonError::into_inner);
    if let Some(index) = cached.iter().position(|(bytes, _)| bytes == pem) {
        let hit = cached.remove(index);
        let config = hit.1.clone();
        cached.push(hit);
        return Ok(config);
    }
    let config = Arc::new(build_config(trust, Arc::new(DefaultTimeProvider))?);
    if cached.len() == CACHED_PEM_CONFIGS {
        cached.remove(0);
    }
    cached.push((pem.clone(), config.clone()));
    Ok(config)
}

/// `client_config(&Trust::Bundled)`, which cannot fail.
pub(crate) fn bundled_config() -> Arc<ClientConfig> {
    BUNDLED.clone()
}

/// The configuration for `trust` with an explicit clock. Production passes `DefaultTimeProvider`;
/// tests move the clock to reach an expired certificate.
fn build_config(trust: &Trust, time: Arc<dyn TimeProvider>) -> Result<ClientConfig, TlsFailure> {
    let provider = Arc::new(ring::default_provider());
    let builder = ClientConfig::builder_with_details(provider.clone(), time)
        .with_safe_default_protocol_versions()
        .map_err(|error| TlsFailure::other(error.to_string()))?;
    let builder = match trust {
        Trust::System => builder.with_root_certificates(system_roots()?),
        Trust::Bundled => builder.with_root_certificates(bundled_roots()),
        Trust::AddPem(pem) => {
            let added = check_pem(pem);
            if let Some((number, why)) = added.refused.first() {
                let message = format!("certificate {number} cannot be used: {why}");
                return Err(TlsFailure::BadPem(message));
            }
            if added.roots.is_empty() {
                let message = "no CERTIFICATE section found".to_string();
                return Err(TlsFailure::BadPem(message));
            }
            let mut roots = RootCertStore::clone(&*system_roots()?);
            roots.extend(added.roots.roots);
            builder.with_root_certificates(roots)
        }
        Trust::DangerAcceptInvalidCerts => builder
            .dangerous()
            .with_custom_certificate_verifier(Arc::new(AcceptAnyCertificate(provider))),
    };
    Ok(builder.with_no_client_auth())
}

// ---- Roots --------------------------------------------------------------------

fn bundled_roots() -> RootCertStore {
    webpki_roots::TLS_SERVER_ROOTS.iter().cloned().collect()
}

/// The roots of `Trust::System`, read once: at the first connection that needs them.
fn system_roots() -> Result<Arc<RootCertStore>, TlsFailure> {
    static ROOTS: LazyLock<Result<Arc<RootCertStore>, TlsFailure>> = LazyLock::new(|| {
        // As in a shell, an empty value is none.
        let set = |name| std::env::var_os(name).filter(|value| !value.is_empty());
        let roots = match chosen_roots(set("SSL_CERT_FILE"), set("SSL_CERT_DIR"))? {
            Some(chosen) => chosen,
            None => store_roots()?,
        };
        Ok(Arc::new(roots))
    });
    ROOTS.clone()
}

/// The roots of the operating system's store.
#[cfg(not(windows))]
fn store_roots() -> Result<RootCertStore, TlsFailure> {
    // The keychains would need Apple's frameworks, which Roc does not link. This file is part of
    // macOS and has the same roots, but none that somebody has added to a keychain.
    #[cfg(target_os = "macos")]
    let (file, directories) = (Some("/etc/ssl/cert.pem".into()), Vec::new());
    // Not `load_native_certs`, which looks at the variables again, and takes an empty one for a
    // path.
    #[cfg(not(target_os = "macos"))]
    let (file, directories) = {
        let found = openssl_probe::probe();
        (found.cert_file, found.cert_dir)
    };
    Ok(or_bundled(certificates_in(file, directories)))
}

/// The certificates of a store that consists of files. What cannot be read counts as not there:
/// nobody chose it for this program.
#[cfg(any(not(windows), test))]
fn certificates_in(
    file: Option<std::path::PathBuf>,
    directories: Vec<std::path::PathBuf>,
) -> Vec<CertificateDer<'static>> {
    use rustls_native_certs::load_certs_from_paths;
    let mut certificates = load_certs_from_paths(file.as_deref(), None).certs;
    for directory in directories {
        certificates.extend(load_certs_from_paths(None, Some(&directory)).certs);
    }
    // The directory often has the certificates of the file again.
    certificates.sort_unstable_by(|a, b| a.as_ref().cmp(b.as_ref()));
    certificates.dedup();
    certificates
}

/// The certificates that can be used, or the bundled roots if there is none, as in a container
/// without a store. They are never added to a store that has some: a root that is missing there may
/// have been removed on purpose.
#[cfg(any(not(windows), test))]
fn or_bundled(certificates: Vec<CertificateDer<'static>>) -> RootCertStore {
    let mut roots = RootCertStore::empty();
    roots.add_parsable_certificates(certificates);
    if roots.is_empty() {
        return bundled_roots();
    }
    roots
}

/// The roots of the Windows store, and the bundled ones: Windows adds most public roots to its store
/// only when its own TLS first meets them, so on a new computer the store alone is not enough.
///
/// rustls-native-certs reads this store too, but panics at a certificate whose uses are malformed.
#[cfg(windows)]
fn store_roots() -> Result<RootCertStore, TlsFailure> {
    use schannel::cert_context::ValidUses;
    use schannel::cert_store::CertStoreBuilder;
    const SERVER_AUTH: &str = "1.3.6.1.5.5.7.3.1";

    // Otherwise Windows opens a store for writing too, which it refuses for that
    // of the machine unless the program runs as an administrator.
    let mut stores = CertStoreBuilder::new();
    stores.read_only();

    let mut distrusted = Vec::new();
    // Microsoft does not say whether the user's store includes the machine's, as it does for the
    // roots.
    for store in [
        stores.open_current_user("Disallowed"),
        stores.open_local_machine("Disallowed"),
    ] {
        // Without this list a root that somebody has distrusted would be used, so nothing is.
        let store = store.map_err(|error| {
            TlsFailure::other(format!(
                "the certificates that Windows distrusts cannot be read: {error}"
            ))
        })?;
        distrusted.extend(store.certs().map(|found| owned(&found)));
    }

    let mut usable = Vec::new();
    // The user's store includes the machine's. One that cannot be opened counts as empty.
    if let Ok(store) = stores.open_current_user("ROOT") {
        for found in store.certs() {
            match found.valid_uses() {
                Ok(ValidUses::Oids(uses)) if !uses.iter().any(|one| one == SERVER_AUTH) => {
                    // Not for servers: somebody may have switched that off, so the bundled copy
                    // must not bring it back.
                    distrusted.push(owned(&found));
                }
                Ok(_) if found.is_time_valid().unwrap_or(false) => usable.push(owned(&found)),
                // Expired, or its uses are malformed.
                _ => {}
            }
        }
    }
    Ok(with_bundled(usable, distrusted))
}

#[cfg(windows)]
fn owned(found: &schannel::cert_context::CertContext) -> CertificateDer<'static> {
    CertificateDer::from(found.to_der().to_vec())
}

/// The roots of a store and the bundled ones, without those that are distrusted.
///
/// The subject and the public key tell whether two roots are the same, as the bundled ones are not
/// whole certificates, and one root can have several.
#[cfg(any(windows, test))]
fn with_bundled(
    store: Vec<CertificateDer<'static>>,
    distrusted: Vec<CertificateDer<'static>>,
) -> RootCertStore {
    use rustls::pki_types::TrustAnchor;
    let parse = |certificates| {
        let mut parsed = RootCertStore::empty();
        parsed.add_parsable_certificates(certificates);
        parsed.roots
    };
    let is_in = |roots: &[TrustAnchor], root: &TrustAnchor| {
        roots.iter().any(|one| {
            one.subject == root.subject
                && one.subject_public_key_info == root.subject_public_key_info
        })
    };
    let distrusted = parse(distrusted);
    let mut roots = parse(store);
    // The store's own copy may be limited to some names, which the bundled one would undo.
    let mut bundled = bundled_roots().roots;
    bundled.retain(|root| !is_in(&roots, root));
    roots.extend(bundled);
    roots.retain(|root| !is_in(&distrusted, root));
    RootCertStore { roots }
}

/// The roots that the user chose with `SSL_CERT_FILE` and `SSL_CERT_DIR`, or `None` if neither is
/// set. Somebody chose them, so one that gives no certificate is an error.
fn chosen_roots(
    file: Option<OsString>,
    directories: Option<OsString>,
) -> Result<Option<RootCertStore>, TlsFailure> {
    use rustls_native_certs::load_certs_from_paths;
    if file.is_none() && directories.is_none() {
        return Ok(None);
    }
    let mut roots = RootCertStore::empty();
    let mut add = |name: &str, found: Vec<rustls_native_certs::CertificateResult>| {
        let (mut usable, mut errors) = (0, Vec::new());
        for found in found {
            usable += roots.add_parsable_certificates(found.certs).0;
            errors.extend(found.errors);
        }
        match errors.first() {
            _ if usable > 0 => Ok(()),
            Some(error) => Err(TlsFailure::BadPem(format!("{name}: {error}"))),
            None => {
                let message = format!("{name}: no usable certificate found");
                Err(TlsFailure::BadPem(message))
            }
        }
    };
    if let Some(file) = file {
        let found = load_certs_from_paths(Some(Path::new(&file)), None);
        add("SSL_CERT_FILE", vec![found])?;
    }
    if let Some(directories) = directories {
        // Like a `PATH`. As in OpenSSL, some of them may be missing.
        let found = std::env::split_paths(&directories)
            .filter(|directory| !directory.as_os_str().is_empty())
            .map(|directory| load_certs_from_paths(None, Some(&directory)));
        add("SSL_CERT_DIR", found.collect())?;
    }
    Ok(Some(roots))
}

/// The `CERTIFICATE` sections of PEM bytes, for `AddPem` and `Pem.check!`.
struct PemCheck {
    /// The text of the sections that can be used, each ending with a newline.
    usable: Vec<u8>,
    /// The same as trust roots.
    roots: RootCertStore,
    /// The number of each other section, from 1, and why it cannot be used.
    refused: Vec<(u64, String)>,
}

fn check_pem(bytes: &[u8]) -> PemCheck {
    let mut check = PemCheck {
        usable: Vec::new(),
        roots: RootCertStore::empty(),
        refused: Vec::new(),
    };
    for (section, number) in certificate_sections(bytes).into_iter().zip(1..) {
        let root = CertificateDer::from_pem_slice(section).map_err(|error| match error {
            pem::Error::MissingSectionEnd { .. } => "its END line is missing".to_string(),
            pem::Error::IllegalSectionStart { .. } => "its BEGIN line is malformed".to_string(),
            pem::Error::Base64Decode(_) => "it is not valid Base64".to_string(),
            other => other.to_string(),
        });
        let added = root.and_then(|root| {
            check.roots.add(root).map_err(|error| match error {
                rustls::Error::InvalidCertificate(CertificateError::Other(why)) => {
                    format!("it is not a valid X.509 certificate: {why}")
                }
                _ => "it is not a valid X.509 certificate".to_string(),
            })
        });
        match added {
            Ok(()) => {
                check.usable.extend_from_slice(section.trim_ascii_end());
                check.usable.push(b'\n');
            }
            Err(why) => check.refused.push((number, why)),
        }
    }
    check
}

/// Each `CERTIFICATE` section, from its BEGIN line to its END line, or to where the next section or
/// the end of the bytes shows that the END line is missing. The PEM reader of rustls cannot go on
/// after a section that is wrong.
fn certificate_sections(bytes: &[u8]) -> Vec<&[u8]> {
    // Some editors and PowerShell put a byte order mark before the first line.
    let bytes = bytes.strip_prefix(b"\xEF\xBB\xBF").unwrap_or(bytes);
    let mut sections = Vec::new();
    let mut start = None;
    let mut position = 0;
    for line in bytes.split_inclusive(|byte| matches!(byte, b'\n' | b'\r')) {
        let end = position + line.len();
        if let Some(label) = line.strip_prefix(b"-----BEGIN ") {
            if let Some(start) = start.take() {
                sections.push(&bytes[start..position]);
            }
            let dashes = |byte: &u8| *byte == b'-' || byte.is_ascii_whitespace();
            let length = label.iter().rposition(|byte| !dashes(byte));
            if length.is_some_and(|last| &label[..=last] == b"CERTIFICATE") {
                start = Some(position);
            }
        } else if line.starts_with(b"-----END CERTIFICATE-----") {
            if let Some(start) = start.take() {
                sections.push(&bytes[start..end]);
            }
        }
        position = end;
    }
    sections.extend(start.map(|start| &bytes[start..]));
    sections
}

#[no_mangle]
pub extern "C" fn hosted_pem_check(bytes: RocListWith<u8, false>) -> HostPemCheck {
    let roc_host = crate::roc_host();
    let check = check_pem(bytes.as_slice());
    unsafe { bytes.decref(roc_host) };
    pem_check_to_roc(&check, roc_host)
}

fn pem_check_to_roc(check: &PemCheck, roc_host: &RocHost) -> HostPemCheck {
    let refused =
        unsafe { RocList::<HostPemCheckRefused>::allocate(check.refused.len(), roc_host) };
    for (index, (number, why)) in check.refused.iter().enumerate() {
        let entry = HostPemCheckRefused {
            number: *number,
            why: RocStr::from_str(why, roc_host),
        };
        unsafe { refused.elements.add(index).write(entry) };
    }
    HostPemCheck {
        refused,
        usable: crate::roc_u8_list_from_slice(&check.usable, roc_host),
    }
}

// ---- Sessions -----------------------------------------------------------------

/// The name `host` is verified against: a DNS name (also sent as SNI) or an IP address.
pub(crate) fn server_name(host: &str) -> Result<ServerName<'static>, TlsFailure> {
    ServerName::try_from(host)
        .map(|name| name.to_owned())
        .map_err(|_| {
            TlsFailure::other(format!(
                "{host:?} is not a valid name for TLS server verification"
            ))
        })
}

/// `error` and its causes, looking inside `io::Error` payloads too: `io::Error::source()` skips its
/// own payload, which is where hyper-rustls puts the error of a handshake.
pub(crate) fn causes<'a>(
    error: &'a (dyn std::error::Error + 'static),
) -> impl Iterator<Item = &'a (dyn std::error::Error + 'static)> {
    std::iter::successors(Some(error), |error| {
        let payload = error
            .downcast_ref::<io::Error>()
            .and_then(io::Error::get_ref)
            .map(|inner| inner as &(dyn std::error::Error + 'static));
        payload.or_else(|| error.source())
    })
}

/// The rustls error somewhere among the causes of `error`.
pub(crate) fn rustls_error_in<'a>(
    error: &'a (dyn std::error::Error + 'static),
) -> Option<&'a rustls::Error> {
    causes(error).find_map(|cause| cause.downcast_ref())
}

/// The one session of a connection, which its reads and writes share. It is taken for steps that
/// do not wait: `read`, `flush` and the like never do.
///
/// A `Turn`, because a plain mutex is not fair: during a long write to a fast peer the reader got
/// it hardly ever.
pub(crate) struct Session(Turn<ClientConnection>);

impl Session {
    pub(crate) fn new(conn: ClientConnection) -> Self {
        Self(Turn::new(conn))
    }

    /// Not for use inside a future that `park::block_on` polls, whose wakes it could take.
    pub(crate) fn lock(&self) -> Taken<'_, ClientConnection> {
        self.0.take_always()
    }
}

/// Send what the session owes, as far as the socket takes it now.
pub(crate) fn flush(conn: &mut ClientConnection, socket: &socket2::Socket) -> io::Result<()> {
    while conn.wants_write() {
        match conn.write_tls(&mut &*socket) {
            Ok(_) => {}
            Err(error) if error.kind() == io::ErrorKind::Interrupted => {}
            Err(error) => return Err(error),
        }
    }
    Ok(())
}

/// Complete the handshake within `deadline`, then flush the client's last flight.
pub(crate) fn handshake(
    conn: &mut ClientConnection,
    socket: &socket2::Socket,
    deadline: Deadline,
) -> Result<(), ConnectError> {
    while conn.is_handshaking() || conn.wants_write() {
        deadline.remaining()?;
        if conn.wants_write() {
            match conn.write_tls(&mut &*socket) {
                Ok(_) => {}
                Err(error) if error.kind() == io::ErrorKind::WouldBlock => {
                    wait_ready(socket, true, deadline)?
                }
                Err(error) if error.kind() == io::ErrorKind::Interrupted => {}
                Err(error) => return Err(error.into()),
            }
            continue;
        }
        match conn.read_tls(&mut &*socket) {
            Ok(0) => {
                return Err(ConnectError::Tls(TlsFailure::other(
                    "the server closed the connection during the TLS handshake",
                )))
            }
            Ok(_) => {
                if let Err(error) = conn.process_new_packets() {
                    // Let the server see our alert, if the socket takes it now.
                    let _ = conn.write_tls(&mut &*socket);
                    return Err(ConnectError::Tls(TlsFailure::from_rustls(&error)));
                }
            }
            Err(error) if error.kind() == io::ErrorKind::WouldBlock => {
                wait_ready(socket, false, deadline)?
            }
            Err(error) if error.kind() == io::ErrorKind::Interrupted => {}
            Err(error) => return Err(error.into()),
        }
    }
    Ok(())
}

/// One attempt to read plaintext into `dst` that never waits. `WouldBlock` asks the caller to
/// wait for the socket; `Ok(0)` is the peer's `close_notify`. The caller checks the deadline
/// before each attempt.
pub(crate) fn read(
    conn: &mut ClientConnection,
    socket: &socket2::Socket,
    dst: &mut [u8],
) -> io::Result<usize> {
    loop {
        // Plaintext already decrypted comes first: waiting on the socket while it is here could
        // block with data available.
        match conn.reader().read(dst) {
            Ok(count) => return Ok(count),
            Err(error) if error.kind() == io::ErrorKind::WouldBlock => {}
            // Not `UnexpectedEof`, which a fixed-size read reports as the end of input.
            Err(error) if error.kind() == io::ErrorKind::UnexpectedEof => {
                return Err(io::Error::other(
                    "the peer closed the TLS connection without close_notify; data may be missing",
                ))
            }
            Err(error) => return Err(error),
        }
        // Send what the session owes (alerts, key update replies) if the socket takes it now. A
        // failure here is not fatal: records already received still need processing, and
        // `read_tls` reports the socket's state.
        let _ = flush(conn, socket);
        // Records are processed whatever the socket read gives, so a failed session reports its
        // error again on every later read. `Ok(0)` is the end of TCP, which the reader reports.
        let received = conn.read_tls(&mut &*socket);
        conn.process_new_packets().map_err(|error| {
            let _ = flush(conn, socket);
            io::Error::other(format!("TLS: {error}"))
        })?;
        received?;
    }
}

/// Whether `read` would return without anything more from the socket: the session holds
/// plaintext, has received `close_notify`, or has failed.
pub(crate) fn has_result(conn: &mut ClientConnection) -> bool {
    // With no new records this only reports the session's state.
    match conn.process_new_packets() {
        Ok(state) => state.plaintext_bytes_to_read() > 0 || state.peer_has_closed(),
        Err(_) => true,
    }
}

/// Write all of `bytes` within `deadline`. On failure any prefix may have been sent, and part of
/// it may still be in the session, which the next read or write sends.
pub(crate) fn write_all(
    session: &Session,
    socket: &socket2::Socket,
    bytes: &[u8],
    deadline: Deadline,
) -> io::Result<()> {
    let mut accepted = 0;
    loop {
        deadline.remaining()?;
        {
            let mut conn = session.lock();
            if accepted < bytes.len() {
                // Zero when the session's send buffer is full.
                accepted += conn.writer().write(&bytes[accepted..])?;
            }
            match flush(&mut conn, socket) {
                Ok(()) if accepted == bytes.len() => return Ok(()),
                Ok(()) => continue,
                Err(error) if error.kind() == io::ErrorKind::WouldBlock => {}
                Err(error) => return Err(error),
            }
        }
        // Only a slice: a read can send the rest meanwhile, and then this need not wait until
        // the socket has room for more.
        wait_slice(socket, Interest::Writable, deadline)?;
    }
}

/// Queue `close_notify` and write what the socket takes now, without waiting.
pub(crate) fn close(conn: &mut ClientConnection, socket: &socket2::Socket) {
    conn.send_close_notify();
    let _ = flush(conn, socket);
}

/// `DangerAcceptInvalidCerts`: accept any certificate, but still require the handshake to be
/// signed by its key, so the session is encrypted to whoever holds it.
#[derive(Debug)]
struct AcceptAnyCertificate(Arc<CryptoProvider>);

impl ServerCertVerifier for AcceptAnyCertificate {
    fn verify_server_cert(
        &self,
        _end_entity: &CertificateDer<'_>,
        _intermediates: &[CertificateDer<'_>],
        _server_name: &ServerName<'_>,
        _ocsp_response: &[u8],
        _now: UnixTime,
    ) -> Result<ServerCertVerified, rustls::Error> {
        Ok(ServerCertVerified::assertion())
    }

    fn verify_tls12_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        rustls::crypto::verify_tls12_signature(
            message,
            cert,
            dss,
            &self.0.signature_verification_algorithms,
        )
    }

    fn verify_tls13_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        rustls::crypto::verify_tls13_signature(
            message,
            cert,
            dss,
            &self.0.signature_verification_algorithms,
        )
    }

    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        self.0.signature_verification_algorithms.supported_schemes()
    }
}

/// Local TLS servers for the tests of this module, `tcp` and `http`.
#[cfg(test)]
pub(crate) mod testing {
    use super::*;
    use rustls::pki_types::PrivateKeyDer;
    use rustls::server::{ClientHello, ResolvesServerCert};
    use rustls::sign::CertifiedKey;
    use rustls::{ServerConfig, ServerConnection, StreamOwned};
    use std::net::{TcpListener, TcpStream};
    use std::thread::{self, JoinHandle};
    use std::time::Duration;

    pub(crate) const LOCALHOST_PEM: &[u8] = include_bytes!("../tests/tls/localhost-cert.pem");
    pub(crate) type ServerStream = StreamOwned<ServerConnection, TcpStream>;

    fn certificate() -> CertificateDer<'static> {
        CertificateDer::from(include_bytes!("../tests/tls/localhost-cert.der").to_vec())
    }

    fn key(der: &[u8]) -> PrivateKeyDer<'static> {
        PrivateKeyDer::try_from(der.to_vec()).unwrap()
    }

    fn server_builder() -> rustls::ConfigBuilder<ServerConfig, rustls::server::WantsServerCert> {
        ServerConfig::builder_with_provider(Arc::new(ring::default_provider()))
            .with_safe_default_protocol_versions()
            .unwrap()
            .with_no_client_auth()
    }

    /// The localhost certificate and its key.
    pub(crate) fn server_config() -> Arc<ServerConfig> {
        let key = key(include_bytes!("../tests/tls/localhost-key.der"));
        Arc::new(
            server_builder()
                .with_single_cert(vec![certificate()], key)
                .unwrap(),
        )
    }

    /// Presents the localhost certificate but signs with a key that does not match it.
    /// `with_single_cert` would refuse the pair, so the resolver hands it over unchecked.
    #[derive(Debug)]
    struct MismatchedKey(Arc<CertifiedKey>);
    impl ResolvesServerCert for MismatchedKey {
        fn resolve(&self, _: ClientHello<'_>) -> Option<Arc<CertifiedKey>> {
            Some(self.0.clone())
        }
    }

    pub(crate) fn mismatched_key_server_config() -> Arc<ServerConfig> {
        let signing_key = ring::default_provider()
            .key_provider
            .load_private_key(key(include_bytes!("../tests/tls/unrelated-key.der")))
            .unwrap();
        let certified = CertifiedKey::new(vec![certificate()], signing_key);
        Arc::new(server_builder().with_cert_resolver(Arc::new(MismatchedKey(Arc::new(certified)))))
    }

    /// A client configuration for `trust` whose clock reads `unix_seconds`.
    pub(crate) fn config_at(trust: &Trust, unix_seconds: u64) -> Arc<ClientConfig> {
        #[derive(Debug)]
        struct FixedTime(UnixTime);
        impl TimeProvider for FixedTime {
            fn current_time(&self) -> Option<UnixTime> {
                Some(self.0)
            }
        }
        let time = UnixTime::since_unix_epoch(Duration::from_secs(unix_seconds));
        Arc::new(build_config(trust, Arc::new(FixedTime(time))).unwrap())
    }

    /// Accept one client on a fresh port bound to `localhost`, the way the client resolves it
    /// (see `connect_timeout_includes_localhost_resolution` in tcp.rs), and hand the server
    /// session to `serve` on a thread. The socket blocks, with 5 s timeouts.
    pub(crate) fn serve_one(
        config: Arc<ServerConfig>,
        serve: impl FnOnce(ServerStream) + Send + 'static,
    ) -> (u16, JoinHandle<()>) {
        let listener = TcpListener::bind(("localhost", 0)).unwrap();
        let port = listener.local_addr().unwrap().port();
        let server = thread::spawn(move || {
            let (socket, _) = listener.accept().unwrap();
            socket
                .set_read_timeout(Some(Duration::from_secs(5)))
                .unwrap();
            socket
                .set_write_timeout(Some(Duration::from_secs(5)))
                .unwrap();
            serve(StreamOwned::new(
                ServerConnection::new(config).unwrap(),
                socket,
            ));
        });
        (port, server)
    }

    /// Drive the server's side of the handshake to its end.
    pub(crate) fn finish_handshake(stream: &mut ServerStream) -> Result<(), io::Error> {
        while stream.conn.is_handshaking() {
            stream.conn.complete_io(&mut stream.sock)?;
        }
        Ok(())
    }

    /// Like `pair()` in tcp.rs: a connected client `Connection` over TLS and the server's end,
    /// the handshake done.
    pub(crate) fn tls_pair() -> (crate::tcp::Connection, ServerStream) {
        let (sender, receiver) = std::sync::mpsc::channel();
        let (port, server) = serve_one(server_config(), move |mut stream| {
            finish_handshake(&mut stream).unwrap();
            sender.send(stream).unwrap();
        });
        let stream = TcpStream::connect(("localhost", port)).unwrap();
        let config = client_config(&Trust::AddPem(LOCALHOST_PEM.to_vec())).unwrap();
        let name = server_name("localhost").unwrap();
        let deadline = Deadline::after_nanos(10_000_000_000).unwrap();
        let connection = crate::tcp::Connection::new_tls(stream, config, name, deadline).unwrap();
        let peer = receiver.recv().unwrap();
        server.join().unwrap();
        (connection, peer)
    }
}

#[cfg(test)]
mod tests {
    use super::testing::LOCALHOST_PEM;
    use super::*;

    #[test]
    fn a_byte_order_mark_does_not_hide_the_first_certificate() {
        let pem = [b"\xEF\xBB\xBF".as_slice(), LOCALHOST_PEM].concat();
        let check = check_pem(&pem);
        assert_eq!((check.roots.len(), check.refused.len()), (1, 0));
    }

    #[test]
    fn pem_roots_are_parsed_before_any_connection() {
        let bad_pem = |pem: &[u8]| match client_config(&Trust::AddPem(pem.to_vec())) {
            Err(TlsFailure::BadPem(message)) => message,
            other => panic!("expected BadPem, got {:?}", other.map(|_| ())),
        };
        assert_eq!(bad_pem(b"junk"), "no CERTIFICATE section found");
        assert!(
            bad_pem(b"-----BEGIN CERTIFICATE-----\n!!!\n-----END CERTIFICATE-----\n")
                .ends_with("it is not valid Base64")
        );
        // A key alone is not a root, and a certificate that does not parse is not an anchor.
        assert_eq!(
            bad_pem(include_bytes!("../tests/tls/localhost-key.pem")),
            "no CERTIFICATE section found"
        );
        assert!(
            bad_pem(b"-----BEGIN CERTIFICATE-----\nAAAA\n-----END CERTIFICATE-----\n")
                .starts_with("certificate 1 cannot be used: it is not a valid X.509 certificate")
        );
        assert!(client_config(&Trust::AddPem(LOCALHOST_PEM.to_vec())).is_ok());
    }

    #[test]
    fn a_pem_file_is_sorted_into_what_add_pem_takes_and_the_rest() {
        let good = LOCALHOST_PEM.trim_ascii_end();
        let key = include_bytes!("../tests/tls/localhost-key.pem");
        let body = |body: &str| {
            format!("-----BEGIN CERTIFICATE-----\n{body}\n-----END CERTIFICATE-----\n").into_bytes()
        };
        let unfinished = &good[..good.len() - 40];
        let four_dashes = String::from_utf8(good.to_vec()).unwrap();
        let four_dashes = four_dashes.replace("CERTIFICATE-----\nMII", "CERTIFICATE----\nMII");
        assert_ne!(four_dashes.as_bytes(), good);
        let mut other_kind = b"-----BEGIN CERTIFICATE REQUEST-----\n!!!\n".to_vec();
        other_kind.extend(b"-----END CERTIFICATE REQUEST-----\n");
        let file = [
            b"# A comment, and a key that nobody needs\n",
            &key[..],
            b"\n",
            good,
            b"\n",
            &body("!!!"),
            &body(""),
            &body("AAAA"),
            unfinished,
            b"\n",
            &other_kind,
            four_dashes.as_bytes(),
            b"\r\n",
            // Without a newline at the end.
            good,
        ]
        .concat();
        let check = check_pem(&file);
        assert_eq!(check.usable, [good, b"\n", good, b"\n"].concat());
        assert_eq!(check.roots.len(), 2);
        let invalid = "it is not a valid X.509 certificate";
        let refused: Vec<_> = check.refused.iter().map(|(n, why)| (*n, &**why)).collect();
        assert_eq!(refused.len(), 5);
        assert_eq!(refused[0], (2, "it is not valid Base64"));
        assert!(refused[1].0 == 3 && refused[1].1.starts_with(invalid));
        assert!(refused[2].0 == 4 && refused[2].1.starts_with(invalid));
        assert_eq!(refused[3], (5, "its END line is missing"));
        assert_eq!(refused[4], (6, "its BEGIN line is malformed"));

        // `AddPem` takes the one and refuses the other.
        assert!(client_config(&Trust::AddPem(check.usable)).is_ok());
        assert!(client_config(&Trust::AddPem(file)).is_err());
        // An END line that is missing at the very end, and nothing at all.
        assert_eq!(check_pem(unfinished).refused.len(), 1);
        let nothing = check_pem(b"");
        assert!(nothing.usable.is_empty() && nothing.refused.is_empty());
        // Line ends of Windows, and of old Macs.
        for newline in ["\r\n", "\r"] {
            let text = String::from_utf8(LOCALHOST_PEM.to_vec()).unwrap();
            let check = check_pem(text.replace('\n', newline).as_bytes());
            assert_eq!((check.roots.len(), check.refused.len()), (1, 0));
            assert_eq!(check_pem(&check.usable).roots.len(), 1);
        }
    }

    #[test]
    fn a_check_crosses_to_roc() {
        let host = &crate::resources::make_host();
        let pem = [LOCALHOST_PEM, b"-----BEGIN CERTIFICATE-----\n"].concat();
        let check = pem_check_to_roc(&check_pem(&pem), host);
        assert_eq!(check.usable.as_slice(), LOCALHOST_PEM);
        let [refused] = check.refused.as_slice() else {
            panic!("one is refused");
        };
        assert_eq!(refused.number, 2);
        assert_eq!(refused.why.as_str(), "its END line is missing");
        unsafe { check.decref(host) };
    }

    #[test]
    fn a_file_or_directory_that_the_user_chose_has_to_be_usable() {
        let directory = tempfile::tempdir().unwrap();
        let path = |name: &str| directory.path().join(name).into_os_string();
        let (good, junk) = (path("good.pem"), path("junk.pem"));
        std::fs::write(&good, LOCALHOST_PEM).unwrap();
        std::fs::write(&junk, "no certificate").unwrap();
        let (empty, full, missing) = (path("empty"), path("full"), path("missing"));
        std::fs::create_dir(&empty).unwrap();
        std::fs::create_dir(&full).unwrap();
        std::fs::copy(&good, Path::new(&full).join("a.pem")).unwrap();
        std::fs::copy(&junk, Path::new(&full).join("b.pem")).unwrap();

        let count = |file: Option<&OsString>, directories: Option<&OsString>| {
            chosen_roots(file.cloned(), directories.cloned()).map(|roots| roots.map(|r| r.len()))
        };
        assert_eq!(count(None, None), Ok(None));
        assert_eq!(count(Some(&good), None), Ok(Some(1)));
        assert_eq!(count(None, Some(&full)), Ok(Some(1)));
        assert_eq!(count(Some(&good), Some(&full)), Ok(Some(2)));
        let several = std::env::join_paths([&missing, &full]).unwrap();
        assert_eq!(count(None, Some(&several)), Ok(Some(1)));

        let named = |result, name: &str| match result {
            Err(TlsFailure::BadPem(message)) => assert!(message.starts_with(name), "{message}"),
            other => panic!("expected BadPem, got {other:?}"),
        };
        for unusable in [&junk, &missing] {
            named(count(Some(unusable), None), "SSL_CERT_FILE: ");
            named(count(Some(unusable), Some(&full)), "SSL_CERT_FILE: ");
        }
        for unusable in [&empty, &missing] {
            named(count(None, Some(unusable)), "SSL_CERT_DIR: ");
            named(count(Some(&good), Some(unusable)), "SSL_CERT_DIR: ");
        }
    }

    /// A certificate for a root of which only the anchor is known. Nothing checks its signature.
    fn certificate_for(root: &rustls::pki_types::TrustAnchor) -> CertificateDer<'static> {
        fn value(tag: u8, parts: &[&[u8]]) -> Vec<u8> {
            let content = parts.concat();
            let length = u16::try_from(content.len()).unwrap().to_be_bytes();
            let length = match length {
                [0, short @ 0..=0x7f] => vec![short],
                [0, long] => vec![0x81, long],
                [high, low] => vec![0x82, high, low],
            };
            [&[tag], &length[..], &content].concat()
        }
        let algorithm = value(0x30, &[]);
        let to_be_signed = value(
            0x30,
            &[
                // The serial number, then the issuer and the validity, which are skipped.
                &[2, 1, 1],
                &algorithm,
                &value(0x30, &[]),
                &value(0x30, &[]),
                &value(0x30, &[&root.subject]),
                &value(0x30, &[&root.subject_public_key_info]),
            ],
        );
        let signature = value(3, &[&[0]]);
        CertificateDer::from(value(0x30, &[&to_be_signed, &algorithm, &signature]))
    }

    fn names(roots: &RootCertStore) -> Vec<Vec<u8>> {
        let mut names: Vec<_> = roots.roots.iter().map(|r| r.subject.to_vec()).collect();
        names.sort_unstable();
        names
    }

    #[test]
    fn distrusted_roots_are_neither_taken_from_the_store_nor_bundled() {
        let bundled = bundled_roots();
        let private = CertificateDer::from_pem_slice(LOCALHOST_PEM).unwrap();
        let [first, second, third] = [0, 1, 2].map(|index| certificate_for(&bundled.roots[index]));
        let broken = CertificateDer::from(vec![1, 2, 3]);

        // A root in both is there once, and one that does not parse changes nothing.
        let store = vec![private.clone(), first.clone(), broken.clone()];
        let roots = with_bundled(store.clone(), vec![broken]);
        assert_eq!(roots.len(), bundled.len() + 1);
        assert_eq!(names(&with_bundled(vec![], vec![])), names(&bundled));

        // One that is in both, one that is only bundled, and one that is only in the store.
        let roots = with_bundled(store.clone(), vec![first.clone(), second]);
        let mut expected = bundled.clone();
        expected.roots.drain(..2);
        expected.add(private.clone()).unwrap();
        assert_eq!(names(&roots), names(&expected));
        assert_eq!(names(&with_bundled(store, vec![private, first])), {
            let mut expected = bundled.clone();
            expected.roots.remove(0);
            names(&expected)
        });

        // The same name with another key is another root.
        let mut renewed = bundled.roots[2].clone();
        renewed.subject_public_key_info = bundled.roots[3].subject_public_key_info.clone();
        let roots = with_bundled(vec![], vec![certificate_for(&renewed)]);
        assert_eq!(roots.len(), bundled.len());
        assert_eq!(with_bundled(vec![], vec![third]).len(), bundled.len() - 1);
    }

    #[test]
    fn a_private_root_in_the_file_of_a_system_joins_the_public_ones() {
        let base64 = |bytes: &[u8]| -> String {
            const DIGITS: &[u8] =
                b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
            let group = |three: &[u8]| {
                let bits = (0..3).fold(0, |bits, i| {
                    bits << 8 | usize::from(*three.get(i).unwrap_or(&0))
                });
                let digit = |i: usize| match i <= three.len() {
                    true => DIGITS[bits >> (18 - 6 * i) & 63] as char,
                    false => '=',
                };
                (0..4).map(digit).collect::<String>()
            };
            let groups: Vec<_> = bytes.chunks(3).map(group).collect();
            groups.chunks(16).map(|line| line.concat() + "\n").collect()
        };
        let public = &bundled_roots().roots[..3];
        let mut file = String::from("# Made by the system\n");
        for root in public {
            let body = base64(&certificate_for(root));
            file += &format!(
                "\n# A comment\n-----BEGIN CERTIFICATE-----\n{body}-----END CERTIFICATE-----\n"
            );
        }
        file += std::str::from_utf8(LOCALHOST_PEM).unwrap();

        let directory = tempfile::tempdir().unwrap();
        let (bundle, links) = (
            directory.path().join("ca-certificates.crt"),
            directory.path().join("certs"),
        );
        std::fs::write(&bundle, file).unwrap();
        std::fs::create_dir(&links).unwrap();
        std::fs::write(links.join("1234abcd.0"), LOCALHOST_PEM).unwrap();

        let private = CertificateDer::from_pem_slice(LOCALHOST_PEM).unwrap();
        let mut expected = RootCertStore {
            roots: public.to_vec(),
        };
        expected.add(private).unwrap();
        let found = certificates_in(Some(bundle.clone()), vec![links.clone()]);
        assert_eq!(names(&or_bundled(found)), names(&expected));
        // One of them is enough, and only without any the bundled roots are used.
        let missing = || directory.path().join("missing");
        let found = certificates_in(Some(missing()), vec![missing(), links.clone()]);
        assert_eq!(or_bundled(found).len(), 1);
        std::fs::write(links.join("1234abcd.0"), "no certificate").unwrap();
        let found = certificates_in(Some(missing()), vec![links]);
        assert_eq!(or_bundled(found).len(), bundled_roots().len());
    }

    #[test]
    fn the_store_of_this_computer_gives_roots() {
        let roots = store_roots().unwrap();
        assert!(!roots.is_empty());
        // Unless somebody has distrusted nearly all of them.
        #[cfg(windows)]
        assert!(roots.len() > bundled_roots().len() / 2);
    }

    #[test]
    fn a_store_replaces_the_bundled_roots_and_none_leaves_them() {
        let certificate = CertificateDer::from_pem_slice(LOCALHOST_PEM).unwrap();
        let broken = CertificateDer::from(vec![1, 2, 3]);
        assert_eq!(or_bundled(vec![broken.clone(), certificate]).len(), 1);
        for nothing in [vec![], vec![broken]] {
            assert_eq!(or_bundled(nothing).len(), bundled_roots().len());
        }
    }

    #[test]
    fn certificate_errors_are_named_and_keep_their_detail() {
        use rustls::Error::InvalidCertificate;
        let reason = |error: rustls::Error| TlsFailure::from_rustls(&error).reason();
        let now = UnixTime::now();
        assert_eq!(
            reason(InvalidCertificate(CertificateError::UnknownIssuer)),
            Some(Reason::UnknownIssuer)
        );
        assert_eq!(
            reason(InvalidCertificate(CertificateError::Expired)),
            Some(Reason::Expired)
        );
        assert_eq!(
            reason(InvalidCertificate(CertificateError::ExpiredContext {
                time: now,
                not_after: now,
            })),
            Some(Reason::Expired)
        );
        assert_eq!(
            reason(InvalidCertificate(CertificateError::NotValidForName)),
            Some(Reason::NameMismatch)
        );
        assert_eq!(
            reason(InvalidCertificate(
                CertificateError::NotValidForNameContext {
                    expected: server_name("localhost").unwrap(),
                    presented: vec!["DNS:example.com".to_string()],
                }
            )),
            Some(Reason::NameMismatch)
        );
        // A named reason still keeps rustls's description, which says more than the reason.
        let mismatch = InvalidCertificate(CertificateError::NotValidForNameContext {
            expected: server_name("localhost").unwrap(),
            presented: vec!["DNS:example.com".to_string()],
        });
        assert_eq!(
            TlsFailure::from_rustls(&mismatch),
            TlsFailure::Handshake {
                reason: Reason::NameMismatch,
                detail: mismatch.to_string(),
            }
        );
        assert!(mismatch.to_string().contains("example.com"));
        // Anything else is `Other`, with rustls's description.
        let other = InvalidCertificate(CertificateError::NotValidYet);
        assert_eq!(
            TlsFailure::from_rustls(&other),
            TlsFailure::other(other.to_string())
        );
        assert_eq!(
            server_name("not a host name"),
            Err(TlsFailure::other(
                "\"not a host name\" is not a valid name for TLS server verification"
            ))
        );
    }

    #[test]
    fn tls_errors_cross_with_host_reason_and_detail() {
        let host = crate::resources::make_host();
        let err = tls_err_to_roc("db.internal", Reason::Expired, "certificate expired", &host);
        assert_eq!(err.host.as_str(), "db.internal");
        assert_eq!(err.reason, TlsReason::Expired);
        assert_eq!(err.detail.as_str(), "certificate expired");
        unsafe {
            err.host.decref(&host);
            err.detail.decref(&host);
        }
    }

    #[test]
    fn rustls_errors_are_found_inside_io_errors() {
        // How hyper-rustls reports a failed handshake to hyper.
        let wrapped = io::Error::other(io::Error::new(
            io::ErrorKind::InvalidData,
            rustls::Error::InvalidCertificate(CertificateError::UnknownIssuer),
        ));
        assert_eq!(
            rustls_error_in(&wrapped),
            Some(&rustls::Error::InvalidCertificate(
                CertificateError::UnknownIssuer
            ))
        );
        assert_eq!(rustls_error_in(&io::Error::other("no TLS here")), None);
    }

    #[test]
    fn configs_are_shared_per_trust() {
        let config = |trust: &Trust| client_config(trust).unwrap();
        let pem = Trust::AddPem(LOCALHOST_PEM.to_vec());
        assert!(Arc::ptr_eq(&config(&pem), &config(&pem)));
        assert!(Arc::ptr_eq(
            &config(&Trust::Bundled),
            &config(&Trust::Bundled)
        ));
        assert!(Arc::ptr_eq(
            &config(&Trust::DangerAcceptInvalidCerts),
            &config(&Trust::DangerAcceptInvalidCerts)
        ));
        // Different bytes are a different trust, even when they hold the same certificate.
        let mut repeated = LOCALHOST_PEM.to_vec();
        repeated.extend_from_slice(LOCALHOST_PEM);
        assert!(!Arc::ptr_eq(
            &config(&pem),
            &config(&Trust::AddPem(repeated))
        ));
        assert!(!Arc::ptr_eq(&config(&pem), &config(&Trust::Bundled)));
        assert!(Arc::ptr_eq(
            &config(&Trust::System),
            &config(&Trust::System)
        ));
    }
}
