## Choose which server certificates a TLS client accepts, for
## [`Tcp.connect_tls!`](../Tcp/#Tcp.connect_tls!) and for HTTPS through
## [`Http.send!`](../Http/#Http.send!) and
## [`Http.send_streaming!`](../Http/#Http.send_streaming!).
Tls :: [].{

	## Which server certificates a client accepts.
	##
	## - `System`: certificates that chain to a root in the operating system's
	##   store. If `SSL_CERT_FILE` or `SSL_CERT_DIR` is set, that file or
	##   directory is used in place of the store; one that cannot be read or
	##   holds no usable certificate fails with `BadPem`. On a system that has no
	##   store, such as a minimal container, the bundled roots are used. The
	##   roots are read once, when the program first needs them.
	##   - On Windows the bundled roots are used together with the store, because
	##     Windows adds most public roots to it only when they are first needed.
	##     Roots that are among the untrusted certificates of Windows are left
	##     out of both.
	##   - On macOS the roots are those in `/etc/ssl/cert.pem`. Certificates that
	##     were added to a keychain are not used, and neither are its trust
	##     settings: pass a private root with `AddPem`.
	## - `Bundled`: certificates that chain to the Mozilla roots in this platform,
	##   the same on every computer.
	## - `AddPem(bytes)`: the roots of `System` plus every `CERTIFICATE` section
	##   in the PEM bytes, such as a private certificate authority. Other PEM
	##   sections are ignored. Malformed PEM, unusable certificates, or bytes
	##   with no `CERTIFICATE` section fail with `BadPem` before any network
	##   activity; [`Pem.check!`](../Pem/#Pem.check!) finds them first.
	## - `DangerAcceptInvalidCerts`: any certificate, for any name, expired or
	##   not. The connection is still encrypted and the server must still hold
	##   the key of the certificate it presents, but anyone on the network path
	##   can present their own. Use only for development against a server with a
	##   self-signed certificate.
	Trust : [System, Bundled, AddPem(List(U8)), DangerAcceptInvalidCerts]

	## TLS settings. `{}` selects the defaults (`trust: System`; see [Trust]).
	##
	## ```roc
	## ca = Path.read_bytes!("ca.pem")?
	## conn = Tcp.connect_tls!("db.internal", 6380, { connect_timeout: Duration.seconds(5), io_timeout: Duration.seconds(30), tls: { trust: AddPem(ca) } })?
	## ```
	Options := { trust : Trust ?? System }

	## Why a TLS handshake failed.
	##
	## - `UnknownIssuer`: the certificate does not chain to a trusted root.
	## - `Expired`: the certificate, or one it chains to, has expired.
	## - `NameMismatch`: the certificate is not valid for the host name or IP
	##   address that was connected to.
	## - `Other`: any other handshake failure, such as no common protocol
	##   version, an alert from the server, or a server that closed the
	##   connection during the handshake.
	Reason := [UnknownIssuer, Expired, NameMismatch, Other].{

		## Compare two reasons, so results that contain one work with `==`.
		is_eq : _

		## Describe the reason for display.
		to_str : Reason -> Str
		to_str = |reason|
			match reason {
				UnknownIssuer => "the server certificate is not issued by a trusted certificate authority"
				Expired => "the server certificate has expired"
				NameMismatch => "the server certificate is not valid for the requested host"
				Other => "the TLS handshake failed"
			}
	}

	## A failed TLS handshake, carried as `TlsErr(err)`.
	##
	## - `host`: the server whose handshake failed. Over HTTP with redirects,
	##   this is the hop that failed, which may not be the first host.
	## - `reason`: the cause, as a matchable [Reason].
	## - `detail`: the TLS library's description, for diagnostics only. Its
	##   wording may change between releases, so match on `reason` instead.
	##
	## ```roc
	## match Tcp.connect_tls!(host, port, options) {
	##     Err(TlsErr({ reason: UnknownIssuer, .. })) => Stderr.line!("Pass the server's CA with --cacert")?
	##     ...
	## }
	## ```
	##
	## Unusable trust roots (see [Trust]) are a separate error, `BadPem(message)`,
	## reported before any network activity.
	Err : { host : Str, reason : Reason, detail : Str }
}

expect Tls.Options.{}.trust == System
expect Tls.Options.{ trust: AddPem([1]) }.trust == AddPem([1])
expect Tls.Reason.to_str(Expired) == "the server certificate has expired"
expect {
	result : Try({}, [TlsErr(Tls.Err)])
	result = Err(TlsErr({ host: "localhost", reason: NameMismatch, detail: "x" }))
	matched = match result {
		Err(TlsErr({ reason: NameMismatch, .. })) => True
		_ => False
	}
	matched and result != Err(TlsErr({ host: "localhost", reason: Expired, detail: "x" }))
}
