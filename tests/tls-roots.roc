## Print what the default trust makes of the server of
## scripts/tls_test_server.py. scripts/test.py sets `SSL_CERT_FILE` and
## `SSL_CERT_DIR`. The argument is the PEM file of the server's certificate, or
## the URL of a public server, for scripts/test_windows_standard_user.ps1.
app [main!] {
	http: "https://github.com/roc-lang/http/releases/download/1.0.0/6ZUwqYhCS8PU9Mo6MF7oV82ET2o7KYb57CLKDq4cq4sS.tar.zst",
	pf: platform "../platform/main.roc",
}

import pf.Duration
import pf.Http
import pf.OsStr
import pf.Path
import pf.Pem
import pf.Stdout
import pf.Tcp
import pf.Tls
import http.Request

main! : List(OsStr) => Try({}, _)
main! = |args| {
	ca = match args {
		[url] if url.display().starts_with("https:") => return Stdout.line!("https System: ${http!(url.display(), System)}")
		[file] => Path.from_os_str(file).read_bytes!()?
		_ => {
			return Err(MissingCaFile)
		}
	}
	for (name, trust) in [("System", System), ("Bundled", Bundled), ("AddPem", AddPem(ca))] {
		Stdout.line!("tcp ${name}: ${tcp!(trust)}")?
		Stdout.line!("http ${name}: ${http!("https://localhost:9443/hello", trust)}")?
	}
	# Plain HTTP needs no roots.
	Stdout.line!("plain http: ${http!("http://127.0.0.1:1/", System)}")?

	mixed = ca.concat("-----BEGIN CERTIFICATE-----\nAAAA\n-----END CERTIFICATE-----\n".to_utf8())
	{ usable, refused } = Pem.check!(mixed)
	Stdout.line!("check: ${Str.inspect(usable == ca)} ${Str.inspect(refused.map(|{ number, .. }| number))}")?
	Stdout.line!("check nothing: ${Str.inspect(Pem.check!([]))}")
}

tcp! : Tls.Trust => Str
tcp! = |trust|
	match Tcp.connect_tls!("localhost", 8443, { connect_timeout: Duration.seconds(5), io_timeout: Duration.seconds(5), tls: { trust } }) {
		Ok(_) => "trusted"
		Err(TlsErr({ reason, .. })) => Str.inspect(reason)
		Err(BadPem(message)) => "BadPem ${message}"
		Err(other) => Str.inspect(other)
	}

http! : Str, Tls.Trust => Str
http! = |uri, trust|
	match Http.send!(Request.from_method(GET).with_uri(uri), { tls: { trust } }) {
		Ok(_) => "trusted"
		Err(HttpErr(TlsErr({ reason, .. }))) => Str.inspect(reason)
		Err(HttpErr(BadPem(message))) => "BadPem ${message}"
		Err(other) => Str.inspect(other)
	}
