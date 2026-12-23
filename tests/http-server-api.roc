## Exercise `HttpServer`: listening, handler replies and failures, static
## files, and stopping and resuming at signals.
##
## With a directory argument the server runs until SIGINT, and
## scripts/http_server_client.py plays its clients. SIGUSR1 interrupts it
## without stopping it. With `wait` it runs in raw mode, which tells
## scripts/test.py when to send the signal.
app [main!] {
	http: "https://github.com/roc-lang/http/releases/download/1.0.0/6ZUwqYhCS8PU9Mo6MF7oV82ET2o7KYb57CLKDq4cq4sS.tar.zst",
	pf: platform "../platform/main.roc",
}

import pf.Duration
import pf.HttpServer
import pf.OsStr
import pf.Path
import pf.Signal
import pf.Stdout
import pf.System
import pf.Tty
import http.Request
import http.Response

main! : List(OsStr) => Try({}, _)
main! = |args| {
	match System.target!().os() {
		Linux(os) => Signal.catch!([Interrupt, User1(os.unix())])?
		MacOS(os) => Signal.catch!([Interrupt, User1(os.unix())])?
		Windows(_) => Signal.catch!([Interrupt])?
	}
	match args {
		[mode] if OsStr.display(mode) == "wait" => wait!()
		[directory] => serve!(Path.from_os_str(directory))
		_ => Err(ExpectedOneArgument)
	}
}

wait! : () => Try({}, _)
wait! = || {
	server = HttpServer.listen!("127.0.0.1", 0, { client_timeout: Duration.seconds(5), max_body_bytes: 10 })?
	Tty.enable_raw_mode!()?
	result = server.serve!(|_request| Err(NoRequestExpected))
	events = Signal.poll!()
	Tty.disable_raw_mode!()?
	Stdout.line!("stopped: ${Str.inspect(result)} ${Str.inspect(events)}")
}

serve! : Path => Try({}, _)
serve! = |directory| {
	server = HttpServer.listen!("127.0.0.1", 0, { max_body_bytes: 1000 })?
	Stdout.line!("inspect hides the handle: ${Str.inspect(Str.inspect(server) == "HttpServer({ port: ${server.port().to_str()} })")}")?
	second = HttpServer.listen!("127.0.0.1", server.port(), {}).map_ok(|_| {})
	Stdout.line!("second listen: ${Str.inspect(second)}, equal: ${Str.inspect(second == Err(HttpServerErr(AddrInUse)))}")?
	Stdout.line!("Listening on http://127.0.0.1:${server.port().to_str()}/")?

	while True {
		match server.serve!(|request| handle!(request, directory)) {
			Ok({}) => {
				return Err(ServeReturnedOk)
			}
			Err(Interrupted) => {}
		}
		events = Signal.poll!()
		Stdout.line!("interrupted: ${Str.inspect(events)}")?
		if events.contains(Interrupt) {
			return Ok({})
		}
	}
}

handle! : Request, Path => Try(HttpServer.Reply, _)
handle! = |request, directory|
	match HttpServer.path(request) {
		"/api/echo" => {
			echo = {
				method: request.method_str(),
				uri: request.uri(),
				query: HttpServer.query_pairs(request).map(|(name, value)| "${name}=${value}"),
				agent: request.headers().find_first(|header| header.name == "user-agent").map_ok(|header| header.value) ?? "none",
				body: Str.from_utf8(request.body())?,
			}
			Ok(Respond(HttpServer.json(200, echo)?))
		}
		"/api/html" => Ok(Respond(HttpServer.html(201, "<p>made</p>").add_header("X-Extra", "yes")))
		"/api/bytes" => Ok(Respond(Response.from_status(200).with_body([0, 255, 128])))
		"/api/sleep" => {
			Duration.millis(1500).sleep!()?
			Ok(Respond(HttpServer.text(200, "slept")))
		}
		"/api/fail" => Err(BrokenOnPurpose(42.U64))
		"/api/reject" => Err(Rejected(Str.from_utf8(request.body())?))
		"/api/bad-header" => Ok(Respond(HttpServer.text(200, "x").add_header("X-Bad", "a\r\nSet-Cookie: b")))
		"/api/bad-status" => Ok(Respond(HttpServer.text(101, "x")))
		_ => Ok(ServeDir(directory))
	}
