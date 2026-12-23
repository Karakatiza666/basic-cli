## Answer `/api/...` requests in Roc and serve everything else from a directory.
app [main!] {
	http: "https://github.com/roc-lang/http/releases/download/1.0.0/6ZUwqYhCS8PU9Mo6MF7oV82ET2o7KYb57CLKDq4cq4sS.tar.zst",
	pf: platform "https://github.com/Karakatiza666/threaded-cli/releases/download/threaded-cli-0.1.0/BCmVqSd2DEiQLAwuiZazASsWmxanNUMZqroN5UdS93h2.tar.zst",
}

import pf.Duration
import pf.HttpServer
import pf.OsStr
import pf.Shared
import pf.Signal
import pf.Stdout
import pf.Task
import http.Request
import http.Response

# Run this from the repository root, so that it finds `examples/www`, and open
# the printed address in a browser. Press Ctrl-C to stop.
main! : List(OsStr) => Try({}, _)
main! = |_args| {
	# Caught, Ctrl-C ends `await!` with `Err(Interrupted)`, and responses in
	# progress get to finish.
	Signal.catch!([Interrupt])?

	greeted = Shared.new!(0)
	server = HttpServer.listen!("127.0.0.1", 8000, {})?
	Stdout.line!("Listening on http://127.0.0.1:${server.port().to_str()}/")?

	Task.scope!(|scope| server.start!(scope, |request| handle!(greeted, request)).await!())
}

## Many of these run at once, each in a task of its own. An `Err` becomes a 500
## response and a line on stderr, and the server carries on.
handle! : Shared(U64), Request => Try(HttpServer.Reply, _)
handle! = |greeted, request|
	match (request.method(), HttpServer.path(request)) {
		(GET, "/api/greet") => {
			name = HttpServer.query_pairs(request).find_first(|(key, _)| key == "name").map_ok(|(_, value)| value) ?? "World"
			count = greeted.update!(|n| (n + 1, n + 1))
			Ok(Respond(HttpServer.json(200, { greeting: "Hello, ${name}!", count })?))
		}
		(POST, "/api/shout") => {
			text = Str.from_utf8(request.body())?
			Stdout.line!("shouting ${text}")?
			Ok(Respond(HttpServer.text(200, text.with_ascii_uppercased())))
		}
		# Try `curl -N http://127.0.0.1:8000/api/countdown`.
		(GET, "/api/countdown") => Ok(Stream(Response.from_status(200), countdown!))
		(_, path) if path.starts_with("/api/") => Ok(Respond(HttpServer.text(404, "No such API\n")))
		_ => Ok(ServeDir("examples/www"))
	}

## If the client leaves, a wait here returns `Err(Interrupted)`.
countdown! : HttpServer.BodyWriter => Try({}, [Canceled, Interrupted])
countdown! = |body| {
	for n in [3.U64, 2, 1] {
		body.write_utf8!("${n.to_str()}\n")?
		Duration.millis(300).sleep!()?
	}
	body.write_utf8!("Go!\n")
}
