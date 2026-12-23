## Answer `/api/...` requests in Roc and serve everything else from a directory.
app [main!] {
	http: "https://github.com/roc-lang/http/releases/download/1.0.0/6ZUwqYhCS8PU9Mo6MF7oV82ET2o7KYb57CLKDq4cq4sS.tar.zst",
	pf: platform "../platform/main.roc",
}

import pf.HttpServer
import pf.OsStr
import pf.Signal
import pf.Stdout
import http.Request
import http.Response

# Run this from the repository root, so that it finds `examples/www`, and open
# the printed address in a browser. Press Ctrl-C to stop.
main! : List(OsStr) => Try({}, _)
main! = |_args| {
	# Caught, Ctrl-C ends `serve!` with `Err(Interrupted)`, and responses in
	# progress get to finish.
	Signal.catch!([Interrupt])?

	server = HttpServer.listen!("127.0.0.1", 8000, {})?
	Stdout.line!("Listening on http://127.0.0.1:${server.port().to_str()}/")?

	server.serve!(handle!)
}

## An `Err` from here becomes a 500 response and a line on stderr, and the
## server carries on.
handle! : Request => Try(HttpServer.Reply, _)
handle! = |request| {
	path = HttpServer.path(request)
	if path.starts_with("/api/") {
		Ok(Respond(api!(request, path)?))
	} else {
		Ok(ServeDir("examples/www"))
	}
}

api! : Request, Str => Try(Response, _)
api! = |request, path|
	match (request.method(), path) {
		(GET, "/api/greet") => {
			name = HttpServer.query_pairs(request).find_first(|(key, _)| key == "name").map_ok(|(_, value)| value) ?? "World"
			HttpServer.json(200, { greeting: "Hello, ${name}!" })
		}
		(POST, "/api/shout") => {
			text = Str.from_utf8(request.body())?
			Stdout.line!("shouting ${text}")?
			Ok(HttpServer.text(200, text.with_ascii_uppercased()))
		}
		_ => Ok(HttpServer.text(404, "No such API\n"))
	}
