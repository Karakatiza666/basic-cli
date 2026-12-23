## Exercise `HttpServer.start!`: many handlers at once, clients that leave,
## streams, and upgraded connections. scripts/http_server_client.py plays the
## clients and stops the server with SIGINT in the middle of its work.
app [main!] {
	http: "https://github.com/roc-lang/http/releases/download/1.0.0/6ZUwqYhCS8PU9Mo6MF7oV82ET2o7KYb57CLKDq4cq4sS.tar.zst",
	pf: platform "../platform/main.roc",
}

import pf.Duration
import pf.HttpServer
import pf.OsStr
import pf.Shared
import pf.Signal
import pf.Stdout
import pf.Task
import pf.Tcp
import http.Request
import http.Response

# What the handlers have seen, for `/seen`.
State : Shared({ canceled : List(Str), pieces : U64 })

main! : List(OsStr) => Try({}, _)
main! = |_args| {
	Signal.catch!([Interrupt])?
	state = Shared.new!({ canceled: [], pieces: 0 })
	server = HttpServer.listen!("127.0.0.1", 0, { client_timeout: Duration.seconds(3) })?
	Stdout.line!("Listening on http://127.0.0.1:${server.port().to_str()}/")?
	result = Task.scope!(
		|scope| {
			# Two loops may take requests from one server.
			_ = server.start!(scope, |request| handle!(state, request))
			server.start!(scope, |request| handle!(state, request)).await!()
		},
	)
	Stdout.line!("still caught: ${Str.inspect(Signal.poll!())}")?
	result
}

handle! : State, Request => Try(HttpServer.Reply, _)
handle! = |state, request| {
	path = HttpServer.path(request)
	match path {
		"/seen" => {
			seen = state.get!()
			Ok(Respond(HttpServer.json(200, seen)?))
		}
		"/slow" => {
			Duration.millis(500).sleep!()?
			Ok(Respond(HttpServer.text(200, "slow")))
		}
		# Longer than any test.
		"/wait" => {
			note!(state, path, Duration.seconds(100).sleep!())?
			Ok(Respond(HttpServer.text(200, "too late")))
		}
		"/fail" => Err(BrokenOnPurpose)
		"/files" => Ok(ServeDirWith("examples/www", [{ name: "Content-Security-Policy", value: "default-src 'self'" }]))
		"/bad-files" => Ok(ServeDirWith("examples/www", [{ name: "X-Bad", value: "a\r\nb" }]))
		"/events" => Ok(Stream(Response.from_status(200).add_header("Content-Type", "text/event-stream").with_body("retry: 9\n\n".to_utf8()), events!))
		# As fast as the client reads, for ever.
		"/endless" => Ok(Stream(Response.from_status(200), |body| endless!(state, body)))
		"/quiet" => Ok(Stream(Response.from_status(200), |_| note!(state, path, Duration.seconds(100).sleep!())))
		"/cut" =>
			Ok(
				Stream(
					Response.from_status(200),
					|body| {
						body.write_utf8!("half")?
						Err(Canceled)
					},
				),
			)
		"/bad-stream" => Ok(Stream(Response.from_status(204), |body| body.write_utf8!("x")))
		"/echo" => Ok(Upgrade(Response.from_status(101).add_header("Upgrade", "echo"), |conn| echo!(state, conn)))
		_ => Ok(Respond(HttpServer.text(404, "")))
	}
}

events! : HttpServer.BodyWriter => Try({}, [Canceled, Interrupted])
events! = |body| {
	for n in [1.U64, 2, 3] {
		body.write_utf8!("data: ${n.to_str()}\n\n")?
		Duration.millis(100).sleep!()?
	}
	Ok({})
}

endless! : State, HttpServer.BodyWriter => Try({}, [Canceled, Interrupted])
endless! = |state, body| {
	piece = List.repeat(120.U8, 50_000)
	while True {
		note!(state, "/endless", body.write_bytes!(piece))?
		state.update!(|seen| ({ ..seen, pieces: seen.pieces + 1 }, {}))
	}
}

echo! : State, Tcp.Connection => Try({}, [Canceled, Interrupted])
echo! = |state, conn| {
	while True {
		match conn.read_line!() {
			Ok(line) =>
				match conn.write_utf8!("echo ${line}\n") {
					Err(Interrupted) => {
						return Err(Interrupted)
					}
					_ => {}
				}
			Err(Interrupted) => {
				return note!(state, "/echo", Err(Interrupted))
			}
			Err(_) => {
				return Ok({})
			}
		}
	}
}

# Remember which handlers were canceled.
note! : State, Str, Try({}, [Interrupted]) => Try({}, [Canceled, Interrupted])
note! = |state, path, result|
	match result {
		Ok({}) => Ok({})
		Err(Interrupted) => {
			state.update!(|seen| ({ ..seen, canceled: seen.canceled.append(path) }, {}))
			Err(Interrupted)
		}
	}
