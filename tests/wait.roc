## `Wait.first!` over every kind of source, with peers in another process so
## that waits really wait.
##
## The argument is the PEM file of the certificate that the TLS echo server of
## scripts/tls_test_server.py presents. HTTP requests go to ci/rust_http_server.
## This app starts itself as `peer`: see `peer!`. With `signal` it expects to be
## interrupted.
app [main!] {
	http: "https://github.com/roc-lang/http/releases/download/1.0.0/6ZUwqYhCS8PU9Mo6MF7oV82ET2o7KYb57CLKDq4cq4sS.tar.zst",
	pf: platform "../platform/main.roc",
}

import pf.Cmd
import pf.Duration
import pf.Env
import pf.Http
import pf.Monotonic
import pf.OsStr
import pf.Path
import pf.Signal
import pf.Sleep
import pf.Stdout
import pf.Tcp
import pf.Tty
import pf.UnixSocket
import pf.Wait
import http.Request
import http.Response

## Longer than any wait here takes, so reaching it is a missed wake.
long : Duration
long = Duration.seconds(30)

options : { connect_timeout : Duration, io_timeout : Duration }
options = { connect_timeout: long, io_timeout: long }

accept_options : { accept_timeout : [NoTimeout, After(Duration)], io_timeout : Duration }
accept_options = { accept_timeout: After(long), io_timeout: long }

socket_path : Path.Path
socket_path = "s"

check : Bool, Str -> Try({}, [CheckFailed(Str)])
check = |condition, message| if (condition) Ok({}) else Err(CheckFailed(message))

main! : List(OsStr) => Try({}, _)
main! = |args|
	match args.map(OsStr.display) {
		["peer", "tcp", port] => peer!(Tcp.connect!("127.0.0.1", U16.from_str(port) ?? 0, options)?)
		["peer", "unix"] => peer!(UnixSocket.connect!(socket_path, options)?)
		["signal"] => signal!()
		[ca_file] => {
			ca = Path.from_os_str(OsStr.from_str(ca_file)).read_bytes!()?
			times!()?
			Stdout.line!("times: ok")?
			tcp!()?
			Stdout.line!("tcp: ok")?
			unix!()?
			Stdout.line!("unix: ok")?
			tls!(ca)?
			Stdout.line!("tls: ok")?
			http!()?
			Stdout.line!("http: ok")?
			queue!()?
			Stdout.line!("queue: ok")?
			mixed!(ca)?
			Stdout.line!("mixed: ok")
		}
		_ => Err(MissingCaFile)
	}

## Answer each line `go` with one line, late and in two pieces. Any other line
## ends the connection.
peer! = |conn| {
	conn.write_utf8!("hello\n")?
	while conn.read_line!()? == "go" {
		Sleep.millis!(5)?
		conn.write_utf8!("ans")?
		Sleep.millis!(5)?
		conn.write_utf8!("wer\n")?
	}
	Ok({})
}

start_peer! : List(Str) => Try(Cmd.Child, _)
start_peer! = |args|
	# The value is empty so that only this process reports its live handles.
	Cmd.new(Path.to_os_str(Env.exe_path!()?))
		.arg("peer")
		.args(args.map(OsStr.from_str))
		.env("BASIC_CLI_LIVE_HANDLES", "")
		.spawn!()

times! : () => Try({}, _)
times! = || {
	check(Wait.first!([]).map_ok(|{}| {}) == Err(NoSources), "an empty list")?
	check(Wait.first!([Wait.now("now")]) == Ok("now"), "now")?
	check(Wait.first!([Wait.after!(long, Late), Wait.after!(Duration.zero, Zero)]) == Ok(Zero), "a zero timer")?
	check(Wait.first!([Wait.now(2).map(|n| n * 3)]) == Ok(6), "map changes the value")?

	# The earliest time wins, and it is counted from `after!`.
	start = Monotonic.now!()
	deadline = Wait.after!(Duration.millis(60), Deadline)
	var $ticks = 0
	while Wait.first!([Wait.after!(Duration.millis(10), Tick), deadline])? == Tick {
		$ticks = $ticks + 1
	}
	elapsed = start.elapsed!()
	check($ticks >= 1 and $ticks <= 6, "ticks before the deadline")?
	check(elapsed >= Duration.millis(60) and elapsed < long, "a deadline shared by several waits")
}

tcp! : () => Try({}, _)
tcp! = || {
	listener = Tcp.listen!("127.0.0.1", 0, long)?
	port = listener.local_port!()?
	exchange!(listener, ["tcp", port.to_str()])?
	listener.close!()?
	# The waits have registered the listener, and still closing it frees the port.
	Tcp.listen!("127.0.0.1", port, long)?.close!()?
	check(Wait.first!([listener.when_ready(Closed), Wait.after!(long, Late)]) == Ok(Closed), "a closed listener")
}

unix! : () => Try({}, _)
unix! = || {
	listener = UnixSocket.listen!(socket_path)?
	exchange!(listener, ["unix"])?
	listener.close!()?
	socket_path.delete!()?
	check(Wait.first!([listener.when_ready(Closed), Wait.after!(long, Late)]) == Ok(Closed), "a closed listener")
}

## Two clients at once: each of them connects, answers and leaves at its own
## time, and one loop follows both.
exchange! = |listener, peer_args| {
	check(Wait.first!([listener.when_ready(Client), Wait.after!(Duration.millis(20), Nobody)])? == Nobody, "no client yet")?
	first_child = start_peer!(peer_args)?
	check(Wait.first!([listener.when_ready(Client), Wait.after!(long, Late)])? == Client, "the first client")?
	first = listener.accept!(accept_options)?
	second_child = start_peer!(peer_args)?
	check(Wait.first!([listener.when_ready(Client), Wait.after!(long, Late)])? == Client, "the second client")?
	second = listener.accept!(accept_options)?
	check(Wait.first!([listener.when_ready(Client), Wait.after!(Duration.millis(20), Nobody)])? == Nobody, "both were accepted")?

	# Data that nobody reads stays ready, and does not hide anything else.
	check(first.read_line!()? == "hello", "a read before any wait")?
	check(Wait.first!([second.when_ready(Line, Hello), Wait.after!(long, Late)])? == Hello, "the greeting")?
	first.write_utf8!("go\n")?
	var $greetings = 0
	while Wait.first!([second.when_ready(Bytes, Greeting), first.when_ready(Line, Answer)])? == Greeting {
		$greetings = $greetings + 1
	}
	check(first.read_line!()? == "answer", "an answer beside a busy connection")?
	check(second.read_line!()? == "hello", "waiting consumed nothing")?

	# Each connection gets its next request once it has answered the last one.
	# Every third answer is read without a wait.
	var $first_left = 20
	var $second_left = 20
	first.write_utf8!("go\n")?
	second.write_utf8!("go\n")?
	while $first_left > 0 or $second_left > 0 {
		event = Wait.first!([first.when_ready(Line, First), second.when_ready(Exactly(7), Second), Wait.after!(long, Late)])?
		match event {
			First => {
				check(first.read_line!()? == "answer", "the first answer")?
				$first_left = $first_left.minus_saturated(1)
				if $first_left > 0 {
					first.write_utf8!("go\n")?
					if $first_left % 3 == 0 {
						check(first.read_line!()? == "answer", "a direct read")?
						first.write_utf8!("go\n")?
					}
				}
			}
			Second => {
				check(second.read_exactly!(7)? == Str.to_utf8("answer\n"), "the second answer")?
				$second_left = $second_left.minus_saturated(1)
				if $second_left > 0 {
					second.write_utf8!("go\n")?
				}
			}
			_ => {
				return Err(CheckFailed("a missed wake"))
			}
		}
	}

	# The goals differ on the same bytes.
	first.write_utf8!("go\n")?
	check(Wait.first!([first.when_ready(Until('w'), Delimiter), Wait.after!(long, Late)])? == Delimiter, "a delimiter")?
	check(first.read_until!('w')? == Str.to_utf8("answ"), "delimited bytes")?
	short = first.with_line_limit(2)
	check(Wait.first!([short.when_ready(Line, TooLong), Wait.after!(long, Late)])? == TooLong, "an over-long line")?
	check(short.read_line!() == Err(ReadLimitExceeded(2)), "is reported by the read")?
	check(Wait.first!([first.when_ready(Bytes, Data), Wait.after!(Duration.millis(20), Nothing)])? == Nothing, "nothing is left")?

	# A source keeps its connection open. The end of input makes it ready.
	first.write_utf8!("leave\n")?
	check(Wait.first!([first.when_ready(Bytes, End), Wait.after!(long, Late)])? == End, "the end of input")?
	check(first.read_line!() == Err(EndOfInput), "is reported by the read")?
	second.write_utf8!("leave\n")?
	check(Wait.first!([second.when_ready(Exactly(100), End), Wait.after!(long, Late)])? == End, "the end of input is ready for every goal")?
	check(second.read_exactly!(100) == Err(UnexpectedEndOfInput), "a short read")?
	check(first_child.wait!()?.status == Exited(0) and second_child.wait!()?.status == Exited(0), "the peers end well")
}

tls! : List(U8) => Try({}, _)
tls! = |ca| {
	conn = connect_tls!(ca)?
	# The server has sent session tickets: something for the socket, but nothing
	# for a read.
	check(Wait.first!([conn.when_ready(Bytes, Data), Wait.after!(Duration.millis(100), Nothing)])? == Nothing, "a record without data")?
	var $left = 50
	while $left > 0 {
		conn.write_utf8!("line ${$left.to_str()}\n")?
		check(Wait.first!([conn.when_ready(Line, Echo), Wait.after!(long, Late)])? == Echo, "an echo")?
		check(conn.read_line!()? == "line ${$left.to_str()}", "the line it announced")?
		$left = $left - 1
	}
	Ok({})
}

connect_tls! : List(U8) => Try(Tcp.Connection, _)
connect_tls! = |ca| Tcp.connect_tls!("localhost", 8443, { connect_timeout: long, io_timeout: long, tls: { trust: AddPem(ca) } })

get : Str -> Request
get = |path| Request.from_method(GET).with_uri("http://127.0.0.1:9000${path}")

http! : () => Try({}, _)
http! = || {
	# A request is ready once its response is there, and again after that.
	slow = Http.start!(get("/delay/200"), {})
	check(Wait.first!([slow.when_ready(Answer), Wait.after!(Duration.millis(20), Nothing)])? == Nothing, "no answer yet")?
	check(Wait.first!([slow.when_ready(Answer), Wait.after!(long, Late)])? == Answer, "the answer")?
	check(slow.response!()?.body() == Str.to_utf8("waited 200 ms"), "the response the wait announced")?
	check(Wait.first!([slow.when_ready(Answer), Wait.after!(long, Late)])? == Answer, "a finished request stays ready")?

	# Failures are ready too. One of them never reached the host.
	invalid = Http.start!(Request.from_method(GET).with_uri("ftp://127.0.0.1/"), {})
	check(Wait.first!([invalid.when_ready(Failed), Wait.after!(long, Late)])? == Failed, "an invalid URL")?
	refused = Http.start!(Request.from_method(GET).with_uri("http://127.0.0.1:1/"), {})
	check(Wait.first!([refused.when_ready(Failed), Wait.after!(long, Late)])? == Failed, "a refused connection")?

	# The source is all that keeps these requests: one is answered, the other
	# cancelled, and the wait releases both.
	check(Wait.first!([Http.start!(get("/utf8test"), {}).when_ready(Answer), Wait.after!(long, Late)])? == Answer, "a source alone")?
	check(Wait.first!([Http.start!(get("/delay/60000"), {}).when_ready(Answer), Wait.after!(Duration.millis(20), Nothing)])? == Nothing, "a cancelled source")?

	# A body: each part, silence in between, and the end.
	slow_body = Http.send_streaming!(get("/stream/slow"), {})?
	var $body = []
	var $silences = 0
	while $body != Str.to_utf8("one,two") {
		match Wait.first!([slow_body.when_ready(Part), Wait.after!(Duration.millis(100), Silence)])? {
			Part => {
				$body = $body.concat(next_chunk!(slow_body)?)
			}
			Silence => {
				$silences = $silences + 1
			}
		}
	}
	check($silences > 0, "silence between the parts")?
	check(Wait.first!([slow_body.when_ready(End), Wait.after!(long, Late)])? == End, "the end of the body")?
	check(next_chunk!(slow_body)? == [], "is reported by the read")?

	# Nothing arrives here any more, so only the deadline can end the wait. The
	# idle timeout does not.
	started = Monotonic.now!()
	stalled = Http.send_streaming!(get("/stream/stalled").with_timeout(TimeoutMilliseconds(1500)), { idle_timeout: After(Duration.millis(1000)) })?
	check(next_chunk!(stalled)? == Str.to_utf8("one,"), "the first part")?
	check(Wait.first!([stalled.when_ready(Deadline), Wait.after!(Duration.seconds(20), Late)])? == Deadline, "the deadline of a body")?
	waited = started.elapsed!()
	check(waited >= Duration.millis(1500) and waited < Duration.seconds(15), "the wait ends at the deadline")?
	check(next_chunk!(stalled) == Err(HttpErr(Timeout)), "is reported by the read")
}

## The next part of a body, or nothing at its end.
next_chunk! : Http.StreamingResponse => Try(List(U8), _)
next_chunk! = |response| {
	for! item in response.chunks() {
		return item
	}
	Ok([])
}

## Unread responses hold every place, so requests that nothing else will ever
## make room for are sent because the app waits for them.
queue! : () => Try({}, _)
queue! = || {
	var $holding = []
	for _ in List.repeat({}, 130) {
		$holding = $holding.append(Http.start_streaming!(get("/stream/stalled"), {}))
	}
	var $queued = []
	for name in ["a", "b", "c"] {
		$queued = $queued.append({ name, pending: Http.start!(get("/utf8test"), {}) })
	}
	while !$queued.is_empty() {
		sources = $queued.map(|request| request.pending.when_ready(Answer(request)))
		match Wait.first!(sources.append(Wait.after!(Duration.seconds(10), Stuck)))? {
			Answer({ name, pending }) => {
				check(pending.response!()?.status() == 200, "a request from the queue")?
				$queued = $queued.keep_if(|request| request.name != name)
			}
			Stuck => {
				return Err(CheckFailed("a wait for queued requests alone"))
			}
		}
	}
	# Their last use is here, so they were held until now.
	for pending in $holding {
		check(pending.response!()?.status() == 200, "an unread response")?
	}
	Ok({})
}

## Everything at once, in one loop: requests, a body, TCP with and without TLS,
## a Unix socket, listeners and a time, beside a connection whose data is never
## read and which is therefore always ready.
mixed! : List(U8) => Try({}, _)
mixed! = |ca| {
	listener = Tcp.listen!("127.0.0.1", 0, long)?
	port = listener.local_port!()?.to_str()
	busy_child = start_peer!(["tcp", port])?
	busy = listener.accept!(accept_options)?
	unix_listener = UnixSocket.listen!(socket_path)?
	child = start_peer!(["tcp", port])?
	unix_child = start_peer!(["unix"])?
	secure = connect_tls!(ca)?
	secure.write_utf8!("5\n")?

	var $requests = []
	for path in ["/delay/300", "/utf8test", "/delay/100", "/redirect/chain/3", "/delay/200"] {
		$requests = $requests.append({ path, pending: Http.start!(get(path), { max_redirects: 5 }) })
	}
	var $heads = [Http.start_streaming!(get("/stream/chunked"), {})]
	var $bodies = []
	var $conns = []
	var $unix_conns = []
	var $timers = [Wait.after!(Duration.millis(150), Timer)]
	var $rounds = 10
	var $unix_rounds = 10
	var $secure_rounds = 5.U64
	var $bytes = 0
	var $busy_events = 0
	limit = Wait.after!(long, Late)
	while !($requests.is_empty() and $heads.is_empty() and $bodies.is_empty() and $timers.is_empty() and $rounds == 0 and $unix_rounds == 0 and $secure_rounds == 0 and $busy_events > 0) {
		sources = [busy.when_ready(Bytes, Busy), listener.when_ready(Client), unix_listener.when_ready(UnixClient), secure.when_ready(Line, SecureLine), limit]
			.concat($requests.map(|request| request.pending.when_ready(Answer(request))))
			.concat($heads.map(|head| head.when_ready(Head(head))))
			.concat($bodies.map(|body| body.when_ready(Body(body))))
			.concat($conns.map(|conn| conn.when_ready(Line, PeerLine(conn))))
			.concat($unix_conns.map(|conn| conn.when_ready(Line, UnixPeerLine(conn))))
			.concat($timers)
		match Wait.first!(sources)? {
			Busy => {
				$busy_events = $busy_events + 1
			}
			Client => {
				$conns = $conns.append(listener.accept!(accept_options)?)
			}
			UnixClient => {
				$unix_conns = $unix_conns.append(unix_listener.accept!(accept_options)?)
			}
			PeerLine(conn) => {
				_line = conn.read_line!()?
				$rounds = $rounds - 1
				conn.write_utf8!(if ($rounds == 0) "leave\n" else "go\n")?
				if $rounds == 0 {
					$conns = []
				}
			}
			UnixPeerLine(conn) => {
				_line = conn.read_line!()?
				$unix_rounds = $unix_rounds - 1
				conn.write_utf8!(if ($unix_rounds == 0) "leave\n" else "go\n")?
				if $unix_rounds == 0 {
					$unix_conns = []
				}
			}
			SecureLine => {
				check(secure.read_line!()? == $secure_rounds.to_str(), "the TLS echo")?
				$secure_rounds = $secure_rounds - 1
				if $secure_rounds > 0 {
					secure.write_utf8!("${$secure_rounds.to_str()}\n")?
				}
			}
			Answer({ path, pending }) => {
				check(pending.response!()?.status() == 200, path)?
				$requests = $requests.keep_if(|request| request.path != path)
			}
			Head(head) => {
				$heads = []
				$bodies = [head.response!()?]
			}
			Body(body) => {
				chunk = next_chunk!(body)?
				$bytes = $bytes + chunk.len()
				if chunk.is_empty() {
					$bodies = []
				}
			}
			Timer => {
				$timers = []
			}
			Late => {
				return Err(CheckFailed("something was never ready"))
			}
		}
	}
	check($bytes == 300_000, "the whole body")?
	check(busy.read_line!()? == "hello", "the unread data is still there")?
	busy.write_utf8!("leave\n")?
	for peer in [busy_child, child, unix_child] {
		check(peer.wait!()?.status == Exited(0), "a peer ends well")?
	}
	socket_path.delete!()
}

## An interrupted wait leaves its requests in flight. scripts/test.py sends the
## signal once the terminal is in raw mode.
signal! : () => Try({}, _)
signal! = || {
	Signal.catch!([Interrupt])?
	answer = Http.start!(get("/delay/1500"), {})
	body = Http.send_streaming!(get("/stream/stalled"), {})?
	check(next_chunk!(body)? == Str.to_utf8("one,"), "the first part")?
	sources = [body.when_ready(Part), Wait.after!(long, Late)]
	Tty.enable_raw_mode!()?
	interrupted = Wait.first!(sources)
	Tty.disable_raw_mode!()?
	check(interrupted == Err(Interrupted), "a signal ends the wait")?
	check(Wait.first!([Wait.now(Now)]) == Err(Interrupted), "until it is acknowledged")?
	check(Signal.poll!() == [Interrupt], "which signal it was")?
	check(Wait.first!(sources.append(answer.when_ready(Answer)))? == Answer, "the request was not affected")?
	check(answer.response!()?.body() == Str.to_utf8("waited 1500 ms"), "nor was its response")?
	Stdout.line!("interrupted: ok")
}
