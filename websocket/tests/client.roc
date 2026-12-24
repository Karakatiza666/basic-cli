## The client that tests/run.py starts. It prints what each step gave.
app [main!] {
	pf: platform "https://github.com/Karakatiza666/threaded-cli/releases/download/threaded-cli-0.1.0/BCmVqSd2DEiQLAwuiZazASsWmxanNUMZqroN5UdS93h2.tar.zst",
	websocket: "../package/main.roc",
}

import pf.Duration
import pf.Monotonic
import pf.OsStr
import pf.Path
import pf.Stdout
import websocket.WebSocket

main! : List(OsStr) => Try({}, _)
main! = |args|
	match args.map(OsStr.display) {
		["echo", url] => echo!(WebSocket.connect!(url, { protocols: ["v1"], headers: [("X-Test", "a b")] })?)
		["echo-tls", url, pem] => echo!(WebSocket.connect!(url, { trust: AddPem(Path.utf8(pem).read_bytes!()?) })?)
		# Windows needs 2 seconds to give up on the IPv6 address of localhost.
		["connect", url] => show!(WebSocket.connect!(url, { connect_timeout: Duration.seconds(5), keep_alive: Every(Duration.millis(300)) }))
		["close", url, millis] => close!(WebSocket.connect!(url, { close_timeout: Duration.millis(U64.from_str(millis)?) })?)
		["wrong"] => wrong!()
		["autobahn", url] => autobahn!(url)
		_ => Err(UnknownMode)
	}

echo! : WebSocket => Try({}, _)
echo! = |ws| {
	Stdout.line!("protocol ${ws.protocol()}")?
	ws.send_text!("grüße")?
	Stdout.line!(Str.inspect(ws.receive!()))?
	for size in [0, 125, 126, 65_535, 65_536, 1_000_000] {
		bytes = List.repeat(9.U8, size)
		ws.send_bytes!(bytes)?
		Stdout.line!("${size.to_str()} ${Str.inspect(ws.receive!() == Ok(Binary(bytes)))}")?
	}
	ws.close_with!(4000, "done")?
	Stdout.line!(Str.inspect(ws.receive!()))
}

close! : WebSocket => Try({}, _)
close! = |ws| {
	started = Monotonic.now!()
	ws.close!()?
	Stdout.line!(started.elapsed!().to_millis().to_str())?
	Stdout.line!(Str.inspect(ws.receive!()))
}

# Every case of the fuzzing server of Autobahn, see tests/autobahn.py.
autobahn! : Str => Try({}, _)
autobahn! = |url| {
	count = match WebSocket.connect!("${url}/getCaseCount", {})?.receive!()? {
		Text(text) => U64.from_str(text)?
		Binary(_) => {
			return Err(NoCount)
		}
	}
	for n in 1..<(count + 1) {
		ws = WebSocket.connect!("${url}/runCase?case=${n.to_str()}&agent=threaded-cli", {})?
		_ = reply!(ws)
	}
	_ = WebSocket.connect!("${url}/updateReports?agent=threaded-cli", {})?.receive!()
	Ok({})
}

reply! : WebSocket => Try({}, _)
reply! = |ws| {
	while True {
		message = ws.receive!()?
		ws.send!(message)?
	}
}

# Everything that comes, and the end.
show! : Try(WebSocket, _) => Try({}, _)
show! = |connected| {
	match connected {
		Ok(ws) => {
			while True {
				got = ws.receive!()
				Stdout.line!(Str.inspect(got))?
				if got.is_err() {
					return Ok({})
				}
			}
		}
		Err(err) => Stdout.line!(Str.inspect(err))
	}
}

# Nothing is sent for these: port 9 would refuse the connection.
wrong! : () => Try({}, _)
wrong! = || {
	for url in ["http://127.0.0.1:9/", "ws://127.0.0.1:9/a\r\nEvil: 1", "ws://127.0.0.1:9/a b", "ws://127.0.0.1:9/#x", "ws:///"] {
		Stdout.line!(outcome(WebSocket.connect!(url, {})))?
	}
	for header in [("X", "a\r\nEvil: 1"), ("X\r\nEvil", "1"), ("Host", "x"), ("sec-websocket-key", "x"), ("", "x"), ("Tab", "a\tb")] {
		Stdout.line!(outcome(WebSocket.connect!("ws://127.0.0.1:9/", { headers: [header] })))?
	}
	Stdout.line!(outcome(WebSocket.connect!("ws://127.0.0.1:9/", { protocols: ["a\r\nEvil: 1"] })))
}

outcome : Try(WebSocket, _) -> Str
outcome = |result|
	match result {
		Ok(_) => "connected"
		Err(BadUrl(_)) => "BadUrl"
		Err(other) => Str.inspect(other)
	}
