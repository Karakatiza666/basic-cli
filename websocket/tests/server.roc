## The server that tests/run.py talks to. It prints its port, and how each
## connection ended.
app [main!] {
	http: "https://github.com/roc-lang/http/releases/download/1.0.0/6ZUwqYhCS8PU9Mo6MF7oV82ET2o7KYb57CLKDq4cq4sS.tar.zst",
	pf: platform "https://github.com/Karakatiza666/threaded-cli/releases/download/threaded-cli-0.1.0/BCmVqSd2DEiQLAwuiZazASsWmxanNUMZqroN5UdS93h2.tar.zst",
	websocket: "../package/main.roc",
}

import pf.Duration
import pf.HttpServer
import pf.Monotonic
import pf.OsStr
import pf.Shared
import pf.Sleep
import pf.Stdout
import pf.Task
import http.Request
import websocket.WebSocket

main! : List(OsStr) => Try({}, _)
main! = |_args| {
	server = HttpServer.listen!("127.0.0.1", 0, {})?
	Stdout.line!(server.port().to_str())?
	Task.scope!(|scope| server.start!(scope, handle!).await!())
}

handle! : Request => Try(HttpServer.Reply, _)
handle! = |request| {
	path = HttpServer.path(request)
	# So that a test finds the line of its own connection.
	name = request.uri()
	quick : WebSocket.UpgradeOptions
	quick = { keep_alive: Every(Duration.millis(300)) }
	Ok(
		match path {
			"/echo" => WebSocket.upgrade(request, { protocols: ["v2", "v1"] }, |ws| note!(name, echo!(ws)))
			"/big" => WebSocket.upgrade(request, { max_message_bytes: 64_000_000 }, |ws| note!(name, echo!(ws)))
			"/any" => WebSocket.upgrade(request, { origins: Any }, echo!)
			"/only" => WebSocket.upgrade(request, { origins: Only(["https://Example.com"]) }, echo!)
			"/protocol" => WebSocket.upgrade(request, { protocols: ["v2", "v1"] }, |ws| ws.send_text!(ws.protocol()))
			"/messages" => WebSocket.upgrade(request, {}, |ws| note!(name, count!(name, ws)))
			"/quick" => WebSocket.upgrade(request, quick, |ws| note!(name, echo!(ws)))
			"/idle" => WebSocket.upgrade(request, quick, |ws| note!(name, idle!(ws)))
			"/end" => WebSocket.upgrade(request, {}, |_| Ok({}))
			"/end-soon" => WebSocket.upgrade(request, { close_timeout: Duration.seconds(1) }, |_| Ok({}))
			"/end-now" => WebSocket.upgrade(request, { close_timeout: Duration.zero }, |_| Ok({}))
			"/end-busy" => WebSocket.upgrade(request, { close_timeout: Duration.seconds(1), write_timeout: Duration.seconds(8) }, |ws| note!(name, busy!(name, ws)))
			"/end-count" => WebSocket.upgrade(request, {}, |ws| note!(name, close_and_count!(name, ws)))
			"/fail" => WebSocket.upgrade(request, {}, |_| Err(Boom("a\nb")))
			"/close" => WebSocket.upgrade(request, {}, |ws| note!(name, close!(ws)))
			"/within" => WebSocket.upgrade(request, {}, |ws| note!(name, within!(ws)))
			"/many" => WebSocket.upgrade(request, {}, |ws| note!(name, many!(ws)))
			"/flood" => WebSocket.upgrade(request, { write_timeout: Duration.millis(500) }, |ws| note!(name, flood!(ws)))
			"/cancel" => WebSocket.upgrade(request, {}, |ws| note!(name, cancel!(ws)))
			_ => Respond(HttpServer.text(404, "Not found\n"))
		},
	)
}

note! : Str, Try({}, err) => Try({}, err)
note! = |name, result| {
	Stdout.line!("${name} ${Str.inspect(result)}") ?? {}
	result
}

echo! : WebSocket => Try({}, _)
echo! = |ws| {
	while True {
		message = ws.receive!()?
		ws.send!(message)?
	}
}

count! : Str, WebSocket => Try({}, _)
count! = |name, ws| {
	var $count = 0.U64
	for! message in ws.messages() {
		_ = message?
		$count = $count + 1
	}
	Stdout.line!("${name} ${$count.to_str()}") ?? {}
	Ok({})
}

# Longer than the interval of the pings with no task in `receive!`.
idle! : WebSocket => Try({}, _)
idle! = |ws| {
	Sleep.millis!(1000)?
	message = ws.receive!()?
	ws.send!(message)
}

close! : WebSocket => Try({}, _)
close! = |ws| {
	check(ws.close_with!(1006, "") == Err(InvalidClose), "1006")?
	check(ws.close_with!(4001, Str.join_with(List.repeat("x", 124), "")) == Err(InvalidClose), "a long reason")?
	ws.close_with!(4001, "bye")?
	# What came before the peer's Close can still be received.
	late = ws.receive!()?
	check(late == Text("late"), "late")?
	check(ws.send_text!("x").is_err(), "send! after close!")?
	ws.close!()?
	_ = ws.receive!()?
	Ok({})
}

# Close while another task is stuck in a send.
busy! : Str, WebSocket => Try({}, _)
busy! = |name, ws|
	Task.scope!(
		|scope| {
			sending = Task.spawn!(scope, |_| flood!(ws))
			Sleep.millis!(500)?
			close_and_note!(name, ws)?
			sending.cancel!()
			_ = ws.receive!()?
			Ok({})
		},
	)

# Close, and count the bytes that came instead of an answer.
close_and_count! : Str, WebSocket => Try({}, _)
close_and_count! = |name, ws| {
	close_and_note!(name, ws)?
	var $count = 0.U64
	for! message in ws.messages() {
		match message? {
			Binary(bytes) => {
				$count = $count + bytes.len()
			}
			Text(_) => {}
		}
	}
	Stdout.line!("${name} received ${$count.to_str()}") ?? {}
	Ok({})
}

close_and_note! : Str, WebSocket => Try({}, _)
close_and_note! = |name, ws| {
	started = Monotonic.now!()
	ws.close!()?
	Stdout.line!("${name} closed after ${started.elapsed!().to_millis().to_str()}") ?? {}
	Ok({})
}

within! : WebSocket => Try({}, _)
within! = |ws| {
	check(ws.receive_within!(Duration.millis(100)) == Err(TimedOut), "nothing yet")?
	ws.send_text!("now")?
	message = ws.receive_within!(Duration.seconds(5))?
	ws.send!(message)
}

# 8 tasks send while 2 receive.
many! : WebSocket => Try({}, _)
many! = |ws| {
	count = Shared.new!(0.U64)
	Task.scope!(
		|scope| {
			var $tasks = []
			for sender in 0.U64..<8 {
				$tasks = $tasks.append(
					Task.spawn!(
						scope,
						|_| {
							for n in 0.U64..<200 {
								ws.send_text!("${sender.to_str()} ${n.to_str()} ${Str.join_with(List.repeat("x", n * 10), "")}")?
							}
							Ok({})
						},
					),
				)
			}
			for _ in 0.U64..<2 {
				Task.run!(
					scope,
					"receiver",
					|_| {
						for! message in ws.messages() {
							_ = message?
							count.update!(|n| (n + 1, {}))
						}
						Ok({})
					},
				)
			}
			for task in $tasks {
				task.await!()?
			}
			count.update_when!(After(Duration.seconds(30)), |n| if (n == 1600) Ok((n, {})) else Err(NotYet))
		},
	)
}

flood! : WebSocket => Try({}, _)
flood! = |ws| {
	bytes = List.repeat(7.U8, 1_000_000)
	while True {
		ws.send_bytes!(bytes)?
	}
}

# A receive that is canceled loses nothing.
cancel! : WebSocket => Try({}, _)
cancel! = |ws| {
	Task.scope!(
		|scope| {
			receiving = Task.spawn!(scope, |_| ws.receive!())
			Sleep.millis!(200)?
			receiving.cancel!()
			check(receiving.await!() == Err(Canceled), "canceled")
		},
	)?
	ws.send_text!("ready")?
	message = ws.receive!()?
	ws.send!(message)
}

check : Bool, Str -> Try({}, [CheckFailed(Str)])
check = |condition, message| if (condition) Ok({}) else Err(CheckFailed(message))
