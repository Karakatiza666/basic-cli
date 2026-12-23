## A chat room in the browser. Open http://127.0.0.1:8000/ in two windows.
app [main!] {
	http: "https://github.com/roc-lang/http/releases/download/1.0.0/6ZUwqYhCS8PU9Mo6MF7oV82ET2o7KYb57CLKDq4cq4sS.tar.zst",
	pf: platform "https://github.com/Karakatiza666/threaded-cli/releases/download/threaded-cli-0.1.0/BCmVqSd2DEiQLAwuiZazASsWmxanNUMZqroN5UdS93h2.tar.zst",
	websocket: "../package/main.roc",
}

import pf.HttpServer
import pf.OsStr
import pf.Shared
import pf.Signal
import pf.Stdout
import pf.Task
import websocket.WebSocket

# What each client has yet to be sent. A slow client only fills its own queue.
Queue : Shared(List(Str))

Room : Shared(List({ id : U64, queue : Queue }))

page =
	\\<!doctype html><title>Chat</title>
	\\<form><input autofocus> <button>Send</button></form><pre></pre>
	\\<script>
	\\const socket = new WebSocket("ws://" + location.host + "/chat")
	\\const show = text => document.querySelector('pre').append(text + '\n')
	\\socket.onmessage = event => show(event.data)
	\\socket.onclose = event => show("Closed: " + event.code)
	\\const input = document.querySelector('input')
	\\document.querySelector('form').onsubmit = event => {
	\\  event.preventDefault()
	\\  socket.send(input.value)
	\\  input.value = ''
	\\}
	\\</script>

main! : List(OsStr) => Try({}, _)
main! = |_args| {
	Signal.catch!([Interrupt])?
	server = HttpServer.listen!("127.0.0.1", 8000, {})?
	Stdout.line!("Listening on http://127.0.0.1:${server.port().to_str()}/")?
	room = Shared.new!([])
	next_id = Shared.new!(1)
	Task.scope!(
		|scope|
			server.start!(
				scope,
				|request|
					match HttpServer.path(request) {
						"/" => Ok(Respond(HttpServer.html(200, page)))
						"/chat" => Ok(WebSocket.upgrade(request, {}, |ws| chat!(room, next_id.update!(|id| (id + 1, id)), ws)))
						_ => Ok(Respond(HttpServer.text(404, "Not found\n")))
					},
			).await!(),
	)
}

chat! : Room, U64, WebSocket => Try({}, _)
chat! = |room, id, ws| {
	queue = Shared.new!([])
	room.update!(|clients| (clients.append({ id, queue }), {}))
	say!(room, "${id.to_str()} joined")
	# The end of the scope cancels the sender.
	result = Task.scope!(
		|scope| {
			Task.run!(scope, "sender", |_| send_queued!(ws, queue))
			listen!(room, id, ws)
		},
	)
	room.update!(|clients| (clients.drop_if(|client| client.id == id), {}))
	say!(room, "${id.to_str()} left")
	result
}

listen! : Room, U64, WebSocket => Try({}, _)
listen! = |room, id, ws| {
	for! message in ws.messages() {
		match message? {
			Text(text) => say!(room, "${id.to_str()}: ${text}")
			Binary(_) => {}
		}
	}
	Ok({})
}

send_queued! : WebSocket, Queue => Try({}, _)
send_queued! = |ws, queue| {
	while True {
		texts = queue.update_when!(NoTimeout, |waiting| if (waiting.is_empty()) Err(NotYet) else Ok(([], waiting)))?
		for text in texts {
			ws.send_text!(text)?
		}
	}
}

# A client that is 1000 messages behind misses some.
say! : Room, Str => {}
say! = |room, text|
	for client in room.get!() {
		client.queue.update!(|waiting| (if (waiting.len() < 1000) waiting.append(text) else waiting, {}))
	}
