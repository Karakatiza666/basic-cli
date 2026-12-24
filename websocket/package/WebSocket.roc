import http.Request
import http.Response
import pf.Duration
import pf.HttpServer
import pf.IOErr
import pf.Monotonic
import pf.Random
import pf.Shared
import pf.Stderr
import pf.Tcp
import pf.Tls
import ws.Frame
import ws.Handshake
import ws.Protocol

## A WebSocket connection, as a client or as a server.
##
## A client:
##
## ```roc
## ws = WebSocket.connect!("wss://example.com/chat", {})?
## ws.send_text!("hello")?
## match ws.receive!()? {
##     Text(text) => Stdout.line!(text)?
##     Binary(bytes) => Stdout.line!("${bytes.len().to_str()} bytes")?
## }
## ws.close!()?
## ```
##
## A server, on the same port as the rest of the site:
##
## ```roc
## server.start!(scope, |request|
##     match HttpServer.path(request) {
##         "/echo" => Ok(WebSocket.upgrade(request, {}, echo!))
##         _ => Ok(ServeDir("public"))
##     })
##
## echo! = |ws| {
##     while True {
##         message = ws.receive!()?
##         ws.send!(message)?
##     }
## }
## ```
##
## ## Several tasks
##
## Copies of a `WebSocket` are the same connection, and every task may use it:
## one can wait in [`receive!`](#WebSocket.receive!) while others send. Each
## message is sent whole, and each received message goes to one task.
##
## Canceling a task while it sends can cut a message in half, which ends the
## connection. Canceling a task that receives loses nothing.
##
## ## Keep a task receiving
##
## Pings are answered, a close is noticed, and a dead connection is found out
## only while a task is in `receive!`. A program that only sends should
## still receive, in a task of its own.
##
## ## The end
##
## Once the connection has ended, every call returns `Err(Closed(closure))`,
## after `receive!` has delivered the messages that came before. The socket
## itself closes when the last copy of the `WebSocket` is released, so remove
## closed ones from your lists.
##
## No extension is supported, so messages are not compressed.
WebSocket :: { tcp : Tcp.Connection, cell : Shared(State), role : [Client, Server], protocol : Str, settings : Settings }.{

	## A whole message.
	Message : [Text(Str), Binary(List(U8))]

	## How a connection ended.
	##
	## `code` and `reason` are those of the Close frame. Without a code in it,
	## `code` is 1005. If the connection was lost, it is 1006, and `reason`
	## says why. `clean` tells whether both sides said goodbye. `by` is who
	## ended it: `Us` also when this side refused what the peer sent.
	Closure : { code : U16, reason : Str, clean : Bool, by : [Peer, Us, Transport] }

	## Whether to look for dead connections. With `Every(interval)`, a peer that
	## has sent nothing for `interval` gets a ping. If nothing comes for another
	## `interval`, the connection is lost. This also keeps proxies from closing a
	## quiet connection.
	KeepAlive : [Off, Every(Duration)]

	## Options for [`connect!`](#WebSocket.connect!). `{}` selects the defaults.
	##
	## - `protocols`: the subprotocols to offer, the preferred one first.
	## - `headers`: more headers for the request, such as `Authorization`.
	## - `trust`: which certificates to accept for `wss://`.
	## - `connect_timeout`: bounds all of `connect!`.
	## - `write_timeout`: how long the peer may leave a message unread. The
	##   connection is lost after that.
	## - `max_message_bytes`: a longer message ends the connection with code 1009.
	## - `close_timeout`: bounds all of [`close!`](#WebSocket.close!).
	ConnectOptions := {
		protocols : List(Str) ?? [],
		headers : List((Str, Str)) ?? [],
		trust : Tls.Trust ?? System,
		connect_timeout : Duration ?? Duration.seconds(10),
		write_timeout : Duration ?? Duration.seconds(30),
		keep_alive : KeepAlive ?? Every(Duration.seconds(30)),
		max_message_bytes : U64 ?? 16_777_216,
		close_timeout : Duration ?? Duration.seconds(5),
	}

	## Options for [WebSocket.upgrade]. `{}` selects the defaults. Those not
	## listed here are as in [ConnectOptions], but `max_message_bytes` is 1 MiB,
	## because the server holds a message of each client in memory.
	##
	## - `protocols`: the subprotocols the server speaks, the preferred one
	##   first. The first that the client offers is chosen.
	## - `origins`: which pages may connect. A browser lets every page on the
	##   internet open a WebSocket to this server, with the user's cookies, and
	##   names the page in the `Origin` header. `SameHost` accepts pages from the
	##   host and port of the request. Behind a proxy that changes `Host`, use
	##   `Only(["https://example.com"])`. Clients that are not browsers usually
	##   send no `Origin`, and are accepted.
	UpgradeOptions := {
		protocols : List(Str) ?? [],
		origins : [SameHost, Any, Only(List(Str))] ?? SameHost,
		write_timeout : Duration ?? Duration.seconds(30),
		keep_alive : KeepAlive ?? Every(Duration.seconds(30)),
		max_message_bytes : U64 ?? 1_048_576,
		close_timeout : Duration ?? Duration.seconds(5),
	}

	## Connect to a `ws://` or `wss://` URL.
	##
	## - `BadUrl`, `BadHeader`, `BadPem`: an argument is wrong, and nothing was
	##   sent. A header may not contain a line end, or be one that the handshake
	##   sets. `BadHeader` has its name, and for a subprotocol that is not a token,
	##   `Sec-WebSocket-Protocol`.
	## - `TcpErr`, `TlsErr`: as from `Tcp.connect_tls!`. `TcpErr(TimedOut)` is
	##   `connect_timeout`.
	## - `Refused`: the server answered with this HTTP status, such as 401 or 404.
	##   Redirects are not followed. `body` has at most the first 64 KiB that came
	##   within `connect_timeout`, with replacements for what is not UTF-8. It is
	##   `""` if the answer has no `Content-Length`.
	## - `HandshakeFailed(why)`: the answer was not that of a WebSocket server.
	connect! : Str, ConnectOptions => Try(WebSocket, [BadUrl(Str), BadHeader(Str), BadPem(Str), TcpErr(IOErr), TlsErr(Tls.Err), RandomErr(IOErr), Refused({ status : U16, body : Str }), HandshakeFailed(Str), Interrupted])
	connect! = |address, options| {
		started = Monotonic.now!()
		url = check_url(address)?
		check_headers(options.headers)?
		if !options.protocols.all(is_token) {
			return Err(BadHeader("Sec-WebSocket-Protocol"))
		}
		request = { url, key: random_key!()?, protocols: options.protocols, headers: options.headers }
		head = match Handshake.client_request(request) {
			Ok(text) => text
			Err(BadKey(_)) => crash "WebSocket.connect!: the key has 16 bytes"
		}

		host = url.host.drop_prefix("[").drop_suffix("]")
		timeouts = { connect_timeout: options.connect_timeout, io_timeout: options.connect_timeout }
		tcp =
			if url.secure {
				Tcp.connect_tls!(host, url.port, { connect_timeout: options.connect_timeout, io_timeout: options.connect_timeout, tls: { trust: options.trust } })?
			} else {
				Tcp.connect!(host, url.port, timeouts)?
			}
		tcp.with_timeout(options.connect_timeout.minus(started.elapsed!())).write_utf8!(head)?
		answer = read_head!(tcp, options.connect_timeout, started)?
		status = status_of(answer.head)?
		if status != 101 {
			body = read_body!(tcp, options.connect_timeout, started, answer.rest, body_length(status, answer.head))?
			return Err(Refused({ status, body: Str.from_utf8_lossy(body) }))
		}
		agreed = Handshake.check_response(answer.head, request).map_err(|Refused(why)| HandshakeFailed(why))?

		settings = { write_timeout: options.write_timeout, keep_alive: options.keep_alive, max_message_bytes: options.max_message_bytes, close_timeout: options.close_timeout }
		Ok(open!(tcp, Client, agreed.protocol, settings, answer.rest))
	}

	## The reply that turns `request` into a WebSocket and gives it to `use!`,
	## for `HttpServer.start!`.
	##
	## The connection is closed when `use!` returns: with code 1000 after
	## `Ok({})`. After an error other than `Closed`, `Interrupted` and `Canceled`,
	## the code is 1011, and the error is written to stderr. So `use!` can use `?`
	## on every call.
	##
	## `use!` may run for as long as it likes. Under `HttpServer.serve!`, which
	## answers one request at a time, it would hold up all others.
	##
	## A request that does not ask for a WebSocket gets `400`, `405` or `426`, and
	## one from a page that `origins` does not allow gets `403`. `use!` does not
	## run then. To refuse a client for a reason of your own, such as a missing
	## login, reply with `Respond` instead.
	upgrade : Request, UpgradeOptions, (WebSocket => Try({}, [Closed(Closure), Canceled, Interrupted, ..e])) -> HttpServer.Reply
	upgrade = |request, options, use!| {
		asked = match parse_request(request) {
			Ok(parsed) => parsed
			Err(Rejected({ status, why })) => {
				refusal = HttpServer.text(status, "${why}\n")
				return Respond(if (status == 426) refusal.add_header("Sec-WebSocket-Version", "13") else refusal)
			}
		}
		if !origin_allowed(options.origins, asked) {
			return Respond(HttpServer.text(403, "This page may not connect here.\n"))
		}
		chosen = Handshake.choose_protocol(asked, options.protocols)
		switching =
			Response.from_status(101)
				.add_header("Upgrade", "websocket")
				.add_header("Sec-WebSocket-Accept", Handshake.accept_key(asked.key))
		response = if (chosen == "") switching else switching.add_header("Sec-WebSocket-Protocol", chosen)
		settings = { write_timeout: options.write_timeout, keep_alive: options.keep_alive, max_message_bytes: options.max_message_bytes, close_timeout: options.close_timeout }
		Upgrade(
			response,
			|tcp| {
				ws = open!(tcp, Server, chosen, settings, [])
				match use!(ws) {
					Ok({}) => ws.close!()
					Err(Closed(_)) => Ok({})
					Err(Interrupted) | Err(Canceled) => Err(Interrupted)
					Err(other) => {
						Stderr.line!("WebSocket ${HttpServer.path(request)} failed: ${one_line(Str.inspect(other))}") ?? {}
						finish!(ws, 1011, "")
					}
				}
			},
		)
	}

	## Render the connection for inspection.
	to_inspect : WebSocket -> Str
	to_inspect = |_| "WebSocket(<opaque>)"

	## The subprotocol that both sides agreed on, or `""`.
	protocol : WebSocket -> Str
	protocol = |ws| ws.protocol

	## Send a message. This returns once the system has taken all of it, which
	## does not mean that the peer has read it.
	##
	## A peer that does not read makes this wait, up to `write_timeout`. To send
	## to many clients, give each a task and a queue, so that a slow one does not
	## hold up the others.
	send! : WebSocket, Message => Try({}, [Closed(Closure), Interrupted])
	send! = |ws, message| {
		frame = match message {
			Text(text) => Frame.text(text)
			Binary(bytes) => Frame.binary(bytes)
		}
		# Before it is our turn, so that other tasks do not wait for the masking.
		bytes = encode!(ws, frame)?
		turn = ws.cell.update_when!(
			NoTimeout,
			|state|
				match may_send(state) {
					Err(closure) => Ok((state, Err(Closed(closure))))
					Ok({}) if state.writing => Err(NotYet)
					Ok({}) => Ok(({ ..state, writing: True }, Ok({})))
				},
		)
		match turn {
			Ok(result) => result?
			Err(Interrupted) => return Err(Interrupted)
			Err(TimedOut) => crash "WebSocket.send!: there is no timeout"
		}
		write!(ws, bytes)?
		write_queued!(ws)
	}

	## Send a text message.
	send_text! : WebSocket, Str => Try({}, [Closed(Closure), Interrupted])
	send_text! = |ws, text| send!(ws, Text(text))

	## Send a binary message.
	send_bytes! : WebSocket, List(U8) => Try({}, [Closed(Closure), Interrupted])
	send_bytes! = |ws, bytes| send!(ws, Binary(bytes))

	## Wait for the next message.
	receive! : WebSocket => Try(Message, [Closed(Closure), Interrupted])
	receive! = |ws|
		match next!(ws, NoTimeout) {
			Ok(message) => Ok(message)
			Err(Closed(closure)) => Err(Closed(closure))
			Err(Interrupted) => Err(Interrupted)
			Err(TimedOut) => crash "WebSocket.receive!: there is no timeout"
		}

	## Like [`receive!`](#WebSocket.receive!), but wait no longer than `timeout`.
	## After `TimedOut` nothing is lost, and the connection goes on.
	receive_within! : WebSocket, Duration => Try(Message, [Closed(Closure), Interrupted, TimedOut])
	receive_within! = |ws, timeout| next!(ws, After(timeout))

	## The messages as they come, until the connection ends.
	##
	## If the peer closed with code 1000 or 1001, or without a code, or if this
	## side closed, the stream just ends. Otherwise its last item is
	## `Err(Closed(closure))`. `Err(Interrupted)` is a last item too, and the
	## connection stays usable.
	##
	## ```roc
	## for! message in ws.messages() {
	##     handle!(message?)?
	## }
	## ```
	messages : WebSocket -> Stream(Try(Message, [Closed(Closure), Interrupted]))
	messages = |ws|
		Stream.custom(
			Receiving(ws),
			Err(Unknown),
			|state|
				match state {
					Finished => Err(NoMore)
					Receiving(current) =>
						match receive!(current) {
							Ok(message) => Ok((Ok(message), Receiving(current)))
							Err(Closed(closure)) if is_normal(closure) => Err(NoMore)
							Err(Closed(closure)) => Ok((Err(Closed(closure)), Finished))
							Err(Interrupted) => Ok((Err(Interrupted), Finished))
						}
				},
		)

	## Say goodbye with code 1000, and wait for the peer to answer. Messages that
	## still come go to `receive!`. A connection that has ended is `Ok({})`.
	##
	## This takes no longer than the option `close_timeout`, and gives up earlier
	## if the peer sends more than `max_message_bytes` instead of an answer. With
	## `Duration.zero` it does not wait: it sends the Close if that is possible at
	## once.
	##
	## If another task is still sending when the time is over, no Close is sent,
	## and the connection counts as lost, with code 1006.
	close! : WebSocket => Try({}, [Interrupted])
	close! = |ws| finish!(ws, 1000, "")

	## Like [`close!`](#WebSocket.close!), with a code and a reason for the peer.
	##
	## Codes of your own are 4000 to 4999. `InvalidClose` is a code that may not
	## be sent, or a reason of more than 123 bytes, and leaves the connection
	## as it is.
	close_with! : WebSocket, U16, Str => Try({}, [InvalidClose, Interrupted])
	close_with! = |ws, code, reason|
		if can_close_with(code, reason) {
			finish!(ws, code, reason)
		} else {
			Err(InvalidClose)
		}
}

Settings : { write_timeout : Duration, keep_alive : [Off, Every(Duration)], max_message_bytes : U64, close_timeout : Duration }

End : { code : U16, reason : Str, clean : Bool, by : [Peer, Us, Transport] }

# What the tasks that use a connection share.
#
# At most one task reads the socket and at most one writes to it: the one that
# has set `reading` or `writing`. It must unset it, whatever happens. A task that
# reads never waits for one that writes, or two peers that both send could wait
# for each other: it leaves its frame in `queued`, and the writer sends that too.
State : {
	machine : Protocol,
	inbox : List([Text(Str), Binary(List(U8))]),
	end : [Open, Ended(End)],
	# The answer to the peer's Close, until all messages before it have been
	# received. Until then answers to them can still be sent.
	held : List(Frame),
	queued : List(Frame),
	reading : Bool,
	writing : Bool,
	# When something last came, and whether a ping was sent since.
	heard : Monotonic,
	pinged : [NotPinged, PingedAt(Monotonic)],
}

# No read waits longer, so that every reader soon sees that the connection has
# ended.
longest_read : Duration
longest_read = Duration.seconds(5)

# The host does not even try with a timeout of zero.
shortest_try : Duration
shortest_try = Duration.millis(1)

max_head : U64
max_head = 65_536

max_body : U64
max_body = 65_536

# A connection after the handshake. `rest` came right behind it.
open! : Tcp.Connection, [Client, Server], Str, Settings, List(U8) => WebSocket
open! = |tcp, role, protocol, settings, rest| {
	state = {
		machine: Protocol.new(role, settings.max_message_bytes),
		inbox: [],
		end: Open,
		held: [],
		queued: [],
		reading: False,
		writing: False,
		heard: Monotonic.now!(),
		pinged: NotPinged,
	}
	ws = WebSocket.{ tcp: tcp.with_timeout(settings.write_timeout), cell: Shared.new!(feed(state, rest)), role, protocol, settings }
	# If this fails, the next call tells.
	_ = write_queued_if_free!(ws)
	ws
}

# ---------------------------------------------------------------- receiving

next! : WebSocket, [NoTimeout, After(Duration)] => Try([Text(Str), Binary(List(U8))], [Closed(End), Interrupted, TimedOut])
next! = |ws, timeout| {
	started = Monotonic.now!()
	var $has_read = False
	while True {
		left = left!(timeout, started)
		# A cell and a socket are tried once more when no time is left.
		is_over = $has_read and left == After(Duration.zero)
		turn = ws.cell.update_when!(
			left,
			|state|
				match state.inbox {
					[message, .. as rest] => Ok(({ ..state, inbox: rest }, Got(message)))
					[] =>
						match state.end {
							Ended(closure) => Ok(({ ..state, held: [], queued: state.queued.concat(state.held) }, Stop(closure)))
							Open if state.reading or is_over => Err(NotYet)
							Open => Ok(({ ..state, reading: True }, Read(state.pinged, state.heard)))
						}
				},
		)?
		match turn {
			Got(message) => return Ok(message)
			Stop(closure) => {
				match write_queued_if_free!(ws) {
					Err(Interrupted) => return Err(Interrupted)
					_ => return Err(Closed(closure))
				}
			}
			Read(pinged, heard) => {
				_ = read!(ws, pinged, heard, left)?
				$has_read = True
			}
		}
	}
}

left! : [NoTimeout, After(Duration)], Monotonic => [NoTimeout, After(Duration)]
left! = |timeout, started|
	match timeout {
		NoTimeout => NoTimeout
		After(duration) => After(duration.minus(started.elapsed!()))
	}

# Read once, for the task that has set `reading`, and return how many bytes came.
# An end of the connection is not an error here: it is in the state afterwards.
read! : WebSocket, [NotPinged, PingedAt(Monotonic)], Monotonic, [NoTimeout, After(Duration)] => Try(U64, [Interrupted])
read! = |ws, pinged, heard, timeout| {
	quiet_since = match pinged {
		NotPinged => heard
		PingedAt(at) => at
	}
	until_ping = match ws.settings.keep_alive {
		Off => longest_read
		Every(interval) => interval.minus(quiet_since.elapsed!())
	}
	limit = match timeout {
		NoTimeout => longest_read
		After(duration) => shortest(duration, longest_read)
	}
	count = match ws.tcp.with_timeout(longest(shortest(until_ping, limit), shortest_try)).read_up_to!(65_536) {
		Ok(bytes) => {
			now = Monotonic.now!()
			ws.cell.update!(|state| ({ ..feed(state, bytes), reading: False, heard: now, pinged: NotPinged }, {}))
			bytes.len()
		}
		Err(EndOfInput) => {
			ws.cell.update!(|state| ({ ..lose(state, "the peer ended the connection without a Close frame"), reading: False }, {}))
			0
		}
		Err(Interrupted) => {
			ws.cell.update!(|state| ({ ..state, reading: False }, {}))
			return Err(Interrupted)
		}
		Err(TcpErr(TimedOut)) => {
			now = Monotonic.now!()
			ws.cell.update!(|state| ({ ..keep_alive(state, ws.settings.keep_alive, now), reading: False }, {}))
			0
		}
		Err(TcpErr(err)) => {
			ws.cell.update!(|state| ({ ..lose(state, IOErr.to_str(err)), reading: False }, {}))
			0
		}
	}
	match write_queued_if_free!(ws) {
		Err(Interrupted) => Err(Interrupted)
		_ => Ok(count)
	}
}

# After a read that got nothing.
keep_alive : State, [Off, Every(Duration)], Monotonic -> State
keep_alive = |state, setting, now|
	match (setting, state.pinged) {
		(Every(interval), PingedAt(at)) if now.since(at) >= interval => lose(state, "the peer did not answer a ping")
		(Every(interval), NotPinged) if now.since(state.heard) >= interval =>
			if state.machine.is_open() {
				{ ..state, pinged: PingedAt(now), queued: state.queued.append(Frame.ping([])) }
			} else {
				# No ping may follow a Close. Without this, every read would be the shortest.
				{ ..state, heard: now }
			}
		_ => state
	}

# What received bytes do.
feed : State, List(U8) -> State
feed = |state, bytes| {
	{ machine, .. } = state
	(after, events) = machine.receive(bytes)
	events.fold(
		{ ..state, machine: after },
		|now, event|
			match event {
				Message(message) => { ..now, inbox: now.inbox.append(message) }
				Write(frame) if frame.opcode == Close and closed_by_peer(after) and !now.inbox.is_empty() => { ..now, held: [frame] }
				Write(frame) => { ..now, queued: now.queued.append(frame) }
				Closed(closure) => { ..now, end: Ended(closure) }
				Ping(_) | Pong(_) => now
			},
	)
}

closed_by_peer : Protocol -> Bool
closed_by_peer = |machine|
	match machine.closure() {
		Ok(closure) => closure.by == Peer
		Err(NotDone) => False
	}

# The connection is of no more use. An end that is known already stays.
lose : State, Str -> State
lose = |state, why| {
	end = match state.end {
		Ended(closure) => closure
		Open =>
			match state.machine.closing() {
				Ok({ code, reason }) => { code, reason, clean: False, by: Us }
				Err(NotClosing) => { code: 1006, reason: why, clean: False, by: Transport }
			}
	}
	{ ..state, end: Ended(end), held: [], queued: [] }
}

# ---------------------------------------------------------------- sending

may_send : State -> Try({}, End)
may_send = |state|
	if !state.held.is_empty() {
		Ok({})
	} else {
		match state.end {
			Ended(closure) => Err(closure)
			Open =>
				match state.machine.closing() {
					Ok({ code, reason }) => Err({ code, reason, clean: False, by: Us })
					Err(NotClosing) => Ok({})
				}
		}
	}

encode! : WebSocket, Frame => Try(List(U8), [Closed(End)])
encode! = |ws, frame| {
	masking = match ws.role {
		Server => Unmasked
		Client =>
			match Random.seed_u32!() {
				Ok(key) => Masked(bytes_of(key.to_u64(), 4))
				Err(RandomErr(err)) => return Err(Closed(give_up!(ws, "no random bytes: ${IOErr.to_str(err)}")))
			}
	}
	match Frame.encode(frame, masking) {
		Ok(bytes) => Ok(bytes)
		Err(_) => crash "WebSocket: a frame that cannot be encoded"
	}
}

# Write, for the task that has set `writing`, which stays set.
write! : WebSocket, List(U8) => Try({}, [Closed(End), Interrupted])
write! = |ws, bytes|
	match ws.tcp.write_bytes!(bytes) {
		Ok({}) => Ok({})
		Err(Interrupted) => {
			# Part of a frame may be out, so nothing can follow it.
			_ = stop_writing!(ws, "a task was canceled or interrupted while it sent")
			Err(Interrupted)
		}
		Err(TcpErr(TimedOut)) => Err(Closed(stop_writing!(ws, "the peer did not read for too long")))
		Err(TcpErr(err)) => Err(Closed(stop_writing!(ws, IOErr.to_str(err))))
	}

stop_writing! : WebSocket, Str => End
stop_writing! = |ws, why| {
	closure = give_up!(ws, why)
	ws.cell.update!(|state| ({ ..state, writing: False }, {}))
	closure
}

give_up! : WebSocket, Str => End
give_up! = |ws, why|
	ws.cell.update!(
		|state| {
			lost = lose(state, why)
			closure = match lost.end {
				Ended(end) => end
				Open => crash "WebSocket: a lost connection has ended"
			}
			(lost, closure)
		},
	)

# Send what is queued, for the task that has set `writing`, and unset it.
write_queued! : WebSocket => Try({}, [Closed(End), Interrupted])
write_queued! = |ws| {
	while True {
		frames = ws.cell.update!(
			|state|
				if state.queued.is_empty() {
					({ ..state, writing: False }, [])
				} else {
					({ ..state, queued: [] }, state.queued)
				},
		)
		if frames.is_empty() {
			return Ok({})
		}
		# One write, so that one timeout bounds all of it.
		var $bytes = []
		for frame in frames {
			$bytes = $bytes.concat(encode!(ws, frame)?)
		}
		write!(ws, $bytes)?
	}
}

# If another task is writing, it sends what is queued.
write_queued_if_free! : WebSocket => Try({}, [Closed(End), Interrupted])
write_queued_if_free! = |ws| {
	mine = ws.cell.update!(
		|state|
			if state.writing or state.queued.is_empty() {
				(state, False)
			} else {
				({ ..state, writing: True }, True)
			},
	)
	if (mine) write_queued!(ws) else Ok({})
}

# ---------------------------------------------------------------- closing

finish! : WebSocket, U16, Str => Try({}, [Interrupted])
finish! = |ws, code, reason| {
	started = Monotonic.now!()
	turn = ws.cell.update_when!(
		After(ws.settings.close_timeout),
		|state|
			if !state.held.is_empty() {
				# The peer has closed, and this side answers.
				Ok(({ ..state, held: [], queued: state.queued.concat(state.held) }, Answer))
			} else if may_send(state).is_err() {
				Ok((state, Nothing))
			} else if state.writing {
				Err(NotYet)
			} else {
				match state.machine.close(code, reason) {
					# Nothing may follow a Close, so queued pongs are dropped.
					Ok((machine, frame)) => Ok(({ ..state, machine, queued: [], writing: True }, Say(frame)))
					Err(_) => crash "WebSocket: a close that was checked"
				}
			},
	)
	left = ws.settings.close_timeout.minus(started.elapsed!())
	hurried = { ..ws, tcp: ws.tcp.with_timeout(longest(left, shortest_try)) }
	sent = match turn {
		Ok(Say(frame)) =>
			match encode!(hurried, frame) {
				Ok(bytes) =>
					match write!(hurried, bytes) {
						Ok({}) => write_queued!(hurried)
						Err(err) => Err(err)
					}
				Err(Closed(closure)) => Err(Closed(closure))
			}
		Ok(Answer) => write_queued_if_free!(hurried)
		Ok(Nothing) => Ok({})
		Err(Interrupted) => Err(Interrupted)
		# A Close now would cut the message of the other task in half.
		Err(TimedOut) => Err(Closed(give_up!(ws, "another task was still sending at the end of close_timeout")))
	}
	match sent {
		Ok({}) => wait_for_end!(ws, started)
		Err(Closed(_)) => Ok({})
		Err(Interrupted) => Err(Interrupted)
	}
}

# Wait for the peer's Close, until `close_timeout` after `started`. Another task
# may be the one that reads it.
#
# Nobody has to be in `receive!` to take the messages that are read here, so
# their size is limited too.
wait_for_end! : WebSocket, Monotonic => Try({}, [Interrupted])
wait_for_end! = |ws, started| {
	{ close_timeout, max_message_bytes, .. } = ws.settings
	var $count = 0
	while $count <= max_message_bytes and started.elapsed!() < close_timeout {
		turn = ws.cell.update_when!(
			left!(After(close_timeout), started),
			|state|
				match state.end {
					Ended(_) => Ok((state, Stop))
					Open if state.reading => Err(NotYet)
					Open => Ok(({ ..state, reading: True }, Read(state.pinged, state.heard)))
				},
		)
		match turn {
			Ok(Stop) => return Ok({})
			Ok(Read(pinged, heard)) => {
				$count = $count.plus_saturated(read!(ws, pinged, heard, left!(After(close_timeout), started))?)
			}
			Err(Interrupted) => return Err(Interrupted)
			Err(TimedOut) => {}
		}
	}
	_ = give_up!(ws, "")
	Ok({})
}

can_close_with : U16, Str -> Bool
can_close_with = |code, reason| Protocol.new(Server, 0).close(code, reason).is_ok()

# Whether a loop over the messages has nothing to report.
is_normal : End -> Bool
is_normal = |closure|
	match closure.by {
		Peer => [1000, 1001, 1005].contains(closure.code)
		# With these codes `Protocol` refuses what the peer sent.
		Us => closure.clean or ![1002, 1007, 1009].contains(closure.code)
		Transport => False
	}

# ---------------------------------------------------------------- handshake

random_key! : () => Try(List(U8), [RandomErr(IOErr)])
random_key! = || {
	first = Random.seed_u64!()?
	second = Random.seed_u64!()?
	Ok(bytes_of(first, 8).concat(bytes_of(second, 8)))
}

# The lowest `count` bytes of a number.
bytes_of : U64, U64 -> List(U8)
bytes_of = |number, count| {
	var $left = number
	var $bytes = []
	for _ in 0..<count {
		$bytes = $bytes.append($left.to_u8_wrap())
		$left = $left // 256
	}
	$bytes
}

# The head of the server's answer, and what came behind it.
read_head! : Tcp.Connection, Duration, Monotonic => Try({ head : Str, rest : List(U8) }, [HandshakeFailed(Str), Interrupted, TcpErr(IOErr)])
read_head! = |tcp, timeout, started| {
	var $have = []
	while $have.len() <= max_head {
		bytes = match tcp.with_timeout(timeout.minus(started.elapsed!())).read_up_to!(16_384) {
			Ok(some) => some
			Err(EndOfInput) => return Err(HandshakeFailed("the server ended the connection"))
			Err(Interrupted) => return Err(Interrupted)
			Err(TcpErr(err)) => return Err(TcpErr(err))
		}
		from = $have.len().minus_saturated(3)
		$have = $have.concat(bytes)
		match Handshake.head_end($have, from) {
			Ok(end) =>
				return match Str.from_utf8($have.take_first(end)) {
					Ok(head) => Ok({ head, rest: $have.drop_first(end) })
					Err(_) => Err(HandshakeFailed("the head of the answer is not UTF-8"))
				}
			Err(NotFound) => {}
		}
	}
	Err(HandshakeFailed("the head of the answer is longer than ${max_head.to_str()} bytes"))
}

# The bytes of the body to read, or 0 if its length is not known.
body_length : U16, Str -> U64
body_length = |status, head| {
	fields = head.split_on("\r\n").drop_first(1).map(
		|line| {
			{ before, after } = line.split_first(":") ?? { before: line, after: "" }
			(before.with_ascii_lowercased(), after.trim())
		},
	)
	is_chunked = fields.any(|(name, _)| name == "transfer-encoding")
	lengths = fields.keep_if(|(name, _)| name == "content-length").map(|(_, value)| value)
	# These have no body, whatever their headers say.
	is_empty = status < 200 or status == 204 or status == 304
	match lengths {
		[length] if !is_chunked and !is_empty => U64.from_str(length) ?? 0
		_ => 0
	}
}

# The body of a refusal, of which `have` came with the head. The status is worth
# more than the body, so if the rest does not come, this is what did.
read_body! : Tcp.Connection, Duration, Monotonic, List(U8), U64 => Try(List(U8), [Interrupted])
read_body! = |tcp, timeout, started, have, length| {
	wanted = if (length < max_body) length else max_body
	var $body = have
	while $body.len() < wanted {
		match tcp.with_timeout(timeout.minus(started.elapsed!())).read_up_to!(wanted - $body.len()) {
			Ok(bytes) => {
				$body = $body.concat(bytes)
			}
			Err(Interrupted) => return Err(Interrupted)
			Err(EndOfInput) | Err(TcpErr(_)) => break
		}
	}
	Ok($body.take_first(wanted))
}

status_of : Str -> Try(U16, [HandshakeFailed(Str)])
status_of = |head|
	match head.split_on(" ") {
		[version, status, ..] if version.starts_with("HTTP/1.") => U16.from_str(status.split_on("\r").first() ?? "").map_err(|_| HandshakeFailed("the answer has no status"))
		_ => Err(HandshakeFailed("the answer is not HTTP"))
	}

# `Handshake.parse_url` accepts a line end, which would add a header.
check_url : Str -> Try(Handshake.Url, [BadUrl(Str)])
check_url = |address|
	if address.to_utf8().any(|byte| byte <= 32 or byte == 127) {
		Err(BadUrl("a space or a control character in the URL"))
	} else {
		match Handshake.parse_url(address) {
			Ok(url) => Ok(url)
			Err(BadUrl(why)) => Err(BadUrl(why))
		}
	}

check_headers : List((Str, Str)) -> Try({}, [BadHeader(Str)])
check_headers = |headers|
	match headers.find_first(|(name, value)| !is_token(name) or is_reserved(name) or !is_value(value)) {
		Ok((name, _)) => Err(BadHeader(name))
		Err(NotFound) => Ok({})
	}

is_reserved : Str -> Bool
is_reserved = |name| {
	lower = name.with_ascii_lowercased()
	lower.starts_with("sec-websocket-") or ["host", "upgrade", "connection", "content-length", "transfer-encoding"].contains(lower)
}

is_value : Str -> Bool
is_value = |value| value.to_utf8().all(|byte| byte == '\t' or (byte >= 32 and byte != 127))

# RFC 9110 section 5.6.2.
is_token : Str -> Bool
is_token = |text|
	!text.is_empty()
		and text.to_utf8().all(
			|byte|
				(byte >= 'a' and byte <= 'z')
					or (byte >= 'A' and byte <= 'Z')
					or (byte >= '0' and byte <= '9')
					or "!#$%&'*+-.^_`|~".to_utf8().contains(byte),
		)

parse_request : Request -> Try(Handshake.Upgrade, [Rejected({ status : U16, why : Str })])
parse_request = |request| {
	# The server has checked the headers, so none has a line end.
	lines = request.headers().map(|{ name, value }| "${name}: ${value}")
	Handshake.parse_upgrade("${request.method_str()} ${request.uri()} HTTP/1.1\r\n${Str.join_with(lines, "\r\n")}\r\n\r\n")
}

origin_allowed : [SameHost, Any, Only(List(Str))], Handshake.Upgrade -> Bool
origin_allowed = |origins, asked| {
	sent = asked.headers.keep_if(|(name, _)| name == "origin").map(|(_, value)| value.with_ascii_lowercased())
	match origins {
		Any => True
		Only(allowed) => sent.all(|origin| allowed.any(|one| one.with_ascii_lowercased() == origin))
		SameHost => {
			host = asked.host.with_ascii_lowercased()
			sent.all(|origin| origin == "http://${host}" or origin == "https://${host}")
		}
	}
}

# An error can quote the client, which must not be able to fake lines.
one_line : Str -> Str
one_line = |text| text.replace_each("\\", "\\\\").replace_each("\n", "\\n").replace_each("\r", "\\r").replace_each("\u(1b)", "\\e")

shortest : Duration, Duration -> Duration
shortest = |a, b| if (a < b) a else b

longest : Duration, Duration -> Duration
longest = |a, b| if (a < b) b else a

expect one_line("a\r\nb\\") == "a\\r\\nb\\\\"
expect bytes_of(0x0102, 4) == [2, 1, 0, 0]
expect status_of("HTTP/1.1 404 Not Found\r\n\r\n") == Ok(404)
expect status_of("HTTP/1.0 200\r\n\r\n") == Ok(200)
expect status_of("SSH-2.0-x\r\n\r\n").is_err()
expect body_length(404, "HTTP/1.1 404 X\r\nA: b\r\ncontent-LENGTH: 12 \r\n\r\n") == 12
expect body_length(404, "HTTP/1.1 404 X\r\n\r\n") == 0
expect body_length(404, "HTTP/1.1 404 X\r\nContent-Length: -1\r\n\r\n") == 0
expect body_length(404, "HTTP/1.1 404 X\r\nContent-Length: 5\r\nTransfer-Encoding: chunked\r\n\r\n") == 0
expect body_length(304, "HTTP/1.1 304 X\r\nContent-Length: 5\r\n\r\n") == 0
expect check_url("wss://example.com/a?b").is_ok()
expect check_url("ws://example.com/a\r\nEvil: 1").is_err()
expect check_headers([("Authorization", "Bearer x"), ("Cookie", "a=b; c=\t")]) == Ok({})
expect check_headers([("X", "a\nb")]) == Err(BadHeader("X"))
expect check_headers([("Sec-WebSocket-Key", "x")]) == Err(BadHeader("Sec-WebSocket-Key"))
expect is_normal({ code: 1001, reason: "", clean: True, by: Peer })
expect !is_normal({ code: 4000, reason: "", clean: True, by: Peer })
expect is_normal({ code: 1000, reason: "", clean: False, by: Us })
expect !is_normal({ code: 1009, reason: "", clean: False, by: Us })
expect !is_normal({ code: 1006, reason: "", clean: False, by: Transport })
expect can_close_with(4999, "") and !can_close_with(1005, "")
