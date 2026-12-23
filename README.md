# roc-basic-cli-websocket, for the basic-cli fork

> A fork of [roc-basic-cli-websocket](https://github.com/Karakatiza666/roc-basic-cli-websocket) 0.0.6
> that adds `WsClient.when_ready` and `WsClient.receive_ready!`. It lives on the `websocket` branch of
> [Karakatiza666/basic-cli](https://github.com/Karakatiza666/basic-cli/tree/websocket), is released there under
> `websocket-X.Y.Z-net.N` tags, and needs that fork's basic-cli release named below.

WebSocket clients and servers for [basic-cli](https://github.com/roc-lang/basic-cli),
built on [roc-websocket](https://github.com/Karakatiza666/roc-websocket) 0.0.9.
Use it in a command-line program to talk to a WebSocket server (`WsClient`, over
`ws://` and `wss://`) or to be one (`WsServer`, over `ws://`).

Version 0.0.7-net.1 needs basic-cli 0.30.0-net.1 of the fork, for `Wait`.

```roc
app [main!] {
	pf: platform "https://github.com/Karakatiza666/basic-cli/releases/download/0.30.0-net.1/FpdNLYzK8haJVpDQyyXBVXhZoAc6McMogLc1FrPa4iyX.tar.zst",
	ws: "https://github.com/Karakatiza666/roc-websocket/releases/download/0.0.9/6x7K92Jb2rHE9oVei1DSqTwfjNm9UBwzF2ewEkpBKH62.tar.zst",
	cli_ws: "https://github.com/Karakatiza666/basic-cli/releases/download/websocket-0.0.7-net.1/9udkEg5F6yPsRZbZFk6Ksxx1vwcWZkndN36uFjzjw5ym.tar.zst",
}

import pf.OsStr
import pf.Stdout
import ws.Ws
import cli_ws.WsClient

main! : List(OsStr) => Try({}, _)
main! = |_args| {
	opened = WsClient.connect!({ url: "ws://127.0.0.1:9001/", protocols: ["echo"] })?
	sent = opened.conn.send!(Text("hi"))?
	(conn, reply) = sent.receive!()?
	_ = Ws.close_and_wait!(WsClient.ops, conn, 1000, "")?
	Stdout.line!(Str.inspect(reply))
}
```

The app must name exactly the platform URL above (one platform per build).
Each call returns the updated connection: keep using the newest one.

## API

- `WsClient.connect! : Ws.ConnectRequest => Try(Ws.Opened(WsClient.Conn), WsClient.Error)`:
  `ws://` or `wss://` (see "wss:// (TLS)").
- `WsClient.connect_with! : Ws.ConnectRequest, WsClient.Options => ...`, the same with
  the platform's timeouts. `WsClient.Options = { connect_timeout ?: Duration, read_timeout ?: Duration, write_timeout ?: Duration }`
  (`Duration` is `pf.Duration`; defaults 5 s, 30 s, 30 s). `connect_timeout` bounds the
  whole connect: the name lookup, the Tcp connect and, for `wss://`, the TLS handshake.
- `WsClient.Conn = Client.Conn(WsClient.Link, WsClient.Errors)`, with the methods
  `send!`, `receive!`, `poll!`, `close!`, `ping!`, `pong!`, `send_frame!`,
  `receive_frame!`.
- `WsClient.receive_within! : WsClient.Conn, U64 => Try((WsClient.Conn, [Message(Ws.Message), TimedOut]), WsClient.Error)`,
  the next message or `TimedOut` `ms` milliseconds after the call, whatever arrives meanwhile (`Ws.ReceiveWithin`).
- `WsClient.when_ready : WsClient.Conn, a -> Wait.Source(a)` and
  `WsClient.receive_ready! : WsClient.Conn => Try((WsClient.Conn, [Message(Ws.Message), Incomplete]), WsClient.Error)`,
  to wait for several connections, HTTP requests and times in one `Wait.first!`.
  Once a source is ready, `receive_ready!` takes the next message without waiting.
  See "Waiting for several things".
- `WsClient.ops`, the operations as a record (`Ws.Raw`, `Ws.Poll` and
  `Ws.ReceiveWithin`), for code generic over features such as
  `Ws.close_and_wait!`, `Ws.drive!`, `Ws.messages`.
- `WsClient.Errors = [Tcp(IOErr), Connect(IOErr), Entropy(IOErr), Interrupted]`, the
  platform's tags (`IOErr` is `pf.IOErr`); `WsClient.Error = Client.Error(WsClient.Errors)`
  is the whole error union. It has the shared tags of roc-websocket 0.0.8 as well:
  `BadUrl(Str)`, `Unsupported(Str)`, `TlsFailed(Ws.TlsFailure)` and `BadPem(Str)`
  (see "wss:// (TLS)").
- `WsClient.connect`, the `Ws.Connect` feature record.
- `WsClient.transport`, `WsClient.random_bytes!`: the parts.

Every error row is `[Closed(Ws.Closure), Closing, ..e]`: `Closed` once the
connection has ended, `Closing` from `send!` and the other senders after
`close!` while the closing handshake is under way (`receive!` still delivers the
messages on their way, then ends with `Closed`). `opened.extensions` is
`Reported(list)` (this client gives `Reported([])`) or `NotReported`.

## Waiting for several things

```roc
match Wait.first!([
	WsClient.when_ready($trades, Trades),
	WsClient.when_ready($news, News),
	Wait.after!(Duration.seconds(30), Quiet),
])? {
	Trades => {
		(conn, got) = WsClient.receive_ready!($trades)?
		$trades = conn
		# got is Message(message), or Incomplete: wait again
	}
	News => ...
	Quiet => ...
}
```

`examples/wait.roc` is a whole program, with an HTTP request (`Http.start!`) in the same wait.
`WsServer` has no such source yet.

## wss:// (TLS)

`WsClient.connect!` opens `wss://` URLs with `Tcp.connect_tls!`. The request
has an optional `tls` field (`Ws.TlsOptions`), which a `ws://` URL ignores.

```roc
ca_pem = Path.from_os_str(ca_file).read_bytes!()?
opened = WsClient.connect!({ url: "wss://chat.internal:8443/", tls: { trust: AddPem(ca_pem) } })?
```

| `tls.trust` | Server certificates accepted |
| --- | --- |
| `Default` (also no `tls`) | Those that chain to the WebPKI roots bundled in basic-cli. The operating system's store is not read. |
| `AddPem(bytes)` | The bundled roots and every `CERTIFICATE` in the PEM bytes (a private CA, a self-signed certificate). |
| `DangerAcceptInvalidCerts` | Any certificate for any name, expired or not. Development only. |

The server name is always the host of the URL: it is sent as SNI (not for an IP
address) and the certificate must be valid for it.

| Error | When |
| --- | --- |
| `BadUrl(Str)` | The URL is not a valid `ws://` or `wss://` URL. Nothing is sent. |
| `BadPem(Str)` | The bytes of `AddPem` have no certificate. Nothing is sent. |
| `TlsFailed({ host, reason, detail })` | The handshake failed. `reason` is `UnknownIssuer`, `Expired`, `NameMismatch` or `Other`; `detail` is rustls's text (for display only). |
| `Connect(IOErr)` | The Tcp connect failed, or `connect_timeout` passed (also during the handshake: `Connect(TimedOut)`). |
| `Tcp(IOErr)` | A read or write failed after the handshake, including a TLS failure (`Tcp(Other(_))`) and a peer that closes with no `close_notify`. |
| `Unsupported(Str)` | Not given by this adapter: basic-cli can apply every `trust`. |
| `Refused(Str)` | The server did not accept the upgrade. |

After the handshake a TLS connection is a `Tcp.Connection`: a read that times
out consumes nothing, so `poll!` and `receive_within!` mean what they mean over
`ws://`.

`WsServer` is `ws://` only: basic-cli has no TLS listener. To serve `wss://`,
terminate TLS in front of the server (a proxy that forwards the plain stream).

## Server

```roc
app [main!] {
	pf: platform "https://github.com/Karakatiza666/basic-cli/releases/download/0.30.0-net.1/FpdNLYzK8haJVpDQyyXBVXhZoAc6McMogLc1FrPa4iyX.tar.zst",
	ws: "https://github.com/Karakatiza666/roc-websocket/releases/download/0.0.9/6x7K92Jb2rHE9oVei1DSqTwfjNm9UBwzF2ewEkpBKH62.tar.zst",
	cli_ws: "https://github.com/Karakatiza666/basic-cli/releases/download/websocket-0.0.7-net.1/9udkEg5F6yPsRZbZFk6Ksxx1vwcWZkndN36uFjzjw5ym.tar.zst",
}

import pf.Duration
import pf.OsStr
import pf.Tcp
import cli_ws.WsServer

main! : List(OsStr) => Try({}, _)
main! = |_args| {
	listener = Tcp.listen!("127.0.0.1", 9002, Duration.seconds(5))?
	opened = WsServer.accept!(listener, { protocols: ["echo"] }, {})?
	(conn, message) = opened.conn.receive!()?
	conn2 = conn.send!(message)?
	_ = conn2.receive!()
	Ok({})
}
```

- `WsServer.accept! : Tcp.Listener, Ws.AcceptOptions, WsServer.Options => Try(Ws.Opened(WsServer.Conn), WsServer.Error)`:
  wait for a client, read its upgrade request, answer 101 with the first
  of `protocols` (the server's order of preference) that the client offered.
- `WsServer.read_request! : Tcp.Listener, WsServer.Options => Try(WsServer.Request, WsServer.Error)`,
  the two-step form. `WsServer.Request` is `Server.Request(WsServer.Link, WsServer.Errors)`
  of roc-websocket: `request.upgrade()` is a `Ws.Upgrade` (`resource`, `host`,
  offered `protocols`, `headers` with lowercased names), then
  `request.accept!(options)` or
  `request.refuse!({ status: 404, headers ?: ..., body ?: "..." })`, a
  `Ws.Refusal` with any final status from 200 to 599. The head is read with
  `handshake_timeout`; the request then carries the connection's `read_timeout`
  (`Server.Request.map_link`).
- `WsServer.Options = { accept_timeout ?: [NoTimeout, After(Duration)], handshake_timeout ?: Duration, read_timeout ?: Duration, write_timeout ?: Duration }`
  (defaults `NoTimeout`, 5 s, 30 s, 30 s). The request head must arrive within
  `handshake_timeout`; the connection's reads then use `read_timeout`.
- `WsServer.Conn = Server.Conn(WsServer.Link, WsServer.Errors)`, with the
  methods of `WsClient.Conn`; `WsServer.receive_within!`, `WsServer.ops`
  (`Server.Ops` and `Ws.ReceiveWithin`) and `WsServer.transport`, as for the client.
- `WsServer.Errors = [Tcp(IOErr), Accept(IOErr), ListenerClosed, Interrupted]`:
  `Accept(TimedOut)` is `accept_timeout` passing with no client (the listener
  can accept again). `WsServer.Error = Server.Error(WsServer.Errors)` adds
  `NotUpgrade(Str)` (a request that is not an upgrade, answered with 400, 405,
  426 or 431 already, or no whole request within `handshake_timeout`),
  `InvalidStatus(U16)` and the frame tags.
- `WsServer.serve! : Tcp.Listener, WsServer.Options, WsServer.Service(s), s => (s, Try({}, WsServer.Error))`
  serves one connection at a time with `Ws.drive!`.
  `WsServer.Service(s) = { route : Ws.Upgrade -> WsServer.Route, handlers : Ws.Handlers(s, WsServer.Conn, ...), stop : s -> Bool }`,
  `WsServer.Route = [Accept(Ws.AcceptOptions), Refuse(Ws.Refusal)]`.
- `WsServer.serve_many! : Tcp.Listener, WsServer.Options, WsServer.Service(s), U64, s => (s, Try({}, WsServer.Error))`
  serves several connections in turns, polling each for at most `slice`
  milliseconds (`receive_within!`). It does not use `Wait`, so a turn over `n` idle connections takes about `n` slices, and a
  new client's handshake holds the turn for up to `handshake_timeout`.

The handlers share one state `s`, and `on_close!` gets the connection as in
`Ws.Handlers` (`on_close! : s, conn, Ws.Closure => Try(s, ...)`). `serve!` and
`serve_many!` drop a client whose handshake fails and go on. Like `Ws.drive!`,
they return the state together with how the call ended: a failure of the
listener is a server that has already served connections, and the state they
left is what the program must save or report, so an error does not lose it.
`(state, ended) = WsServer.serve!(...)`, then `ended?` or a `match`. A
handler's `Err(Closed)` does not end a connection: its remaining messages
are delivered and `on_close!` runs. A reply to a message that arrived in the
same read as the client's Close is sent before the Close is echoed.

basic-cli's Tcp has no close: the socket closes when the last copy of it is
released. Once a call gives `Closed`, drop the connection (and the result of
`refuse!`), and the server closes the TCP connection, as RFC 6455 section
7.1.1 asks. `serve!` and `serve_many!` do.

## Mapping to basic-cli

| roc-websocket | basic-cli |
| --- | --- |
| `Ws.Bytes.write_bytes!` | `Tcp.Connection.write_bytes!`, bounded by `write_timeout` |
| `Ws.Bytes.read_up_to!` `Data(bytes)` | `Tcp.Connection.read_up_to!` |
| `End` | `Err(EndOfInput)` |
| `TimedOut` | `Err(TcpErr(TimedOut))` after `read_timeout` |
| `Ws.Random.random_bytes!` | `Random.seed_u64!`, 8 bytes per call |
| `Ws.Connect` | `Client.connect!` with `dial!`: `Tcp.connect!` for `ws://`, `Tcp.connect_tls!` for `wss://`, both with `connect_timeout` |
| `poll!` | `Ok(TimedOut)` when one read times out with no bytes (an idle deadline: any frame, a Ping included, restarts it) |
| `Ws.ReceiveWithin.receive_within!(c, ms)` | `Conn.map_link` puts a total deadline in the link, then `poll!`; `read_up_to!` reads with the time left and gives `TimedOut` when none is left |

## Timeouts

basic-cli's Tcp has per-connection timeouts: each read or write is bounded as
a whole. A read that times out consumes nothing and the connection keeps
every byte that arrived, so a timeout never loses data, even inside a frame.
`receive!` keeps waiting through `read_timeout`. `poll!` returns `TimedOut`
when one read passes `read_timeout` with no bytes, so a short `read_timeout`
(say 200 ms) makes `poll!` a cheap check. It is an idle deadline: any frame, a
Ping included, restarts it, so it cannot bound the wait for a data message
from a peer that pings.

`receive_within!(conn, ms)` is a total deadline (`Ws.ReceiveWithin`): `TimedOut`
comes `ms` milliseconds after the call, whatever arrives meanwhile. Ping, Pong
and partial frames do not extend it. The deadline lives in the link
(`Link.deadline`, set with `Client.Conn.map_link` of roc-websocket): each Tcp
read inside the call waits only for the time left, and `read_up_to!` gives
`TimedOut` itself once none is left. The connection's own `read_timeout` is not
changed. `TimedOut` loses nothing.

A write that times out may have sent a prefix of its bytes: it is the error
`Tcp(TimedOut)` and the connection should be dropped.

## Limitations

- **`serve_many!` does not use `Wait`.** It polls each
  connection in turn; latency grows with the number of idle connections.
- **`WsServer` is `ws://` only.** basic-cli has no TLS listener; terminate TLS in front.
- **TLS settings.** Only `trust` (`Default`, `AddPem`, `DangerAcceptInvalidCerts`): no client
  certificate, no pinning, no other server name than the host of the URL.
- **No cancellation.** A signal during a call is the error `Interrupted`.
- Randomness comes from `Random.seed_u64!`, the operating system's entropy
  source, as the key and the masks need.

## Changes

### 0.0.7-net.1

Added: `WsClient.when_ready` and `WsClient.receive_ready!`, on basic-cli 0.30.0-net.1 of the fork.
`WsClient.Link` gains the field `drained`, and `deadline` the tags `Once` and `Never`: code that builds
a link by hand must follow. `WsServer` did not change.

### 0.0.6

Added: `wss://` for `WsClient`, on roc-websocket 0.0.9 and basic-cli 0.29.0
(`Tcp.connect_tls!`). basic-cli 0.29.0 also checks cleanly on Roc nightlies from
2026-12-13, which report a warning in `Path.roc` of 0.28.1.

| Item | Change |
| --- | --- |
| `Ws.ConnectRequest` | New optional field `tls : { trust ?: Ws.Trust }` (roc-websocket 0.0.8). |
| `WsClient.connect!`, `connect_with!` | Open `wss://` with `Tcp.connect_tls!`. A `ws://` URL ignores `tls`. |
| `connect_timeout` | Also bounds the TLS handshake of `wss://` (basic-cli's rule). |
| Errors | `wss://` is no longer `Refused("wss:// needs TLS ...")`. New tags in `WsClient.Error`: `TlsFailed(Ws.TlsFailure)`, `BadPem(Str)`, `Unsupported(Str)` (never given by this adapter), `BadUrl(Str)`. A bad URL is `BadUrl`, no longer `Refused`: a `match` on `Refused` for a bad URL must change. `WsClient.Errors` is unchanged. |
| URL parsing | The adapter no longer parses URLs: `Client.connect!` does (roc-websocket 0.0.8). |
| `WsServer` | No change. Documented: no TLS listener, terminate TLS in front. |

| Dependency | Before | Now |
| --- | --- | --- |
| basic-cli | 0.28.1 | 0.29.0 |
| roc-websocket | 0.0.7 | 0.0.9 |
| Roc (`.roc-version`) | `nightly-2026-11-15-f25da45` | `nightly-2026-12-16-0107675` |

roc-basic-webserver-websocket 0.0.4 still uses roc-websocket 0.0.7. See the
rule under 0.0.5: every adapter of a program must use the same roc-websocket
version.

New e2e tests (`scripts/all_tests.sh --e2e`), against a local `wss://` echo
server with a self-signed certificate (`tests/echo_server.py` in TLS mode,
`tests/tls/`): `AddPem` opens; no `tls` gives `TlsFailed` with `UnknownIssuer`;
`DangerAcceptInvalidCerts` opens, also for another name; `AddPem` with a wrong
host gives `NameMismatch`; `AddPem` of bytes with no certificate gives `BadPem`;
a bad URL gives `BadUrl`; a `ws://` URL ignores `tls`; and, against
`tests/silent_server.py`, `connect_timeout` bounds the handshake
(`Connect(TimedOut)` after 500 ms).

### 0.0.5

No API changes.

| Dependency | Before | Now |
| --- | --- | --- |
| basic-cli | 0.27.0 | 0.28.1 |
| roc-websocket | 0.0.6 | 0.0.7 |
| Roc (`.roc-version`) | `nightly-2026-11-07-ad3a5d2` | `nightly-2026-11-15-f25da45` |

Roc nightlies from 2026-11-10 build every executable as PIE. The start code
of basic-cli 0.27.0 does not apply PIE relocations, so its programs crash at
start with those nightlies. basic-cli 0.28.0 and newer fix this.
Every adapter of a program must use the same roc-websocket version.
roc-basic-webserver-websocket 0.0.4 also uses roc-websocket 0.0.7.

### 0.0.4

No API changes.

| Dependency | Before | Now |
| --- | --- | --- |
| basic-cli | 0.26.0 | 0.27.0 |
| roc-websocket | 0.0.5 | 0.0.6 |
| Roc (`.roc-version`) | `nightly-2026-11-03-34bd006` | `nightly-2026-11-07-ad3a5d2` |

basic-cli 0.27.0 needs Roc `nightly-2026-11-06-34f137a` or newer.

### 0.0.3

Fixed: `WsClient.receive_within!` and `WsServer.receive_within!` are a total
deadline. In 0.0.2 `ms` was the Tcp read timeout of each read, and `poll!`
loops over reads with a Ping counting as progress, so a peer that pinged every
second kept `receive_within!(conn, 3000)` waiting for ever. Now `TimedOut`
comes `ms` milliseconds after the call (about 3.0 s in the e2e test, against a
peer that pings every second and sends no data). Ping, Pong and partial frames
do not extend it.

- `WsClient.Link` and `WsServer.Link` gain a field,
  `deadline : [Within(Monotonic, Duration), None]` (`None` outside
  `receive_within!`). Code that builds a link by hand must add it; the
  connection functions build it for you.
- `poll!`, `receive!`, `read_timeout` and `serve_many!` behave as before
  (`serve_many!` polls each connection with `receive_within!(conn, slice)`, now
  a total slice).
- New e2e tests (`scripts/all_tests.sh --e2e`): `tests/ping_server.py` against
  `client deadline`, and `tests/ping_client.py` against `server deadline`.
- Still roc-websocket 0.0.5 (`.roc-version` `nightly-2026-11-03-34bd006`).

### 0.0.2

The subprotocol follows the server's order of preference (roc-websocket 0.0.5).
Built on roc-websocket 0.0.5 (`.roc-version` is `nightly-2026-11-03-34bd006`;
basic-cli 0.26.0 works with it).

Added: the `WsServer` module (see Server): `accept!`, `read_request!`,
`receive_within!`, `ops`, `transport`, `Route`, `Service`, `serve!` and
`serve_many!`, with `examples/server.roc` and `tests/server_test.py`.

Breaking, from roc-websocket 0.0.5. `WsClient` itself did not change; these
affect code that runs handlers over a client connection:

- `Ws.Handlers`: `on_close!` gets the connection, `on_close! : s, c, Ws.Closure => Try(s, ...)`
  (`|state, closure|` becomes `|state, _conn, closure|`).
- `Ws.drive!` returns the state: `(state, ended) = Ws.drive!(WsClient.ops, conn, state, handlers)`,
  then `closure = ended?`. `drive!(...)?` no longer compiles.
- A handler's `Err(Closed)` no longer ends `Ws.drive!`; the rest of the messages
  is delivered and `on_close!` runs.
- The echo of the peer's Close is held until the messages read with it are
  delivered (both roles). An app that never reads again after the last message
  sends no echo.

### 0.0.1

The first release: a client over `pf.Tcp`, for roc-websocket 0.0.4 and
basic-cli 0.26.0, with `receive_within!`. Built with Roc `nightly-2026-10-12-2664a27` (the nightly
basic-cli 0.26.0 is built with) and tested on `nightly-2026-11-01-48d3369` (the pin in `.roc-version`).

## Checks

```sh
ROC=/path/to/roc scripts/all_tests.sh          # fmt, check
ROC=/path/to/roc scripts/all_tests.sh --e2e    # also a live run against tests/echo_server.py
```

`--e2e` also runs `examples/server.roc` (`one`, `many` and `raw` modes) against the
client example and `tests/server_test.py`, raw sockets and, when `$PYTHON` has the
`websockets` package, that independent client:
`PYTHON=/path/to/venv/bin/python ROC=/path/to/roc scripts/all_tests.sh --e2e`.

`--e2e` also runs the `wss://` cases (`client tls port case [cert.pem]`, `client tls-silent port`):
`tests/echo_server.py port cert.pem key.pem` serves TLS with the self-signed
certificate of `tests/tls/` (valid for the name `localhost`, 10 years; its key is
public test data), and `tests/silent_server.py` accepts connections and never
answers. Each server stops after at most 300 s (the silent one after 60 s).

`examples/client.roc` has `echo [port]` (the Python stdlib test server in `tests/`),
`slow [port]` (`poll!` across a 500 ms read timeout, then `receive_within!`), `deadline [port]` (a total `receive_within!` against `tests/ping_server.py`, which pings every second) and `surreal` (JSON `ping` and
`version` RPCs to SurrealDB at `ws://127.0.0.1:8000/rpc`; `--e2e` runs it when
SurrealDB answers on that port).

The release URL (`<hash>` above) is printed by `scripts/bundle.sh websocket-0.0.7-net.1` and in the
release notes of each [release](https://github.com/Karakatiza666/basic-cli/releases).

```sh
ROC=/path/to/roc scripts/bundle.sh websocket-0.0.7-net.1  # dist/<hash>.tar.zst and its release URL
ROC=/path/to/roc scripts/test_bundle.sh   # checks the examples against the bundle
```

### CI and releases of this fork

Nothing runs automatically on this branch: run the checks above before a release, then publish by hand (`bundle.sh` needs `zstd`).

```sh
ROC=/path/to/roc scripts/bundle.sh websocket-X.Y.Z-net.N
gh release create websocket-X.Y.Z-net.N dist/*.tar.zst -R Karakatiza666/basic-cli \
  --target "$(git rev-parse HEAD)" --prerelease --latest=false
```

`--prerelease --latest=false` keeps basic-cli's own release workflow from taking it for a version of basic-cli.

To bring the CI back:

- `.github/workflows/tests.yaml`: uncomment `push` and `pull_request`, with `branches: [websocket]` in place of `[main]`.
- `.github/workflows/release.yml`: uncomment `push`, and change the tag patterns and the check in "Check the tag" to
  `websocket-X.Y.Z-net.N`. Plain `X.Y.Z` tags belong to basic-cli. Give `gh release create` the option `--latest=false`,
  and `--prerelease` for every tag.

`tests.yaml` cannot be started by hand, because GitHub only offers workflows whose file is also on the default branch. Do not
start `release.yml` by hand on this branch: the name is that of basic-cli's own release workflow, and this one needs a tag.
