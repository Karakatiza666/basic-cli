# threaded-cli/websocket

WebSocket clients and servers for [threaded-cli](../README.md), as a Roc package.

```roc
app [main!] {
	pf: platform "https://github.com/Karakatiza666/threaded-cli/releases/download/threaded-cli-0.1.0/BCmVqSd2DEiQLAwuiZazASsWmxanNUMZqroN5UdS93h2.tar.zst",
	websocket: "https://github.com/Karakatiza666/threaded-cli/releases/download/websocket-0.1.0/websocket-4S43hDmeNh2iwHuoUovYHazxGRsgoHFT4Wyn4YkW8o3G.tar.zst",
}
```

The app must name exactly the platform release that the package was made for:

| websocket | threaded-cli | Targets |
| --- | --- | --- |
| `websocket-0.1.1` | `threaded-cli-0.1.0` | Linux x64 and ARM64, Windows x64 |
| `websocket-0.1.0` | `threaded-cli-0.1.0` | Linux x64 and ARM64, Windows x64 |

## Server

A WebSocket is one more reply of `HttpServer`, on the same port as your pages. Each connection has a task of its own:

```roc
server.start!(
	scope,
	|request|
		match HttpServer.path(request) {
			"/echo" => Ok(WebSocket.upgrade(request, {}, echo!))
			_ => Ok(ServeDir("public"))
		},
)

echo! : WebSocket => Try({}, _)
echo! = |ws| {
	for! message in ws.messages() {
		ws.send!(message?)?
	}
	Ok({})
}
```

The connection is closed when the function returns. An error is written to stderr, and closes with code 1011.

Browsers let any page on the internet connect to your server with the user's cookies. So by default only pages from the same host and port may connect. The option `origins` changes that. Set it behind a proxy that changes the `Host` header.

## Client

```roc
ws = WebSocket.connect!("wss://example.com/feed", { headers: [("Authorization", "Bearer ${token}")] })?
ws.send_text!("subscribe")?
match ws.receive!()? {
	Text(text) => Stdout.line!(text)?
	Binary(_) => {}
}
ws.close!()?
```

`wss://` trusts the certificates of the operating system, or those that the option `trust` names.

## Good to know

- **Several tasks can share a connection.** One can receive while others send. Copies of a `WebSocket` are the same connection.
- **Keep one task receiving.** Only then are pings answered, and a close or a dead peer noticed.
- **A slow client holds up whoever sends to it**, for up to `write_timeout`. To send to many clients, give each a queue and a task, as [chat-server.roc](examples/chat-server.roc) does.
- **Dead connections are found with pings** after 30 to 60 quiet seconds (`keep_alive`).
- **Messages have a limit**, `max_message_bytes`: 1 MiB for a server, 16 MiB for a client.
- **`close!` waits for the peer's answer**, up to `close_timeout` (5 seconds), or until `max_message_bytes` came instead. With `Duration.zero` it only sends the Close.
- **A server holds at most 512 connections**, WebSockets and requests together. That is the platform's limit, and lower where `ulimit -n` is.
- **Quiet connections cost some CPU time** with threaded-cli 0.1.0: 200 of them took about a tenth of a processor core.
- **No compression**, and no `wss://` server: put a reverse proxy in front.

## Examples

- [chat-server.roc](examples/chat-server.roc): a chat room for browsers
- [client.roc](examples/client.roc): a client for the terminal

Each release has the API documentation as `websocket-docs.tar.gz`. For a checkout, run `roc docs package/main.roc`.

## Changes

0.1.1:

- **Breaking:** `connect!` returns `Refused({ status, body })`, not `Refused(status)`. `body` is what the server said about it.
- The option `close_timeout` bounds all of `close!`, also while another task sends.
- `close!` gives up on a peer that sends more than `max_message_bytes` instead of an answer. Before, it kept all of it in memory.

## From roc-basic-cli-websocket

This is not a new version of [roc-basic-cli-websocket](https://github.com/Karakatiza666/roc-basic-cli-websocket), which is for `basic-cli`. It uses the frames and the handshake of the same [roc-websocket](https://github.com/Karakatiza666/roc-websocket), with an API made for tasks:

| Before | Now |
| --- | --- |
| Every call returns the next connection value | A `WebSocket` stays the same, and tasks share it |
| `WsServer.accept!` on a `Tcp.Listener` | `WebSocket.upgrade`, on the port of an `HttpServer` |
| `poll!`, `when_ready` | A task for each thing to wait for, or `receive_within!` |
| Errors `Closed`, `Closing`, `Tcp`, ... | After the handshake only `Closed` and `Interrupted` |
| A line end in a header or URL adds a header | `BadHeader`, `BadUrl` |

## Development

```sh
roc test package/WebSocket.roc
ROC=roc python3 tests/run.py
```

`run.py` needs Python 3.12, and Node 22 for one of the tests. `tests/autobahn.py` runs the [Autobahn test suite](https://github.com/crossbario/autobahn-testsuite) and needs Docker.

The workflow [WebSocket package](../.github/workflows/websocket.yml) runs all of this on every target. To release:

1. If there is a new release of the platform, put its URL in `package/main.roc`, the examples and the tests. Add a line to the table above.
2. Dispatch the workflow on the branch `threaded-cli`. The tag becomes `websocket-X.Y.Z`:

   ```sh
   gh workflow run websocket.yml -R <owner>/threaded-cli --ref threaded-cli -f release_version=X.Y.Z
   ```

3. Put the URL of the new bundle in this file.
