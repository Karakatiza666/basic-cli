import Duration
import Host
import InternalHttp
import IOErr
import Path
import Resource
import Url
import http.Method
import http.Request
import http.Response

## Serve HTTP: files from a directory, responses made in Roc, or both.
##
## Serving a directory takes two calls:
##
## ```roc
## server = HttpServer.listen!("127.0.0.1", 8000, {})?
## server.serve!(|_request| Ok(ServeDir("public")))
## ```
##
## The handler sees every request and chooses the [Reply], so Roc code and
## static files combine in one `match`:
##
## ```roc
## server.serve!(|request|
##     match HttpServer.path(request) {
##         "/api/hello" => Ok(Respond(HttpServer.text(200, "hello")))
##         _ => Ok(ServeDir("public"))
##     })
## ```
##
## `Request` and `Response` are the shared
## [`roc-lang/http`](https://github.com/roc-lang/http) types that [Http] sends
## and receives.
##
## ## Concurrency
##
## The host accepts connections, reads requests, and sends responses and files
## in the background, so idle connections, slow clients, and large downloads do
## not hold each other up. The handler itself runs on the program's single
## thread, one request at a time, and only once a request has arrived in full:
## while a handler works, later requests wait for it.
##
## ## Limits
##
## Request headers are limited to about 64 KiB and 100 fields (`431`), the
## request target to about 64 KB (`414`, or `431` when the headers do not fit
## beside it), bodies to `max_body_bytes` (`413`), and each wait on a client to
## `client_timeout`.
##
## At most 512 connections are open at once, or fewer where the process may not
## open many files: a quarter of what `ulimit -n` allows beyond 64, so 240 for a
## limit of 1024 and 48 for the 256 that is usual on macOS. The limit is read by
## [`listen!`](#HttpServer.listen!). Further clients wait to be accepted.
##
## Requests that a proxy could read differently never reach the handler (`400`):
## those with a malformed escape in the path, without exactly one `Host`, or
## with both a `Content-Length` and a `Transfer-Encoding`. After a chunked
## request the connection closes.
##
## A connection ends when its client closes or half-closes it. A client that
## shuts down its sending side right after a request, as some `nc` commands do,
## therefore gets no response.
##
## The server speaks plain HTTP/1.1. Bind `127.0.0.1` to serve only this
## machine. For TLS, or to face the internet, put a reverse proxy in front.
HttpServer :: { host : Resource.HttpServer, port : U16 }.{

	## Options for [`listen!`](#HttpServer.listen!). `{}` selects the defaults.
	##
	## `client_timeout` bounds each wait on a client: for the headers of its
	## first or next request (after which the connection closes), for the whole
	## request body (`408`), and for room to send more of a response.
	##
	## A download is cut off when the client's system reports no reading for that
	## long. It reports in steps that grow with its receive buffer, up to about
	## 2 MB on a Linux client that first received quickly. With the default, such
	## a client must keep reading at 70 KB/s or more; for most, 20 KB/s is enough.
	## Raise the timeout for slower readers.
	##
	## `max_body_bytes` limits a request body, which is held in memory. A larger
	## one is answered with `413` and never reaches the handler.
	Options := { client_timeout : Duration ?? Duration.seconds(30), max_body_bytes : U64 ?? 1_048_576 }

	## How to answer a request.
	##
	## - `Respond(response)` sends a response made in Roc.
	## - `ServeDir(directory)` sends the file that the request path names inside
	##   `directory`, without loading it into memory.
	##
	## ## `Respond`
	##
	## The server works out `Content-Length`, `Transfer-Encoding`, and
	## `Connection` itself and ignores them in the response. A body without a
	## `Content-Type` is sent as `text/plain; charset=utf-8`. The body is left
	## out when answering `HEAD`. A status outside 200-999 or an invalid header
	## is reported like a handler error (see [`serve!`](#HttpServer.serve!)).
	##
	## ## `ServeDir`
	##
	## The whole request path is looked up: `/css/site.css` is
	## `directory/css/site.css`. A path to a directory serves its `index.html`,
	## after a redirect that adds a missing final `/`. Directories are never
	## listed. Only `GET` and `HEAD` are allowed (`405`).
	##
	## The content type follows the file extension. Browsers revalidate a file
	## on each use (`Cache-Control: no-cache` with an `ETag`), so edits show at
	## once and unchanged files cost a `304`. Single byte ranges are supported,
	## which video playback and resumed downloads need.
	##
	## Nothing outside `directory` can be reached. These are all `404`:
	##
	## - paths with `.` or `..` segments, empty segments, backslashes, encoded
	##   slashes, or control characters, whether or not they are percent-encoded;
	## - names that begin with `.`, such as `.git` and `.env`, except
	##   `.well-known`;
	## - symbolic links that lead outside `directory` or to a hidden name. Other
	##   links are followed, and `directory` may itself be a link;
	## - names that are not spelled exactly like the file's, on every OS, even
	##   where the filesystem ignores letter case or Unicode normalization;
	## - drive prefixes, device names, alternate streams, and short (`~1`) names
	##   on Windows;
	## - anything that is not a regular file.
	##
	## These checks guard against clients, not against another local program that
	## rearranges `directory` while a request is being served.
	##
	## `directory` is looked up again for each request, so it can be rebuilt
	## while the server runs. While it is missing, requests get `500`, not `404`.
	Reply : [Respond(Response), ServeDir(Path)]

	## Render the server for inspection.
	to_inspect : HttpServer -> Str
	to_inspect = |server| "HttpServer({ port: ${server.port.to_str()} })"

	## Bind an address and start accepting connections. Requests wait until
	## [`serve!`](#HttpServer.serve!) handles them.
	##
	## Port `0` asks the operating system for a free port, which
	## [HttpServer.port] reports. A port in use is
	## `Err(HttpServerErr(AddrInUse))`.
	##
	## The server stops when the last reference to it is released: the port is
	## released at once, and responses already being sent get up to one second to
	## finish.
	listen! : Str, U16, Options => Try(HttpServer, [Interrupted, HttpServerErr(IOErr)])
	listen! = |address, requested_port, options|
		match Host.http_server_listen!(address, requested_port, options.client_timeout.to_nanos(), options.max_body_bytes) {
			Ok(bound) => Ok(HttpServer.{ host: bound.server, port: bound.port })
			Err(HttpServerErr(Interrupted)) => Err(Interrupted)
			Err(HttpServerErr(err)) => Err(HttpServerErr(err))
		}

	## The port the server is bound to.
	port : HttpServer -> U16
	port = |server| server.port

	## Answer requests with `handler!` until a caught signal arrives.
	##
	## This returns only `Err(Interrupted)`, once a signal registered with
	## [`Signal.catch!`](../Signal/#Signal.catch!) is pending. Returning that from
	## `main!` stops the server and exits. To carry on instead, acknowledge the
	## signal with `Signal.poll!()` and call `serve!` again: connections stay
	## open and requests that arrived meanwhile are waiting. Without
	## `Signal.catch!`, Ctrl-C ends the program at once.
	##
	## If `handler!` returns `Err`, the client gets a bare `500`, the error is
	## written to stderr with the request's method and path, and serving
	## continues. Control characters in that line are escaped, since an error may
	## quote the client. A handler that crashes ends the program.
	##
	## The request's URI is the path and query, such as `/search?q=roc`; read
	## them with [HttpServer.path] and [HttpServer.query_pairs]. Header names
	## arrive in lowercase, however the client wrote them.
	serve! : HttpServer, (Request => Try(Reply, err)) => Try({}, [Interrupted])
	serve! = |server, handler!| {
		while True {
			request = match Host.http_server_next!(server.host) {
				Ok(next) => from_host_request(next)
				Err(Interrupted) => {
					return Err(Interrupted)
				}
			}
			host_reply = match handler!(request) {
				Ok(reply) => to_host_reply(reply)
				Err(err) => Fail(Str.inspect(err))
			}
			Host.http_server_reply!(server.host, host_reply)
		}
	}

	## The path of a request to this server, without its query: `/search` for
	## `/search?q=roc`.
	##
	## It always starts with `/`, and each path has exactly one spelling, so
	## comparing it is reliable. Letters, digits, and ``-._~!$&'()*+,;=:@`` are
	## literal however the client sent them (`/%61pi` is `/api`, `/%40me` is
	## `/@me`), and any other byte within a segment is percent-encoded with
	## uppercase digits (`caf%C3%A9`). An encoded slash stays `%2F`. `.`, `..`, and
	## empty segments are kept; `ServeDir` rejects them.
	path : Request -> Str
	path = |request|
		match request.uri().split_first("?") {
			Ok({ before, .. }) => before
			Err(NotFound) => request.uri()
		}

	## The decoded query of a request as ordered `(name, value)` pairs, as
	## [Url.query_pairs] returns them: `[("q", "roc")]` for `/search?q=roc`. A `%` that starts no
	## escape stands for itself.
	query_pairs : Request -> List((Str, Str))
	query_pairs = |request|
		match request.uri().split_first("?") {
			Ok({ after, .. }) => {
				base : Url
				base = "http://localhost"
				base.with_query(Some(after)).map_ok(Url.query_pairs) ?? []
			}
			Err(NotFound) => []
		}

	## A plain text response with this status.
	text : U16, Str -> Response
	text = |status, body| typed(status, "text/plain; charset=utf-8", body)

	## An HTML response with this status. `body` is sent as it is: escape any
	## text in it that came from a client.
	html : U16, Str -> Response
	html = |status, body| typed(status, "text/html; charset=utf-8", body)

	## A response with this status and `value` encoded as JSON by Roc's builtin
	## encoder.
	##
	## ```roc
	## Ok(Respond(HttpServer.json(200, { greeting: "hello" })?))
	## ```
	json : U16, _ -> Try(Response, [JsonErr(_)])
	json = |status, value| {
		body = Json.to_str_try(value) ? JsonErr
		Ok(typed(status, "application/json", body))
	}
}

typed : U16, Str, Str -> Response
typed = |status, content_type, body|
	Response.from_status(status)
		.add_header("Content-Type", content_type)
		.with_body(body.to_utf8())

from_host_request : Host.HttpServerRequest -> Request
from_host_request = |request|
	Request.from_method(method_from_str(request.method))
		.with_uri(request.uri)
		.with_headers(InternalHttp.from_host_headers(request.headers))
		.with_body(request.body)

to_host_reply : HttpServer.Reply -> Host.HttpServerReply
to_host_reply = |reply|
	match reply {
		Respond(response) =>
			Respond({
				status: response.status(),
				headers: InternalHttp.to_host_headers(response.headers()),
				body: response.body(),
			})
		ServeDir(directory) => ServeDir(directory.to_raw())
	}

# Method names are case-sensitive, so `get` is `Unknown("get")`.
method_from_str : Str -> Method
method_from_str = |name|
	match name {
		"OPTIONS" => OPTIONS
		"GET" => GET
		"POST" => POST
		"PUT" => PUT
		"DELETE" => DELETE
		"HEAD" => HEAD
		"TRACE" => TRACE
		"CONNECT" => CONNECT
		"PATCH" => PATCH
		"QUERY" => QUERY
		other => Unknown(other)
	}

request_for : Str -> Request
request_for = |uri| Request.from_method(GET).with_uri(uri)

expect HttpServer.path(request_for("/search?q=a?b")) == "/search"
expect HttpServer.path(request_for("/search")) == "/search"
expect HttpServer.query_pairs(request_for("/search?q=roc+lang&n=%31")) == [("q", "roc lang"), ("n", "1")]
expect HttpServer.query_pairs(request_for("/search")) == []
expect HttpServer.query_pairs(request_for("/search?")) == []
# How the host passes on `?q=100%`.
expect HttpServer.query_pairs(request_for("/search?q=100%25")) == [("q", "100%")]

expect method_from_str("GET") == GET
expect method_from_str("get") == Unknown("get")
expect
	["OPTIONS", "GET", "POST", "PUT", "DELETE", "HEAD", "TRACE", "CONNECT", "PATCH", "QUERY", "PURGE"]
		.map(|name| method_from_str(name).to_str())
		== ["OPTIONS", "GET", "POST", "PUT", "DELETE", "HEAD", "TRACE", "CONNECT", "PATCH", "QUERY", "PURGE"]

expect HttpServer.text(404, "gone").headers().map(|header| header.to_str()) == ["Content-Type: text/plain; charset=utf-8"]
expect
	match HttpServer.json(200, { n: 1.U64 }) {
		Ok(response) => Str.from_utf8_lossy(response.body()) == "{\"n\":1}"
		Err(_) => False
	}
