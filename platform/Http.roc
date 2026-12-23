import Duration
import Host
import IOErr
import InternalHttp
import InternalWait
import Resource
import Tls
import Url
import Wait
import http.Method
import http.Header
import http.Request
import http.Response

## Send HTTP and HTTPS requests using the shared
## [`roc-lang/http`](https://github.com/roc-lang/http) `Request` and `Response`
## types. This module provides the effectful send operations and JSON/UTF-8
## helpers; build and inspect `Request` and `Response` values with that package.
##
## [`Http.send!`](#Http.send!) and the helpers built on it buffer the entire
## response body in memory. [`Http.send_streaming!`](#Http.send_streaming!)
## returns once the status and headers arrive and exposes the body as a `Stream`
## of chunks, for responses larger than memory or when reporting progress.
## [`Http.start!`](#Http.start!) and [`Http.start_streaming!`](#Http.start_streaming!)
## send the same requests in the background, so several can be in flight at once.
## Use [Wait] to react to whichever finishes first, or to data on a socket or a
## time beside them.
##
## Requests default to `User-Agent: roc-threaded-cli/0.1.0`. An explicit
## `User-Agent` is kept regardless of header-name casing. A non-empty body
## defaults to `Content-Type: text/plain`; an empty body adds no content type.
## Explicit `Content-Type` headers are always kept.
##
## Requests use HTTP/1 only, and request bodies are sent in full (not
## streamed). HTTPS validates server certificates using [Tls.Trust] defaults
## (the operating system's roots; `SSL_CERT_FILE` and `SSL_CERT_DIR` replace them).
##
## Connections are reused: a finished request without a body leaves its
## connection open for up to 30 seconds for the next one to the same scheme, host,
## port and [Tls.Trust]. After a request with a body the connection is closed,
## because nothing tells whether the server has read all of the body.
## An idle connection is closed earlier when a new one to the same host and port
## is needed, as some servers handle one connection at a time.
##
## `GET`, `HEAD`, `OPTIONS`, `TRACE` and `QUERY` requests reuse a connection when
## one is idle. If a reused connection fails in any way before the response
## starts, the request is sent once more on a new one, so a server can see it
## twice. Other methods always use a new connection and are sent once, because
## nothing tells whether a server has acted on a request that was lost. Open
## connections never delay the exit of the program.
Http :: [].{

	## Failures while sending a request, reading its body, or following redirects.
	##
	## - `Timeout`: the request deadline or streaming `idle_timeout` expired.
	## - `NetworkError(err)`: the server could not be reached or the connection
	##   failed, with the same causes as [`Tcp.connect!`](../Tcp/#Tcp.connect!), such
	##   as `ConnectionRefused` or `NotFound` for a name that does not resolve.
	## - `BadBody`: the response body stream failed or ended prematurely.
	## - `Other(bytes)`: another transport or protocol error message (UTF-8).
	## - `RedirectLimitExceeded(max)`: more than `max` redirects were received.
	## - `InvalidRedirectUrl(err)`: a redirect `Location` could not be parsed.
	## - `AmbiguousRedirectLocation`: a redirect response sent multiple `Location` headers.
	## - `InsecureRedirect`: a redirect attempted to downgrade from HTTPS to HTTP.
	## - `TlsErr(err)`: a failed TLS handshake with the host in `err.host`, which
	##   may be a redirect hop.
	## - `BadPem(message)`: trust roots that cannot be used, from `AddPem`,
	##   `SSL_CERT_FILE` or `SSL_CERT_DIR` (see [Tls.Trust]). It is reported before
	##   any network activity, or for a redirect from HTTP to HTTPS, before the
	##   HTTPS request.
	TransportErr : [Timeout, NetworkError(IOErr), BadBody, Other(List(U8)), RedirectLimitExceeded(U64), InvalidRedirectUrl(Url.ParseErr), AmbiguousRedirectLocation, InsecureRedirect, TlsErr(Tls.Err), BadPem(Str)]

	## Options for [`Http.send!`](#Http.send!) and the buffered request helpers.
	## `{}` selects the defaults.
	##
	## Redirects are opt-in: `max_redirects` defaults to `0` and returns the first
	## response unchanged. A positive limit follows `301`, `302`, `303`, `307`,
	## and `308` responses that carry a single `Location` header (a redirect
	## without `Location` is returned as-is). `301` and `302` rewrite `POST` to
	## `GET` with an empty body; `303` rewrites any non-`HEAD` method to `GET`
	## with an empty body; `307` and `308` preserve method and body. One request
	## deadline covers every hop and the final body. Cross-origin hops strip
	## `Authorization`, `Cookie`, and `Proxy-Authorization`, and HTTPS-to-HTTP
	## downgrades are rejected with `InsecureRedirect`.
	##
	## `tls` chooses which server certificates HTTPS accepts on the first request
	## and on every redirect hop, including cross-origin hops; `{}` uses the
	## operating system's roots.
	SendOptions := { max_redirects : U64 ?? 0, tls : Tls.Options ?? {} }

	## Validate and send an HTTP request, buffering the full response body in memory.
	##
	## The request URI must be an absolute HTTP or HTTPS URL accepted by [Url].
	## Invalid URLs fail with `InvalidUrl` before any network activity. Fragments
	## are stripped because they are client-side identifiers and are not sent.
	##
	## Any HTTP status code (including 4xx and 5xx) returns `Ok`. The `Request`
	## timeout bounds the whole exchange, body included; `NoTimeout` (the default)
	## and `TimeoutMilliseconds(0)` both mean no deadline.
	##
	## ```roc
	## request = Request.from_method(GET).with_uri("https://www.roc-lang.org")
	## response = Http.send!(request, {})?
	## ```
	send! : Request, SendOptions => Try(Response, [Interrupted, InvalidUrl(Url.ParseErr), HttpErr(TransportErr)])
	send! = |request, options| begin_buffered!(request, options, SkipQueue).response!()

	## Encode a value as JSON, add `Content-Type: application/json`, and set it as
	## the request body.
	##
	## Uses Roc's builtin JSON encoder, so the value's type selects the encoder
	## through static dispatch.
	with_json_body : Request, _ -> Try(Request, [JsonErr(_)])
	with_json_body = |request, value| {
		body = Json.to_str_try(value) ? JsonErr

		Ok(
			request
				.add_header("Content-Type", "application/json")
				.with_body(Str.to_utf8(body)),
		)
	}

	## Encode a value as JSON, attach it to the request body, and send it.
	send_json! : Request, _, SendOptions => Try(Response, [Interrupted, JsonErr(_), InvalidUrl(Url.ParseErr), HttpErr(TransportErr)])
	send_json! = |request, value, options| {
		json_request = with_json_body(request, value)?

		send!(json_request, options)
	}

	## Send an HTTP `GET` request and decode the response body as a UTF-8 `Str`.
	##
	## The argument is a validated [Url]. Quoted literals work through
	## [Url.from_quote]; parse dynamic strings with [Url.parse]. Any HTTP status
	## code is accepted; invalid UTF-8 fails with `BadBody`.
	##
	## ```roc
	## hello_str = Http.get_utf8!("http://localhost:8000", {})?
	## ```
	get_utf8! : Url.Url, SendOptions => Try(Str, [Interrupted, BadBody(Str), InvalidUrl(Url.ParseErr), HttpErr(TransportErr)])
	get_utf8! = |url, options| {
		response = send!(Request.from_method(GET).with_uri(Url.to_str(url)), options)?
		body = Str.from_utf8(Response.body(response)) ? |_| BadBody("get_utf8!: response body was not valid UTF-8")

		Ok(body)
	}

	## Decode a response body as JSON.
	##
	## Uses Roc's builtin JSON parser, so the expected result type selects the
	## parser through static dispatch. Returns `BadBody` if the body is not valid
	## UTF-8 and `JsonErr` if JSON parsing fails.
	decode_json_response : Response -> Try(_, [BadBody(Str), JsonErr(_)])
	decode_json_response = |response| {
		body = Str.from_utf8(Response.body(response)) ? |_| BadBody("decode_json_response: response body was not valid UTF-8")
		decoded = Json.parse(body) ? JsonErr

		Ok(decoded)
	}

	## Send an HTTP `GET` request and decode the response body as JSON.
	##
	## The argument is a validated [Url]. Any HTTP status code is accepted;
	## invalid UTF-8 fails with `BadBody` and JSON parse failures return
	## `JsonErr(_)`.
	##
	## ```roc
	## payload : Try({ foo : Str }, _)
	## payload = Http.get!("http://localhost:8000", {})
	## ```
	get! : Url.Url, SendOptions => Try(_, [Interrupted, BadBody(Str), InvalidUrl(Url.ParseErr), HttpErr(TransportErr), JsonErr(_)])
	get! = |url, options| {
		response = send!(Request.from_method(GET).with_uri(Url.to_str(url)), options)?

		decode_json_response(response)
	}

	## Options for [`Http.send_streaming!`](#Http.send_streaming!). `{}` selects
	## the defaults.
	##
	## `idle_timeout` bounds each single wait: first for the status and headers,
	## then for each part of the body. A server that goes silent for that long
	## times out even if it has already sent data. It defaults to 30 seconds;
	## `After(Duration.zero)` expires at once before anything is sent, and
	## `NoTimeout` waits as long as the server takes.
	##
	## The `Request` timeout keeps its meaning: it is the deadline for the whole
	## exchange, body included. `NoTimeout` (its default) and
	## `TimeoutMilliseconds(0)` both mean no deadline. For a large download, leave
	## the request at `NoTimeout` and rely on `idle_timeout`.
	##
	## `max_redirects` and `tls` have the same meaning as in [SendOptions].
	##
	## A caught pending signal returns bare `Interrupted` from a wait. Body reads
	## preserve their cursor and collected bytes after interruption; acknowledge
	## the signal with `Signal.poll!()` before reading again. The request deadline
	## keeps running.
	StreamingOptions := { idle_timeout : [NoTimeout, After(Duration)] ?? After(Duration.seconds(30)), max_redirects : U64 ?? 0, tls : Tls.Options ?? {} }

	## Validate and send an HTTP request, returning once the status and headers
	## arrive. Read the body afterwards through the [StreamingResponse].
	##
	## The request is validated, built, and sent the same way as
	## [`Http.send!`](#Http.send!). Any HTTP status code returns `Ok`, so check
	## `status()` before reading the body. Either timeout expiring returns
	## `Err(HttpErr(Timeout))`.
	##
	## ```roc
	## request = Request.from_method(GET).with_uri(url.to_str())
	## response = Http.send_streaming!(request, {})?
	## if response.status() != 200 {
	##     return Err(UnexpectedStatus(response.status()))
	## }
	## File.with_writer!(destination, Truncate, {}, |writer| writer.write_stream!(response.chunks()))?
	## ```
	send_streaming! : Request, StreamingOptions => Try(StreamingResponse, [Interrupted, InvalidUrl(Url.ParseErr), HttpErr(TransportErr)])
	send_streaming! = |request, options| begin_streaming!(request, options, SkipQueue).response!()

	## Send a request and return at once; other work, including more requests, can
	## go on meanwhile. [`Pending.response!`](#Http.Pending.response!) returns
	## exactly what [`Http.send!`](#Http.send!) would have, whenever it is called.
	##
	## The request proceeds in the background, whatever the app does meanwhile: it
	## is sent, redirects are followed, and the response is received even while the
	## app computes, sleeps or waits for something else. Both request bodies and
	## whole responses are held in memory.
	##
	## Never fails: an invalid URL is an error of `response!` too, so one bad
	## request in a batch is handled where the others are.
	##
	## Keep the [Pending] until you have called `response!`. A request that nothing
	## refers to any more is cancelled, perhaps before it has been sent.
	##
	## Up to 128 requests use the network at a time (fewer if the process may open
	## fewer than 256 files). Later ones queue and are sent in order as others
	## finish. A streamed response counts until its body is finished with; see
	## [`Http.start_streaming!`](#Http.start_streaming!). The timeouts of a request
	## count from when it is sent, not while it queues. A request the app waits for
	## with `response!` is sent at once, and [Wait.first!] never waits for queued
	## requests alone: it sends one. The app decides how many to start; to go easy
	## on a server, start fewer.
	##
	## ```roc
	## users = Http.start!(users_request, {})
	## orders = Http.start!(orders_request, {})
	## # Both are in flight.
	## show!(users.response!()?, orders.response!()?)
	## ```
	start! : Request, SendOptions => Pending(Response)
	start! = |request, options| begin_buffered!(request, options, Queue)

	## The same for [`Http.send_streaming!`](#Http.send_streaming!): `response!`
	## returns once the status and headers have arrived.
	##
	## `idle_timeout` for that first wait counts from the start of each redirect
	## hop. The response takes up one of the 128 places described at
	## [`Http.start!`](#Http.start!) until its body has been read, or until both the
	## response and this [Pending] are released: a [Pending] that you still hold
	## keeps the body and its connection open. A body that is not read stops
	## arriving after a bounded amount, so it does not fill memory.
	start_streaming! : Request, StreamingOptions => Pending(StreamingResponse)
	start_streaming! = |request, options| begin_streaming!(request, options, Queue)

	## A request in flight, from [`Http.start!`](#Http.start!) or
	## [`Http.start_streaming!`](#Http.start_streaming!). Copies share one request.
	## Releasing the last copy, and the last source made from it with
	## `when_ready`, cancels the request and closes its connection.
	Pending(response) :: [
		Sent({ host : Resource.HttpPending, finish! : StreamingResponse => Try(response, [Interrupted, InvalidUrl(Url.ParseErr), HttpErr(TransportErr)]) }),
		Failed([Interrupted, InvalidUrl(Url.ParseErr), HttpErr(TransportErr)]),
	].{

		## Render an opaque description for inspection.
		to_inspect : Pending(response) -> Str
		to_inspect = |_| "Http.Pending(<opaque>)"

		## Ready when `response!` would not wait: the whole response has arrived
		## (`start!`), the status and headers have (`start_streaming!`), or the
		## request has failed. Redirects are followed first. It then stays ready for
		## good: leave it out of the next wait.
		##
		## ```roc
		## while Wait.first!([upload.when_ready(Done), Wait.after!(Duration.seconds(1), Tick)])? == Tick {
		##     Stdout.write!(".")?
		## }
		## response = upload.response!()?
		## ```
		when_ready : Pending(response), a -> Wait.Source(a)
		when_ready = |pending, value|
			match pending {
				Failed(_) => InternalWait.source(Always, value)
				Sent({ host, .. }) => InternalWait.source(HttpPending(host), value)
			}

		## Wait for the response. Later calls return the same result; for a
		## streaming response that is the same body, read through one cursor.
		## `Interrupted` leaves the request in flight: acknowledge the signal with
		## `Signal.poll!()` and call this again. Several tasks can wait for one
		## request, and each gets the result.
		response! : Pending(response) => Try(response, [Interrupted, InvalidUrl(Url.ParseErr), HttpErr(TransportErr)])
		response! = |pending| {
			result = match pending {
				Failed(err) => Err(err)
				Sent({ host, finish! }) =>
					match Host.http_pending_result!(host) {
						Ok(raw) => finish!({ status: raw.status, headers: InternalHttp.from_host_headers(raw.headers), content_length: raw.content_length, host: raw.body })
						Err(HttpErr(err)) => Err(transport_error(err))
					}
			}
			# The errors in a `Pending` are a closed union. `?` gives the caller an
			# open one, so that a task can end with this call.
			Ok(result?)
		}
	}

	## The status and headers of a response whose body has not yet been read.
	##
	## The body arrives as it is read.
	## [StreamingResponse.chunks] and [`read_to_end!`](#Http.StreamingResponse.read_to_end!)
	## share one cursor across the response and its copies, so each byte of the
	## body is returned once. Reads in several tasks take turns; `idle_timeout`
	## and the request deadline also limit the wait for a turn.
	##
	## An unwanted body does not need to be read. Releasing the last reference to
	## the response and its streams, and to the [Pending] it came from if there is
	## one, closes the connection, unless the rest of the body had already arrived.
	## After the whole body has been read the connection may be kept for reuse. A
	## terminal failure (such as `BadBody` or the request deadline expiring) closes
	## it.
	StreamingResponse :: {
		status : U16,
		headers : List(Header.Header),
		content_length : [Known(U64), Unknown],
		host : Resource.HttpResponse,
	}.{

		## Render the status, headers, and content length for inspection.
		to_inspect : StreamingResponse -> Str
		to_inspect = |response|
			"Http.StreamingResponse({ status: ${response.status.to_str()}, headers: ${Str.inspect(response.headers)}, content_length: ${Str.inspect(response.content_length)} })"

		## The status code. Any status is a response: a 404 is `Ok` with
		## `status()` 404, and its body can be read or left alone.
		status : StreamingResponse -> U16
		status = |response| response.status

		## The response headers, in the order they arrived, except that those with
		## the same name are together. Names are in lowercase. A value that is not
		## valid UTF-8 is given as an empty one.
		headers : StreamingResponse -> List(Header.Header)
		headers = |response| response.headers

		## The declared length of the body in bytes from `Content-Length`, or
		## `Unknown` when absent, conflicting, or sent with a `Transfer-Encoding`
		## (such as chunked transfer). For a `HEAD` response this still reports the
		## declared length even though no body follows.
		content_length : StreamingResponse -> [Known(U64), Unknown]
		content_length = |response| response.content_length

		## Ready when the next chunk, the end of the body or a failure is there.
		## [`read_to_end!`](#Http.StreamingResponse.read_to_end!) can still wait for
		## the rest.
		##
		## `idle_timeout` limits reads, not waits, so it does not make this ready:
		## add a [`Wait.after!`](#Wait.after!) instead. The request deadline does.
		when_ready : StreamingResponse, a -> Wait.Source(a)
		when_ready = |response, value| InternalWait.source(HttpBody(response.host), value)

		## Lazily read the body as non-empty chunks of at most 64 KiB. Chunk
		## boundaries are arbitrary and carry no meaning.
		##
		## Building the stream reads nothing; each item is one read from the
		## shared cursor. The stream ends at the end of the body, and any `Err`
		## item is the last item.
		##
		## After an idle timeout (`Err(HttpErr(Timeout))` before the request
		## deadline) or `Err(Interrupted)` (once acknowledged with `Signal.poll!()`),
		## the response stays usable and a new `chunks()` stream continues where
		## the last one stopped. Any other failure is final: a new stream yields
		## it again.
		##
		## ```roc
		## response = Http.send_streaming!(request, { idle_timeout: After(Duration.seconds(5)) })?
		## var $done = 0
		## for! item in response.chunks() {
		##     bytes = item?
		##     $done = $done + bytes.len()
		## }
		## ```
		##
		## Process chunks individually to bound memory; `Stream.collect!`
		## accumulates every chunk.
		chunks : StreamingResponse -> Stream(Try(List(U8), [Interrupted, HttpErr(TransportErr)]))
		chunks = |response|
			# Keep the response in the state, not the callback capture, so
			# Finished can release it even when the terminal continuation is
			# retained.
			Stream.custom(
				Reading(response),
				Err(Unknown),
				|state|
					match state {
						Finished => Err(NoMore)
						Reading(current) =>
							match Host.http_read_body!(current.host, Chunk) {
								Ok(bytes) => Ok((Ok(bytes), Reading(current)))
								Err(EndOfBody) => Err(NoMore)
								Err(HttpErr(err)) => Ok((Err(transport_error(err)), Finished))
								# Only a read to the end has a limit to exceed.
								Err(ReadLimitExceeded) => Ok((Err(HttpErr(Other("the host limited a chunk read".to_utf8()))), Finished))
							}
					},
			)

		## Read the rest of the body: everything [StreamingResponse.chunks] and
		## earlier reads have not returned. At the end of the body, returns `Ok([])`.
		##
		## `MaxBytes(max)` fails with `ReadLimitExceeded(max)` as soon as more than
		## `max` unread bytes arrive, without waiting for the rest. `NoLimit` holds
		## the entire remainder in memory.
		##
		## After `ReadLimitExceeded`, an idle timeout, or `Interrupted`, the bytes
		## that have arrived stay unread, so [StreamingResponse.chunks] or another
		## `read_to_end!` call continues from the same place.
		##
		## ```roc
		## body = response.read_to_end!(MaxBytes(1_048_576))?
		## ```
		read_to_end! : StreamingResponse, [NoLimit, MaxBytes(U64)] => Try(List(U8), [Interrupted, ReadLimitExceeded(U64), HttpErr(TransportErr)])
		read_to_end! = |response, limit| {
			max = match limit {
				NoLimit => U64.highest
				MaxBytes(max_bytes) => max_bytes
			}
			match Host.http_read_body!(response.host, ToEnd(max)) {
				Ok(bytes) => Ok(bytes)
				Err(ReadLimitExceeded) => Err(ReadLimitExceeded(max))
				Err(HttpErr(err)) => Err(transport_error(err))
				# A read to the end returns an empty remainder instead.
				Err(EndOfBody) => Ok([])
			}
		}
	}
}

# `{}` asks for the default idle timeout; a field given replaces it.
expect Http.StreamingOptions.{}.idle_timeout == After(Duration.seconds(30))
expect Http.StreamingOptions.{ idle_timeout: NoTimeout }.idle_timeout == NoTimeout
expect Http.StreamingOptions.{ idle_timeout: After(Duration.zero) }.idle_timeout == After(Duration.nanos(0))

## Convert raw transport errors to the public open error row.
transport_error : InternalHttp.TransportErr -> [Interrupted, HttpErr(Http.TransportErr)]
transport_error = |error|
	match error {
		Interrupted => Interrupted
		Timeout => HttpErr(Timeout)
		NetworkError(err) => HttpErr(NetworkError(err))
		BadBody => HttpErr(BadBody)
		Other(message) => HttpErr(Other(message))
		RedirectLimitExceeded(max) => HttpErr(RedirectLimitExceeded(max))
		InvalidRedirectUrl(err) => HttpErr(InvalidRedirectUrl(err))
		AmbiguousRedirectLocation => HttpErr(AmbiguousRedirectLocation)
		InsecureRedirect => HttpErr(InsecureRedirect)
		TlsErr(err) => HttpErr(TlsErr(err))
		BadPem(message) => HttpErr(BadPem(message))
	}

## Start a request whose whole body the host collects. `idle_timeout` is an option
## of streaming only, so here nothing but the request deadline ends a wait.
begin_buffered! : Request, Http.SendOptions, [Queue, SkipQueue] => Http.Pending(Response)
begin_buffered! = |request, options, turn|
	begin!(
		request,
		{ idle_timeout: NoTimeout, max_redirects: options.max_redirects, tls: options.tls },
		Collect,
		turn,
		|response|
			match response.read_to_end!(NoLimit) {
				Ok(body) => Ok(Response.from_status(response.status).with_headers(response.headers).with_body(body))
				Err(ReadLimitExceeded(_)) => Err(HttpErr(BadBody))
				Err(Interrupted) => Err(Interrupted)
				Err(HttpErr(err)) => Err(HttpErr(err))
			},
	)

begin_streaming! : Request, Http.StreamingOptions, [Queue, SkipQueue] => Http.Pending(Http.StreamingResponse)
begin_streaming! = |request, options, turn| begin!(request, options, Stream, turn, |response| Ok(response))

## Every request starts here. The host sends it, follows its redirects and
## applies its timeouts; `finish!` turns what the host returns into the result.
begin! : Request, Http.StreamingOptions, [Collect, Stream], [Queue, SkipQueue], (Http.StreamingResponse => Try(response, [Interrupted, InvalidUrl(Url.ParseErr), HttpErr(Http.TransportErr)])) => Http.Pending(response)
begin! = |request, options, body, turn, finish!| {
	url = match Url.parse(Request.uri(request)) {
		Ok(value) => Url.without_fragment(value)
		Err(err) => {
			return Failed(InvalidUrl(err))
		}
	}
	idle_timeout = match options.idle_timeout {
		NoTimeout => NoTimeout
		After(duration) => After(duration.to_nanos())
	}
	canonical = request_with_defaults(request.with_uri(url.to_str()))
	start_options = { body, idle_timeout, max_redirects: options.max_redirects, queue: turn == Queue, trust: options.tls.trust }
	match Host.http_start!(InternalHttp.to_host_request(canonical), start_options) {
		Ok(host) => Sent({ host, finish! })
		Err(HttpErr(err)) => Failed(transport_error(err))
	}
}

expect Http.SendOptions.{}.max_redirects == 0
expect Http.StreamingOptions.{}.max_redirects == 0
expect Http.SendOptions.{}.tls.trust == System
expect Http.StreamingOptions.{ tls: { trust: DangerAcceptInvalidCerts } }.tls.trust == DangerAcceptInvalidCerts

## Apply request defaults once, before redirect rewriting can remove body headers.
request_with_defaults : Request -> Request
request_with_defaults = |request| {
	headers = Request.headers(request)
	with_agent = if headers.any(|header| header.name.with_ascii_lowercased() == "user-agent") {
		headers
	} else {
		headers.append({ name: "User-Agent", value: "roc-threaded-cli/0.1.0" })
	}
	resolved = if !Request.body(request).is_empty() and !headers.any(|header| header.name.with_ascii_lowercased() == "content-type") {
		with_agent.append({ name: "Content-Type", value: "text/plain" })
	} else {
		with_agent
	}
	request.with_headers(resolved)
}

expect {
	request = request_with_defaults(Request.from_method(GET))
	request.headers() == [{ name: "User-Agent", value: "roc-threaded-cli/0.1.0" }]
}
expect {
	request = request_with_defaults(Request.from_method(POST).with_body([1]))
	request.headers().contains({ name: "Content-Type", value: "text/plain" })
}
expect {
	headers = [{ name: "uSeR-aGeNt", value: "my-cli" }, { name: "content-TYPE", value: "application/custom" }]
	request_with_defaults(Request.from_method(GET).with_headers(headers)).headers() == headers
}
