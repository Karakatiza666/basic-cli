## Release HTTP requests and responses at every stage of an exchange. The app
## serves itself: requests proceed while it accepts and answers them.
app [main!] {
	http: "https://github.com/roc-lang/http/releases/download/1.0.0/6ZUwqYhCS8PU9Mo6MF7oV82ET2o7KYb57CLKDq4cq4sS.tar.zst",
	pf: platform "../../platform/main.roc",
}

import pf.Duration
import pf.Http
import pf.OsStr
import pf.Stdout
import pf.Tcp
import http.Request
import http.Response

timeout : Duration
timeout = Duration.seconds(30)

check : Bool -> Try({}, [CheckFailed])
check = |condition| if (condition) Ok({}) else Err(CheckFailed)

main! : List(OsStr) => Try({}, _)
main! = |_args| {
	listener = Tcp.listen!("127.0.0.1", 0, timeout)?
	port = listener.local_port!()?
	request = Request.from_method(GET).with_uri("http://127.0.0.1:${port.to_str()}/")

	# Released before its response: the request is cancelled.
	cancelled = cancel!(request, listener)?
	expect_closed!(cancelled)?

	# Released with a response that nobody asked for, and one asked for twice.
	# Both leave an idle connection behind, which is no handle.
	unasked = abandon!(request, listener)?
	asked = whole!(request, listener)?

	# The body outlives the request it came from. Its last release closes the
	# connection, as the rest of the body has not arrived.
	streaming = stream!(request, listener)?
	expect_closed!(streaming)?
	unasked.write_utf8!("")?
	asked.write_utf8!("")?
	listener.close!()?
	Stdout.line!("HTTP requests and responses cleaned up")
}

## Accept the next request and read its head.
accept! : Tcp.Listener => Try(Tcp.Connection, _)
accept! = |listener| {
	conn = listener.accept!({ accept_timeout: After(timeout), io_timeout: timeout })?
	while conn.read_line!()? != "" {}
	Ok(conn)
}

## A live leaked request or response would time out here.
expect_closed! : Tcp.Connection => Try({}, _)
expect_closed! = |conn|
	match conn.read_up_to!(1) {
		Err(EndOfInput) | Err(TcpErr(ConnectionReset)) => Ok({})
		Ok(_) => Err(ExpectedEndOfInput)
		Err(Interrupted) => Err(Interrupted)
		Err(TcpErr(err)) => Err(TcpErr(err))
	}

## Roc releases a value after its last use, so returning the request is what
## keeps it in flight while the app accepts it.
accept_from! = |pending, listener| {
	conn = accept!(listener)?
	Ok((pending, conn))
}

cancel! = |request, listener| {
	(_pending, conn) = accept_from!(Http.start!(request, {}), listener)?
	Ok(conn)
}

abandon! = |request, listener| {
	(pending, conn) = accept_from!(Http.start!(request, {}), listener)?
	conn.write_utf8!("HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nok")?
	check([pending, pending].len() == 2)?
	Ok(conn)
}

whole! = |request, listener| {
	pending = Http.start!(request.with_method(POST), {})
	conn = accept!(listener)?
	conn.write_utf8!("HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nok")?
	for alias in [pending, pending] {
		response = alias.response!()?
		check(response.body() == "ok".to_utf8())?
	}
	Ok(conn)
}

stream! = |request, listener| {
	(response, conn) = streaming_response!(request, listener)?
	for! item in response.chunks() {
		check(!item?.is_empty())?
		break
	}
	Ok(conn)
}

## The request is released here, and the response is not.
streaming_response! = |request, listener| {
	pending = Http.start_streaming!(request.with_method(POST), {})
	conn = accept!(listener)?
	conn.write_utf8!("HTTP/1.1 200 OK\r\nContent-Length: 1000000\r\n\r\npart")?
	check(pending.response!()?.status() == 200)?
	Ok((pending.response!()?, conn))
}
