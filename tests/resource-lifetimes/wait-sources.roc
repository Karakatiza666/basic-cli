## Sources own the request, connection or listener behind them, and waiting
## releases the list it is given.
app [main!] {
	http: "https://github.com/roc-lang/http/releases/download/1.0.0/6ZUwqYhCS8PU9Mo6MF7oV82ET2o7KYb57CLKDq4cq4sS.tar.zst",
	pf: platform "../../platform/main.roc",
}

import pf.Duration
import pf.Http
import pf.OsStr
import pf.Stdout
import pf.Tcp
import pf.Wait
import http.Request

long : Duration
long = Duration.seconds(30)

main! : List(OsStr) => Try({}, _)
main! = |_| {
	listener = Tcp.listen!("127.0.0.1", 0, long)?
	port = listener.local_port!()?
	client = Tcp.connect!("127.0.0.1", port, { connect_timeout: long, io_timeout: long })?
	client.write_utf8!("one\ntwo\n")?

	# Only the source keeps the server's connection.
	source = accepted_source!(listener)?
	expect_received!(source)?

	# The registrations of a listener and a connection that wait in vain.
	if Wait.first!([listener.when_ready(Ready), client.when_ready(Line, Ready), Wait.after!(Duration.millis(10), Nothing)])? != Nothing {
		return Err(UnexpectedlyReady)
	}
	# A kept list can be waited for again, with values that own memory.
	kept = [source, Wait.after!(long, "a value that is too long to be stored without an allocation")]
	expect_received!(source.map(|text| "${text}"))?
	var $rounds = 10
	while $rounds > 0 {
		if Wait.first!(kept)? != received {
			return Err(WrongSource)
		}
		$rounds = $rounds - 1
	}

	# The list of a wait has the last reference to a request, and then to a
	# response. Both are released by the wait, which closes their connections.
	request = Request.from_method(GET).with_uri("http://127.0.0.1:${port.to_str()}/")
	if Wait.first!([Http.start!(request, {}).when_ready(Answer), listener.when_ready(Client), Wait.after!(long, Late)])? != Client {
		return Err(WrongSource)
	}
	expect_closed!(listener.accept!(accept_options)?)?

	(body, conn) = body_source!(request, listener)?
	if Wait.first!([body, Wait.after!(long, "late")])? != "a part of the body" {
		return Err(WrongSource)
	}
	expect_closed!(conn)?
	Stdout.line!("wait sources passed")
}

accept_options : { accept_timeout : [NoTimeout, After(Duration)], io_timeout : Duration }
accept_options = { accept_timeout: After(long), io_timeout: long }

## A source of a response whose body does not end, and the server's side of it.
body_source! = |request, listener| {
	pending = Http.start_streaming!(request, {})
	conn = listener.accept!(accept_options)?
	# An answer that overtakes the request would be an error for the client.
	while conn.read_line!()? != "" {}
	conn.write_utf8!("HTTP/1.1 200 OK\r\nContent-Length: 100\r\n\r\npart")?
	Ok((pending.response!()?.when_ready("a part of the body"), conn))
}

## Read what the client sent, up to the end. A live leaked request or response
## would time out here.
expect_closed! : Tcp.Connection => Try({}, _)
expect_closed! = |conn|
	match conn.read_up_to!(1000) {
		Ok(_) => expect_closed!(conn)
		Err(EndOfInput) | Err(TcpErr(ConnectionReset)) => Ok({})
		Err(Interrupted) => Err(Interrupted)
		Err(TcpErr(err)) => Err(TcpErr(err))
	}

received : Str
received = "the server's connection has a line for whoever reads it"

accepted_source! : Tcp.Listener => Try(Wait.Source(Str), _)
accepted_source! = |listener| {
	server = listener.accept!(accept_options)?
	Ok(server.when_ready(Line, received))
}

expect_received! : Wait.Source(Str) => Try({}, _)
expect_received! = |source|
	if Wait.first!([source])? == received {
		Ok({})
	} else {
		Err(WrongSource)
	}
