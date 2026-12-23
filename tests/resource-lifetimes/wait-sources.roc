## Sources own the connection or listener behind them, and waiting releases
## the list it is given.
app [main!] { pf: platform "../../platform/main.roc" }

import pf.Duration
import pf.OsStr
import pf.Stdout
import pf.Tcp
import pf.Wait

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

	Stdout.line!("wait sources passed")
}

received : Str
received = "the server's connection has a line for whoever reads it"

accepted_source! : Tcp.Listener => Try(Wait.Source(Str), _)
accepted_source! = |listener| {
	server = listener.accept!({ accept_timeout: After(long), io_timeout: long })?
	Ok(server.when_ready(Line, received))
}

expect_received! : Wait.Source(Str) => Try({}, _)
expect_received! = |source|
	if Wait.first!([source])? == received {
		Ok({})
	} else {
		Err(WrongSource)
	}
