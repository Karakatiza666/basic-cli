## `Wait.first!` over every kind of source, with peers in another process so
## that waits really wait.
##
## The argument is the PEM file of the certificate that the TLS echo server of
## scripts/tls_test_server.py presents. This app starts itself as `peer`: see
## `peer!`.
app [main!] { pf: platform "../platform/main.roc" }

import pf.Cmd
import pf.Duration
import pf.Env
import pf.Monotonic
import pf.OsStr
import pf.Path
import pf.Sleep
import pf.Stdout
import pf.Tcp
import pf.UnixSocket
import pf.Wait

## Longer than any wait here takes, so reaching it is a missed wake.
long : Duration
long = Duration.seconds(30)

options : { connect_timeout : Duration, io_timeout : Duration }
options = { connect_timeout: long, io_timeout: long }

accept_options : { accept_timeout : [NoTimeout, After(Duration)], io_timeout : Duration }
accept_options = { accept_timeout: After(long), io_timeout: long }

socket_path : Path.Path
socket_path = "s"

check : Bool, Str -> Try({}, [CheckFailed(Str)])
check = |condition, message| if (condition) Ok({}) else Err(CheckFailed(message))

main! : List(OsStr) => Try({}, _)
main! = |args|
	match args.map(OsStr.display) {
		["peer", "tcp", port] => peer!(Tcp.connect!("127.0.0.1", U16.from_str(port) ?? 0, options)?)
		["peer", "unix"] => peer!(UnixSocket.connect!(socket_path, options)?)
		[ca_file] => {
			times!()?
			Stdout.line!("times: ok")?
			tcp!()?
			Stdout.line!("tcp: ok")?
			unix!()?
			Stdout.line!("unix: ok")?
			tls!(Path.from_os_str(OsStr.from_str(ca_file)).read_bytes!()?)?
			Stdout.line!("tls: ok")
		}
		_ => Err(MissingCaFile)
	}

## Answer each line `go` with one line, late and in two pieces. Any other line
## ends the connection.
peer! = |conn| {
	conn.write_utf8!("hello\n")?
	while conn.read_line!()? == "go" {
		Sleep.millis!(5)?
		conn.write_utf8!("ans")?
		Sleep.millis!(5)?
		conn.write_utf8!("wer\n")?
	}
	Ok({})
}

start_peer! : List(Str) => Try(Cmd.Child, _)
start_peer! = |args|
	# The value is empty so that only this process reports its live handles.
	Cmd.new(Path.to_os_str(Env.exe_path!()?))
		.arg("peer")
		.args(args.map(OsStr.from_str))
		.env("BASIC_CLI_LIVE_HANDLES", "")
		.spawn!()

times! : () => Try({}, _)
times! = || {
	check(Wait.first!([]).map_ok(|{}| {}) == Err(NoSources), "an empty list")?
	check(Wait.first!([Wait.now("now")]) == Ok("now"), "now")?
	check(Wait.first!([Wait.after!(long, Late), Wait.after!(Duration.zero, Zero)]) == Ok(Zero), "a zero timer")?
	check(Wait.first!([Wait.now(2).map(|n| n * 3)]) == Ok(6), "map changes the value")?

	# The earliest time wins, and it is counted from `after!`.
	start = Monotonic.now!()
	deadline = Wait.after!(Duration.millis(60), Deadline)
	var $ticks = 0
	while Wait.first!([Wait.after!(Duration.millis(10), Tick), deadline])? == Tick {
		$ticks = $ticks + 1
	}
	elapsed = start.elapsed!()
	check($ticks >= 1 and $ticks <= 6, "ticks before the deadline")?
	check(elapsed >= Duration.millis(60) and elapsed < long, "a deadline shared by several waits")
}

tcp! : () => Try({}, _)
tcp! = || {
	listener = Tcp.listen!("127.0.0.1", 0, long)?
	port = listener.local_port!()?.to_str()
	exchange!(listener, ["tcp", port])?
	listener.close!()?
	check(Wait.first!([listener.when_ready(Closed), Wait.after!(long, Late)]) == Ok(Closed), "a closed listener")
}

unix! : () => Try({}, _)
unix! = || {
	listener = UnixSocket.listen!(socket_path)?
	exchange!(listener, ["unix"])?
	listener.close!()?
	socket_path.delete!()?
	check(Wait.first!([listener.when_ready(Closed), Wait.after!(long, Late)]) == Ok(Closed), "a closed listener")
}

## Two clients at once: each of them connects, answers and leaves at its own
## time, and one loop follows both.
exchange! = |listener, peer_args| {
	check(Wait.first!([listener.when_ready(Client), Wait.after!(Duration.millis(20), Nobody)])? == Nobody, "no client yet")?
	first_child = start_peer!(peer_args)?
	check(Wait.first!([listener.when_ready(Client), Wait.after!(long, Late)])? == Client, "the first client")?
	first = listener.accept!(accept_options)?
	second_child = start_peer!(peer_args)?
	check(Wait.first!([listener.when_ready(Client), Wait.after!(long, Late)])? == Client, "the second client")?
	second = listener.accept!(accept_options)?
	check(Wait.first!([listener.when_ready(Client), Wait.after!(Duration.millis(20), Nobody)])? == Nobody, "both were accepted")?

	# Data that nobody reads stays ready, and does not hide anything else.
	check(first.read_line!()? == "hello", "a read before any wait")?
	check(Wait.first!([second.when_ready(Line, Hello), Wait.after!(long, Late)])? == Hello, "the greeting")?
	first.write_utf8!("go\n")?
	var $greetings = 0
	while Wait.first!([second.when_ready(Bytes, Greeting), first.when_ready(Line, Answer)])? == Greeting {
		$greetings = $greetings + 1
	}
	check(first.read_line!()? == "answer", "an answer beside a busy connection")?
	check(second.read_line!()? == "hello", "waiting consumed nothing")?

	# Each connection gets its next request once it has answered the last one.
	# Every third answer is read without a wait.
	var $first_left = 20
	var $second_left = 20
	first.write_utf8!("go\n")?
	second.write_utf8!("go\n")?
	while $first_left > 0 or $second_left > 0 {
		event = Wait.first!([first.when_ready(Line, First), second.when_ready(Exactly(7), Second), Wait.after!(long, Late)])?
		match event {
			First => {
				check(first.read_line!()? == "answer", "the first answer")?
				$first_left = $first_left.minus_saturated(1)
				if $first_left > 0 {
					first.write_utf8!("go\n")?
					if $first_left % 3 == 0 {
						check(first.read_line!()? == "answer", "a direct read")?
						first.write_utf8!("go\n")?
					}
				}
			}
			Second => {
				check(second.read_exactly!(7)? == Str.to_utf8("answer\n"), "the second answer")?
				$second_left = $second_left.minus_saturated(1)
				if $second_left > 0 {
					second.write_utf8!("go\n")?
				}
			}
			_ => {
				return Err(CheckFailed("a missed wake"))
			}
		}
	}

	# The goals differ on the same bytes.
	first.write_utf8!("go\n")?
	check(Wait.first!([first.when_ready(Until('w'), Delimiter), Wait.after!(long, Late)])? == Delimiter, "a delimiter")?
	check(first.read_until!('w')? == Str.to_utf8("answ"), "delimited bytes")?
	short = first.with_line_limit(2)
	check(Wait.first!([short.when_ready(Line, TooLong), Wait.after!(long, Late)])? == TooLong, "an over-long line")?
	check(short.read_line!() == Err(ReadLimitExceeded(2)), "is reported by the read")?
	check(Wait.first!([first.when_ready(Bytes, Data), Wait.after!(Duration.millis(20), Nothing)])? == Nothing, "nothing is left")?

	# A source keeps its connection open. The end of input makes it ready.
	first.write_utf8!("leave\n")?
	check(Wait.first!([first.when_ready(Bytes, End), Wait.after!(long, Late)])? == End, "the end of input")?
	check(first.read_line!() == Err(EndOfInput), "is reported by the read")?
	second.write_utf8!("leave\n")?
	check(Wait.first!([second.when_ready(Exactly(100), End), Wait.after!(long, Late)])? == End, "the end of input is ready for every goal")?
	check(second.read_exactly!(100) == Err(UnexpectedEndOfInput), "a short read")?
	check(first_child.wait!()?.status == Exited(0) and second_child.wait!()?.status == Exited(0), "the peers end well")
}

tls! : List(U8) => Try({}, _)
tls! = |ca| {
	conn = Tcp.connect_tls!("localhost", 8443, { connect_timeout: long, io_timeout: long, tls: { trust: AddPem(ca) } })?
	# The server has sent session tickets: something for the socket, but nothing
	# for a read.
	check(Wait.first!([conn.when_ready(Bytes, Data), Wait.after!(Duration.millis(100), Nothing)])? == Nothing, "a record without data")?
	var $left = 50
	while $left > 0 {
		conn.write_utf8!("line ${$left.to_str()}\n")?
		check(Wait.first!([conn.when_ready(Line, Echo), Wait.after!(long, Late)])? == Echo, "an echo")?
		check(conn.read_line!()? == "line ${$left.to_str()}", "the line it announced")?
		$left = $left - 1
	}
	Ok({})
}
