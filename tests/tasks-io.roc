## Handles and standard I/O that several tasks use at the same time.
##
## This app starts itself: as `lines` it prints from two tasks, and as `stdin`
## it reads from two tasks.
app [main!] { pf: platform "../platform/main.roc" }

import pf.Cmd
import pf.Duration
import pf.Env
import pf.File
import pf.Monotonic
import pf.OsStr
import pf.Path
import pf.Shared
import pf.Sleep
import pf.Stdin
import pf.Stdout
import pf.Task
import pf.Tcp
import pf.UnixSocket
import pf.Wait

## Longer than anything here takes, so reaching it is a missed wake.
long : Duration
long = Duration.seconds(20)

options : { connect_timeout : Duration, io_timeout : Duration }
options = { connect_timeout: long, io_timeout: long }

forever : { accept_timeout : [NoTimeout, After(Duration)], io_timeout : Duration }
forever = { accept_timeout: NoTimeout, io_timeout: long }

check : Bool, Str -> Try({}, [CheckFailed(Str)])
check = |condition, message| if (condition) Ok({}) else Err(CheckFailed(message))

main! : List(OsStr) => Try({}, _)
main! = |args|
	match args.map(OsStr.display) {
		["lines"] => print_lines!()
		["stdin"] => read_lines!()
		_ => {
			accept!()?
			Stdout.line!("accept: ok")?
			duplex!()?
			Stdout.line!("duplex: ok")?
			cancel!()?
			Stdout.line!("cancel: ok")?
			wait!()?
			Stdout.line!("wait: ok")?
			files!()?
			Stdout.line!("files: ok")?
			stdio!()?
			Stdout.line!("stdio: ok")
		}
	}

listen! : () => Try((Tcp.Listener, U16), _)
listen! = || {
	listener = Tcp.listen!("127.0.0.1", 0, long)?
	port = listener.local_port!()?
	Ok((listener, port))
}

## Both ends of a connection.
pair! : () => Try((Tcp.Connection, Tcp.Connection), _)
pair! = || {
	(listener, port) = listen!()?
	client = Tcp.connect!("127.0.0.1", port, options)?
	server = listener.accept!(forever)?
	Ok((client, server))
}

## Two tasks accept from one listener, and `close!` ends a third that waits.
accept! : () => Try({}, _)
accept! = || {
	(listener, port) = listen!()?
	Task.scope!(
		|scope| {
			serve! = |_| {
				conn = listener.accept!(forever)?
				conn.write_utf8!("hello ${conn.read_line!()?}\n")?
				Ok({})
			}
			one = Task.spawn!(scope, serve!)
			two = Task.spawn!(scope, serve!)
			a = Tcp.connect!("127.0.0.1", port, options)?
			b = Tcp.connect!("127.0.0.1", port, options)?
			# Each task serves one client to its end, so this needs both.
			b.write_utf8!("b\n")?
			check(b.read_line!()? == "hello b", "client b")?
			a.write_utf8!("a\n")?
			check(a.read_line!()? == "hello a", "client a")?
			one.await!()?
			two.await!()?

			waiting = Task.spawn!(
				scope,
				|_| match listener.accept!(forever) {
					Err(Closed) => Ok("closed")
					_ => Ok("something else")
				},
			)
			ready = Task.spawn!(scope, |_| Wait.first!([listener.when_ready("ready"), Wait.after!(long, "late")]))
			Sleep.millis!(50)?
			listener.close!()?
			check(waiting.await!()? == "closed", "accept after close")?
			check(ready.await!()? == "ready", "when_ready after close")?
			# The port is free at once.
			again = Tcp.listen!("127.0.0.1", port, long)?
			check(again.local_port!()? == port, "port")
		},
	)
}

## One task reads what comes back of what another one writes. Neither could do its
## part alone: together it is more than the sockets hold.
duplex! : () => Try({}, _)
duplex! = || {
	(client, server) = pair!()?
	block = List.repeat('x', 63 * 1024).append('\n')
	blocks = 400
	Task.scope!(
		|scope| {
			Task.run!(
				scope,
				"echo",
				|_| {
					for! chunk in server.chunks() {
						server.write_bytes!(chunk?)?
					}
					Ok({})
				},
			)
			writer = Task.spawn!(
				scope,
				|_| {
					for _ in 0..<blocks {
						client.write_bytes!(block)?
					}
					Ok({})
				},
			)
			reader = Task.spawn!(
				scope,
				|_| {
					var $right = 0
					for _ in 0..<blocks {
						$right = if (client.read_until!('\n')? == block) $right + 1 else $right
					}
					Ok($right)
				},
			)
			check(reader.await!()? == blocks, "echoed blocks")?
			writer.await!()
		},
	)
}

## A canceled read ends at once and consumes nothing.
cancel! : () => Try({}, _)
cancel! = || {
	(client, server) = pair!()?
	server.write_utf8!("half ")?
	Task.scope!(
		|scope| {
			reading = Task.spawn!(scope, |_| client.read_line!())
			# It waits for the turn of the first.
			next = Task.spawn!(scope, |_| client.read_line!())
			Sleep.millis!(50)?
			start = Monotonic.now!()
			reading.cancel!()
			next.cancel!()
			check(reading.await!().map_ok(|_| {}) == Err(Canceled), "a canceled read")?
			check(next.await!().map_ok(|_| {}) == Err(Canceled), "a canceled wait for a turn")?
			check(start.elapsed!().to_millis() < 2000, "a slow cancel")?
			server.write_utf8!("line\n")?
			check(client.read_line!()? == "half line", "the line after a cancel")
		},
	)?

	# The end of a scope does the same to every kind of wait.
	(listener, _) = listen!()?
	unix_listener = UnixSocket.listen!("s")?
	unix_client = UnixSocket.connect!("s", options)?
	unix_server = unix_listener.accept!(forever)?
	start = Monotonic.now!()
	Task.scope!(
		|scope| {
			Task.run!(scope, "accept", |_| listener.accept!(forever).map_ok(|_| {}))
			Task.run!(scope, "unix accept", |_| unix_listener.accept!(forever).map_ok(|_| {}))
			Task.run!(scope, "unix read", |_| unix_client.read_line!().map_ok(|_| {}))
			Task.run!(scope, "wait", |_| Wait.first!([listener.when_ready({}), client.when_ready(Line, {})]))
			Task.run!(
				scope,
				"write",
				|_| {
					while True {
						client.write_bytes!(List.repeat(0, 1_000_000))?
					}
				},
			)
			Sleep.millis!(50)
		},
	)?
	check(start.elapsed!().to_millis() < 3000, "a slow end of a scope")?
	# This also keeps the other end open until here.
	check(server.read_exactly!(1000)? == List.repeat(0, 1000), "the start of a canceled write")?
	unix_server.write_utf8!("still here\n")?
	check(unix_client.read_line!()? == "still here", "the Unix socket after a cancel")
}

## `Wait.first!` on tasks, and on handles that others use.
wait! : () => Try({}, _)
wait! = || {
	(client, server) = pair!()?
	Task.scope!(
		|scope| {
			quick = Task.spawn!(scope, |_| Ok(1))
			check(Wait.first!([quick.when_done("done"), Wait.after!(long, "late")])? == "done", "a task that ends")?
			check(Wait.first!([quick.when_done("done")])? == "done", "a task that has ended")?

			slow = Task.spawn!(scope, |_| Sleep.millis!(100))
			check(Wait.first!([slow.when_done("done"), Wait.after!(Duration.millis(10), "tick")])? == "tick", "a task that runs")?
			also = Task.spawn!(scope, |_| Wait.first!([slow.when_done("done"), Wait.after!(long, "late")]))
			check(Wait.first!([slow.when_done("done"), Wait.after!(long, "late")])? == "done", "a slow task")?
			check(also.await!()? == "done", "a second wait for one task")?

			stopped = Task.spawn!(scope, |_| Sleep.seconds!(60.0))
			stopped.cancel!()
			check(Wait.first!([stopped.when_done("done"), Wait.after!(long, "late")])? == "done", "a canceled task")?

			# Another task reads. The data that it leaves makes the source ready.
			reader = Task.spawn!(scope, |_| client.read_exactly!(3))
			Sleep.millis!(50)?
			check(Wait.first!([client.when_ready(Bytes, "ready"), Wait.after!(Duration.millis(50), "tick")])? == "tick", "a handle in use")?
			both = Task.spawn!(scope, |_| Wait.first!([client.when_ready(Bytes, "ready"), Wait.after!(long, "late")]))
			Sleep.millis!(20)?
			server.write_utf8!("abcdef")?
			check(Wait.first!([client.when_ready(Bytes, "ready"), Wait.after!(long, "late")])? == "ready", "the rest of the data")?
			check(both.await!()? == "ready", "a second wait for one socket")?
			check(reader.await!()? == "abc".to_utf8(), "the reader's part")?
			check(client.read_exactly!(3)? == "def".to_utf8(), "the rest")?

			# While one task waits for a handle, others use it.
			waiting = Task.spawn!(scope, |_| Wait.first!([client.when_ready(Exactly(100), "ready"), Wait.after!(long, "late")]))
			for _ in 0..<50 {
				server.write_utf8!("line\n")?
				check(client.read_line!()? == "line", "a read during a wait")?
				client.write_utf8!("answer\n")?
				check(server.read_line!()? == "answer", "a write during a wait")?
			}
			server.write_bytes!(List.repeat('x', 100))?
			check(waiting.await!()? == "ready", "a wait during reads")
		},
	)
}

## Tasks share one writer, and then one reader.
files! : () => Try({}, _)
files! = || {
	path : Path
	path = "shared.txt"
	tasks : U64
	tasks = 4
	lines : U64
	lines = 500
	File.with_writer!(
		path,
		Truncate,
		{},
		|writer|
			Task.scope!(
				|scope| {
					var $tasks = []
					for id in 0..<tasks {
						line = "${Str.repeat(id.to_str(), 100)}\n"
						$tasks = $tasks.append(
							Task.spawn!(
								scope,
								|_| {
									for _ in 0..<lines {
										writer.write_utf8!(line)?
									}
									Ok({})
								},
							),
						)
					}
					for task in $tasks {
						task.await!()?
					}
					Ok({})
				},
			),
	)?
	reader = File.open_reader!(path)?
	total = Shared.new!(0.U64)
	Task.scope!(
		|scope| {
			var $tasks = []
			for _ in 0..<tasks {
				$tasks = $tasks.append(
					Task.spawn!(
						scope,
						|_| {
							for! line in reader.lines() {
								whole = if (is_whole(line?, 100)) 1.U64 else 0
								total.update!(|n| (n + whole, {}))
							}
							Ok({})
						},
					),
				)
			}
			for task in $tasks {
				task.await!()?
			}
			Ok({})
		},
	)?
	check(total.get!() == tasks * lines, "whole lines: ${total.get!().to_str()}")
}

## Whether a line has one repeated digit and nothing of another line.
is_whole : Str, U64 -> Bool
is_whole = |line, length| {
	bytes = line.to_utf8()
	bytes.len() == length and bytes.all(|byte| Ok(byte) == bytes.first())
}

long_line : U64
long_line = 100_000

## More than one write of the system for each line.
print_lines! : () => Try({}, _)
print_lines! = ||
	Task.scope!(
		|scope| {
			print! = |digit|
				Task.spawn!(
					scope,
					|_| {
						for _ in 0..<40 {
							Stdout.line!(Str.repeat(digit, long_line))?
						}
						Ok({})
					},
				)
			one = print!("1")
			two = print!("2")
			one.await!()?
			two.await!()
		},
	)

read_lines! : () => Try({}, _)
read_lines! = || {
	Task.scope!(
		|scope| {
			blocked = Task.spawn!(scope, |_| Stdin.line!())
			queued = Task.spawn!(scope, |_| Stdin.line!())
			Sleep.millis!(50)?
			queued.cancel!()
			check(queued.await!().map_ok(|_| {}) == Err(Canceled), "a queued read of stdin")?
			blocked.cancel!()
			check(blocked.await!().map_ok(|_| {}) == Err(Canceled), "a read of stdin")?
			Stdout.line!("canceled")
		},
	)?
	total = Shared.new!(0.U64)
	Task.scope!(
		|scope| {
			count! = |_| {
				for! line in Stdin.lines() {
					whole = if (is_whole(line?, 100)) 1.U64 else 0
					total.update!(|n| (n + whole, {}))
				}
				Ok({})
			}
			one = Task.spawn!(scope, count!)
			two = Task.spawn!(scope, count!)
			one.await!()?
			two.await!()
		},
	)?
	Stdout.line!("lines: ${total.get!().to_str()}")
}

## Run this app again, so that its output can be looked at.
self! : Str => Try(Cmd.Command, _)
self! = |mode|
	# The value is empty so that only this process reports its live handles.
	Ok(
		Cmd.new(Path.to_os_str(Env.exe_path!()?))
			.arg(OsStr.from_str(mode))
			.env("BASIC_CLI_LIVE_HANDLES", ""),
	)

stdio! : () => Try({}, _)
stdio! = || {
	printed = self!("lines")?.capture!()?
	lines = printed.split_on("\n").keep_if(|line| !line.is_empty())
	check(lines.len() == 80 and lines.all(|line| is_whole(line, long_line)), "whole lines on stdout")?

	child = self!("stdin")?.stdin(Pipe).stdout(Pipe).spawn!()?
	match child.read!(long)? {
		Stdout(bytes) => check(bytes == "canceled\n".to_utf8(), "output of the reader")?
		Stderr(_) => return Err(CheckFailed("stderr"))
	}
	for n in 0.U64..<1000 {
		child.write_bytes!("${Str.repeat((n % 10).to_str(), 100)}\n".to_utf8(), long)?
	}
	child.close_stdin!()?
	match child.read!(long)? {
		Stdout(bytes) => check(bytes == "lines: 1000\n".to_utf8(), "lines of stdin: ${Str.from_utf8_lossy(bytes)}")?
		Stderr(_) => return Err(CheckFailed("stderr"))
	}
	_ = child.wait!()?
	Ok({})
}
