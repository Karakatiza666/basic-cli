## Children that several tasks use at once, and how they end. Most children are
## shell scripts, for Unix only. With `on-any-system` they are this program.
app [main!] { pf: platform "../platform/main.roc" }

import pf.Cmd
import pf.Duration
import pf.Env
import pf.Monotonic
import pf.OsStr
import pf.Path
import pf.Shared
import pf.Signal
import pf.Stdin
import pf.Stdout
import pf.System
import pf.Task
import pf.Wait

main! : List(OsStr) => Try({}, _)
main! = |args| {
	match args.map(OsStr.display) {
		["on-any-system"] => return on_any_system!()
		["echo"] => return echo!()
		["write", count] => return Stdout.write_bytes!(List.repeat(120, U64.from_str(count)?))
		["beat", file] => return beat!(Path.from_os_str(OsStr.from_str(file)))
		["parent-of-beat", file] => return Cmd.new(Env.exe_path!()?.to_os_str()).args(["beat", OsStr.from_str(file)]).call!()
		_ => {}
	}
	unix = match System.target!().os() {
		Linux(os) => os.unix()
		MacOS(os) => os.unix()
		Windows(_) => return Err(NeedsUnix)
	}
	match args.map(OsStr.display) {
		["interrupted", ..] => {
			Signal.catch!([Terminate(unix)])?
			return interrupted!()
		}
		["exec"] => return exec_from_a_task!(unix)
		_ => {}
	}
	read_write_stop!()?
	ignores_the_request!()?
	group!()?
	paused!()?
	ready!()?
	canceled_run!()?
	signals!()?
	stopped_program!()
}

sh : Str -> Cmd.Command
sh = |script| Cmd.new("sh").args(["-c", "${script}"]).manage_tree(True)

piped : Str -> Cmd.Command
piped = |script| sh(script).stdin(Pipe).stdout(Pipe)

check : Bool, Str -> Try({}, [Wrong(Str)])
check = |right, what| if (right) Ok({}) else Err(Wrong(what))

# All output, as text, until the child has ended.
read_all! : Cmd.Child => Try(Str, _)
read_all! = |child| {
	var $bytes = []
	while True {
		match child.read!(Duration.seconds(20)) {
			Ok(Stdout(chunk)) => {
				$bytes = $bytes.concat(chunk)
			}
			Ok(Stderr(_)) => {}
			Err(EndOfInput) => return Ok(Str.from_utf8_lossy($bytes))
			Err(other) => return Err(other)
		}
	}
}

is_alive! : Str => Bool
is_alive! = |pid|
	# A zombie that nobody reaps counts as ended.
	match Cmd.capture!("ps", ["-o", "stat=", "-p", "${pid}"]) {
		Ok(state) => !state.starts_with("Z")
		Err(_) => False
	}

ends! : Str => Bool
ends! = |pid| {
	for _ in 0..<100 {
		if !is_alive!(pid) {
			return True
		}
		_ = Duration.millis(20).sleep!()
	}
	False
}

# One task reads lines, one writes them, one waits, and `main!` stops the child.
read_write_stop! : () => Try({}, _)
read_write_stop! = || {
	child = piped("trap 'echo bye; exit 3' TERM; while read line; do echo \"got $line\"; done; while :; do sleep 0.02; done").spawn!()?
	seen = Shared.new!("")
	Task.scope!(
		|scope| {
			reader = Task.spawn!(
				scope,
				|_| {
					while True {
						match child.read!(Duration.seconds(20)) {
							Ok(Stdout(chunk)) => seen.update!(|text| (text.concat(Str.from_utf8_lossy(chunk)), {}))
							Ok(Stderr(_)) => {}
							Err(EndOfInput) => return Ok({})
							Err(other) => return Err(other)
						}
					}
				},
			)
			writer = Task.spawn!(
				scope,
				|_| {
					for n in 1.U64..=200 {
						child.write_utf8!("line ${n.to_str()}\n", Duration.seconds(20))?
					}
					Ok({})
				},
			)
			writer.await!()?
			seen.update_when!(After(Duration.seconds(20)), |text| if (text.contains("got line 200\n")) Ok((text, {})) else Err(NotYet))?
			waiter = Task.spawn!(scope, |_| child.wait!())
			child.stop!(Duration.seconds(20))?
			check(waiter.await!()?.status == Exited(3), "status after stop")?
			reader.await!()
		},
	)?
	text = seen.get!()
	check(text.starts_with("got line 1\ngot line 2\n") and text.ends_with("got line 200\nbye\n"), "lines")?
	child.close!()?
	check(child.stop!(Duration.zero) == Err(Closed), "stop after close")?
	Stdout.line!("read, write, wait and stop: ok")
}

ignores_the_request! : () => Try({}, _)
ignores_the_request! = || {
	child = piped("trap '' TERM; echo ready; while :; do sleep 0.02; done").spawn!()?
	_ = child.read!(Duration.seconds(20))?
	started = Monotonic.now!()
	child.stop!(Duration.millis(200))?
	took = started.elapsed!()
	check(took.to_millis() >= 200 and took.to_millis() < 10000, "grace")?
	check(child.wait!()?.status == Signaled(9), "killed")?
	Stdout.line!("ignores SIGTERM: ok")
}

# The child has exited, and a process of its group has not.
group! : () => Try({}, _)
group! = || {
	child = piped("sleep 60 </dev/null >/dev/null 2>&1 & echo $!").spawn!()?
	grandchild = read_all!(child)?.trim()
	check(child.wait!()?.status == Exited(0), "leader")?
	check(is_alive!(grandchild), "its own exit ends nothing else")?
	child.stop!(Duration.seconds(20))?
	check(ends!(grandchild), "group")?
	Stdout.line!("rest of the group: ok")
}

paused! : () => Try({}, _)
paused! = || {
	child = piped("head -c 5000000 /dev/zero").pending_limit(10000).pause_when_full(True).spawn!()?
	Duration.millis(100).sleep!()?
	check(child.poll!()? == Running, "waits for its reader")?
	check(read_all!(child)?.count_utf8_bytes() == 5000000, "all bytes")?
	check(child.wait!()?.status == Exited(0), "paused child")?
	endless = piped("exec yes").pending_limit(10000).pause_when_full(True).spawn!()?
	endless.stop!(Duration.seconds(20))?
	check(endless.wait!()?.status == Signaled(15), "endless child")?
	Stdout.line!("pause_when_full: ok")
}

ready! : () => Try({}, _)
ready! = || {
	child = piped("read line; echo \"$line\"; read line").spawn!()?
	quiet = Wait.first!([child.when_ready(Child), Wait.after!(Duration.millis(50), Time)])?
	check(quiet == Time, "quiet child")?
	child.write_utf8!("hello\n", Duration.seconds(20))?
	for _ in 0..<2 {
		check(Wait.first!([child.when_ready(Child), Wait.after!(Duration.seconds(20), Time)])? == Child, "chunk")?
	}
	check(child.read!(Duration.zero) == Ok(Stdout("hello\n".to_utf8())), "read")?
	child.close_stdin!()?
	check(Wait.first!([child.when_ready(Child), Wait.after!(Duration.seconds(20), Time)])? == Child, "end")?
	check(child.read!(Duration.zero) == Err(EndOfInput), "end of input")?
	Stdout.line!("when_ready: ok")
}

# Canceling a task ends the command that it runs, and all of its processes.
canceled_run! : () => Try({}, _)
canceled_run! = || {
	file = "child-tasks-pid.txt"
	Path.write_utf8!("${file}", "")?
	Task.scope!(
		|scope| {
			run = Task.spawn!(scope, |_| sh("sleep 60 & echo $! > ${file}; wait").run!())
			var $pid = ""
			while $pid.is_empty() {
				Duration.millis(20).sleep!()?
				$pid = Path.read_utf8!("${file}")?.trim()
			}
			run.cancel!()
			check(
				match run.await!() {
					Err(Canceled) => True
					_ => False
				},
				"canceled",
			)?
			check(ends!($pid), "canceled command")
		},
	)?
	Path.delete!("${file}")?
	Stdout.line!("canceled run: ok")
}

# A task blocks signals, but what it starts gets them.
signals! : () => Try({}, _)
signals! = || {
	Task.scope!(
		|scope| {
			statuses = Task.spawn!(
				scope,
				|_| {
					var $all = []
					for signal in ["TERM", "USR1", "USR2"] {
						$all = $all.append(sh("kill -${signal} $$; exit 9").run!()?.status)
					}
					Ok($all)
				},
			).await!()?
			check(statuses.keep_if(|status| status == Exited(9)).is_empty(), "signals of a child")
		},
	)?
	Stdout.line!("signals: ok")
}

exec_from_a_task! : System.Unix => Try({}, _)
exec_from_a_task! = |unix|
	Task.scope!(
		|scope| Task.spawn!(scope, |_| Cmd.exec!(unix, "/bin/sh", ["-c", "echo replaced; kill -TERM $$; exit 9"])).await!(),
	)

# `Terminate` ends the scope, whose tasks each stop a child that ignores SIGTERM.
stopped_program! : () => Try({}, _)
stopped_program! = || {
	this = Env.exe_path!()?
	replaced = Cmd.new(this.to_os_str()).arg("exec").run!()?
	check(replaced.status == Signaled(15) and replaced.stdout_utf8_lossy() == "replaced\n", "exec")?
	started = Monotonic.now!()
	stopped = Cmd.new(this.to_os_str()).arg("interrupted").run!()?
	check(stopped.status == Exited(143), "exit code ${Str.inspect(stopped)}")?
	# All at the same time, and not one after the other.
	check(started.elapsed!().to_millis() < 15000, "time")?
	pids = stopped.stdout_utf8_lossy().trim().split_on("\n")
	check(pids.len() == 20, "children")?
	for pid in pids {
		check(ends!(pid), "child of a stopped program")?
	}
	Stdout.line!("stopped program: ok")
}

interrupted! : () => Try({}, _)
interrupted! = ||
	Task.scope!(
		|scope| {
			ready = Shared.new!(0.U64)
			for _ in 0.U64..<20 {
				_ = Task.spawn!(
					scope,
					|_| {
						child = piped("trap '' TERM; echo ready; while :; do sleep 0.05; done").spawn!()?
						_ = child.read!(Duration.seconds(20))?
						Stdout.line!(child.pid().to_str())?
						ready.update!(|n| (n + 1, {}))
						end = child.read!(Duration.seconds(60))
						child.stop!(Duration.millis(300))?
						check(child.poll!() != Ok(Running), "still running")?
						match end {
							Err(Interrupted) => Err(Interrupted)
							_ => Err(Wrong("read"))
						}
					},
				)
			}
			ready.update_when!(After(Duration.seconds(30)), |n| if (n == 20) Ok((n, {})) else Err(NotYet))?
			_ = Cmd.call!("sh", ["-c", "kill -TERM $PPID"])?
			Duration.seconds(60).sleep!()
		},
	)

echo! : () => Try({}, _)
echo! = || {
	for! line in Stdin.lines() {
		Stdout.line!("got ${line?}")?
	}
	# `wait!` closes the input, but only `stop!` may end this.
	Duration.seconds(60).sleep!()
}

# Shows for a minute that it is alive.
beat! : Path => Try({}, _)
beat! = |file| {
	for _ in 0.U64..<1200 {
		file.append_bytes!([46])?
		Duration.millis(50).sleep!()?
	}
	Ok({})
}

on_any_system! : () => Try({}, _)
on_any_system! = || {
	this = Env.exe_path!()?.to_os_str()

	# One task writes, one waits, and `main!` reads and stops the child.
	child = Cmd.new(this).arg("echo").manage_tree(True).stdin(Pipe).stdout(Pipe).spawn!()?
	check(Wait.first!([child.when_ready(Child), Wait.after!(Duration.millis(100), Time)])? == Time, "quiet child")?
	Task.scope!(
		|scope| {
			writer = Task.spawn!(
				scope,
				|_| {
					for n in 1.U64..=200 {
						child.write_utf8!("line ${n.to_str()}\n", Duration.seconds(20))?
					}
					Ok({})
				},
			)
			check(Wait.first!([child.when_ready(Child), Wait.after!(Duration.seconds(20), Time)])? == Child, "output")?
			var $text = ""
			while !$text.contains("got line 200") {
				match child.read!(Duration.seconds(20))? {
					Stdout(chunk) => {
						$text = $text.concat(Str.from_utf8_lossy(chunk))
					}
					Stderr(_) => {}
				}
			}
			writer.await!()?
			# Not earlier, as `wait!` closes the input.
			waiter = Task.spawn!(scope, |_| child.wait!())
			child.stop!(Duration.seconds(20))?
			check(waiter.await!()?.status != Exited(0), "status after stop")?
			_ = read_all!(child)?
			check(child.read!(Duration.zero) == Err(EndOfInput), "the end of its output")
		},
	)?
	Stdout.line!("read, write, wait and stop: ok")?

	paused = Cmd.new(this).args(["write", "5000000"]).stdout(Pipe).pending_limit(10000).pause_when_full(True).spawn!()?
	Duration.millis(300).sleep!()?
	check(paused.poll!()? == Running, "waits for its reader")?
	check(read_all!(paused)?.count_utf8_bytes() == 5000000, "all bytes")?
	check(paused.wait!()?.status == Exited(0), "paused child")?
	Stdout.line!("pause_when_full: ok")?

	# Canceling a task ends the command that it runs, and the one which that started.
	file : Path
	file = "child-tasks-beat.txt"
	file.write_bytes!([])?
	Task.scope!(
		|scope| {
			run = Task.spawn!(scope, |_| Cmd.new(this).args(["parent-of-beat", file.to_os_str()]).manage_tree(True).run!())
			while file.size_in_bytes!()? == 0 {
				Duration.millis(20).sleep!()?
			}
			run.cancel!()
			check(
				match run.await!() {
					Err(Canceled) => True
					_ => False
				},
				"canceled",
			)
		},
	)?
	var $size = 0
	for _ in 0.U64..<50 {
		if file.size_in_bytes!()? != $size {
			$size = file.size_in_bytes!()?
			Duration.millis(200).sleep!()?
		}
	}
	size = $size
	Duration.millis(500).sleep!()?
	check(file.size_in_bytes!()? == size, "canceled command")?
	Stdout.line!("canceled run: ok")
}
