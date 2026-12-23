app [main!] { pf: platform "../platform/main.roc" }

import pf.Cmd
import pf.Duration
import pf.OsStr
import pf.Shared
import pf.Signal
import pf.Sleep
import pf.Stdout
import pf.Task
import pf.Tty
import pf.Wait

main! : List(OsStr) => Try({}, _)
main! = |args|
	match args.map(|arg| arg.display()) {
		[] => {
			results!()?
			stopping!()?
			shared!()?
			awaiting_each_other!(10)
		}
		["await-each-other"] => awaiting_each_other!(200)
		["signal"] => signal!()
		["signal-from-terminal"] => signal_from_terminal!()
		["signal-in-await"] => signal_in_await!()
		["insist"] => insist!()
		["insist-before"] => insist_before!()
		["crash"] => crash_in_a_task!()
		_ => Err(UnknownScenario)
	}

check : Bool, Str -> Try({}, [Wrong(Str)])
check = |right, what| if (right) Ok({}) else Err(Wrong(what))

# Wait until `count` tasks have called `begun!`: a task that is stopped before it
# begins never runs.
begun! : Shared(U64) => {}
begun! = |running| running.update!(|n| (n + 1, {}))

all_begun! : Shared(U64), U64 => Try({}, [Interrupted, TimedOut])
all_begun! = |running, count| running.update_when!(After(Duration.seconds(60)), |n| if (n >= count) Ok((n, {})) else Err(NotYet))

# What `await!` returns.
results! : () => Try({}, _)
results! = || {
	Task.scope!(
		|scope| {
			value = Task.spawn!(scope, |_| Ok("value"))
			check(value.await!()? == "value", "the result")?
			check(value.await!()? == "value", "the result again")?
			failed = Task.spawn!(scope, |_| if (value.await!()? == "value") Err(Broken(7)) else Ok({}))
			check(failed.await!() == Err(Broken(7)), "an error")?

			# Stopped while it waited.
			sleeper = Task.spawn!(scope, |_| Sleep.seconds!(60))
			Sleep.millis!(20)?
			sleeper.cancel!()
			sleeper.cancel!()
			check(sleeper.await!() == Err(Canceled), "canceled")?

			# Canceled, but it returned a result.
			stubborn = Task.spawn!(
				scope,
				|_| {
					_ = Sleep.seconds!(60)
					Ok(3)
				},
			)
			stubborn.cancel!()
			match stubborn.await!() {
				# It may not have begun yet.
				Ok(3) | Err(Canceled) => {}
				other => return Err(Wrong(Str.inspect(other)))
			}

			# Someone who awaits a canceled task is not canceled.
			outer = Task.spawn!(
				scope,
				|own| {
					inner = Task.spawn!(own, |_| Sleep.seconds!(60))
					inner.cancel!()
					before = inner.await!()
					Sleep.millis!(1)?
					Ok(before == Err(Canceled))
				},
			)
			check(outer.await!()?, "goes on after Canceled")?

			# The ends of tasks are sources.
			quick = Task.spawn!(scope, |_| Ok(1))
			slow = Task.spawn!(scope, |_| Sleep.seconds!(60))
			first = Wait.first!([slow.when_done("slow"), quick.when_done("quick"), Wait.after!(Duration.seconds(30), "late")])?
			check(first == "quick", "when_done")?
			running = Shared.new!(0)
			Task.run!(
				scope,
				"worker",
				|_| {
					begun!(running)
					Err(OutOfPaper)
				},
			)
			Task.run!(scope, "canceled worker", |_| Err(Canceled))
			all_begun!(running, 1)?
			# The line on stderr comes after the body.
			Sleep.millis!(500)
		},
	)?
	Stdout.line!("results: ok")
}

# What the end of a scope does.
stopping! : () => Try({}, _)
stopping! = || {
	log = Shared.new!([])
	note! = |text| log.update!(|all| (all.append(text), {}))
	running = Shared.new!(0)
	left = Task.scope!(
		|scope| {
			Task.run!(
				scope,
				"outer",
				|own| {
					Task.run!(
						own,
						"inner",
						|_| {
							begun!(running)
							result = Sleep.seconds!(60)
							note!("inner ${Str.inspect(result)}")
							Ok({})
						},
					)
					begun!(running)
					result = Sleep.seconds!(60)
					note!("outer ${Str.inspect(result)}")
					# From then on no effect waits, and no child starts.
					note!("again ${Str.inspect(Sleep.seconds!(60))}")
					match Cmd.new("sleep").arg("60").run!() {
						Err(Interrupted) => note!("no child")
						_ => note!("a child")
					}
					Ok({})
				},
			)
			all_begun!(running, 2)?
			Ok(scope)
		},
	)?
	entries = log.get!()
	for entry in ["inner Err(Interrupted)", "outer Err(Interrupted)", "again Err(Interrupted)", "no child"] {
		check(entries.contains(entry), "${entry} in ${Str.inspect(entries)}")?
	}
	check(entries.len() == 4, "nothing else")?
	late = Task.spawn!(left, |_| Ok(1))
	check(late.await!() == Err(Canceled), "a closed scope")?
	Stdout.line!("stopping: ok")
}

shared! : () => Try({}, _)
shared! = || {
	queue = Shared.new!([])
	pop! = |timeout|
		queue.update_when!(
			timeout,
			|items|
				match items {
					[] => Err(NotYet)
					[first, .. as rest] => Ok((rest, first))
				},
		)
	check(pop!(After(Duration.zero)) == Err(TimedOut), "empty")?
	check(pop!(After(Duration.millis(20))) == Err(TimedOut), "still empty")?
	queue.update!(|items| (items.append("a"), {}))
	check(pop!(After(Duration.zero)) == Ok("a"), "the first look needs no time")?
	Task.scope!(
		|scope| {
			popped = Task.spawn!(scope, |_| pop!(NoTimeout))
			Sleep.millis!(20)?
			queue.update!(|items| (items.append("b"), {}))
			check(popped.await!()? == "b", "woken")?
			stopped = Task.spawn!(scope, |_| pop!(NoTimeout))
			Sleep.millis!(20)?
			stopped.cancel!()
			check(stopped.await!() == Err(Canceled), "canceled")
		},
	)?
	old = queue.get!()
	queue.update!(|items| (items.append("c"), {}))
	check(old.is_empty() and queue.get!() == ["c"], "a value that was read does not change")?
	Stdout.line!("shared: ok")
}

# Tasks that await each other in a closing scope all have to stop: none of them
# may take the end of another for a cancellation of that one alone.
awaiting_each_other! : U64 => Try({}, _)
awaiting_each_other! = |rounds| {
	wrong = Shared.new!(0)
	for _ in 0..<rounds {
		Task.scope!(
			|scope| {
				var $last = Task.spawn!(scope, |_| Sleep.seconds!(60))
				for _ in 0..<30 {
					before = $last
					$last = Task.spawn!(
						scope,
						|_| {
							result = before.await!()
							if result == Err(Canceled) {
								wrong.update!(|n| (n + 1, {}))
							}
							result
						},
					)
				}
			},
		)
	}
	check(wrong.get!() == 0, "Canceled ${wrong.get!().to_str()} times")?
	Stdout.line!("awaiting each other: ok")
}

# `$PPID` of the shell is this program. The shell does not wait for the script.
signal_later! : Str => Try({}, _)
signal_later! = |script| Cmd.new("sh").args(["-c", OsStr.from_str("(${script}) >/dev/null 2>&1 &")]).call!()

# Tasks do not notice a signal, `main!` does. Its scopes then stop them.
signal! : () => Try({}, _)
signal! = || {
	Signal.catch!([Interrupt])?
	printed = Shared.new!(0)
	Task.scope!(
		|scope| {
			Task.run!(
				scope,
				"worker",
				|_| {
					result = Sleep.millis!(400)
					Stdout.line!("task: ${Str.inspect(result)}")?
					begun!(printed)
					Sleep.seconds!(60)
				},
			)
			signal_later!("sleep 0.1; kill -INT $PPID")?
			main_result = Sleep.seconds!(60)
			seen = Signal.poll!()
			Stdout.line!("main: ${Str.inspect(main_result)} ${Str.inspect(seen)}")?
			all_begun!(printed, 1)
		},
	)?
	Stdout.line!("done")
}

# The same with a signal that scripts/test.py sends, as Windows has no `kill`. It
# waits for raw mode.
signal_from_terminal! : () => Try({}, _)
signal_from_terminal! = || {
	Signal.catch!([Interrupt])?
	stop = Shared.new!(False)
	Task.scope!(
		|scope| {
			worker = Task.spawn!(scope, |_| stop.update_when!(NoTimeout, |set| if (set) Ok((set, "undisturbed")) else Err(NotYet)))
			sleeper = Task.spawn!(scope, |_| Sleep.seconds!(60))
			Tty.enable_raw_mode!()?
			waited = sleeper.await!()
			Tty.disable_raw_mode!()?
			check(waited == Err(Interrupted), "a signal ends await!")?
			check(Signal.poll!() == [Interrupt], "which signal")?
			stop.update!(|_| (True, {}))
			check(worker.await!()? == "undisturbed", "a task goes on")
		},
	)?
	Stdout.line!("from terminal: ok")
}

# A pending signal wins over a task that has ended: the exit code is that of Ctrl-C.
signal_in_await! : () => Try({}, _)
signal_in_await! = || {
	Signal.catch!([Interrupt])?
	Task.scope!(
		|scope| {
			ready = Task.spawn!(scope, |_| Ok({}))
			sleeper = Task.spawn!(scope, |_| Sleep.seconds!(60))
			signal_later!("sleep 0.2; kill -INT $PPID")?
			waited = sleeper.await!()
			check(waited == Err(Interrupted), "a signal ends await!")?
			check(ready.await!() == Err(Interrupted), "also for a task that has ended")?
			waited
		},
	)
}

spin : U64 -> U64
spin = |n| {
	# A step can never reach 0.
	var $n = n % 1000 + 1
	while $n != 0 {
		$n = $n * 7 % 1009
	}
	$n
}

# A computation that never ends: the first Ctrl-C cannot stop it, the second does.
insist! : () => Try({}, _)
insist! = || {
	Signal.catch!([Interrupt])?
	Task.scope!(
		|scope| {
			endless = Task.spawn!(scope, |_| Ok(spin(7)))
			child = Cmd.new("sleep").arg("987").spawn!()?
			signal_later!("sleep 0.2; kill -INT $PPID; sleep 1.5; kill -INT $PPID")?
			_ = endless.await!()?
			_ = child.wait!()
			Ok({})
		},
	)
}

# Here the first one comes while the scope already waits.
insist_before! : () => Try({}, _)
insist_before! = || {
	Signal.catch!([Interrupt])?
	Task.scope!(
		|scope| {
			endless = Task.spawn!(scope, |_| Ok(spin(7)))
			signal_later!("sleep 0.3; kill -INT $PPID; sleep 1.5; kill -INT $PPID")?
			_ = endless
			Ok({})
		},
	)
}

crash_in_a_task! : () => Try({}, _)
crash_in_a_task! = ||
	Task.scope!(
		|scope| {
			task = Task.spawn!(
				scope,
				|_| {
					Sleep.millis!(20)?
					if Sleep.millis!(1) == Ok({}) {
						crash "broken"
					}
					Ok({})
				},
			)
			Sleep.seconds!(60)?
			task.await!()
		},
	)
