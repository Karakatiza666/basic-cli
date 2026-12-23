## Leave the terminal in raw mode in different ways, so that scripts/test.py can
## check the platform hands it back in the state it was found.
app [main!] { pf: platform "../platform/main.roc" }

import pf.IOErr
import pf.OsStr
import pf.Signal
import pf.Stdin
import pf.Stdout
import pf.System
import pf.Task
import pf.Tty

main! : List(OsStr) => Try({}, _)
main! = |args| {
	mode = match args {
		[arg, ..] => OsStr.display(arg)
		[] => ""
	}

	match mode {
		"repeat" => repeat!()
		"detached" => detached!()
		"error" => {
			enter_raw_mode!()?
			Err(LeftInRawMode)
		}
		"catch-then-raw" => {
			catch_hangup!()?
			Tty.enable_raw_mode!()?
			hangup!()
		}
		"raw-then-catch" => {
			# In a task, because the terminal is the same for all of them.
			Task.scope!(|scope| Task.spawn!(scope, |_| Tty.enable_raw_mode!()).await!())?
			catch_hangup!()?
			hangup!()
		}
		"exit-code" => {
			enter_raw_mode!()?
			Err(Exit(3))
		}
		"crash" => {
			enter_raw_mode!()?
			crash "left in raw mode"
		}
		"stack-overflow" => {
			enter_raw_mode!()?
			Err(DidNotOverflow(count_down(args.len() + 10_000_000)))
		}
		_ => Err(UnknownMode(mode))
	}
}

## The test harness sends a key once it has seen the terminal change mode.
enter_raw_mode! : () => Try({}, _)
enter_raw_mode! = || {
	Tty.enable_raw_mode!()?
	_key = Stdin.bytes!()?
	Ok({})
}

catch_hangup! : () => Try({}, _)
catch_hangup! = ||
	match System.target!().os() {
		Linux(os) => Signal.catch!([Hangup(os.unix())])
		MacOS(os) => Signal.catch!([Hangup(os.unix())])
		Windows(_) => Ok({})
	}

## A caught hangup interrupts the read after the key, and the exit code names it.
hangup! : () => Try({}, _)
hangup! = || {
	_key = Stdin.bytes!()?
	match Stdin.bytes!() {
		Ok(_) => Err(NotInterrupted)
		Err(err) => Err(err)
	}
}

repeat! : () => Try({}, _)
repeat! = || {
	Tty.enable_raw_mode!()?
	Tty.enable_raw_mode!()?
	_key = Stdin.bytes!()?
	Tty.disable_raw_mode!()?
	Tty.disable_raw_mode!()?
	Stdout.line!("repeat: ok")?
	Ok({})
}

## Not tail recursive, so every call needs its own stack frame.
count_down : U64 -> U64
count_down = |n| if (n == 0) 0 else 1 + count_down(n - 1)

## Without a terminal there is no mode to change, and nothing to revert.
detached! : () => Try({}, _)
detached! = || {
	match Tty.enable_raw_mode!() {
		Ok({}) => Err(EnabledRawModeWithoutATerminal)
		Err(TtyErr(err)) => {
			Stdout.line!("enable failed: ${IOErr.to_str(err)}")?
			Tty.disable_raw_mode!()?
			Stdout.line!("disable without enable: ok")?
			Ok({})
		}
	}
}
