import Host
import InternalTask
import InternalWait
import Resource
import Stderr
import Wait

## Do several things at once. Each task is a native thread that runs Roc code,
## with ordinary blocking calls: no callbacks, and no special kind of function.
##
## ```roc
## Task.scope!(|scope| {
##     page = Task.spawn!(scope, |_| Http.get_utf8!(url))
##     Stdout.line!("loading")?
##     page.await!()?
## })
## ```
##
## Every task belongs to a scope. When the body of [`scope!`](#Task.scope!)
## returns, the tasks of that scope that still run are canceled, and `scope!`
## returns once they have ended. So no task outlives its scope, and a program
## has no thread left when `main!` returns.
##
## ## Canceling
##
## In a canceled task each effect that can wait returns `Err(Interrupted)`, at once
## and from then on. That is what a caught signal does in `main!`, so code that
## passes `Interrupted` on with `?` works in both. A task that awaits the
## canceled one gets `Err(Canceled)`, and is not stopped itself.
##
## Effects on files and directories are the exception: a canceled task still
## completes each of them, and starts the next. End a long loop over files with
## an effect that does stop, such as `Duration.zero.sleep!()?`.
##
## A caught signal interrupts `main!` only; its scopes then end the tasks. A
## computation that calls no effect cannot be stopped either. While `main!`
## waits for a task that does not stop, a second Ctrl-C ends the program at once.
##
## ## Sharing
##
## Tasks can use the same immutable values. For state that changes, use
## [Shared]. Handles such as a [Cmd.Child] or a [Tcp.Connection] can be shared
## too: one task can write to a child while another waits for its output. Two
## calls of the same kind on one handle take turns. The exception is a
## [Sqlite.Db], which only the task that opened it can use.
##
## A `crash` in any task ends the program.
Task :: [].{

	## Where tasks run. It is given to the body of [`scope!`](#Task.scope!) and
	## to each task, and may be passed on: a task that must outlive the function
	## that starts it is started in a scope from further out.
	Scope : InternalTask.Scope

	## A task whose result is an `a`.
	Fut(a) :: { host : Resource.Task, type : [Phantom(a), None] }.{

		## Wait for the task to end, and return the result of its body.
		##
		## | Result | Meaning | The caller |
		## |---|---|---|
		## | `Ok(value)`, or an error of the body | As the body returned it, also if the task was canceled too late to stop it | Uses it |
		## | `Err(Canceled)` | The other task was ended by [`cancel!`](#Task.Fut.cancel!) or by the end of its scope | Can go on |
		## | `Err(Interrupted)` | This caller has to stop: a signal is pending in `main!`, or its own task was canceled | Stops |
		##
		## `Interrupted` wins if both are true, so Ctrl-C is never `Canceled` in
		## `main!`. A body that passes on the `Canceled` of a task that it awaited
		## counts as canceled too. No other effect returns `Canceled`.
		##
		## A result can be awaited any number of times, also after `Interrupted`.
		await! : Task.Fut(Try(a, [Canceled, Interrupted, ..e])) => Try(a, [Canceled, Interrupted, ..e])
		await! = |fut|
			match Host.task_join!(fut.host) {
				Ok(Ended) => {
					thunk = Box.unbox(Host.task_result!(fut.host))
					outcome(thunk({}))
				}
				Ok(NeverBegan) => Err(Canceled)
				Err(Interrupted) => Err(Interrupted)
			}

		## Cancel the task and the scopes it has open. This does not wait.
		cancel! : Task.Fut(a) => {}
		cancel! = |fut| Host.task_cancel!(fut.host)

		## A source for [`Wait.first!`](../Wait/#Wait.first!) that is ready once
		## the task has ended.
		when_done : Task.Fut(a), b -> Wait.Source(b)
		when_done = |fut, value| InternalWait.source(TaskDone(fut.host), value)
	}

	## Run `body!` with a new scope. When it returns, cancel the tasks that still
	## run in the scope, wait until they have ended, and return its result.
	##
	## A caught signal does not end this wait. If it takes more than a second in
	## `main!`, a line on stderr says how many tasks still run. A second
	## `Interrupt` or `Terminate` then ends the program: child processes are
	## killed, and nothing else is cleaned up.
	scope! : (Task.Scope => a) => a
	scope! = |body!| {
		host = Host.scope_open!()
		result = body!(InternalTask.Scope.{ host })
		Host.scope_close!(host)
		result
	}

	## Start `body!` in `scope`, and go on. The task gets a scope of its own for
	## tasks that end with it. In a scope that is closed the task never begins, and
	## [`await!`](#Task.Fut.await!) gives `Err(Canceled)`.
	##
	## `body!` can use `?` on every effect and on `await!`. It does not have to
	## return `Canceled` or `Interrupted`; they are in its type so that it can.
	spawn! : Task.Scope, (Task.Scope => Try(a, [Canceled, Interrupted, ..e])) => Task.Fut(Try(a, [Canceled, Interrupted, ..e]))
	spawn! = |scope, body!| {
		job! = |own| {
			result = body!(InternalTask.Scope.{ host: own })
			Host.task_finish!(Box.box(|{}| result))
		}
		Fut.{ host: Host.task_spawn!(scope.host, Box.box(job!)), type: None }
	}

	## Start a task that nothing waits for. An error other than `Canceled` and
	## `Interrupted` is written to stderr after `name`.
	run! : Task.Scope, Str, (Task.Scope => Try({}, [Canceled, Interrupted, ..e])) => {}
	run! = |scope, name, body!| {
		_ = spawn!(
			scope,
			|own| {
				match body!(own) {
					Ok({}) | Err(Canceled) | Err(Interrupted) => {}
					Err(other) => Stderr.line!("${name} failed: ${Str.inspect(other)}") ?? {}
				}
				Ok({})
			},
		)
		{}
	}
}

# What `await!` makes of the result of a body.
outcome : Try(a, [Canceled, Interrupted, ..e]) -> Try(a, [Canceled, Interrupted, ..e])
outcome = |result|
	match result {
		Err(Interrupted) => Err(Canceled)
		other => other
	}

expect outcome(Ok(1)) == Ok(1)
expect outcome(Err(Interrupted)) == Err(Canceled)
expect outcome(Err(Canceled)) == Err(Canceled)
expect outcome(Err(Closed)) == Err(Closed)
