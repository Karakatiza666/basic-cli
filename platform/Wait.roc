import Duration
import Host
import InternalWait

## Wait for whichever of several things happens first: the response to a request
## in flight, data on a connection, a client at a listener, or a time.
##
## Sources come from the `when_ready` methods of [Http.Pending],
## [Http.StreamingResponse], [Tcp.Connection], [Tcp.Listener],
## [UnixSocket.Connection] and [UnixSocket.Listener], and from
## [`after!`](#Wait.after!) and [now]. Each carries a value of your choice,
## usually a tag, that says what happened.
##
## ```roc
## match Wait.first!([
##     report.when_ready(Report),
##     chat.when_ready(Line, Chat),
##     Wait.after!(Duration.seconds(30), Quiet),
## ])? {
##     Report => Stdout.line!("status: ${report.response!()?.status().to_str()}")?
##     Chat => Stdout.line!("chat: ${chat.read_line!()?}")?
##     Quiet => Stdout.line!("nothing for 30 seconds")?
## }
## ```
Wait :: [].{

	## Something that can become ready, and the value
	## [`first!`](#Wait.first!) returns when it does.
	##
	## A source is a value: it can be kept, put in several lists and waited for
	## again. It keeps the request, connection or listener behind it alive.
	## `source.map(f)` changes the value it carries.
	Source(a) : InternalWait.Source(a)

	## Wait until one of the sources is ready and return its value.
	##
	## Ready means that the matching call does not wait: it returns data, the
	## end of input or an error. Nothing is consumed and no error is lost, so a
	## source stays ready until that call is made. A finished request, and a
	## connection whose peer has closed, stay ready for good: leave them out of the
	## next wait.
	##
	## If several sources are ready one is picked at random, so a busy source
	## cannot starve the others.
	##
	## An empty list is `Err(NoSources)`, which can end a loop. A caught pending
	## signal is `Err(Interrupted)`, even if a source is ready, and every source
	## can be waited for again.
	##
	## To check without really waiting, add a short timer, such as
	## `Wait.after!(Duration.millis(1), Nothing)`. What is already there wins.
	first! : List(Source(a)) => Try(a, [Interrupted, NoSources])
	first! = |sources|
		match Host.wait_any!(sources.map(|source| source.on)) {
			Ok(index) =>
				match sources.get(index) {
					Ok(source) => Ok(source.value)
					Err(OutOfBounds) => {
						crash "the host chose a source that is not in the list"
					}
				}
			Err(Interrupted) => Err(Interrupted)
			Err(NoSources) => Err(NoSources)
		}

	## Ready once `duration` has passed, counted from this call and not from the
	## wait. Keep the source for a deadline that several waits share; make a new
	## one for each wait to limit that wait alone. `Duration.zero` is ready at
	## once.
	after! : Duration, a => Source(a)
	after! = |duration, value|
		InternalWait.source(At(Host.monotonic_now!().plus_saturated(duration.to_nanos())), value)

	## Ready at once. For a protocol library that already holds the next message
	## in a buffer of its own.
	now : a -> Source(a)
	now = |value| InternalWait.source(Always, value)
}
