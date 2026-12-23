## Exercise `Http.start!` and `Http.start_streaming!` against
## ci/rust_http_server: requests in flight beside other work, results asked for
## more than once, many requests at once, and leaving with work unfinished.
## scripts/test.py checks that no handle is left open in any mode.
app [main!] {
	http: "https://github.com/roc-lang/http/releases/download/1.0.0/6ZUwqYhCS8PU9Mo6MF7oV82ET2o7KYb57CLKDq4cq4sS.tar.zst",
	pf: platform "../platform/main.roc",
}

import pf.Duration
import pf.Http
import pf.Monotonic
import pf.OsStr
import pf.Sleep
import pf.Stdout
import http.Request
import http.Response

main! : List(OsStr) => Try({}, _)
main! = |args|
	match args.map(OsStr.display) {
		["results"] => results!()
		["background"] => background!()
		["many"] => many!()
		["exit"] => exit!()
		_ => Err(UnknownMode)
	}

check : Bool, Str -> Try({}, [CheckFailed(Str)])
check = |condition, message| if (condition) Ok({}) else Err(CheckFailed(message))

get : Str -> Request
get = |path| Request.from_method(GET).with_uri("http://127.0.0.1:9000${path}")

text : Try(Response, _) -> Str
text = |result|
	match result {
		Ok(response) => Str.from_utf8_lossy(Response.body(response))
		Err(_) => "failed"
	}

results! : () => Try({}, _)
results! = || {
	# The result is that of `send!`, however often it is asked for.
	whole = Http.start!(get("/not-found"), {})
	for pending in [whole, whole] {
		response = pending.response!()?
		check(response.status() == 404 and text(Ok(response)) == "nothing here\n", "a whole response again")?
	}
	Stdout.line!("repeated whole response: ok")?

	# A streamed response is the same body each time, with one cursor.
	streamed = Http.start_streaming!(get("/stream/sized"), {})
	first = streamed.response!()?
	second = streamed.response!()?
	check(first.status() == 200 and second.content_length() == Known(200_000), "the head again")?
	check(first.read_to_end!(MaxBytes(1000)) == Err(ReadLimitExceeded(1000)), "the first reader")?
	check(second.read_to_end!(NoLimit).map_ok(List.len) == Ok(200_000), "the second reader has it all")?
	check(first.read_to_end!(NoLimit) == Ok([]), "the first reader is at the end")?
	Stdout.line!("repeated streamed response: ok")?

	# Failures come from the result, each as `send!` names it, and again.
	invalid = Http.start!(Request.from_method(GET).with_uri("ftp://127.0.0.1/"), {})
	refused = Http.start!(Request.from_method(GET).with_uri("http://127.0.0.1:1/"), {})
	late = Http.start!(get("/delay/60000").with_timeout(TimeoutMilliseconds(100)), {})
	silent = Http.start_streaming!(get("/delay/60000"), { idle_timeout: After(Duration.millis(100)) })
	unsent = Http.start_streaming!(get("/utf8test"), { idle_timeout: After(Duration.zero) })
	for _ in [1, 2] {
		check(invalid.response!().map_ok(Response.status) == Err(InvalidUrl(UnsupportedScheme("ftp"))), "invalid URL")?
		match refused.response!() {
			Err(HttpErr(Other(message))) => check(!message.is_empty(), "a refused connection says why")?
			_ => {
				return Err(CheckFailed("refused connection"))
			}
		}
		check(late.response!().map_ok(Response.status) == Err(HttpErr(Timeout)), "request timeout")?
		check(silent.response!().map_ok(|response| response.status()) == Err(HttpErr(Timeout)), "idle timeout")?
		check(unsent.response!().map_ok(|response| response.status()) == Err(HttpErr(Timeout)), "zero idle timeout")?
	}
	check(Str.inspect(invalid) == "Http.Pending(<opaque>)" and Str.inspect(silent) == "Http.Pending(<opaque>)", "inspect")?
	Stdout.line!("failures: ok")
}

## The delays add up to far more than the time all of it may take.
background! : () => Try({}, _)
background! = || {
	started = Monotonic.now!()
	slow = Http.start!(get("/delay/900"), {})
	others = [1, 2, 3, 4, 5].map(|_| get("/delay/800"))
	var $others = []
	for request in others {
		$others = $others.append(Http.start!(request, {}))
	}
	# Other calls are answered at once meanwhile.
	check(Http.get_utf8!("http://127.0.0.1:9000/utf8test", {}) == Ok("Hello utf8"), "a request in between")?
	check(Monotonic.elapsed!(started) < Duration.millis(700), "a request in between was held up")?
	# Nothing waits for the requests here, and still they finish.
	Sleep.millis!(1200)?
	asked = Monotonic.now!()
	check(text(slow.response!()) == "waited 900 ms", "the slow response")?
	for pending in $others {
		check(text(pending.response!()) == "waited 800 ms", "the other responses")?
	}
	check(Monotonic.elapsed!(asked) < Duration.millis(400), "the responses were not there yet")?
	Stdout.line!("in the background: ok")
}

## More than run at a time, asked for from the last to the first.
many! : () => Try({}, _)
many! = || {
	var $pending = []
	for _ in List.repeat({}, 500) {
		$pending = $pending.append(Http.start!(get("/utf8test"), {}))
	}
	# Unread streams hold their places, which must not stop the others.
	var $streams = []
	for _ in List.repeat({}, 200) {
		$streams = $streams.append(Http.start_streaming!(get("/stream/sized"), {}))
	}
	for pending in $pending.rev() {
		check(text(pending.response!()) == "Hello utf8", "one of many")?
	}
	var $bytes = 0
	for pending in $streams.rev() {
		$bytes = $bytes + pending.response!()?.read_to_end!(NoLimit)?.len()
	}
	Stdout.line!("500 responses and ${$bytes.to_str()} streamed bytes")
}

## Leave with idle connections, requests in flight and queued, and a host name
## that is still being resolved. None of them may delay the exit.
exit! : () => Try({}, _)
exit! = || {
	for _ in [1, 2, 3] {
		check(text(Http.start!(get("/utf8test"), {}).response!()) == "Hello utf8", "a finished request")?
	}
	unfinished = Http.start_streaming!(get("/stream/slow"), {})
	check(unfinished.response!()?.status() == 200, "an unread body")?
	var $pending = [Http.start!(Request.from_method(GET).with_uri("http://unresolved.invalid/"), {})]
	for _ in List.repeat({}, 150) {
		$pending = $pending.append(Http.start!(get("/delay/60000"), {}))
	}
	Sleep.millis!(100)?
	Stdout.line!("leaving ${$pending.len().to_str()} requests")?
	Err(Exit(7))
}
