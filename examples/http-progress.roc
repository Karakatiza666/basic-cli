## Show progress while one long request is under way.
app [main!] {
	http: "https://github.com/roc-lang/http/releases/download/1.0.0/6ZUwqYhCS8PU9Mo6MF7oV82ET2o7KYb57CLKDq4cq4sS.tar.zst",
	pf: platform "https://github.com/Karakatiza666/threaded-cli/releases/download/threaded-cli-0.1.0/BCmVqSd2DEiQLAwuiZazASsWmxanNUMZqroN5UdS93h2.tar.zst",
}

import pf.Duration
import pf.Http
import pf.Monotonic
import pf.OsStr
import pf.Stdout
import pf.Wait
import http.Request

main! : List(OsStr) => Try({}, _)
main! = |_args| {
	started = Monotonic.now!()
	# This address answers after 2.5 seconds.
	report = Http.start!(Request.from_method(GET).with_uri("http://127.0.0.1:9000/delay/2500"), {})

	# The request goes on whatever happens here. This is also the place to ask
	# the server how far it is, with another request.
	while Wait.first!([report.when_ready(Finished), Wait.after!(Duration.seconds(1), Tick)])? == Tick {
		Stdout.line!("Working: ${started.elapsed!().to_seconds().to_str()} s")?
	}

	response = report.response!()?
	text = Str.from_utf8(response.body())?
	Stdout.line!("Finished with status ${response.status().to_str()}: ${text}")
}
