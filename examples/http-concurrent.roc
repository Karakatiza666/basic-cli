## Fetch all URLs given as arguments, a few at a time, and report each response
## as soon as it is there.
##
##     roc examples/http-concurrent.roc -- https://www.roc-lang.org https://example.com
app [main!] {
	http: "https://github.com/roc-lang/http/releases/download/1.0.0/6ZUwqYhCS8PU9Mo6MF7oV82ET2o7KYb57CLKDq4cq4sS.tar.zst",
	pf: platform "https://github.com/Karakatiza666/threaded-cli/releases/download/threaded-cli-0.1.0/BCmVqSd2DEiQLAwuiZazASsWmxanNUMZqroN5UdS93h2.tar.zst",
}

import pf.Http
import pf.OsStr
import pf.Stdout
import pf.Wait
import http.Request

## How many requests to have under way. `Http` has a limit of its own, but the
## servers may want fewer.
max_running : U64
max_running = 20

main! : List(OsStr) => Try({}, _)
main! = |args| {
	var $waiting = args.map(OsStr.display)
	var $running = []

	while True {
		while $running.len() < max_running {
			match $waiting {
				[url, .. as rest] => {
					request = Request.from_method(GET).with_uri(url)
					$running = $running.append({ url, pending: Http.start!(request, {}) })
					$waiting = rest
				}
				[] => break
			}
		}

		# The source of each request carries its place in the list.
		match Wait.first!($running.map_with_index(|{ url, pending }, index| pending.when_ready({ index, url, pending }))) {
			Ok({ index, url, pending }) => {
				$running = $running.drop_at(index)
				match pending.response!() {
					Ok(response) => Stdout.line!("${url}: ${response.status().to_str()}, ${response.body().len().to_str()} bytes")?
					Err(Interrupted) => {
						return Err(Interrupted)
					}
					Err(HttpErr(NetworkError(err))) => Stdout.line!("${url}: failed: ${err.to_str()}")?
					Err(HttpErr(Other(message))) => Stdout.line!("${url}: failed: ${Str.from_utf8_lossy(message)}")?
					Err(err) => Stdout.line!("${url}: failed: ${Str.inspect(err)}")?
				}
			}
			# Nothing is running any more, so everything is done.
			Err(NoSources) => {
				return Stdout.line!("Done: ${args.len().to_str()} requests")
			}
			Err(Interrupted) => {
				return Err(Interrupted)
			}
		}
	}
}
