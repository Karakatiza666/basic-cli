## Serve a directory of static files over HTTP.
app [main!] { pf: platform "https://github.com/Karakatiza666/threaded-cli/releases/download/threaded-cli-0.1.0/BCmVqSd2DEiQLAwuiZazASsWmxanNUMZqroN5UdS93h2.tar.zst" }

import pf.HttpServer
import pf.OsStr
import pf.Path
import pf.Stdout

# Usage: file-server [DIRECTORY]
#
# Then open the printed address in a browser, and press Ctrl-C to stop.
main! : List(OsStr) => Try({}, _)
main! = |args| {
	directory = match args {
		[first, ..] => Path.from_os_str(first)
		[] => "."
	}
	server = HttpServer.listen!("127.0.0.1", 8000, {})?
	Stdout.line!("Serving ${directory.display()} on http://127.0.0.1:${server.port().to_str()}/")?
	server.serve!(|_request| Ok(ServeDir(directory)))
}
