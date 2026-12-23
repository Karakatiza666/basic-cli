## Send each line of stdin to a WebSocket server, and print what it sends.
##
## With the chat server: `client ws://127.0.0.1:8000/chat`
app [main!] {
	pf: platform "https://github.com/Karakatiza666/threaded-cli/releases/download/threaded-cli-0.1.0/BCmVqSd2DEiQLAwuiZazASsWmxanNUMZqroN5UdS93h2.tar.zst",
	websocket: "../package/main.roc",
}

import pf.OsStr
import pf.Stdin
import pf.Stdout
import pf.Task
import websocket.WebSocket

main! : List(OsStr) => Try({}, _)
main! = |args|
	match args.map(OsStr.display) {
		[url] => {
			ws = WebSocket.connect!(url, {})?
			Task.scope!(
				|scope| {
					printing = Task.spawn!(scope, |_| print!(ws))
					for! line in Stdin.lines() {
						ws.send_text!(line?)?
					}
					# What the server still sends before it says goodbye is printed too.
					ws.close!()?
					printing.await!()
				},
			)
		}
		_ => Err(Usage("client <ws:// or wss:// URL>"))
	}

print! : WebSocket => Try({}, _)
print! = |ws| {
	for! message in ws.messages() {
		match message? {
			Text(text) => Stdout.line!(text)?
			Binary(bytes) => Stdout.line!("(${bytes.len().to_str()} bytes)")?
		}
	}
	Ok({})
}
