## A chat server: whatever one client writes, all others receive.
##
## Start it, then connect from two other terminals with `nc 127.0.0.1 8086`. The
## first line a client sends is its name. The server ends when everybody has left.
app [main!] { pf: platform "https://github.com/Karakatiza666/threaded-cli/releases/download/threaded-cli-0.1.0/BCmVqSd2DEiQLAwuiZazASsWmxanNUMZqroN5UdS93h2.tar.zst" }

import pf.Duration
import pf.OsStr
import pf.Stdout
import pf.Tcp
import pf.Wait

Client : { id : U64, name : [Unknown, Known(Str)], conn : Tcp.Connection }

main! : List(OsStr) => Try({}, _)
main! = |_args| {
	listener = Tcp.listen!("127.0.0.1", 8086, Duration.seconds(5))?
	var $next_id = 0
	var $clients = []

	while $next_id == 0 or !$clients.is_empty() {
		# One wait for a new client and for the next line of every client.
		lines = $clients.map(|client| client.conn.when_ready(Line, LineFrom(client)))
		match Wait.first!(lines.append(listener.when_ready(NewClient)))? {
			NewClient => {
				# Reads never wait here. The timeout is for writes: a client that
				# does not read what it is sent holds the others up for this long.
				conn = listener.accept!({ accept_timeout: After(Duration.seconds(1)), io_timeout: Duration.seconds(1) })?
				$clients = $clients.append({ id: $next_id, name: Unknown, conn })
				$next_id = $next_id + 1
			}
			LineFrom(client) =>
				match (client.conn.read_line!(), client.name) {
					(Ok(name), Unknown) => {
						$clients = $clients.map(|other| if (other.id == client.id) { ..other, name: Known(name) } else other)
						announce!($clients, client.id, "${name} joined")?
					}
					(Ok(line), Known(name)) => announce!($clients, client.id, "${name}: ${line}")?
					(Err(Interrupted), _) => {
						return Err(Interrupted)
					}
					# The client has left, or sent something that is not a line of text.
					(Err(_), name) => {
						$clients = $clients.keep_if(|other| other.id != client.id)
						match name {
							Known(known) => announce!($clients, client.id, "${known} left")?
							Unknown => {}
						}
					}
				}
		}
	}
	Ok({})
}

## Print a line and send it to every client with a name but one.
announce! : List(Client), U64, Str => Try({}, _)
announce! = |clients, except, line| {
	Stdout.line!(line)?
	for client in clients {
		if client.id != except and client.name != Unknown {
			match client.conn.write_utf8!("${line}\n") {
				Err(Interrupted) => {
					return Err(Interrupted)
				}
				# If the client is gone, the next read from it says so.
				_ => {}
			}
		}
	}
	Ok({})
}
