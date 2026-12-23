## Two WebSockets, one of them over TLS, and HTTP requests in one loop. The
## arguments are the ports of tests/echo_server.py without and with TLS, the
## port of tests/delay_server.py, and the PEM file of the TLS certificate.
app [main!] {
	cli_ws: "../src/main.roc",
	http: "https://github.com/roc-lang/http/releases/download/1.0.0/6ZUwqYhCS8PU9Mo6MF7oV82ET2o7KYb57CLKDq4cq4sS.tar.zst",
	pf: platform "https://github.com/Karakatiza666/basic-cli/releases/download/0.30.0-net.1/FpdNLYzK8haJVpDQyyXBVXhZoAc6McMogLc1FrPa4iyX.tar.zst",
	ws: "https://github.com/Karakatiza666/roc-websocket/releases/download/0.0.9/6x7K92Jb2rHE9oVei1DSqTwfjNm9UBwzF2ewEkpBKH62.tar.zst",
}

import cli_ws.WsClient
import http.Request
import pf.Duration
import pf.Http
import pf.OsStr
import pf.Path
import pf.Stdout
import pf.Wait
import ws.Ws

main! : List(OsStr) => Try({}, _)
main! = |args| {
	(plain_port, tls_port, http_port, ca_file) = match args.map(OsStr.display) {
		[a, b, c, d] => (a, b, c, d)
		_ => {
			return Err(Usage)
		}
	}
	ca = Path.from_os_str(OsStr.from_str(ca_file)).read_bytes!()?
	var $trades = WsClient.connect!({ url: "ws://127.0.0.1:${plain_port}/" })?.conn
	var $news = WsClient.connect!({ url: "wss://localhost:${tls_port}/", tls: { trust: AddPem(ca) } })?.conn
	report = Http.start!(Request.from_method(GET).with_uri("http://127.0.0.1:${http_port}/delay/700"), {})
	var $report = [report.when_ready(Report)]

	# Replies of every shape: plain, in fragments around a Ping, after a Ping,
	# larger than one read, and several at once.
	for text in ["one", "fragment-me", "ping-me", "big:200000", "last"] {
		$trades = $trades.send!(Text(text))?
		$news = $news.send!(Text(text))?
	}
	var $got_trades = []
	var $got_news = []
	limit = Wait.after!(Duration.seconds(20), Late)
	quiet = Wait.after!(Duration.millis(300), Quiet)
	var $quiet = [quiet]
	while !($report.is_empty() and $quiet.is_empty() and $got_trades.len() == 5 and $got_news.len() == 5) {
		match Wait.first!([WsClient.when_ready($trades, Trades), WsClient.when_ready($news, News), limit].concat($report).concat($quiet))? {
			Trades => {
				(conn, got) = WsClient.receive_ready!($trades)?
				$trades = conn
				$got_trades = $got_trades.concat(shown(got))
			}
			News => {
				(conn, got) = WsClient.receive_ready!($news)?
				$news = conn
				$got_news = $got_news.concat(shown(got))
			}
			Report => {
				$report = []
				Stdout.line!("report: ${report.response!()?.status().to_str()} after ${$got_trades.len().to_str()} and ${$got_news.len().to_str()} messages")?
			}
			Quiet => {
				$quiet = []
				Stdout.line!("quiet")?
			}
			Late => {
				return Err(NeverReady)
			}
		}
	}
	Stdout.line!("trades: ${Str.join_with($got_trades, ", ")}")?
	Stdout.line!("news: ${Str.join_with($got_news, ", ")}")?

	# The other calls go on working, and a wait sees the end of a connection.
	$trades = $trades.send!(Text("again"))?
	(after, again) = $trades.receive!()?
	Stdout.line!("receive!: ${Str.join_with(shown(Message(again)), "")}")?
	var $ending = after.send!(Text("close-me"))?
	while True {
		match Wait.first!([WsClient.when_ready($ending, Ending), Wait.after!(Duration.seconds(20), Late)])? {
			Ending =>
				match WsClient.receive_ready!($ending) {
					Ok((conn, _)) => {
						$ending = conn
					}
					Err(Closed(_)) => {
						return Stdout.line!("closed")
					}
					Err(err) => {
						return Err(err)
					}
				}
			_ => {
				return Err(NeverClosed)
			}
		}
	}
}

shown : [Message(Ws.Message), Incomplete] -> List(Str)
shown = |got|
	match got {
		Message(Text(text)) => [text]
		Message(Binary(bytes)) => ["${bytes.len().to_str()} bytes"]
		Incomplete => []
	}
