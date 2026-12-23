## Use SQLite and HTTP in several tasks at once, and cancel tasks that wait for
## them. `http` needs ci/rust_http_server.
app [main!] {
	http: "https://github.com/roc-lang/http/releases/download/1.0.0/6ZUwqYhCS8PU9Mo6MF7oV82ET2o7KYb57CLKDq4cq4sS.tar.zst",
	pf: platform "../platform/main.roc",
}

import pf.Duration
import pf.Env
import pf.Http
import pf.Monotonic
import pf.OsStr
import pf.Path
import pf.Sleep
import pf.Sqlite
import pf.Sqlite.Decoder
import pf.Stdout
import pf.Task
import http.Request
import http.Response

main! : List(OsStr) => Try({}, _)
main! = |args|
	match args.map(OsStr.display) {
		["sqlite"] => {
			Env.with_temp_dir!(two_connections!)?
			other_task!()?
			cancel_query!(300_000)
		}
		["sqlite-long-query"] => cancel_query!(3_000_000)
		["http"] => {
			at_once!()?
			one_request!()?
			one_body!()?
			cancel_requests!()
		}
		_ => Err(UnknownMode)
	}

check : Bool, Str -> Try({}, [CheckFailed(Str)])
check = |condition, message| if (condition) Ok({}) else Err(CheckFailed(message))

# Two tasks write to one file, each through its own connection.
two_connections! : Path => Try({}, _)
two_connections! = |dir| {
	file = dir.join("shared.db")
	db = Sqlite.open!(file, { busy_timeout: Duration.seconds(10) })?
	db.execute_script!("PRAGMA journal_mode = WAL; CREATE TABLE numbers (task INTEGER, n INTEGER);")?
	Task.scope!(
		|scope| {
			write! = |id| Task.spawn!(
				scope,
				|_| {
					own = Sqlite.open!(file, { busy_timeout: Duration.seconds(10) })?
					for n in 0..<100 {
						own.execute!("INSERT INTO numbers VALUES (${Integer(id)}, ${Integer(n)})")?
					}
					own.close!()?
					Ok({})
				},
			)
			first = write!(1)
			second = write!(2)
			first.await!()?
			second.await!()
		},
	)?
	count = db.query_one!("SELECT count(*) AS n FROM numbers", Decoder.i64("n"))?
	check(count == 200, "all rows are there")?
	Stdout.line!("two connections: ok")
}

# A connection of `main!` in a task: every method is refused, and the
# connection stays as it is.
other_task! : () => Try({}, _)
other_task! = || {
	db = Sqlite.open_in_memory!()?
	db.execute_script!("CREATE TABLE t (n INTEGER); INSERT INTO t VALUES (1), (2);")?
	refused = Task.scope!(
		|scope|
			Task.spawn!(
				scope,
				|_| {
					var $rows = []
					for! item in db.rows("SELECT n FROM t", Decoder.i64("n")) {
						$rows = $rows.append(item)
					}
					Ok({
						execute: db.execute!("DELETE FROM t"),
						# Not SQL: the task is what counts first.
						script: db.execute_script!("nonsense"),
						one: db.query_one!("nonsense", Decoder.i64("n")),
						all: db.query_all!("SELECT n FROM t", Decoder.i64("n")),
						rows: $rows,
						close: db.close!(),
					})
				},
			).await!(),
	)?
	check(refused.execute == Err(SqliteErr(OtherTask)), "execute!")?
	check(refused.script == Err(SqliteErr(OtherTask)), "execute_script!")?
	check(refused.one == Err(SqliteErr(OtherTask)), "query_one!")?
	check(refused.all == Err(SqliteErr(OtherTask)), "query_all!")?
	check(refused.rows == [Err(SqliteErr(OtherTask))], "rows")?
	check(refused.close == Err(SqliteErr(OtherTask)), "close!")?
	check(db.query_all!("SELECT n FROM t", Decoder.i64("n"))? == [1, 2], "the owner goes on")?

	# The last reference to a connection of a task is given up in `main!`.
	handed = Task.scope!(
		|scope|
			Task.spawn!(
				scope,
				|_| {
					own = Sqlite.open_in_memory!()?
					own.execute_script!("CREATE TABLE t (n INTEGER)")?
					Ok(own)
				},
			).await!(),
	)?
	check(handed.execute!("DELETE FROM t") == Err(SqliteErr(OtherTask)), "a task's connection in main!")?
	Stdout.line!("other task: ok")
}

endless = "WITH RECURSIVE c(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM c) SELECT max(n) AS n FROM c"

# Canceling a task stops its query, and not the one of another task.
cancel_query! : I64 => Try({}, _)
cancel_query! = |rows| {
	Task.scope!(
		|scope| {
			long = Task.spawn!(
				scope,
				|_| {
					own = Sqlite.open_in_memory!()?
					Ok(own.query_one!(endless, Decoder.i64("n"))?)
				},
			)
			other = Task.spawn!(
				scope,
				|_| {
					own = Sqlite.open_in_memory!()?
					Ok(own.query_one!("WITH RECURSIVE c(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM c LIMIT ${Integer(rows)}) SELECT max(n) AS n FROM c", Decoder.i64("n"))?)
				},
			)
			Sleep.millis!(100)?
			started = Monotonic.now!()
			long.cancel!()
			check(long.await!() == Err(Canceled), "the query is canceled")?
			check(started.elapsed!().to_millis() < 20_000, "soon")?
			check(other.await!() == Ok(rows), "the other query ends as usual")
		},
	)?
	Stdout.line!("cancel a query: ok")
}

get : Str -> Request
get = |path| Request.from_method(GET).with_uri("http://127.0.0.1:9000${path}")

# Requests of several tasks do not wait for each other.
at_once! : () => Try({}, _)
at_once! = || {
	started = Monotonic.now!()
	Task.scope!(
		|scope| {
			var $tasks = []
			for _ in 0..<8 {
				$tasks = $tasks.append(Task.spawn!(scope, |_| Http.send!(get("/delay/500"), {})))
			}
			for task in $tasks {
				check(task.await!()?.status() == 200, "a request of a task")?
			}
			Ok({})
		},
	)?
	check(started.elapsed!().to_millis() < 2_500, "all at once")?
	Stdout.line!("requests at once: ok")
}

# Each task that waits for one request gets its response.
one_request! : () => Try({}, _)
one_request! = || {
	pending = Http.start!(get("/delay/300"), {})
	Task.scope!(
		|scope| {
			var $tasks = []
			for _ in 0..<4 {
				$tasks = $tasks.append(Task.spawn!(scope, |_| pending.response!()))
			}
			for task in $tasks {
				check(task.await!()?.status() == 200, "the response in a task")?
			}
			Ok({})
		},
	)?
	Stdout.line!("one request: ok")
}

# Tasks that read one body share its bytes.
one_body! : () => Try({}, _)
one_body! = || {
	response = Http.send_streaming!(get("/stream/sized"), {})?
	total = Task.scope!(
		|scope| {
			var $tasks = []
			for _ in 0..<4 {
				$tasks = $tasks.append(
					Task.spawn!(
						scope,
						|_| {
							var $read = 0
							for! chunk in response.chunks() {
								$read = $read + chunk?.len()
							}
							Ok($read)
						},
					),
				)
			}
			var $total = 0
			for task in $tasks {
				$total = $total + task.await!()?
			}
			Ok($total)
		},
	)?
	check(total == 200_000, "each byte is read once")?
	Stdout.line!("one body: ok")
}

# A canceled task stops waiting, also while another uses the same handle.
cancel_requests! : () => Try({}, _)
cancel_requests! = || {
	started = Monotonic.now!()
	Task.scope!(
		|scope| {
			whole = Task.spawn!(scope, |_| Http.send!(get("/delay/20000"), {}))
			pending = Http.start!(get("/delay/600"), {})
			one = Task.spawn!(scope, |_| pending.response!())
			other = Task.spawn!(scope, |_| pending.response!())
			stalled = Http.send_streaming!(get("/stream/stalled"), {})?
			reads = Task.spawn!(scope, |_| stalled.read_to_end!(NoLimit))
			waits = Task.spawn!(scope, |_| stalled.read_to_end!(NoLimit))
			Sleep.millis!(200)?
			for task in [whole, one] {
				task.cancel!()
				check(task.await!().map_ok(|_| {}) == Err(Canceled), "a canceled request")?
			}
			for task in [waits, reads] {
				task.cancel!()
				check(task.await!() == Err(Canceled), "a canceled read")?
			}
			check(other.await!()?.status() == 200, "the other task has its response")
		},
	)?
	check(started.elapsed!().to_millis() < 5_000, "canceled at once")?
	Stdout.line!("cancel requests: ok")
}
