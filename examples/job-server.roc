## Start a command from the browser, watch its output while it runs, and stop it.
app [main!] {
	http: "https://github.com/roc-lang/http/releases/download/1.0.0/6ZUwqYhCS8PU9Mo6MF7oV82ET2o7KYb57CLKDq4cq4sS.tar.zst",
	pf: platform "https://github.com/Karakatiza666/threaded-cli/releases/download/threaded-cli-0.1.0/BCmVqSd2DEiQLAwuiZazASsWmxanNUMZqroN5UdS93h2.tar.zst",
}

import pf.Cmd
import pf.Duration
import pf.HttpServer
import pf.OsStr
import pf.Shared
import pf.Signal
import pf.Stdout
import pf.Task
import http.Request
import http.Response

# All output so far, and whether more can come.
Job : { chunks : List(List(U8)), state : [Running, Done] }

# The scope is that of the program, so a job outlives the request that started it.
State : { scope : Task.Scope, jobs : Shared(List({ job : Shared(Job), task : Task.Fut(Try({}, [Canceled, Interrupted])) })) }

page =
	\\<!doctype html><title>Jobs</title>
	\\<button onclick="run()">Run</button> <button onclick="fetch('/stop/' + id, {method: 'POST'})">Stop</button>
	\\<pre id="out"></pre>
	\\<script>
	\\let id
	\\async function run() {
	\\  id = await (await fetch('/jobs', {method: 'POST'})).text()
	\\  out.textContent = ''
	\\  const body = (await fetch('/output/' + id)).body.pipeThrough(new TextDecoderStream())
	\\  for await (const text of body) out.textContent += text
	\\}
	\\</script>

main! : List(OsStr) => Try({}, _)
main! = |_args| {
	Signal.catch!([Interrupt])?
	server = HttpServer.listen!("127.0.0.1", 8000, {})?
	Stdout.line!("Listening on http://127.0.0.1:${server.port().to_str()}/")?
	Task.scope!(
		|scope| {
			state = { scope, jobs: Shared.new!([]) }
			# Every request runs in a task of its own. Ctrl-C ends this wait, and
			# the end of the scope then stops the server, the requests and the jobs.
			server.start!(scope, |request| handle!(state, request)).await!()
		},
	)
}

handle! : State, Request => Try(HttpServer.Reply, _)
handle! = |state, request|
	match (request.method(), HttpServer.path(request).split_on("/").drop_first(1)) {
		(GET, [""]) => Ok(Respond(HttpServer.html(200, page)))
		(POST, ["jobs"]) => {
			id = start_job!(state)?
			Ok(Respond(HttpServer.text(200, id.to_str())))
		}
		(GET, ["output", id]) => {
			job = (find!(state, id)?).job
			head = Response.from_status(200).add_header("Content-Type", "text/plain; charset=utf-8")
			Ok(Stream(head, |body| send_output!(job, body)))
		}
		(POST, ["stop", id]) => {
			(find!(state, id)?).task.cancel!()
			Ok(Respond(HttpServer.text(200, "")))
		}
		_ => Ok(Respond(HttpServer.text(404, "Not found\n")))
	}

find! = |state, id| state.jobs.get!().get(U64.from_str(id)?)

start_job! : State => Try(U64, _)
start_job! = |state| {
	child =
		Cmd.new("sh")
			.args(["-c", "for i in 1 2 3 4 5; do echo step $i; sleep 1; done"])
			.stdout(Pipe)
			.stderr(Pipe)
			.manage_tree(True)
			.spawn!()?
	job = Shared.new!({ chunks: [], state: Running })
	task = Task.spawn!(state.scope, |_| collect!(job, child))
	Ok(state.jobs.update!(|jobs| (jobs.append({ job, task }), jobs.len())))
}

# Runs until the command ends, or until this task is canceled.
collect! : Shared(Job), Cmd.Child => Try({}, [Interrupted])
collect! = |job, child| {
	var $open = True
	while $open {
		match child.read!(Duration.seconds(3600)) {
			Ok(Stdout(bytes)) | Ok(Stderr(bytes)) => job.update!(|j| ({ ..j, chunks: j.chunks.append(bytes) }, {}))
			Err(CmdErr(IOErr(TimedOut))) => {}
			Err(_) => {
				$open = False
			}
		}
	}
	# Works in a canceled task too, and returns at once if the command has ended.
	_ = child.stop!(Duration.seconds(2))
	job.update!(|j| ({ ..j, state: Done }, {}))
	Ok({})
}

# Any number of browsers can watch the same job, from its start.
send_output! : Shared(Job), HttpServer.BodyWriter => Try({}, [Interrupted])
send_output! = |job, body| {
	var $sent = 0
	while True {
		news = job.update_when!(
			NoTimeout,
			|j|
				if j.chunks.len() > $sent {
					Ok((j, More(j.chunks.drop_first($sent))))
				} else if j.state == Done {
					Ok((j, End))
				} else {
					Err(NotYet)
				},
		)
		match news {
			Ok(More(chunks)) => {
				for chunk in chunks {
					# Waits while the browser is slow, and fails once it has gone.
					body.write_bytes!(chunk)?
				}
				$sent = $sent + chunks.len()
			}
			Ok(End) => return Ok({})
			Err(_) => return Err(Interrupted)
		}
	}
}
