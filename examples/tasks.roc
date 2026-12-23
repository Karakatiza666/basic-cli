app [main!] { pf: platform "https://github.com/Karakatiza666/threaded-cli/releases/download/threaded-cli-0.1.0/BCmVqSd2DEiQLAwuiZazASsWmxanNUMZqroN5UdS93h2.tar.zst" }

import pf.Duration
import pf.OsStr
import pf.Shared
import pf.Sleep
import pf.Stdout
import pf.Task
import pf.Wait

# Tasks run at the same time, each on a thread of its own. They call the same
# blocking functions as `main!`, and none of them outlives its `Task.scope!`.
main! : List(OsStr) => Try({}, _)
main! = |_args| {
	Task.scope!(
		|scope| {
			# Two slow jobs take the time of one.
			tea = Task.spawn!(scope, |_| brew!("tea", 300))
			toast = Task.spawn!(scope, |_| brew!("toast", 200))
			Stdout.line!("Breakfast: ${tea.await!()?} and ${toast.await!()?}")?

			# A job that takes too long is canceled.
			roast = Task.spawn!(scope, |_| brew!("roast", 60_000))
			match Wait.first!([roast.when_done(Ready), Wait.after!(Duration.millis(200), TooLate)])? {
				Ready => Stdout.line!("Lunch: ${roast.await!()?}")
				TooLate => {
					roast.cancel!()
					match roast.await!() {
						Err(Canceled) => Stdout.line!("No roast today.")
						other => Stdout.line!("Lunch after all: ${other?}")
					}
				}
			}
		},
	)?
	total = count_words!(["to be or not to be", "that is the question", "whether tis nobler"])?
	Stdout.line!("${total.to_str()} words")
}

brew! : Str, U64 => Try(Str, [Interrupted])
brew! = |what, millis| {
	# In a canceled task this returns `Err(Interrupted)` at once.
	Sleep.millis!(millis)?
	Ok(what)
}

# Workers take jobs from a queue until it is empty. A change of a `Shared` is a
# pure function, and only one runs at a time, so no two workers get the same job.
count_words! : List(Str) => Try(U64, _)
count_words! = |texts| {
	state = Shared.new!({ jobs: texts, words: 0 })
	Task.scope!(
		|scope| {
			var $running = []
			for _ in 0..<2 {
				$running = $running.append(
					Task.spawn!(
						scope,
						|_| {
							while True {
								job = state.update!(
									|s|
										match s.jobs {
											[] => (s, None)
											[first, .. as rest] => ({ ..s, jobs: rest }, Job(first))
										},
								)
								match job {
									None => return Ok({})
									Job(text) => {
										count = text.split_on(" ").len()
										state.update!(|s| ({ ..s, words: s.words + count }, {}))
									}
								}
							}
						},
					),
				)
			}
			for worker in $running {
				worker.await!()?
			}
			Ok(state.get!().words)
		},
	)
}
