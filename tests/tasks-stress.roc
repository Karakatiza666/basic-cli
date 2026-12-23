app [main!] { pf: platform "../platform/main.roc" }

import pf.Duration
import pf.OsStr
import pf.Shared
import pf.Stdout
import pf.Task

# Values that many threads count references of at the same time: a compiler or
# host that counts them without atomic instructions loses some, and then frees
# twice, crashes or ends with a wrong total. `tests/tasks-stress.roc N` repeats
# everything N times; run it on ARM64 too for every new compiler.
main! : List(OsStr) => Try({}, _)
main! = |args| {
	rounds = match args {
		[count, ..] => U64.from_str(count.to_str_try()?)?
		[] => 1
	}
	for _ in 0..<rounds {
		shared_values!()?
		many_tasks!()?
		waiting!()?
	}
	Stdout.line!("ok")
}

Tree := [Leaf(Str), Node(Tree, Tree)]

grow : U64, Str -> Tree
grow = |depth, text| if (depth == 0) Leaf("${text} ${depth.to_str()} a leaf too long to be small") else Node(grow(depth - 1, text), grow(depth - 1, text))

leaves : Tree -> U64
leaves = |tree|
	match tree {
		Leaf(text) => if (text.is_empty()) 0 else 1
		Node(left, right) => leaves(left) + leaves(right)
	}

check : Bool, Str -> Try({}, [Wrong(Str)])
check = |right, what| if (right) Ok({}) else Err(Wrong(what))

threads = 16

changes = 4000

# Tasks change one record of lists, dictionaries, trees and closures.
shared_values! : () => Try({}, _)
shared_values! = || {
	tree = grow(5, "shared")
	words = ["alpha is a rather long string", "beta is a rather long string", "gamma"]
	state = Shared.new!({ count: 0, words, seen: Dict.empty(), tree, last: Box.box(|n| n + words.len()) })
	Task.scope!(
		|scope| {
			var $futures = []
			for id in 0..<threads {
				$futures = $futures.append(
					Task.spawn!(
						scope,
						|_| {
							var $sum = 0
							for n in 0..<changes {
								added = state.update!(
									|s| (
										{
											..s,
											count: s.count + 1,
											words: if (s.words.len() > 50) words else s.words.append("task ${id.to_str()} wrote number ${n.to_str()}"),
											seen: s.seen.insert(id, "${n.to_str()} of a string that is long"),
											last: Box.box(|m| m + n - n + words.len()),
										},
										1,
									),
								)
								now = state.get!()
								$sum = $sum + added + (Box.unbox(now.last)(0)) - words.len()
								if n % 500 == 0 {
									check(leaves(now.tree) == 32, "tree")?
									check(now.words.len() >= 3, "words")?
								}
							}
							Ok($sum)
						},
					),
				)
			}
			var $total = 0
			for future in $futures {
				$total = $total + future.await!()?
			}
			end = state.get!()
			check($total == threads * changes, "sum ${$total.to_str()}")?
			check(end.count == threads * changes, "count ${end.count.to_str()}")?
			check(end.seen.len() == threads, "seen")
		},
	)
}

# Tasks that start tasks, and hand a recursive value back.
many_tasks! : () => Try({}, _)
many_tasks! = || {
	tree = grow(3, "passed")
	total = Shared.new!(0)
	Task.scope!(
		|scope| {
			for _ in 0..<40 {
				outer = Task.spawn!(
					scope,
					|own| {
						var $inner = []
						for n in 0..<20 {
							$inner = $inner.append(Task.spawn!(own, |_| Ok(Node(tree, grow(2, n.to_str())))))
						}
						for future in $inner {
							tree_back = future.await!()?
							total.update!(|t| (t + leaves(tree_back), {}))
						}
						Ok({})
					},
				)
				outer.await!()?
			}
			Ok({})
		},
	)?
	check(total.get!() == 40 * 20 * 12, "leaves ${total.get!().to_str()}")
}

# 100 tasks wait for their turn: a lost wakeup makes this end with TimedOut.
waiting! : () => Try({}, _)
waiting! = || {
	turn = Shared.new!(0)
	players = 100
	turns = 10_000
	Task.scope!(
		|scope| {
			for player in 0..<players {
				Task.run!(
					scope,
					"player",
					|_| {
						while True {
							turn.update_when!(NoTimeout, |t| if (t % players == player and t < turns) Ok((t + 1, {})) else Err(NotYet))?
						}
					},
				)
			}
			turn.update_when!(After(Duration.seconds(100)), |t| if (t == turns) Ok((t, {})) else Err(NotYet))?
			# The players still wait: the end of the scope stops them.
			Ok({})
		},
	)
}
