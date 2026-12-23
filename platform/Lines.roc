## Cut a stream of byte chunks into lines of text.
##
## Chunks from [`Child.read!`](../Cmd/#Cmd.Child.read!) and
## [Http.StreamingResponse] end anywhere, also inside a UTF-8 character. Keep
## one `Lines` for each stream, and give it each chunk:
##
## ```roc
## { rest, found } = $lines.push(chunk)
## $lines = rest
## for line in found { ... }
## ```
##
## A line ends at `\n`. The terminator is not returned, and one `\r` before it
## is removed. Items have the errors of
## [`Tcp.Connection.lines`](../Tcp/#Tcp.Connection.lines): a line that is too
## long or not UTF-8 is one `Err` item, and the next line is not affected.
Lines :: { partial : List(U8), limit : U64, skipping : Bool }.{

	## One line, or why it cannot be returned.
	Item : Try(Str, [ReadLimitExceeded(U64), BadUtf8({ problem : Str.Utf8Problem, index : U64 })])

	## `max_bytes` limits one line, without its terminator. The bytes of a longer
	## line are dropped as they arrive, so this is also the most that is kept.
	new : U64 -> Lines
	new = |max_bytes| Lines.{ partial: [], limit: max_bytes, skipping: False }

	## Add a chunk, and take the lines that it completes.
	push : Lines, List(U8) -> { rest : Lines, found : List(Lines.Item) }
	push = |lines, chunk| {
		limit = lines.limit
		var $partial = lines.partial
		var $skipping = lines.skipping
		var $found = []
		var $left = chunk
		while !$left.is_empty() {
			match $left.split_first('\n') {
				Ok({ before, after }) => {
					$found = $found.append(item(without_cr($partial.concat(before)), limit, $skipping))
					$partial = []
					$skipping = False
					$left = after
				}
				Err(NotFound) => {
					# One more byte than the limit may be the `\r` of the terminator.
					if $skipping or $partial.len() + $left.len() > limit.plus_saturated(1) {
						$partial = []
						$skipping = True
					} else {
						$partial = $partial.concat($left)
					}
					$left = []
				}
			}
		}
		{ rest: Lines.{ partial: $partial, limit, skipping: $skipping }, found: $found }
	}

	## The last line of a stream that ended without a final `\n`. It is returned
	## as it is: a `\r` at its end belongs to it.
	finish : Lines -> Try(Lines.Item, [NoMore])
	finish = |lines|
		if lines.partial.is_empty() and !lines.skipping {
			Err(NoMore)
		} else {
			Ok(item(lines.partial, lines.limit, lines.skipping))
		}
}

without_cr : List(U8) -> List(U8)
without_cr = |bytes|
	match bytes {
		[.. as rest, '\r'] => rest
		_ => bytes
	}

# A whole line without its terminator. `skipping`: its start was dropped already.
item : List(U8), U64, Bool -> Lines.Item
item = |line, limit, skipping|
	if skipping or line.len() > limit {
		Err(ReadLimitExceeded(limit))
	} else {
		match Str.from_utf8(line) {
			Ok(text) => Ok(text)
			Err(BadUtf8(problem)) => Err(BadUtf8(problem))
		}
	}

# Every item of a stream that arrives as these chunks.
all_lines : U64, List(Str) -> List(Lines.Item)
all_lines = |limit, chunks| {
	var $lines = Lines.new(limit)
	var $found = []
	for chunk in chunks {
		{ rest, found } = $lines.push(chunk.to_utf8())
		$lines = rest
		$found = $found.concat(found)
	}
	match $lines.finish() {
		Ok(last) => $found.append(last)
		Err(NoMore) => $found
	}
}

expect all_lines(9, []) == []
expect all_lines(9, ["a\nb\n"]) == [Ok("a"), Ok("b")]
expect all_lines(9, ["a", "b\n\nc"]) == [Ok("ab"), Ok(""), Ok("c")]
expect all_lines(9, ["a\r", "\nb\r\n"]) == [Ok("a"), Ok("b")]
# The limit does not count the terminator, wherever the chunks end.
expect all_lines(3, ["abc\r\nabcd\nx\n"]) == [Ok("abc"), Err(ReadLimitExceeded(3)), Ok("x")]
expect all_lines(3, ["abc", "\r", "\nabcd", "\r", "\nx"]) == [Ok("abc"), Err(ReadLimitExceeded(3)), Ok("x")]
expect all_lines(3, ["abcde", "f", "gh\nok\n", "abcdef"]) == [Err(ReadLimitExceeded(3)), Ok("ok"), Err(ReadLimitExceeded(3))]
# Without a terminator, `\r` is part of the line, as in `Tcp.Connection.lines`.
expect all_lines(3, ["a\r\nb\r"]) == [Ok("a"), Ok("b\r")]
expect all_lines(3, ["abc\r"]) == [Err(ReadLimitExceeded(3))]
expect all_lines(18446744073709551615, ["a", "b\nc"]) == [Ok("ab"), Ok("c")]
expect {
	first = Lines.new(9).push([0xC3])
	second = first.rest.push([0xA9, '\n', 0xFF, '\n', 'a', '\n'])
	match second.found {
		[Ok("é"), Err(BadUtf8(_)), Ok("a")] => True
		_ => False
	}
}
