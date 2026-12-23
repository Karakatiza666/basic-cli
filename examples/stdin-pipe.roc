## Number each line of piped text, reading one line at a time.
app [main!] { pf: platform "https://github.com/Karakatiza666/threaded-cli/releases/download/threaded-cli-0.1.0/BCmVqSd2DEiQLAwuiZazASsWmxanNUMZqroN5UdS93h2.tar.zst" }

import pf.OsStr
import pf.Stderr
import pf.Stdin
import pf.Stdout

# Reading piped text from stdin, for example: `cat LICENSE | roc ./examples/stdin-pipe.roc`

main! : List(OsStr) => Try({}, _)
main! = |_| {
	# The stream ends when the input does. The last line need not end in a
	# newline, so `echo -n "hey"` is one line too.
	var $number = 0.U64
	for! item in Stdin.lines() {
		$number = $number + 1
		match item {
			Ok(line) => Stdout.line!("${$number.to_str()}: ${line}")?
			# Only this line is affected; the stream carries on with the next.
			Err(BadUtf8({ index, .. })) => Stderr.line!("${$number.to_str()}: invalid UTF-8 at byte ${index.to_str()}")?
			# Reading failed, and this is the stream's last item.
			Err(Interrupted) => {
				return Err(Interrupted)
			}
			Err(StdinErr(err)) => {
				return Err(StdinErr(err))
			}
		}
	}

	Stdout.line!("Read ${$number.to_str()} line(s)")
}
