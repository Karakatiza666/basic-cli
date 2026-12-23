## Check `Url` against tests/redirect-urls.txt, the cases the host's own URL
## parser is checked against too. The host follows redirects with that one, so
## a rule changed here and not there would let a redirect go where a request
## cannot, or the other way round.
app [main!] { pf: platform "../platform/main.roc" }

import pf.OsStr
import pf.Path
import pf.Stdout
import pf.Url

main! : List(OsStr) => Try({}, _)
main! = |args| {
	path = match args {
		[arg, ..] => Path.from_os_str(arg)
		[] => {
			return Err(MissingCaseFile)
		}
	}
	var $cases = 0.U64
	for line in path.read_utf8!()?.split_on("\n") {
		if !line.is_empty() and !line.starts_with("#") {
			match line.split_on(" -> ") {
				[base, location, expected] => {
					actual = match redirect(Url.parse(base)?, location) {
						Ok(url) => url.without_fragment().to_str()
						Err(err) => Str.inspect(err)
					}
					if actual != expected {
						return Err(Differs({ base, location, expected, actual }))
					}
					$cases = $cases + 1
				}
				_ => {
					return Err(BadCase(line))
				}
			}
		}
	}
	Stdout.line!("${$cases.to_str()} redirect URLs agree")
}

## `Url.resolve` takes only relative references without an authority. The two
## other forms are a URL without its scheme, and a URL.
redirect : Url.Url, Str -> Try(Url.Url, Url.ParseErr)
redirect = |base, location| {
	has_scheme = match location.split_first(":") {
		Ok({ before, .. }) => !before.contains("/") and !before.contains("?") and !before.contains("#")
		Err(NotFound) => False
	}
	if location.starts_with("//") {
		scheme = if (base.scheme() == Http) "http:" else "https:"
		Url.parse("${scheme}${location}")
	} else if has_scheme {
		Url.parse(location)
	} else {
		base.resolve(location)
	}
}
