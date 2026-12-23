import Host

## The representation of [Wait.Source]. It has a module of its own because an
## opaque type can only be built inside its module, and `Http`, `Tcp` and
## `UnixSocket` build sources too.
InternalWait :: [].{
	Source(a) := { on : Host.WaitFor, value : a }.{
		to_inspect : Source(a) -> Str
		to_inspect = |_| "Wait.Source(<opaque>)"

		## Change the value a source carries.
		##
		## This lets a component that waits for events of its own take part in a
		## larger wait:
		##
		## ```roc
		## sources = feed.sources().map(|source| source.map(|event| Feed(event)))
		## ```
		map : Source(a), (a -> b) -> Source(b)
		map = |self, transform| Source.{ on: self.on, value: transform(self.value) }
	}

	source : Host.WaitFor, a -> Source(a)
	source = |on, value| Source.{ on, value }
}

expect InternalWait.source(Always, 1).map(|n| n + 1).value == 2
expect Str.inspect(InternalWait.source(Always, "secret")) == "Wait.Source(<opaque>)"
