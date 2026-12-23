import Resource

## The representation of [Task.Scope]. It has a module of its own because an
## opaque type can only be used inside its module, and `HttpServer` starts tasks
## too.
InternalTask :: [].{
	Scope := { host : Resource.TaskScope }.{
		to_inspect : Scope -> Str
		to_inspect = |_| "Task.Scope(<opaque>)"
	}
}
