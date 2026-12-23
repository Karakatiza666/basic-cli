import Duration
import Host
import Resource

## A value that several tasks read and change.
##
## ```roc
## count = Shared.new!(0)
## count.update!(|n| (n + 1, {}))
## ```
##
## A change is a pure function from the old value to the new one. The host runs
## one change at a time, so no change is lost and none sees a half-made value.
## A pure function cannot wait, and cannot change another `Shared`, so a change
## can neither deadlock nor hold other tasks up for longer than it computes.
##
## Copies of a `Shared` are the same cell.
Shared(a) :: { host : Resource.Cell, type : [Phantom(a), None] }.{

	to_inspect : Shared(a) -> Str
	to_inspect = |_| "Shared(<opaque>)"

	## A new cell that holds `value`.
	new! : a => Shared(a)
	new! = |value| {
		type = type_of(value)
		# Knows the type but not the value, so the host can drop what the cell holds.
		drop! = |{}| forget(type, Host.cell_dying!())
		Shared.{ host: Host.cell_new!(Box.box(value), Box.box(drop!)), type }
	}

	## The current value. It does not change afterwards: another task may
	## already have replaced it in the cell.
	get! : Shared(a) => a
	get! = |shared| {
		held = Host.cell_take!(shared.host)
		value = Box.unbox(held)
		Host.cell_put_back!(shared.host, held)
		value
	}

	## Replace the value with the first part of what `change` returns, and
	## return the second part.
	##
	## The cell gives its reference to `change`, so a list or dictionary in the
	## value that nothing else refers to is updated in place.
	update! : Shared(a), (a -> (a, b)) => b
	update! = |shared, change| {
		(next, result) = change(Box.unbox(Host.cell_take!(shared.host)))
		Host.cell_put!(shared.host, Box.box(next))
		result
	}

	## Like [`update!`](#Shared.update!), but while `change` returns
	## `Err(NotYet)`, leave the value as it is, wait until another task changes
	## it, and try again. This is how one task waits for another.
	##
	## ```roc
	## job = queue.update_when!(NoTimeout, |jobs|
	##     match jobs {
	##         [] => Err(NotYet)
	##         [first, .. as rest] => Ok((rest, first))
	##     })?
	## ```
	##
	## Except in a canceled task, `change` is tried once before anything else, also
	## with `After(Duration.zero)`. Tasks that wait are tried in no fixed order.
	update_when! : Shared(a), [NoTimeout, After(Duration)], (a -> Try((a, b), [NotYet])) => Try(b, [Interrupted, TimedOut])
	update_when! = |shared, timeout, change| {
		deadline = match timeout {
			NoTimeout => Never
			After(duration) => At(Host.monotonic_now!().plus_saturated(duration.to_nanos()))
		}
		var $seen = Unseen
		while True {
			held = match Host.cell_take_new!(shared.host, $seen, deadline) {
				Ok(taken) => taken
				Err(Interrupted) => return Err(Interrupted)
				Err(TimedOut) => return Err(TimedOut)
			}
			match change(Box.unbox(held.value)) {
				Ok((next, result)) => {
					Host.cell_put!(shared.host, Box.box(next))
					return Ok(result)
				}
				Err(NotYet) => {
					Host.cell_put_back!(shared.host, held.value)
					$seen = Version(held.version)
				}
			}
		}
	}
}

type_of : a -> [Phantom(a), None]
type_of = |_| None

forget : [Phantom(a), None], Box(a) -> {}
forget = |_, _| {}
