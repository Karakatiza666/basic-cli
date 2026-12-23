import Host

## Look at certificates in PEM format before using them.
Pem :: [].{

	## Sort the `CERTIFICATE` sections of `bytes` into those that can be used as
	## trust roots and those that cannot.
	##
	## `AddPem` of [Tls.Trust] refuses all of its bytes for one bad certificate, so
	## that a mistake in a file of your own is not silent. For a file from
	## somewhere else, such as a bundle that a company hands out, pass on `usable`:
	##
	## ```roc
	## { usable, refused } = Pem.check!(Path.read_bytes!("company.pem")?)
	## for { number, why } in refused {
	##     Stderr.line!("certificate ${number.to_str()} ignored: ${why}")?
	## }
	## response = Http.send!(request, { tls: { trust: AddPem(usable) } })?
	## ```
	##
	## `usable` is empty if there is no usable certificate, which `AddPem` refuses.
	## `number` counts the sections from 1. Sections of other kinds are left out.
	check! : List(U8) => { usable : List(U8), refused : List({ number : U64, why : Str }) }
	check! = |bytes| Host.pem_check!(bytes)
}
