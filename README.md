[![Roc-Lang][roc_badge]][roc_link]

[roc_badge]: https://img.shields.io/endpoint?url=https%3A%2F%2Froc-lang.org%2Fbadge%2Froc.json
[roc_link]: https://github.com/roc-lang/roc

# threaded-cli

A Roc [platform](https://github.com/roc-lang/roc/wiki/Roc-concepts-explained#platform) for command-line programs and small servers that do several things at once.

`threaded-cli` is a fork of [`basic-cli`](https://github.com/roc-lang/basic-cli) in which Roc code runs on several native threads. It has what `basic-cli` has (filesystem, processes, terminal, HTTP client, TCP/TLS, Unix sockets, SQLite, environment, random, locale and clock effects) and adds:

- `Task`: threads that run Roc code with ordinary blocking calls. Every task ends with the scope it was started in, and can be canceled.
- `Shared`: a value that several tasks read and change.
- `HttpServer.start!`: a server that answers many requests at a time, with streamed responses and WebSocket upgrades.

```roc
main! = |_args| {
	server = HttpServer.listen!("127.0.0.1", 8000, {})?
	visits = Shared.new!(0)
	Task.scope!(
		|scope| {
			accepting = server.start!(
				scope,
				|request|
					match HttpServer.path(request) {
						"/visits" => {
							count = visits.update!(|n| (n + 1, n + 1))
							Ok(Respond(HttpServer.text(200, count.to_str())))
						}
						_ => Ok(ServeDir("public"))
					},
			)
			accepting.await!()
		},
	)
}
```

## Branches

Development and releases are on the `threaded-cli` branch. `main` tracks upstream `basic-cli`. Releases have tags like `threaded-cli-0.1.0`; the other tags are versions of `basic-cli`.

## Supported targets

Releases have a host for each of these targets, and CI runs the tests on all of them. Those for macOS come with 0.1.1:

| Roc target | Operating system | Architecture |
| --- | --- | --- |
| `x64mac` | macOS | x86-64 |
| `arm64mac` | macOS | ARM64 |
| `x64musl` | Linux (musl) | x86-64 |
| `arm64musl` | Linux (musl) | ARM64 |
| `x64win` | Windows | x86-64 |

For WebSocket clients and servers, there is the package in [websocket](websocket/).

To build the platform host from source, see [CONTRIBUTING.md](CONTRIBUTING.md).

## Examples

The [examples](examples/) directory has runnable programs covering tasks, HTTP servers and clients, files, commands, URLs, SQLite, TCP/TLS, terminal raw mode, and standard I/O. Their headers name the latest release:

```roc
app [main!] { pf: platform "https://github.com/Karakatiza666/threaded-cli/releases/download/threaded-cli-0.1.0/BCmVqSd2DEiQLAwuiZazASsWmxanNUMZqroN5UdS93h2.tar.zst" }
```

Use Roc **`nightly-2026-12-16-0107675`** or later. Older compilers do not count references safely across threads.

To run examples against a local checkout, build the platform first and point the header to `"../platform/main.roc"`; see [CONTRIBUTING.md](CONTRIBUTING.md).

HTTP client examples use Roc's builtin `Json` parser and encoder directly through `Http.get!` and `Http.send_json!`.

## Documentation

Each [release](https://github.com/Karakatiza666/threaded-cli/releases) has its API documentation as `docs.tar.gz`. For a checkout, run `roc docs platform/main.roc`.

If you come from `basic-cli`, the [notes of the first release](docs/releases/0.1.0.md) list what to change.

## Nix

Fetch the pinned published platform without rebuilding its Rust hosts:

```sh
nix build github:Karakatiza666/threaded-cli/threaded-cli#platform  # result/main.roc and result/targets/
nix build github:Karakatiza666/threaded-cli/threaded-cli#bundle    # result is the original release archive
```

The default package is `platform`. Both outputs fetch the release recorded in [`nix/release.json`](nix/release.json) instead of building this checkout's platform sources. The flake also exposes the compiler and dependency pins needed for offline application builds; see [nix/README.md](nix/README.md).

## Help

Ask questions on [Roc Zulip](https://roc.zulipchat.com), especially in `#beginners`.

## Contributing

See [CONTRIBUTING.md](CONTRIBUTING.md) for local setup, verification, generated glue, API conventions, and docs publishing.
