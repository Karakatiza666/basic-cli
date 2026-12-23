#!/usr/bin/env python3
"""Run an HTTP server program and play its clients.

scripts/test.py runs `http_server_client.py SCENARIO PROGRAM [ARGS...]` for a
case with a "client". This script starts the program, waits for the address it
prints, checks its answers, stops it with SIGINT or Ctrl-C, and passes on its
output and exit code. A failed check exits with 1 and says what was wrong. On
Windows this script needs a console that it shares only with the program.
"""
from __future__ import annotations

import contextlib
import json
import os
import re
import signal
import socket
import subprocess
import sys
import tempfile
import threading
import time
from pathlib import Path
from typing import Callable, Iterator

# Well above any expected wait (also under Valgrind) and well below the
# server's 30 second client timeout.
SOON = 15.0
BIG_BYTES = 512 * 1024 * 1024
# The largest resident size a server that streams `BIG_BYTES` may reach.
MAX_RESIDENT_KIB = 128 * 1024
WINDOWS = os.name != "posix"
# How Windows reports a program that Ctrl-C ended.
STATUS_CONTROL_C_EXIT = 0xC000013A


class Response:
    def __init__(self, stream: socket.socket, method: str = "GET") -> None:
        self.reader = stream.makefile("rb")
        self.status_line = self.reader.readline().decode("latin-1").strip()
        self.status = int(self.status_line.split(" ")[1]) if self.status_line else 0
        self.headers: dict[str, str] = {}
        while (line := self.reader.readline()) not in (b"\r\n", b""):
            name, value = line.decode("latin-1").split(":", 1)
            self.headers[name.lower()] = value.strip()
        self.length = int(self.headers.get("content-length", 0))
        self.unread = 0 if method == "HEAD" or self.status == 304 else self.length

    def chunks(self) -> Iterator[bytes]:
        """The pieces of a stream. Fails if it is cut."""
        while size := int(self.reader.readline(), 16):
            chunk = self.reader.read(size + 2)
            check(chunk[size:], b"\r\n", "end of a chunk")
            yield chunk[:size]
        check(self.reader.readline(), b"\r\n", "end of the chunks")

    def body(self) -> bytes:
        body = self.reader.read(self.unread)
        check(len(body), self.unread, "body length")
        return body


class Server:
    def __init__(self, process: subprocess.Popen[bytes], port: int, output: list[bytes]) -> None:
        self.process = process
        self.port = port
        self.output = output

    def interrupt(self) -> None:
        if WINDOWS:
            # To everything on this console. `main` made this script ignore it.
            os.kill(0, signal.CTRL_C_EVENT)
        else:
            self.process.send_signal(signal.SIGINT)

    def connect(self) -> socket.socket:
        return socket.create_connection(("127.0.0.1", self.port), timeout=SOON)

    def send(self, target: str, *, method: str = "GET", body: bytes = b"",
             headers: str = "", stream: socket.socket | None = None) -> socket.socket:
        """Send the target exactly as given: a library would tidy it up."""
        stream = stream or self.connect()
        length = f"Content-Length: {len(body)}\r\n" if body else ""
        head = f"{method} {target} HTTP/1.1\r\nHost: test\r\n{headers}{length}\r\n"
        stream.sendall(head.encode("utf-8") + body)
        return stream

    def fetch(self, target: str, *, method: str = "GET", body: bytes = b"",
              headers: str = "") -> tuple[Response, bytes]:
        with self.send(target, method=method, body=body, headers=headers) as stream:
            response = Response(stream, method)
            return response, response.body()


def check(actual: object, expected: object, what: str) -> None:
    if actual != expected:
        raise AssertionError(f"{what}: expected {expected!r}, got {actual!r}")


def quickly(what: str, action: Callable[[], object], limit: float = SOON / 3) -> None:
    started = time.monotonic()
    action()
    elapsed = time.monotonic() - started
    if elapsed > limit:
        raise AssertionError(f"{what} took {elapsed:.1f}s")


def check_replies(server: Server) -> None:
    response, body = server.fetch("/api/echo?a=1&b=%C3%A9+x", method="POST", body=b"hi",
                                  headers="User-Agent: test\r\n")
    check(response.status, 200, "echo status")
    check(response.headers["content-type"], "application/json", "echo type")
    check(json.loads(body), {
        "method": "POST", "uri": "/api/echo?a=1&b=%C3%A9+x", "query": ["a=1", "b=\u00e9 x"],
        "agent": "test", "body": "hi",
    }, "echo")
    # Another spelling of a guarded path reaches the same branch.
    check(server.fetch("/%61pi/%65cho")[0].headers["content-type"], "application/json",
          "escaped path")

    response, body = server.fetch("/api/html")
    check((response.status, body), (201, b"<p>made</p>"), "html")
    check(response.headers["x-extra"], "yes", "added header")
    check(server.fetch("/api/bytes")[1], b"\x00\xff\x80", "binary body")
    response, body = server.fetch("/api/html", method="HEAD")
    check((response.length, body), (11, b""), "HEAD of a handler's response")

    for target in ("/api/fail", "/api/bad-header", "/api/bad-status"):
        response, body = server.fetch(target)
        check((response.status, body), (500, b"500 Internal Server Error\n"), target)
        check("set-cookie" in response.headers, False, "injected header")

    # The program's error line shows this escaped.
    forged = b"a\nGET / failed: forged\x1b[2J"
    check(server.fetch("/api/reject", method="POST", body=forged)[0].status, 500, "rejection")
    _, body = server.fetch("/api/echo?q=100%")
    check(json.loads(body)["query"], ["q=100%"], "a lone percent sign")

    check(server.fetch("/api/echo", method="POST", body=b"x" * 1001)[0].status, 413, "large body")

    # One connection carries several requests.
    with server.connect() as stream:
        for _ in range(3):
            check(Response(server.send("/api/html", stream=stream)).body(), b"<p>made</p>",
                  "kept-alive connection")


def check_descriptors(command: list[str]) -> Server:
    """With few descriptors, a full house still leaves some to open files with."""
    import resource

    def limit() -> None:
        resource.setrlimit(resource.RLIMIT_NOFILE, (256, 256))

    with running(command, preexec_fn=limit) as server, Streams() as streams:
        first = streams.keep(server.connect())
        # Those that are not accepted wait, and past the listen queue not even
        # connecting completes.
        for _ in range(300):
            waiting = streams.keep(socket.socket())
            waiting.setblocking(False)
            waiting.connect_ex(("127.0.0.1", server.port))
        time.sleep(0.5)
        response = Response(server.send("/", stream=first))
        check((response.status, response.body()), (200, b"home"), "a file with 256 descriptors")
        server.interrupt()
        server.process.wait(SOON)
    return server


def check_files(server: Server, directory: Path) -> None:
    check(server.fetch("/")[1], b"home", "index")
    response, _ = server.fetch("/docs")
    check((response.status, response.headers["location"]), (301, "/docs/"), "directory redirect")
    check(server.fetch("/docs/")[1], b"docs", "directory index")
    check(server.fetch("/empty/")[0].status, 404, "directory without an index")
    check(server.fetch("/caf%C3%A9.txt")[1], b"accent", "non-ASCII name")

    response, body = server.fetch("/index.html", method="HEAD")
    check((response.status, response.length, body), (200, 4, b""), "HEAD of a file")
    check(response.headers["content-type"], "text/html; charset=utf-8", "file type")
    etag = response.headers["etag"]
    check(server.fetch("/index.html", headers=f"If-None-Match: {etag}\r\n")[0].status, 304,
          "unchanged file")
    response, body = server.fetch("/index.html", headers="Range: bytes=1-2\r\n")
    check((response.status, body), (206, b"om"), "range")
    response, _ = server.fetch("/index.html", method="POST", body=b"x")
    check((response.status, response.headers["allow"]), (405, "GET, HEAD"), "POST to a file")

    # `secret.txt` is next to the served directory.
    absolute = (directory.parent / "secret.txt").as_posix()
    for target in (
        "/../secret.txt", "/docs/../../secret.txt", "/%2e%2e/secret.txt", "/%2E%2E%2Fsecret.txt",
        "/..%2fsecret.txt", "/..%5csecret.txt", "/..\\secret.txt", "/%252e%252e/secret.txt",
        f"/{absolute}", f"//{absolute}", "/index.html%00", "/.env", "/%2eenv", "/link.txt",
        "/linked/secret.txt",
    ):
        response, body = server.fetch(target)
        check((response.status, body), (404, b"404 Not Found\n"), target)


def check_concurrency(server: Server) -> None:
    """Idle, slow, and stalled clients, all left open while others are served."""
    with Streams() as streams:
        for _ in range(100):
            streams.keep(server.connect())
        half_head = streams.keep(server.connect())
        half_head.sendall(b"GET / HTTP/1.1\r\nHost:")
        half_body = streams.keep(server.connect())
        half_body.sendall(b"POST /api/echo HTTP/1.1\r\nHost: test\r\nContent-Length: 4\r\n\r\nha")
        stalled = Response(streams.keep(server.send("/big")))
        check(stalled.length, BIG_BYTES, "length of a large file")

        def others() -> None:
            for _ in range(20):
                check(server.fetch("/")[1], b"home", "file beside slow clients")
                check(server.fetch("/api/html")[0].status, 201, "handler beside slow clients")
        quickly("serving beside slow clients", others)

        # The slow ones were only waiting for the rest of their requests.
        half_head.sendall(b" test\r\n\r\n")
        check(Response(half_head).body(), b"home", "a slow head")
        half_body.sendall(b"lf")
        check(json.loads(Response(half_body).body())["body"], "half", "a slow body")

        # A busy handler holds up later requests, not responses in progress.
        sleeping = streams.keep(server.send("/api/sleep"))
        time.sleep(0.2)
        check(len(stalled.reader.read(50_000_000)), 50_000_000, "download beside a busy handler")
        check(has_input(sleeping), False, "handler finished before the download was checked")
        check(Response(sleeping).body(), b"slept", "the busy handler's reply")


def has_input(stream: socket.socket) -> bool:
    stream.setblocking(False)
    try:
        return bool(stream.recv(1, socket.MSG_PEEK))
    except BlockingIOError:
        return False
    finally:
        stream.settimeout(SOON)


class Streams:
    def __init__(self) -> None:
        self.streams: list[socket.socket] = []

    def keep(self, stream: socket.socket) -> socket.socket:
        self.streams.append(stream)
        return stream

    def __enter__(self) -> "Streams":
        return self

    def __exit__(self, *_: object) -> None:
        for stream in self.streams:
            stream.close()


def check_large_file(server: Server, *, resident: bool) -> None:
    with server.send("/big") as stream:
        response = Response(stream)
        received = 0
        while chunk := response.reader.read(min(1 << 20, response.unread - received)):
            received += len(chunk)
        check(received, BIG_BYTES, "large download")
    status = Path(f"/proc/{server.process.pid}/status")
    if resident and status.exists():
        peak = int(re.search(r"VmHWM:\s+(\d+)", status.read_text())[1])
        if peak > MAX_RESIDENT_KIB:
            raise AssertionError(f"the server used {peak} KiB to send a {BIG_BYTES} byte file")


def check_signals(server: Server) -> None:
    """SIGUSR1 interrupts `serve!`, and the program serves on afterwards."""
    with server.connect() as stream:
        check(Response(server.send("/", stream=stream)).body(), b"home", "before the signal")
        server.process.send_signal(signal.SIGUSR1)
        time.sleep(0.2)
        check(Response(server.send("/", stream=stream)).body(), b"home",
              "the same connection after the signal")
    check(b"interrupted: [User1]\n" in server.output, True, "SIGUSR1 interrupted the server")


def eventually(what: str, condition: Callable[[], bool]) -> None:
    deadline = time.monotonic() + SOON / 3
    while not condition():
        if time.monotonic() > deadline:
            raise AssertionError(f"still not true: {what}")
        time.sleep(0.02)


def check_tasks(server: Server) -> None:
    """Handlers that run at the same time and end with their clients."""
    def seen() -> dict:
        return json.loads(server.fetch("/seen")[1])

    with Streams() as streams:
        def slow() -> None:
            sent = [streams.keep(server.send("/slow")) for _ in range(50)]
            for stream in sent:
                check(Response(stream).body(), b"slow", "one of many slow requests")
        # One after the other they would take 25 s.
        quickly("50 slow requests", slow)

    body = "Host: test\r\nContent-Length: 4\r\n\r\nbody"
    for request in (
        "GET /wait HTTP/1.1\r\nHost: test\r\n\r\n",
        f"POST /wait HTTP/1.1\r\n{body}",
        # The server has input left when these leave.
        f"POST /wait HTTP/1.1\r\n{body}\r\n",
        f"POST /wait HTTP/1.1\r\n{body}GET / HTTP/1.1\r\nHost: test\r\n\r\n",
    ):
        before = len(seen()["canceled"])
        with server.connect() as stream:
            stream.sendall(request.encode())
            time.sleep(0.05)
            check(len(seen()["canceled"]), before, "canceled while the client waits")
        eventually("a client that leaves cancels its handler",
                   lambda: len(seen()["canceled"]) == before + 1)


def check_streams(server: Server) -> None:
    def seen() -> dict:
        return json.loads(server.fetch("/seen")[1])

    with server.connect() as stream:
        response = Response(server.send("/events", stream=stream))
        check(response.headers["content-type"], "text/event-stream", "type of a stream")
        arrived = [(chunk, time.monotonic()) for chunk in response.chunks()]
        check([chunk for chunk, _ in arrived],
              [b"retry: 9\n\n", b"data: 1\n\n", b"data: 2\n\n", b"data: 3\n\n"], "events")
        if arrived[-1][1] - arrived[0][1] < 0.15:
            raise AssertionError("the events arrived together")
        # `HEAD` gets no body, and the connection goes on.
        response = Response(server.send("/events", method="HEAD", stream=stream), "HEAD")
        check((response.status, "content-length" in response.headers), (200, False),
              "HEAD of a stream")
        check(Response(server.send("/slow", stream=stream)).body(), b"slow", "after a stream")

    # A client that does not read holds the writer up.
    with socket.socket() as stream:
        stream.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 32 * 1024)
        stream.settimeout(SOON)
        stream.connect(("127.0.0.1", server.port))
        chunks = Response(server.send("/endless", stream=stream)).chunks()
        pieces = -1

        def held_up() -> bool:
            nonlocal pieces
            before, pieces = pieces, seen()["pieces"]
            time.sleep(0.2)
            return pieces == before > 0
        eventually("a slow client holds the writer up", held_up)
        # 256 KiB in the queue and what the two systems hold, in pieces of 50 KB.
        if pieces > 200:
            raise AssertionError(f"{pieces} pieces were written that nobody has read")
        for _ in range(2 * pieces):
            check(len(next(chunks)), 50_000, "a piece")
        check(seen()["pieces"] > pieces, True, "reading lets the writer go on")
    eventually("a writer ends with its client", lambda: "/endless" in seen()["canceled"])

    with server.send("/quiet") as stream:
        check(Response(stream).status, 200, "the head before any body")
    eventually("a silent stream ends with its client", lambda: "/quiet" in seen()["canceled"])

    with server.send("/cut") as stream:
        check(Response(stream).reader.read(), b"4\r\nhalf\r\n", "a cut stream")
    with server.connect() as stream:
        stream.sendall(b"GET /cut HTTP/1.0\r\n\r\n")
        with contextlib.suppress(ConnectionResetError):
            Response(stream).reader.read()
            raise AssertionError("a cut stream without chunks looks complete")

    for target in ("/fail", "/bad-stream", "/bad-files", "/echo"):
        check(server.fetch(target)[0].status, 500, target)
    response, _ = server.fetch("/files")
    check((response.status, response.headers["content-security-policy"]),
          (404, "default-src 'self'"), "ServeDirWith")


ECHO = (b"GET /echo HTTP/1.1\r\nHost: test\r\nConnection: Upgrade\r\nUpgrade: echo\r\n\r\n")


def upgrade(stream: socket.socket) -> Response:
    # These bytes come with the request, before the answer to it.
    stream.sendall(ECHO + b"early\n")
    response = Response(stream)
    check((response.status, response.headers["upgrade"]), (101, "echo"), "an upgrade")
    check(response.reader.readline(), b"echo early\n", "early bytes")
    return response


def check_upgrade(server: Server) -> None:
    with server.connect() as stream:
        response = upgrade(stream)
        for line in (b"one\n", b"two\n"):
            stream.sendall(line)
            check(response.reader.readline(), b"echo " + line, "echo")
        stream.shutdown(socket.SHUT_WR)
        check(response.reader.read(), b"", "the end after the handler")


def stop_tasks(server: Server) -> None:
    """Ctrl-C in the middle of everything ends all of it cleanly."""
    with Streams() as streams:
        waiting = [streams.keep(server.send("/wait")) for _ in range(5)]
        cut = [Response(streams.keep(server.send(target)))
               for target in ("/endless", "/quiet") for _ in range(5)]
        upgraded = upgrade(streams.keep(server.connect()))
        idle = streams.keep(server.connect())
        check(Response(server.send("/slow", stream=idle)).body(), b"slow", "an idle connection")
        server.interrupt()
        for stream in waiting:
            check(Response(stream).status, 503, "a request that is open at the end")
        for response in cut[5:]:
            check(response.reader.read(), b"", "a silent stream at the end")
        check(upgraded.reader.read(), b"", "an upgraded connection at the end")
        quickly("stopping", lambda: server.process.wait(SOON))
        for response in cut[:5]:
            # Never the last chunk, `0`.
            check(response.reader.read().endswith(b"0\r\n\r\n"), False, "an endless stream ended")
    with contextlib.suppress(ConnectionRefusedError):
        server.connect().close()
        raise AssertionError("the port is still open")


def stop(server: Server) -> None:
    """SIGINT ends the program promptly, whatever its clients are doing."""
    with (server.connect(), server.send("/big") as stalled, server.connect() as idle,
          server.connect() as sleeping):
        check(Response(stalled).status, 200, "a download in progress")
        check(Response(server.send("/", stream=idle)).body(), b"home", "an idle connection")
        # The handler's error must be reported although a signal is pending.
        server.send("/api/sleep", stream=sleeping)
        time.sleep(0.2)
        server.interrupt()
        quickly("stopping", lambda: server.process.wait(SOON))
    with contextlib.suppress(ConnectionRefusedError):
        server.connect().close()
        raise AssertionError("the port is still open")


@contextlib.contextmanager
def served_directory() -> Iterator[Path]:
    with tempfile.TemporaryDirectory(prefix="basic-cli-http-") as temporary:
        root = Path(temporary).resolve()
        directory = root / "public"
        for name in ("docs", "empty"):
            (directory / name).mkdir(parents=True)
        (root / "secret.txt").write_text("secret")
        (directory / ".env").write_text("secret")
        (directory / "index.html").write_text("home")
        (directory / "docs" / "index.html").write_text("docs")
        (directory / "caf\u00e9.txt").write_text("accent")
        (directory / "link.txt").symlink_to("../secret.txt")
        (directory / "linked").symlink_to("..", target_is_directory=True)
        with (directory / "big").open("wb") as big:
            big.truncate(BIG_BYTES)
        yield directory


@contextlib.contextmanager
def running(command: list[str], **options: object) -> Iterator[Server]:
    process = subprocess.Popen(command, stdout=subprocess.PIPE, **options)
    lines: list[bytes] = []
    port: list[int] = []
    ready = threading.Event()

    def relay() -> None:
        for line in process.stdout:
            lines.append(line)
            if match := re.search(rb"http://127\.0\.0\.1:(\d+)/", line):
                port.append(int(match[1]))
                ready.set()
        ready.set()

    relaying = threading.Thread(target=relay)
    relaying.start()
    try:
        ready.wait(SOON)
        if not port:
            raise AssertionError("the program did not print its address")
        yield Server(process, port[0], lines)
    finally:
        if process.poll() is None:
            process.kill()
        process.wait()
        relaying.join()
        sys.stdout.buffer.write(b"".join(lines))
        sys.stdout.flush()


def main() -> int:
    scenario, *command = sys.argv[1:]
    if WINDOWS:
        import ctypes

        # Undo an inherited "ignore Ctrl-C", which the program would inherit
        # too, and then ignore it in a way that is not inherited.
        ctypes.windll.kernel32.SetConsoleCtrlHandler(None, False)
        signal.signal(signal.SIGINT, signal.SIG_IGN)
    if scenario == "everything":
        with served_directory() as directory, running([*command, str(directory)]) as server:
            check_replies(server)
            check_files(server, directory)
            check_concurrency(server)
            check_large_file(server, resident=os.path.basename(command[0]) != "valgrind")
            if not WINDOWS:
                check_signals(server)
            stop(server)
    elif scenario == "tasks":
        with running(command) as server:
            check_tasks(server)
            check_streams(server)
            check_upgrade(server)
            stop_tasks(server)
    elif scenario == "few-descriptors":
        with served_directory() as directory:
            server = check_descriptors([*command, str(directory)])
    elif scenario == "file-server-example":
        with served_directory() as directory, running([*command, str(directory)]) as server:
            check_files(server, directory)
            server.interrupt()
            server.process.wait(SOON)
    elif scenario == "job-server-example":
        with running(command) as server:
            check(server.fetch("/")[0].headers["content-type"], "text/html; charset=utf-8", "page")
            first, second = (server.fetch("/jobs", method="POST")[1].decode() for _ in range(2))
            with server.send(f"/output/{first}") as stream, server.send(f"/output/{second}") as other:
                chunks = Response(stream).chunks()
                check(next(chunks), b"step 1\n", "the output while the job runs")
                server.fetch(f"/stop/{second}", method="POST")
                quickly("the end of a stopped job", lambda: list(Response(other).chunks()), 3)
                check(b"".join(chunks), b"step 2\nstep 3\nstep 4\nstep 5\n", "the rest")
            # The third one still runs when the program ends.
            server.fetch("/jobs", method="POST")
            server.interrupt()
            server.process.wait(SOON)
    elif scenario == "http-server-example":
        with running(command) as server:
            for target, kind in (("/", "text/html"), ("/style.css", "text/css"),
                                 ("/app.js", "text/javascript")):
                response, _ = server.fetch(target)
                check(response.headers["content-type"], f"{kind}; charset=utf-8", target)
            _, body = server.fetch("/api/greet?name=a%26b")
            check(json.loads(body), {"greeting": "Hello, a&b!", "count": 1}, "greeting")
            check(server.fetch("/api/shout", method="POST", body=b"hey")[1], b"HEY", "shout")
            with server.send("/api/countdown") as stream:
                check(b"".join(Response(stream).chunks()), b"3\n2\n1\nGo!\n", "countdown")
            check(server.fetch("/api/missing")[0].status, 404, "missing API")
            server.interrupt()
            server.process.wait(SOON)
    else:
        raise SystemExit(f"Unknown scenario: {scenario}")
    code = server.process.returncode
    if code == STATUS_CONTROL_C_EXIT:
        return 130
    # Report death by a signal as a shell does.
    return code if code >= 0 else 128 - code


if __name__ == "__main__":
    try:
        sys.exit(main())
    except (AssertionError, OSError, subprocess.TimeoutExpired) as error:
        sys.exit(f"{type(error).__name__}: {error}")
