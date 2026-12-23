#!/usr/bin/env python3
"""Two clients for examples/tcp-chat-server.roc.

The example listens on 127.0.0.1:8086 and starts after this script, which first
listens on 8087 to tell scripts/test.py that it runs. The clients write only
once they have received what must come before, so the server's output has one
possible order. If something else arrives, the output ends early.
"""
import socket
import time


def connect() -> socket.socket:
    deadline = time.monotonic() + 15
    while True:
        try:
            return socket.create_connection(("127.0.0.1", 8086), timeout=5)
        except OSError:
            if time.monotonic() > deadline:
                raise
            time.sleep(0.05)


def expect(lines, line: str) -> None:
    received = lines.readline()
    if received != line + "\n":
        raise SystemExit(f"expected {line!r}, received {received!r}")


with socket.create_server(("127.0.0.1", 8087)):
    with connect() as alice, alice.makefile("rw", encoding="utf-8", newline="\n") as alice_lines:
        print("alice", file=alice_lines, flush=True)
        # The server prints this name before it accepts the next one, because a
        # line is only announced to clients which have a name already.
        time.sleep(0.5)
        with connect() as bob, bob.makefile("rw", encoding="utf-8", newline="\n") as bob_lines:
            print("bob", file=bob_lines, flush=True)
            expect(alice_lines, "bob joined")
            print("hello", file=alice_lines, flush=True)
            expect(bob_lines, "alice: hello")
            print("hello alice", file=bob_lines, flush=True)
            expect(alice_lines, "bob: hello alice")
        expect(alice_lines, "bob left")
        print("everything arrived", file=alice_lines, flush=True)
    # Stay until scripts/test.py ends this helper.
    time.sleep(60)
