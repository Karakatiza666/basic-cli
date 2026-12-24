#!/usr/bin/env python3
"""Test the WebSocket package: against raw sockets, a Python server, Node's client, and itself.

Usage: ROC=path/to/roc python3 tests/run.py [--package URL_OR_FILE] [-k TEXT]
"""
import argparse
import base64
from concurrent.futures import ThreadPoolExecutor
from functools import partial
import hashlib
from http.server import SimpleHTTPRequestHandler, ThreadingHTTPServer
import os
from pathlib import Path
import random
import re
import shutil
import socket
import ssl
import struct
import subprocess
import sys
import tempfile
import threading
import time
import unittest

ROOT = Path(__file__).resolve().parents[1]
TLS = ROOT.parent / "tests" / "tls"
ROC = os.environ.get("ROC", "roc")
GUID = b"258EAFA5-E914-47DA-95CA-C5AB0DC85B11"
TEXT, BINARY, CLOSE, PING, PONG = 1, 2, 8, 9, 10
BUILD = Path(tempfile.mkdtemp(prefix="websocket-tests-"))
WAIT = 30


def build(source: str, package: str | None) -> Path:
    """Compile a program, with `package` in place of the source if it is given."""
    path = ROOT / source
    output = BUILD / f"{path.parent.name}-{path.stem}.exe"
    options = ["--replace-dep", str(ROOT / "package" / "main.roc"), package] if package else []
    result = subprocess.run([ROC, "build", str(path), "--opt=speed", f"--output={output}", *options], capture_output=True, text=True)
    if result.returncode != 0 or not output.exists():
        sys.exit(f"{source} does not build:\n{result.stdout}{result.stderr}")
    return output


def serve_file(path: Path) -> str:
    """The URL of a file, because Roc takes a bundle only from a URL."""
    handler = partial(Quiet, directory=path.resolve().parent)
    server = ThreadingHTTPServer(("127.0.0.1", 0), handler)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    return f"http://127.0.0.1:{server.server_port}/{path.name}"


class Quiet(SimpleHTTPRequestHandler):
    def log_message(self, *_):
        pass


def accept_key(key: str) -> str:
    return base64.b64encode(hashlib.sha1(key.encode() + GUID).digest()).decode()


class Peer:
    """One end of a WebSocket, over a socket, with nothing done on its own."""

    def __init__(self, sock, masks: bool):
        self.sock, self.masks, self.buffer = sock, masks, b""
        sock.settimeout(WAIT)

    def frame(self, opcode, payload=b"", fin=True, masked=None, rsv=0) -> bytes:
        masked = self.masks if masked is None else masked
        size = len(payload)
        length = bytes([size]) if size < 126 else b"\x7e" + struct.pack(">H", size) if size < 65536 else b"\x7f" + struct.pack(">Q", size)
        head = bytes([(128 if fin else 0) | rsv | opcode, length[0] | (128 if masked else 0)]) + length[1:]
        if not masked:
            return head + payload
        key = os.urandom(4)
        stream = (key * (size // 4 + 1))[:size]
        return head + key + (int.from_bytes(payload, "big") ^ int.from_bytes(stream, "big")).to_bytes(size, "big")

    def send(self, opcode, payload=b"", **options):
        self.sock.sendall(self.frame(opcode, payload, **options))

    def exactly(self, count) -> bytes:
        while len(self.buffer) < count:
            data = self.sock.recv(1 << 20)
            if not data:
                raise EOFError
            self.buffer += data
        data, self.buffer = self.buffer[:count], self.buffer[count:]
        return data

    def receive(self):
        """(opcode, payload) of the next frame. Checks its masking."""
        first, second = self.exactly(2)
        assert first & 0x70 == 0, "a reserved bit"
        assert first & 0x80, "a fragment"
        size = second & 127
        if size == 126:
            size, = struct.unpack(">H", self.exactly(2))
        elif size == 127:
            size, = struct.unpack(">Q", self.exactly(8))
        assert bool(second & 128) != self.masks, "the wrong masking"
        key = self.exactly(4) if second & 128 else None
        payload = self.exactly(size)
        if key:
            stream = (key * (size // 4 + 1))[:size]
            payload = (int.from_bytes(payload, "big") ^ int.from_bytes(stream, "big")).to_bytes(size, "big")
        return first & 15, payload

    def close_code(self) -> int:
        """The code of the Close that comes next. After it the server has to close the socket."""
        opcode, payload = self.receive()
        assert opcode == CLOSE, (opcode, payload[:50])
        return struct.unpack(">H", payload[:2])[0] if payload else 1005

    def ended(self) -> bool:
        try:
            return self.exactly(1) == b"" and False
        except (EOFError, ConnectionError):
            return True

    def drop(self):
        self.sock.close()


class Server:
    """tests/server.roc, and the lines it prints."""

    def __init__(self, program):
        self.process = subprocess.Popen([program], stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True, encoding="utf-8")
        self.port = int(self.process.stdout.readline())
        self.lines, self.errors = [], []
        self.count, self.name = 0, ""
        for stream, lines in ((self.process.stdout, self.lines), (self.process.stderr, self.errors)):
            threading.Thread(target=lambda s=stream, l=lines: l.extend(iter_lines(s, l)), daemon=True).start()

    def wait_for(self, text, name=None) -> str:
        """The line in which the last connection, or the one called `name`, says `text`."""
        text = f"{name or self.name} {text}"
        lines = self.lines
        end = time.monotonic() + WAIT
        while time.monotonic() < end:
            for line in list(lines):
                if text in line:
                    lines.remove(line)
                    return line
            time.sleep(0.01)
        raise AssertionError(f"no line with {text!r} in {lines}")

    def request(self, path, headers=(), **replaced) -> tuple:
        """Send a handshake. Returns the socket, the status, the headers and what follows."""
        fields = {"Host": f"127.0.0.1:{self.port}", "Upgrade": "websocket", "Connection": "keep-alive, Upgrade", "Sec-WebSocket-Key": "dGhlIHNhbXBsZSBub25jZQ==", "Sec-WebSocket-Version": "13"}
        for name, value in replaced.items():
            fields[name.replace("_", "-")] = value
        self.count += 1
        self.name = f"{path}?{self.count}"
        lines = [f"{replaced.get('method', 'GET')} {self.name} HTTP/1.1"]
        lines += [f"{name}: {value}" for name, value in fields.items() if value is not None and name != "method"]
        lines += [f"{name}: {value}" for name, value in headers]
        sock = socket.create_connection(("127.0.0.1", self.port), timeout=WAIT)
        sock.sendall("\r\n".join(lines).encode() + b"\r\n\r\n")
        head = b""
        while b"\r\n\r\n" not in head:
            data = sock.recv(65536)
            if not data:
                break
            head += data
        head, _, rest = head.partition(b"\r\n\r\n")
        status, *others = head.decode().split("\r\n")
        return sock, int(status.split()[1]), {n.lower(): v for n, v in (line.split(": ", 1) for line in others)}, rest

    def connect(self, path, headers=()) -> Peer:
        sock, status, _, rest = self.request(path, headers)
        assert status == 101, status
        peer = Peer(sock, masks=True)
        peer.buffer = rest
        return peer


def iter_lines(stream, lines):
    for line in stream:
        lines.append(line.rstrip("\n"))
    return []


class ServerSide(unittest.TestCase):
    def test_handshake(self):
        sock, status, headers, _ = SERVER.request("/echo")
        self.assertEqual((status, headers["sec-websocket-accept"]), (101, "s3pPLMBiTxaQ9kYGzzhZRbK+xOo="))
        self.assertEqual((headers["upgrade"], headers["connection"]), ("websocket", "upgrade"))
        self.assertNotIn("sec-websocket-protocol", headers)
        self.assertNotIn("sec-websocket-extensions", headers)
        sock.close()

    def test_a_request_that_is_no_handshake(self):
        # No Upgrade, a wrong version, a bad key, no key.
        for replaced, expected in [({"Upgrade": None}, 400), ({"Upgrade": "h2c"}, 400), ({"Connection": "close"}, 400), ({"Sec_WebSocket_Version": "8"}, 426), ({"Sec_WebSocket_Key": "c2hvcnQ="}, 400), ({"Sec_WebSocket_Key": None}, 400), ({"method": "POST"}, 405)]:
            with self.subTest(replaced):
                sock, status, headers, _ = SERVER.request("/echo", **replaced)
                self.assertEqual(status, expected)
                self.assertEqual(headers.get("sec-websocket-version"), "13" if expected == 426 else None)
                sock.close()

    def test_origins(self):
        own = f"127.0.0.1:{SERVER.port}"
        for path, origin, expected in [
            ("/echo", f"http://{own}", 101), ("/echo", f"HTTPS://{own}", 101), ("/echo", "http://127.0.0.1", 403),
            ("/echo", "https://evil.example", 403), ("/echo", "null", 403), ("/echo", f"http://{own}.evil.example", 403),
            ("/any", "https://evil.example", 101), ("/only", "https://example.com", 101), ("/only", f"http://{own}", 403), ("/only", None, 101),
        ]:
            with self.subTest((path, origin)):
                sock, status, _, _ = SERVER.request(path, [("Origin", origin)] if origin else [])
                self.assertEqual(status, expected)
                sock.close()
        sock, status, _, _ = SERVER.request("/echo", [("Origin", f"http://{own}"), ("Origin", "https://evil.example")])
        self.assertNotEqual(status, 101)
        sock.close()

    def test_the_server_prefers_its_first_protocol(self):
        for offered, expected in [("v1, v2", "v2"), ("v1", "v1"), ("v3", "")]:
            with self.subTest(offered):
                sock, _, headers, rest = SERVER.request("/protocol", [("Sec-WebSocket-Protocol", offered)])
                self.assertEqual(headers.get("sec-websocket-protocol", ""), expected)
                peer = Peer(sock, masks=True)
                peer.buffer = rest
                self.assertEqual(peer.receive(), (TEXT, expected.encode()))
                self.assertEqual(peer.close_code(), 1000)
                peer.drop()

    def test_echo_of_every_length(self):
        peer = SERVER.connect("/echo")
        for size in [0, 1, 125, 126, 127, 65535, 65536, 1_048_576]:
            data = os.urandom(size)
            peer.send(BINARY, data)
            self.assertEqual(peer.receive(), (BINARY, data))
        peer.send(TEXT, "grüße 🎉".encode())
        self.assertEqual(peer.receive(), (TEXT, "grüße 🎉".encode()))
        peer.send(CLOSE, struct.pack(">H", 4321) + b"later")
        self.assertEqual(peer.close_code(), 4321)
        self.assertTrue(peer.ended())
        self.assertIn('code: 4321, reason: "later"', SERVER.wait_for("Err(Closed("))

    def test_a_big_message(self):
        peer = SERVER.connect("/big")
        data = os.urandom(8_000_000)
        started = time.monotonic()
        threading.Thread(target=peer.send, args=(BINARY, data)).start()
        self.assertEqual(peer.receive(), (BINARY, data))
        self.assertLess(time.monotonic() - started, 15)
        peer.drop()

    def test_fragments_with_a_ping_between(self):
        peer = SERVER.connect("/echo")
        frames = [peer.frame(TEXT, "gr".encode(), fin=False), peer.frame(0, "ü".encode()[:1], fin=False), peer.frame(PING, b"now"), peer.frame(0, "ü".encode()[1:])]
        for byte in b"".join(frames):
            peer.sock.sendall(bytes([byte]))
        self.assertEqual(peer.receive(), (PONG, b"now"))
        self.assertEqual(peer.receive(), (TEXT, "grü".encode()))
        peer.drop()
        self.assertIn("code: 1006", SERVER.wait_for("Err(Closed("))

    def test_bytes_right_behind_the_handshake(self):
        sock = socket.create_connection(("127.0.0.1", SERVER.port))
        peer = Peer(sock, masks=True)
        sock.sendall(f"GET /echo HTTP/1.1\r\nHost: x\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\nSec-WebSocket-Version: 13\r\n\r\n".encode() + peer.frame(TEXT, b"early"))
        while not peer.buffer.endswith(b"\r\n\r\n"):
            peer.buffer += sock.recv(1)
        peer.buffer = b""
        self.assertEqual(peer.receive(), (TEXT, b"early"))
        peer.drop()

    def test_what_the_server_refuses(self):
        for name, data, code in [
            ("no mask", lambda p: p.frame(TEXT, b"x", masked=False), 1002),
            ("a reserved bit", lambda p: p.frame(TEXT, b"x", rsv=0x40), 1002),
            ("a reserved opcode", lambda p: p.frame(3, b"x"), 1002),
            ("a fragmented ping", lambda p: p.frame(PING, b"x", fin=False), 1002),
            ("a long ping", lambda p: p.frame(PING, b"x" * 126), 1002),
            ("a continuation of nothing", lambda p: p.frame(0, b"x"), 1002),
            ("a message inside another", lambda p: p.frame(TEXT, b"x", fin=False) + p.frame(TEXT, b"x"), 1002),
            ("bad UTF-8", lambda p: p.frame(TEXT, b"\xff"), 1007),
            ("too big", lambda p: p.frame(BINARY, b"x" * 1_048_577)[:14], 1009),
            ("the longest length", lambda p: bytes([130, 255]) + b"\xff" * 8 + b"mask", 1002),
            ("the longest valid length", lambda p: bytes([130, 255, 127]) + b"\xff" * 7 + b"mask", 1009),
            ("a fragment and the longest valid length", lambda p: p.frame(BINARY, b"x", fin=False) + bytes([128, 255, 127]) + b"\xff" * 7 + b"mask", 1009),
            ("a bad close code", lambda p: p.frame(CLOSE, struct.pack(">H", 1005)), 1002),
        ]:
            with self.subTest(name):
                peer = SERVER.connect("/messages")
                peer.sock.sendall(data(peer))
                self.assertEqual(peer.close_code(), code)
                self.assertTrue(peer.ended())
                self.assertIn(f"code: {code}", SERVER.wait_for("Err(Closed("))

    def test_garbage_does_not_crash_the_server(self):
        chance = random.Random(1)
        for _ in range(400):
            peer = SERVER.connect("/any")
            frames = [bytearray(peer.frame(chance.choice([0, 1, 2, 8, 9, 10]), chance.randbytes(chance.choice([0, 2, 5, 126, 300])), fin=chance.random() < 0.7)) for _ in range(5)]
            for frame in frames:
                if chance.random() < 0.3:
                    frame[chance.randrange(min(12, len(frame)))] = chance.randrange(256)
            try:
                peer.sock.sendall(b"".join(frames))
            except ConnectionError:
                pass
            peer.drop()
        peer = SERVER.connect("/echo")
        peer.send(TEXT, b"alive")
        self.assertEqual(peer.receive(), (TEXT, b"alive"))
        peer.drop()

    def test_messages_ends_quietly_after_a_normal_close(self):
        for payload in [struct.pack(">H", 1000), struct.pack(">H", 1001), b""]:
            peer = SERVER.connect("/messages")
            peer.sock.sendall(peer.frame(TEXT, b"1") + peer.frame(TEXT, b"2") + peer.frame(CLOSE, payload))
            self.assertEqual(peer.receive(), (CLOSE, payload))
            SERVER.wait_for("2")
            SERVER.wait_for("Ok({})")
            peer.drop()

    def test_answers_to_messages_before_the_close(self):
        peer = SERVER.connect("/echo")
        peer.sock.sendall(peer.frame(TEXT, b"1") + peer.frame(TEXT, b"2") + peer.frame(CLOSE, struct.pack(">H", 1000)))
        self.assertEqual([peer.receive(), peer.receive()], [(TEXT, b"1"), (TEXT, b"2")])
        self.assertEqual(peer.close_code(), 1000)
        self.assertTrue(peer.ended())
        SERVER.wait_for("Err(Closed(")

    def test_the_end_of_the_handler_closes(self):
        for path, code in [("/end", 1000), ("/fail", 1011)]:
            peer = SERVER.connect(path)
            self.assertEqual(peer.close_code(), code)
            peer.send(CLOSE, struct.pack(">H", code))
            self.assertTrue(peer.ended())
        time.sleep(0.2)
        self.assertEqual(SERVER.errors, ['WebSocket /fail failed: Boom("a\\nb")'])

    def test_close_with(self):
        peer = SERVER.connect("/close")
        self.assertEqual(peer.receive(), (CLOSE, struct.pack(">H", 4001) + b"bye"))
        # close_with! reads this, and leaves it for receive!.
        peer.sock.sendall(peer.frame(TEXT, b"late") + peer.frame(PING, b"x") + peer.frame(CLOSE, struct.pack(">H", 4001)))
        line = SERVER.wait_for("")
        self.assertIn("code: 4001", line)
        self.assertIn("clean: True", line)
        self.assertTrue(peer.ended())

    def test_a_peer_that_does_not_answer_the_close(self):
        peer = SERVER.connect("/end")
        started = time.monotonic()
        self.assertEqual(peer.close_code(), 1000)
        self.assertTrue(peer.ended())
        self.assertTrue(4 < time.monotonic() - started < 8)

    def test_close_timeout(self):
        for path, least, most in [("/end-soon", 0.8, 3), ("/end-now", 0, 0.7)]:
            with self.subTest(path):
                peer = SERVER.connect(path)
                started = time.monotonic()
                self.assertEqual(peer.close_code(), 1000)
                self.assertTrue(peer.ended())
                self.assertTrue(least <= time.monotonic() - started < most)

    def test_close_while_another_task_sends(self):
        peer = SERVER.connect("/end-busy")
        waited = int(SERVER.wait_for("closed after ").split()[-1])
        self.assertTrue(900 <= waited < 3000, waited)
        line = SERVER.wait_for("Err(Closed(")
        self.assertIn("code: 1006", line)
        self.assertIn("still sending", line)
        peer.drop()

    def test_close_does_not_collect_messages_without_limit(self):
        peer = SERVER.connect("/end-count")
        self.assertEqual(peer.close_code(), 1000)
        data = peer.frame(BINARY, bytes(1000)) * 1000
        with self.assertRaises(ConnectionError):
            for _ in range(2000):
                peer.sock.sendall(data)
        self.assertLess(int(SERVER.wait_for("closed after ").split()[-1]), 3000)
        # What came is still there: the limit is 1 MiB, and one more read of 64 KiB.
        received = int(SERVER.wait_for("received ").split()[-1])
        self.assertTrue(900_000 < received <= 1_048_576 + 65_536, received)
        SERVER.wait_for("Ok({})")
        peer.drop()

    def test_receive_within(self):
        peer = SERVER.connect("/within")
        self.assertEqual(peer.receive(), (TEXT, b"now"))
        peer.send(TEXT, b"x")
        self.assertEqual(peer.receive(), (TEXT, b"x"))
        SERVER.wait_for("Ok({})")
        peer.drop()

    def test_a_canceled_receive_loses_nothing(self):
        peer = SERVER.connect("/cancel")
        data = peer.frame(TEXT, b"whole")
        peer.sock.sendall(data[:4])
        self.assertEqual(peer.receive(), (TEXT, b"ready"))
        peer.sock.sendall(data[4:])
        self.assertEqual(peer.receive(), (TEXT, b"whole"))
        SERVER.wait_for("Ok({})")
        peer.drop()

    def test_tasks_that_send_at_once(self):
        peer = SERVER.connect("/many")
        seen = {str(n): [] for n in range(8)}
        for _ in range(1600):
            _, payload = peer.receive()
            sender, n, padding = payload.decode().split(" ")
            self.assertEqual(padding, "x" * (int(n) * 10))
            seen[sender].append(int(n))
            peer.send(TEXT, b"got it")
        self.assertTrue(all(numbers == list(range(200)) for numbers in seen.values()))
        self.assertEqual(peer.close_code(), 1000)
        SERVER.wait_for("Ok({})")
        peer.drop()

    def test_pings_find_a_dead_peer(self):
        peer = SERVER.connect("/quick")
        for _ in range(3):
            self.assertEqual(peer.receive(), (PING, b""))
            peer.send(PONG)
        started = time.monotonic()
        self.assertEqual(peer.receive(), (PING, b""))
        self.assertTrue(peer.ended())
        self.assertLess(time.monotonic() - started, 3)
        self.assertIn("did not answer a ping", SERVER.wait_for("Err(Closed("))

    def test_a_server_that_was_not_receiving_reads_first(self):
        peer = SERVER.connect("/idle")
        peer.send(TEXT, b"early")
        self.assertEqual(peer.receive(), (TEXT, b"early"))
        self.assertEqual(peer.close_code(), 1000)
        peer.drop()

    def test_a_peer_that_does_not_read(self):
        peer = SERVER.connect("/flood")
        line = SERVER.wait_for("Err(Closed(")
        self.assertIn("did not read", line)
        peer.drop()

    def test_the_client_of_node(self):
        if not NODE:
            self.skipTest("node 22 or newer is needed")
        script = """
            const socket = new WebSocket(process.argv[1], ['v1'])
            socket.binaryType = 'arraybuffer'
            const big = 'ä'.repeat(300000)
            socket.onopen = () => { socket.send('hi'); socket.send(big); socket.send(new Uint8Array([1, 2, 3])) }
            const got = []
            socket.onmessage = ({data}) => {
                got.push(typeof data === 'string' ? data === big ? 'big' : data : [...new Uint8Array(data)])
                if (got.length === 3) socket.close(4000, 'done')
            }
            socket.onclose = event => console.log(JSON.stringify([socket.protocol, got, event.code, event.wasClean]))
        """
        result = subprocess.run([NODE, "-e", script, f"ws://127.0.0.1:{SERVER.port}/echo?mine"], capture_output=True, text=True, timeout=WAIT)
        self.assertEqual((result.stdout.strip(), result.stderr), ('["v1",["hi","big",[1,2,3]],4000,true]', ""))
        self.assertIn('reason: "done"', SERVER.wait_for("Err(Closed(", "/echo?mine"))


class ClientSide(unittest.TestCase):
    """tests/client.roc against a server made of Python's sockets."""

    def client(self, *args) -> subprocess.CompletedProcess:
        result = subprocess.run([CLIENT, *args], capture_output=True, text=True, encoding="utf-8", timeout=WAIT)
        self.assertEqual((result.returncode, result.stderr), (0, ""))
        return result

    def serve(self, talk, tls=False, scheme="ws", head="HTTP/1.1 101 Switching Protocols\r\nUpgrade: WebSocket\r\nConnection: upgrade\r\nSec-WebSocket-Accept: {accept}\r\n{more}\r\n"):
        """Answer one connection with `talk(peer, request, answer)`. Returns its URL."""
        listener = socket.create_server(("127.0.0.1", 0))
        self.addCleanup(listener.close)
        self.failure = None

        def run():
            try:
                sock, _ = listener.accept()
                sock.settimeout(WAIT)
                if tls:
                    context = ssl.create_default_context(ssl.Purpose.CLIENT_AUTH)
                    context.load_cert_chain(TLS / "localhost-cert.pem", TLS / "localhost-key.pem")
                    sock = context.wrap_socket(sock, server_side=True)
                request = b""
                while not request.endswith(b"\r\n\r\n"):
                    request += sock.recv(65536)
                request = request.decode()
                key = re.search("Sec-WebSocket-Key: (.*)\r\n", request)[1]
                more = "Sec-WebSocket-Protocol: v1\r\n" if "Sec-WebSocket-Protocol" in request else ""
                talk(Peer(sock, masks=False), request, head.format(accept=accept_key(key), more=more).encode())
                sock.close()
            except Exception as error:
                self.failure = error

        self.server = threading.Thread(target=run)
        self.server.start()
        return f"{scheme}://localhost:{listener.getsockname()[1]}" if tls else f"{scheme}://127.0.0.1:{listener.getsockname()[1]}"

    def check_server(self):
        self.server.join(WAIT)
        if self.failure:
            raise self.failure

    def echo(self, peer, request, answer):
        self.request = request
        peer.sock.sendall(answer)
        while True:
            opcode, payload = peer.receive()
            peer.send(opcode, payload)
            if opcode == CLOSE:
                self.closed = payload
                return

    EXPECTED = ['Ok(Text("grüße"))', "0 True", "125 True", "126 True", "65535 True", "65536 True", "1000000 True"]

    def test_echo(self):
        url = self.serve(self.echo)
        lines = self.client("echo", url + "/path?q=1").stdout.splitlines()
        self.check_server()
        self.assertEqual(lines[:-1], ["protocol v1", *self.EXPECTED])
        self.assertIn("code: 4000", lines[-1])
        self.assertIn("clean: True", lines[-1])
        self.assertEqual(self.closed, struct.pack(">H", 4000) + b"done")
        head = self.request.split("\r\n")
        self.assertEqual(head[:2], ["GET /path?q=1 HTTP/1.1", f"Host: {url[5:]}"])
        self.assertIn("X-Test: a b", head)
        self.assertIn("Sec-WebSocket-Protocol: v1", head)

    def test_wss(self):
        lines = self.client("echo-tls", self.serve(self.echo, tls=True, scheme="wss"), str(TLS / "localhost-cert.pem")).stdout.splitlines()
        self.check_server()
        self.assertEqual(lines[:-1], ["protocol ", *self.EXPECTED])

    def test_wss_with_an_unknown_certificate(self):
        out = self.client("connect", self.serve(lambda *_: None, tls=True, scheme="wss")).stdout
        self.assertIn("TlsErr(", out)
        self.assertIn("UnknownIssuer", out)

    def test_our_own_server(self):
        lines = self.client("echo", f"ws://127.0.0.1:{SERVER.port}/echo?mine").stdout.splitlines()
        self.assertEqual(lines[:-1], ["protocol v1", *self.EXPECTED])
        self.assertIn("clean: True", lines[-1])
        SERVER.wait_for("Err(Closed(", "/echo?mine")

    def test_frames_in_the_same_packet_as_the_handshake(self):
        def talk(peer, _, answer):
            peer.sock.sendall(answer + peer.frame(TEXT, b"early") + peer.frame(CLOSE, struct.pack(">H", 1001) + b"away"))
            self.assertEqual(peer.receive(), (CLOSE, struct.pack(">H", 1001)))

        lines = self.client("connect", self.serve(talk)).stdout.splitlines()
        self.check_server()
        self.assertEqual(lines[0], 'Ok(Text("early"))')
        self.assertIn('code: 1001, reason: "away"', lines[1])

    def test_a_masked_frame_from_the_server(self):
        def talk(peer, _, answer):
            peer.sock.sendall(answer + peer.frame(TEXT, b"x", masked=True))
            self.assertEqual(peer.close_code(), 1002)

        self.assertIn("code: 1002", self.client("connect", self.serve(talk)).stdout)
        self.check_server()

    def test_pings_find_a_dead_server(self):
        def talk(peer, _, answer):
            peer.sock.sendall(answer)
            self.assertEqual(peer.receive(), (PING, b""))
            self.assertTrue(peer.ended())

        self.assertIn("did not answer a ping", self.client("connect", self.serve(talk)).stdout)
        self.check_server()

    def test_answers_that_are_no_handshake(self):
        def refused(status, body):
            return f'Refused({{ body: "{body}", status: {status} }})\n'

        good = "HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n"
        for head, expected in [
            ("HTTP/1.1 401 Unauthorized\r\n\r\n", refused(401, "")),
            ("HTTP/1.1 404\r\n\r\n", refused(404, "")),
            ("HTTP/1.1 400 X\r\ncontent-length: 4\r\n\r\nwhy?more", refused(400, "why?")),
            # Shorter than it says, chunked, of unknown length, without a body by definition, and long.
            ("HTTP/1.1 400 X\r\nContent-Length: 9\r\n\r\nwhy?", refused(400, "why?")),
            ("HTTP/1.1 400 X\r\nTransfer-Encoding: chunked\r\n\r\n4\r\nwhy?\r\n0\r\n\r\n", refused(400, "")),
            ("HTTP/1.1 400 X\r\n\r\nwhy?", refused(400, "")),
            ("HTTP/1.1 304 X\r\nContent-Length: 4\r\n\r\n", refused(304, "")),
            ("HTTP/1.1 500 X\r\nContent-Length: 70000\r\n\r\n" + "x" * 70_000, refused(500, "x" * 65_536)),
            ("SSH-2.0-x\r\n\r\n", "HandshakeFailed("),
            (good + "\r\n", "HandshakeFailed("),
            (good + "Sec-WebSocket-Accept: s3pPLMBiTxaQ9kYGzzhZRbK+xOo=\r\n\r\n", "HandshakeFailed("),
            (good + "Sec-WebSocket-Accept: {accept}\r\nSec-WebSocket-Protocol: v9\r\n\r\n", "HandshakeFailed("),
            (good + "Sec-WebSocket-Accept: {accept}\r\nSec-WebSocket-Extensions: permessage-deflate\r\n\r\n", "HandshakeFailed("),
            ("HTTP/1.1 101 X\r\nUpgr", "HandshakeFailed("),
            ("HTTP/1.1 101 X\r\nA: " + "x" * 70_000 + "\r\n", "HandshakeFailed("),
        ]:
            with self.subTest(head[:60]):
                url = self.serve(lambda peer, _, answer: peer.sock.sendall(answer), head=head)
                out = self.client("connect", url).stdout
                self.assertTrue(out.startswith(expected), out[:200])

    def test_the_body_of_a_refusal(self):
        head = "HTTP/1.1 403 X\r\nContent-Length: 14\r\n\r\n"

        # In pieces, and with a byte that is not UTF-8.
        def talk(peer, _, answer):
            peer.sock.sendall(answer + b"no ")
            time.sleep(0.2)
            peer.sock.sendall("grüße! ".encode() + b"\xff" + b"!")
            peer.ended()

        out = self.client("connect", self.serve(talk, head=head)).stdout
        self.check_server()
        self.assertIn("no grüße! \ufffd", out)
        self.assertIn("403", out)

        # The status is reported also when the body does not come.
        def stop(peer, _, answer):
            peer.sock.sendall(answer + b"part")
            peer.ended()

        out = self.client("connect", self.serve(stop, head=head)).stdout
        self.check_server()
        self.assertIn('"part"', out)
        self.assertIn("403", out)

    def test_the_close_timeout_of_a_client(self):
        def talk(peer, _, answer):
            peer.sock.sendall(answer)
            self.assertEqual(peer.close_code(), 1000)
            peer.ended()

        for millis, most in [(0, 500), (700, 2500)]:
            with self.subTest(millis):
                waited, end = self.client("close", self.serve(talk), str(millis)).stdout.splitlines()
                self.check_server()
                self.assertTrue(millis <= int(waited) < most, waited)
                self.assertIn("code: 1000", end)
                self.assertIn("clean: False", end)

    def test_a_server_that_does_not_answer(self):
        done = threading.Event()
        self.addCleanup(done.set)
        started = time.monotonic()
        self.assertIn("TimedOut", self.client("connect", self.serve(lambda *_: done.wait(WAIT))).stdout)
        self.assertLess(time.monotonic() - started, 9)

    def test_wrong_arguments(self):
        refused = "TcpErr("
        lines = self.client("wrong").stdout.replace("X\nEvil", "X-Evil").splitlines()
        self.assertEqual(lines[:5], ["BadUrl"] * 5)
        self.assertEqual(lines[5:10], ['BadHeader("X")', 'BadHeader("X-Evil")', 'BadHeader("Host")', 'BadHeader("sec-websocket-key")', 'BadHeader("")'])
        self.assertTrue(lines[10].startswith(refused), lines[10])
        self.assertEqual(lines[11], 'BadHeader("Sec-WebSocket-Protocol")')


class Examples(unittest.TestCase):
    def test_chat(self):
        client = CHAT_CLIENT
        server = subprocess.Popen([CHAT], stdout=subprocess.PIPE, text=True)
        self.addCleanup(lambda: (server.kill(), server.wait(), server.stdout.close()))
        self.assertIn("Listening", server.stdout.readline())
        first = subprocess.Popen([client, "ws://127.0.0.1:8000/chat"], stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True)
        self.assertEqual(first.stdout.readline(), "1 joined\n")
        second = subprocess.run([client, "ws://127.0.0.1:8000/chat"], input="hello\nbye\n", capture_output=True, text=True, timeout=WAIT)
        self.assertEqual((second.returncode, second.stderr), (0, ""))
        self.assertTrue(second.stdout.startswith("2 joined\n2: hello\n"), second.stdout)
        self.assertEqual([first.stdout.readline() for _ in range(4)], ["2 joined\n", "2: hello\n", "2: bye\n", "2 left\n"])
        out, _ = first.communicate(timeout=WAIT)
        self.assertEqual((first.returncode, out), (0, ""))


def node() -> str | None:
    path = shutil.which("node") or os.environ.get("NODE")
    version = subprocess.run([path, "--version"], capture_output=True, text=True).stdout if path else ""
    return path if version and int(version[1:].split(".")[0]) >= 22 else None


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--package", help="test this bundle (URL or file) and not the source")
    parser.add_argument("-k", help="only tests with this text in their name")
    ARGS = parser.parse_args()
    if ARGS.package and not ARGS.package.startswith("https://"):
        ARGS.package = serve_file(Path(ARGS.package))
    NODE = node()
    try:
        with ThreadPoolExecutor() as pool:
            CLIENT, server, CHAT, CHAT_CLIENT = pool.map(lambda source: build(source, ARGS.package), ["tests/client.roc", "tests/server.roc", "examples/chat-server.roc", "examples/client.roc"])
        SERVER = Server(server)
        loader = unittest.TestLoader()
        loader.testNamePatterns = [f"*{ARGS.k}*"] if ARGS.k else None
        result = unittest.TextTestRunner(verbosity=2).run(loader.loadTestsFromModule(sys.modules["__main__"]))
        alive = SERVER.process.poll() is None
        SERVER.process.kill()
        SERVER.process.wait()
        if not alive:
            print("The server crashed:", *SERVER.errors, sep="\n")
        sys.exit(not (result.wasSuccessful() and alive))
    finally:
        shutil.rmtree(BUILD, ignore_errors=True)
