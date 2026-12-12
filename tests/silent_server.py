#!/usr/bin/env python3
"""A TCP server that accepts connections and never answers, for testing that
`connect_timeout` bounds the TLS handshake of a `wss://` connect (a handshake
that never gets a ServerHello). Holds each connection for 20 s at most.
Usage: silent_server.py port
"""
import socket, sys, threading, time

def hold(conn):
    time.sleep(20)
    conn.close()

def main():
    port = int(sys.argv[1])
    srv = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    srv.bind(("127.0.0.1", port))
    srv.listen()
    print("listening on", port, file=sys.stderr, flush=True)
    while True:
        conn, _ = srv.accept()
        threading.Thread(target=hold, args=(conn,), daemon=True).start()

main()
