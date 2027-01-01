#!/usr/bin/env python3
"""Tiny TCP forwarder with a control port used by the resume interop test.

Usage: tcp-drop-proxy.py <listen-port> <target-port> <control-port>

Every connection accepted on listen-port is forwarded to 127.0.0.1:target-port.
Sending "drop\n" to the control port closes all active forwarded pairs, which
simulates a network interruption; later connections are accepted normally.
Sending "drop <milliseconds>\n" additionally refuses every new connection for
that many milliseconds, so a reconnect attempt fails until the outage ends.
"""
import socket
import sys
import threading
import time

listen_port = int(sys.argv[1])
target_port = int(sys.argv[2])
control_port = int(sys.argv[3])

lock = threading.Lock()
active = []
down_until = 0.0


def close_pair(pair):
    # shutdown() first: on Linux a close() in another thread does not wake a
    # thread blocked in recv(), and the peer may not see EOF until then.
    for sock in pair:
        try:
            sock.shutdown(socket.SHUT_RDWR)
        except OSError:
            pass
    for sock in pair:
        try:
            sock.close()
        except OSError:
            pass


def pipe(src, dst, pair):
    try:
        while True:
            data = src.recv(65536)
            if not data:
                break
            dst.sendall(data)
    except OSError:
        pass
    finally:
        with lock:
            if pair in active:
                active.remove(pair)
        close_pair(pair)


def handle(client):
    global down_until
    with lock:
        down = time.time() < down_until
    if down:
        client.close()
        return
    try:
        upstream = socket.create_connection(("127.0.0.1", target_port), timeout=5)
    except OSError:
        client.close()
        return
    # create_connection leaves the connect timeout on the socket; forwarding
    # sockets must block normally so idle pauses do not look like a drop.
    upstream.settimeout(None)
    client.settimeout(None)
    pair = (client, upstream)
    with lock:
        active.append(pair)
    threading.Thread(target=pipe, args=(client, upstream, pair), daemon=True).start()
    threading.Thread(target=pipe, args=(upstream, client, pair), daemon=True).start()


def control_loop(server):
    global down_until
    while True:
        conn, _ = server.accept()
        try:
            cmd = conn.recv(32).strip()
            parts = cmd.split()
            if parts and parts[0] == b"drop":
                ms = int(parts[1]) if len(parts) > 1 else 0
                with lock:
                    if ms > 0:
                        down_until = time.time() + ms / 1000.0
                    pairs = list(active)
                    active.clear()
                for pair in pairs:
                    close_pair(pair)
            conn.sendall(b"ok\n")
        except OSError:
            pass
        finally:
            conn.close()


def main():
    control = socket.socket()
    control.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    control.bind(("127.0.0.1", control_port))
    control.listen(8)
    threading.Thread(target=control_loop, args=(control,), daemon=True).start()

    server = socket.socket()
    server.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    server.bind(("127.0.0.1", listen_port))
    server.listen(16)
    print("PROXY ready", flush=True)
    while True:
        conn, _ = server.accept()
        threading.Thread(target=handle, args=(conn,), daemon=True).start()


if __name__ == "__main__":
    main()
