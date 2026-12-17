"""A loopback-only link for reconnect experiments on an isolated broker."""

import select
import socket
import socketserver
from contextlib import suppress
from threading import Lock, Thread


class LocalLink(socketserver.ThreadingTCPServer):
    allow_reuse_address = True
    daemon_threads = True

    def __init__(self, port, upstream_port):
        self.upstream = ("127.0.0.1", upstream_port)
        self.lock = Lock()
        self.open_links = set()
        self.blocked = False
        self.connections = 0
        self.dropped = 0
        self.refused = 0
        super().__init__(("127.0.0.1", port), Forward)

    def __enter__(self):
        self.thread = Thread(target=self.serve_forever, daemon=True)
        self.thread.start()
        return self

    def __exit__(self, *exc):
        self.pause()
        self.shutdown()
        self.thread.join()
        self.server_close()

    def pause(self):
        with self.lock:
            self.blocked = True
            self.dropped += len(self.open_links)
            for a, b in self.open_links:
                for sock in (a, b):
                    with suppress(OSError):
                        sock.shutdown(socket.SHUT_RDWR)

    def resume(self):
        with self.lock:
            self.blocked = False

    def connect(self, client):
        with self.lock:
            if self.blocked:
                self.refused += 1
                return None
            server = socket.create_connection(self.upstream, timeout=2)
            server.settimeout(2)
            self.connections += 1
            self.open_links.add((client, server))
            return server


class Forward(socketserver.BaseRequestHandler):
    def handle(self):
        try:
            peer = self.server.connect(self.request)
        except OSError:
            return
        if peer is None:
            return
        with peer:
            try:
                pair = (self.request, peer)
                while True:
                    ready, _, _ = select.select(pair, [], [], 1)
                    for source in ready:
                        data = source.recv(65536)
                        if not data:
                            return
                        target = peer if source is self.request else self.request
                        target.sendall(data)
            except OSError:
                return
            finally:
                with self.server.lock:
                    self.server.open_links.discard(pair)
