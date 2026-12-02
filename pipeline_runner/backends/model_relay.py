"""Guest-side relay for a single pinned Anthropic Messages endpoint.

This file runs standalone with the Python standard library. It is copied to a
root-owned location and the listener runs under a separate, unprivileged UID.
"""

import http.client
import json
import os
import pwd
import socket
import ssl
import sys
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

MAX_REQUEST = 32 * 1024 * 1024
CONNECT_TIMEOUT = 4
IO_TIMEOUT = 180
READY = b"model-egress-ready"
ROUTES = {
    "POST": {"/v1/messages", "/v1/messages/count_tokens"},
    "GET": {"/v1/models"},
}
REQUEST_HEADERS = (
    "Accept", "Content-Type", "Authorization", "X-Api-Key",
    "Anthropic-Beta", "Anthropic-Version", "User-Agent",
)


class PinnedHTTPSConnection(http.client.HTTPSConnection):
    def __init__(self, config, context):
        super().__init__(config["host"], config["port"], timeout=IO_TIMEOUT, context=context)
        self.addresses = config["addresses"]

    def connect(self):
        # Connect to exactly the address the firewall allows, without DNS, and
        # verify the upstream TLS certificate against the configured hostname.
        deadline = time.monotonic() + CONNECT_TIMEOUT
        for index, address in enumerate(self.addresses):
            try:
                now = time.monotonic()
                remaining = deadline - now
                if remaining <= 0:
                    break
                # A blackholed address must not consume the entire budget
                # before we try any of the other pinned addresses.
                attempt_timeout = remaining / (len(self.addresses) - index)
                attempt_deadline = now + attempt_timeout
                with socket.create_connection((address, self.port), timeout=attempt_timeout) as raw:
                    tls_timeout = attempt_deadline - time.monotonic()
                    if tls_timeout <= 0:
                        continue
                    raw.settimeout(tls_timeout)
                    self.sock = self._context.wrap_socket(raw, server_hostname=self.host)
                self.sock.settimeout(self.timeout)
                return
            except OSError:
                continue
        raise OSError("Configured model endpoint is unavailable")


class ModelRelay(BaseHTTPRequestHandler):
    def log_message(self, *_args):
        # Never log prompts, credentials, URLs or upstream diagnostics.
        pass

    def setup(self):
        self.request.settimeout(IO_TIMEOUT)
        super().setup()

    def do_POST(self):
        self.forward()

    def do_GET(self):
        self.forward()

    def forward(self):
        path, _, query = self.path.partition("?")
        if path not in ROUTES[self.command] or ("?" in self.path and query != "beta=true"):
            self.send_error(404)
            return
        lengths = self.headers.get_all("Content-Length") or []
        if self.headers.get("Transfer-Encoding") is not None or len(lengths) > 1:
            self.send_error(400)
            return
        length = lengths[0] if lengths else "0"
        if not length.isascii() or not length.isdecimal() or len(length) > 8 or int(length) > MAX_REQUEST:
            self.send_error(413)
            return
        size = int(length)
        if (self.command == "POST") != bool(size):
            self.send_error(400)
            return
        body = self.rfile.read(size) if size else None
        if size and len(body) != size:
            self.send_error(400)
            return
        headers = {name: self.headers[name] for name in REQUEST_HEADERS if name in self.headers}
        if any("\r" in value or "\n" in value for value in headers.values()):
            self.send_error(400)
            return
        config = self.server.config
        conn = PinnedHTTPSConnection(config, self.server.context)
        try:
            conn.request(self.command, config["prefix"] + self.path, body=body, headers=headers)
            response = conn.getresponse()
            if 300 <= response.status < 400 or response.status == 101:
                # Never follow a redirect or switch protocols.
                self.send_error(502)
                return
        except (OSError, ValueError, http.client.HTTPException):
            self.send_error(502)
            return
        else:
            self.send_response_only(response.status)
            for name in ("Content-Type", "Content-Encoding", "Retry-After", "Request-Id", "X-Request-Id"):
                value = response.getheader(name)
                if value and "\r" not in value and "\n" not in value:
                    self.send_header(name, value)
            self.send_header("Connection", "close")
            self.end_headers()
            # read1 streams SSE without waiting to fill a buffer. A failed
            # upstream read closes the connection instead of retrying a POST.
            while chunk := response.read1(65536):
                self.wfile.write(chunk)
        finally:
            conn.close()


class RelayServer(ThreadingHTTPServer):
    def handle_error(self, *_args):
        pass


def start(config):
    read_fd, write_fd = os.pipe()
    pid = os.fork()
    if pid:
        os.close(write_fd)
        with os.fdopen(read_fd, "rb") as ready:
            if ready.read(len(READY)) != READY:
                return 1
        print(READY.decode())
        return 0

    os.close(read_fd)
    try:
        os.setsid()
        with open(os.devnull, "r+b", buffering=0) as devnull:
            for fd in (0, 1, 2):
                os.dup2(devnull.fileno(), fd)
        account = pwd.getpwnam(config["user"])
        os.setgroups([])
        os.setgid(account.pw_gid)
        os.setuid(account.pw_uid)
        context = ssl.create_default_context()
        # Credential-free startup check. Do not start the stage if the
        # platform policy, guest ACL, routing, or TLS trust breaks model access.
        probe = PinnedHTTPSConnection(config, context)
        try:
            probe.connect()
        finally:
            probe.close()
        with RelayServer(("127.0.0.1", config["listen_port"]), ModelRelay) as server:
            server.config = config
            server.context = context
            os.write(write_fd, READY)
            os.close(write_fd)
            server.serve_forever()
    finally:
        os._exit(1)


if __name__ == "__main__":
    if len(sys.argv) != 3 or sys.argv[1] != "--start":
        sys.exit(2)
    sys.exit(start(json.loads(sys.argv[2])))
