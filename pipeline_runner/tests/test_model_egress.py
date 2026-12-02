import asyncio
import http.client
import socket
import threading
import unittest
from unittest.mock import AsyncMock, MagicMock, patch

from pipeline_runner.backends.egress import ModelEndpoint
from pipeline_runner.backends.model_relay import ModelRelay, PinnedHTTPSConnection, RelayServer
from pipeline_runner.packaging.artifacts import ArtifactError


class ModelEndpointTest(unittest.IsolatedAsyncioTestCase):
    def test_base_url_only_accepts_one_https_origin_and_optional_prefix(self):
        self.assertEqual(ModelEndpoint.parse("https://API.example.test:8443/anthropic/"),
                         ModelEndpoint("api.example.test", 8443, "/anthropic"))
        for url in (
            "http://api.example.test", "https://", "https://[bad]", "https://@api.example.test",
            "https://u:p@api.example.test", "https://*.example.test", "https://api.example.test:0",
            "https://api.example.test/?x", "https://api.example.test/#x", "https://api.example.test/../other",
            "https://api.example.test/%2e", "https://api.example.test\\@evil.test",
        ):
            with self.subTest(url=url), self.assertRaises(ValueError):
                ModelEndpoint.parse(url)

    async def test_only_usable_ipv4_addresses_are_pinned(self):
        def answer(ip):
            return socket.AF_INET, socket.SOCK_STREAM, 6, "", (ip, 443)

        resolver = AsyncMock(return_value=[answer("10.1.2.4"), answer("10.1.2.3"), answer("10.1.2.4")])
        endpoint = ModelEndpoint.parse("https://api.example.test")
        with patch.object(asyncio.get_running_loop(), "getaddrinfo", resolver):
            self.assertEqual(await endpoint.addresses(), ["10.1.2.3", "10.1.2.4"])
            resolver.assert_awaited_once_with("api.example.test", 443, family=socket.AF_INET,
                                              type=socket.SOCK_STREAM)
            for forbidden in ("127.0.0.1", "169.254.169.254", "0.0.0.0"):
                resolver.return_value = [answer("10.1.2.4"), answer(forbidden)]
                with self.assertRaises(ArtifactError):
                    await endpoint.addresses()


class RelayTest(unittest.TestCase):
    def setUp(self):
        server = RelayServer(("127.0.0.1", 0), ModelRelay)
        server.config = {"host": "api.example.test", "port": 443,
                         "prefix": "/anthropic", "addresses": ["10.1.2.3"]}
        server.context = object()
        self.server = server
        thread = threading.Thread(target=server.serve_forever, kwargs={"poll_interval": 0.01})
        thread.start()
        self.addCleanup(server.server_close)
        self.addCleanup(thread.join)
        self.addCleanup(server.shutdown)
        upstream = patch("pipeline_runner.backends.model_relay.PinnedHTTPSConnection")
        self.upstream = upstream.start()
        self.addCleanup(upstream.stop)

    def request(self, method, path, body=None, headers=None):
        conn = http.client.HTTPConnection(*self.server.server_address, timeout=2)
        try:
            conn.request(method, path, body, headers or {})
            response = conn.getresponse()
            return response.status, response.getheader("Content-Type"), response.read()
        finally:
            conn.close()

    def test_only_pinned_llm_route_and_selected_headers_are_forwarded(self):
        response = self.upstream.return_value.getresponse.return_value
        response.status = 200
        response.getheader.side_effect = {"Content-Type": "text/event-stream"}.get
        response.read1.side_effect = [b"data: first\n\n", b"data: last\n\n", b""]
        self.assertEqual(self.request("POST", "/v1/messages?beta=true", b"{}", {
            "Host": "another.example.test", "Authorization": "Bearer local-test",
            "X-Forwarded-Host": "another.example.test", "Content-Type": "application/json",
        }), (200, "text/event-stream", b"data: first\n\ndata: last\n\n"))
        self.upstream.assert_called_once_with(self.server.config, self.server.context)
        self.upstream.return_value.request.assert_called_once_with(
            "POST", "/anthropic/v1/messages?beta=true", body=b"{}",
            headers={"Content-Type": "application/json", "Authorization": "Bearer local-test"},
        )

    def test_other_paths_queries_and_connect_are_not_forwarded(self):
        for method, path in (
            ("CONNECT", "other.example.test:443"), ("GET", "https://other.example.test/v1/models"),
            ("GET", "/v1/models?url=https://other.example.test"), ("GET", "/"),
            ("POST", "/v1/messages/../other"), ("POST", "/v1/files"),
        ):
            with self.subTest(path=path):
                self.assertGreaterEqual(self.request(method, path)[0], 400)
        self.upstream.assert_not_called()

    def test_redirect_is_not_passed_to_the_client(self):
        response = self.upstream.return_value.getresponse.return_value
        response.status = 302
        self.assertEqual(self.request("GET", "/v1/models")[0], 502)
        self.upstream.return_value.request.assert_called_once()
        response.read1.assert_not_called()


class PinnedConnectionTest(unittest.TestCase):
    def test_dials_pinned_address_and_verifies_tls_for_configured_host(self):
        context = MagicMock()
        raw = MagicMock()
        raw.__enter__.return_value = raw
        conn = PinnedHTTPSConnection(
            {"host": "api.example.test", "port": 8443, "addresses": ["10.1.2.3", "10.1.2.4"]}, context,
        )
        with patch("socket.create_connection", side_effect=[ConnectionError(), raw]) as connect:
            conn.connect()
        self.assertEqual([call.args[0] for call in connect.call_args_list], [("10.1.2.3", 8443), ("10.1.2.4", 8443)])
        context.wrap_socket.assert_called_once_with(raw, server_hostname="api.example.test")

    def test_timeout_on_first_address_leaves_time_to_try_next(self):
        context = MagicMock()
        raw = MagicMock()
        raw.__enter__.return_value = raw
        conn = PinnedHTTPSConnection(
            {"host": "api.example.test", "port": 443, "addresses": ["10.1.2.3", "10.1.2.4"]}, context,
        )
        now = 0

        def dial(destination, *, timeout):
            nonlocal now
            if destination[0] == "10.1.2.3":
                now += timeout
                raise TimeoutError
            now += 0.5
            return raw

        with patch("time.monotonic", side_effect=lambda: now), patch("socket.create_connection", side_effect=dial):
            conn.connect()
        raw.settimeout.assert_called_once_with(1.5)
        context.wrap_socket.assert_called_once_with(raw, server_hostname="api.example.test")
