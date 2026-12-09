"""Model-only network setup for E2B execution sandboxes."""

import asyncio
import hashlib
import ipaddress
import json
import re
import shlex
import socket
from dataclasses import dataclass
from pathlib import Path
from urllib.parse import urlsplit

from ..packaging.artifacts import ArtifactError
from ..runtime.failures import InfrastructureFailure

DEFAULT_MODEL_URL = "https://api.anthropic.com"
RELAY_USER = "x5-model-relay"
RELAY_PORT = 17878
RELAY_URL = f"http://127.0.0.1:{RELAY_PORT}"
RELAY_DIR = "/opt/x5-model-egress"
RELAY_SCRIPT = Path(__file__).with_name("model_relay.py")
_HOST_LABEL = re.compile(r"[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?")


@dataclass(frozen=True)
class ModelEndpoint:
    host: str
    port: int
    prefix: str

    @classmethod
    def parse(cls, url, *, variable="ANTHROPIC_BASE_URL"):
        error = f"Set {variable} to a single HTTPS model API base URL without credentials, query or fragment"
        try:
            if any(ord(char) <= 32 or ord(char) >= 127 or char in "\\?#" for char in url):
                raise ValueError
            endpoint = urlsplit(url)
            host = endpoint.hostname or ""
            port = 443 if endpoint.port is None else endpoint.port
            if (
                endpoint.scheme != "https" or not 1 <= port <= 65535
                or not host or len(host) > 253
                or not all(_HOST_LABEL.fullmatch(label) for label in host.split("."))
                or endpoint.netloc.lower() not in {host, f"{host}:{port}"}
            ):
                raise ValueError
            prefix = endpoint.path.rstrip("/")
            if prefix and not re.fullmatch(r"(?:/[A-Za-z0-9_~-][A-Za-z0-9._~-]*)+", prefix):
                raise ValueError
        except ValueError:
            raise ValueError(error) from None
        return cls(host, port, prefix)

    async def addresses(self):
        """Pin addresses using controller DNS, not a DNS exception in E2B."""
        try:
            async with asyncio.timeout(10):
                answers = await asyncio.get_running_loop().getaddrinfo(
                    self.host, self.port, family=socket.AF_INET, type=socket.SOCK_STREAM,
                )
            ips = {ipaddress.IPv4Address(answer[4][0]) for answer in answers}
            if not ips or any(
                ip.is_unspecified or ip.is_loopback or ip.is_link_local or ip.is_multicast or ip.is_reserved
                for ip in ips
            ):
                raise ValueError
        except (OSError, ValueError):
            raise ArtifactError("Model API did not resolve to usable IPv4 egress addresses") from None
        return [str(ip) for ip in sorted(ips)]


async def install_model_egress(env, endpoint, addresses, *, control_port, nfs_server=None):
    """Install the guest ACL and start the fixed-target relay before running agent code.

    ``nfs_server`` allows root-only mount setup and existing kernel connections
    to that one NFS server for approved papers or handoffs. Audit keeps the
    model-only policy.
    """
    def failure(operation, cause, *, retryable, component="e2b"):
        return InfrastructureFailure(
            operation, component=component, cause_type=cause, retryable=retryable,
            sandbox=getattr(getattr(env, "sandbox", None), "sandbox_id", None),
        )

    if type(control_port) is not int or not 1 <= control_port <= 65535:
        raise ArtifactError("E2B SDK did not provide a valid envd port")
    nfs_rule = ""
    if nfs_server is not None:
        try:
            nfs_address = str(ipaddress.IPv4Address(nfs_server))
        except (TypeError, ValueError) as exc:
            raise ArtifactError("Invalid NFS server for paper input") from exc
        if not nfs_address:
            raise ArtifactError("Invalid NFS server for paper input")
        # NFSv3 uses rpcbind and a mount daemon whose port is not fixed, so
        # allow TCP to this one server rather than guessing individual ports.
        # Only root's mount setup may open new NFS connections; the agent UID
        # can use the already-established kernel NFS flow through the ro mount
        # but cannot reach the NFS server directly.
        nfs_rule = (
            f"        ct state established,related ip daddr {nfs_address} meta l4proto tcp accept\n"
            f"        meta skuid 0 ip daddr {nfs_address} meta l4proto tcp accept\n"
        )
    settings = json.dumps({
        "host": endpoint.host, "port": endpoint.port, "prefix": endpoint.prefix,
        "addresses": addresses, "listen_port": RELAY_PORT, "user": RELAY_USER,
    })
    relay = RELAY_SCRIPT.read_bytes()
    digest = hashlib.sha256(relay).hexdigest()
    prepare = await env.exec(
        f"set -eu; command -v nft >/dev/null; getent passwd {RELAY_USER} >/dev/null; "
        f"install -d -m 0755 -o root -g root {RELAY_DIR}; "
        f"if test -f {RELAY_DIR}/relay.py && test ! -L {RELAY_DIR}/relay.py && "
        f"printf '%s\\n' '{digest}  {RELAY_DIR}/relay.py' | sha256sum --status -c -; then printf ready; fi",
        user="root", timeout_sec=15,
    )
    if prepare.return_code:
        raise failure("egress.prepare", "EgressTemplateMisconfigured", retryable=False)
    if prepare.stdout != "ready":
        await env.write_file(f"{RELAY_DIR}/relay.py", relay, user="root")
    # The VM network permits only the pinned addresses. The guest firewall also
    # restricts the destination port and which UID may connect; the agent may
    # only call the local HTTP relay. One inet chain covers IPv4 and IPv6.
    # envd responses in E2B do not always show up as established replies in
    # conntrack. Match the SDK's server port and exclude outbound TCP opens.
    ips = ", ".join(addresses)
    setup = f"""set -eu
chmod 0644 {RELAY_DIR}/relay.py
relay_uid=$(id -u {RELAY_USER})
test "$relay_uid" -ne 0
test "$relay_uid" -ne "$(id -u {shlex.quote(env.default_user)})"
nft -f - <<EOF
table inet x5_egress {{
    chain output {{
        type filter hook output priority filter; policy drop;
        oifname "lo" ip daddr 127.0.0.1 tcp dport {RELAY_PORT} accept
        oifname "lo" ip saddr 127.0.0.1 meta skuid $relay_uid tcp sport {RELAY_PORT} ct direction reply ct state established accept
        meta skuid 0 tcp sport {control_port} tcp flags & (syn | ack) != syn accept
        meta skuid $relay_uid ip daddr {{ {ips} }} tcp dport {endpoint.port} accept
{nfs_rule}    }}
}}
EOF
"""
    result = await env.exec(setup, user="root", timeout_sec=15)
    if result.return_code:
        raise failure("egress.firewall", "EgressFirewallSetupFailed", retryable=False)
    result = await env.exec(
        f"exec python3 -I {RELAY_DIR}/relay.py --start {shlex.quote(settings)}",
        user="root", timeout_sec=30,
    )
    if result.return_code or result.stdout.strip() != "model-egress-ready":
        raise failure("model.egress_start", "ModelRelayStartupFailed",
                      retryable=True, component="model_gateway")
    # Test with the real stage UID, including the loopback reply rule. The
    # relay's startup marker only verifies its own outbound TLS connection.
    check = (
        "from http.client import HTTPConnection; "
        f"conn = HTTPConnection('127.0.0.1', {RELAY_PORT}, timeout=3); "
        "conn.request('GET', '/'); "
        "assert conn.getresponse().status == 404"
    )
    result = await env.exec(f"python3 -I -c {shlex.quote(check)}", timeout_sec=5)
    if result.return_code:
        raise failure("egress.local_probe", "LocalRelayProbeFailed", retryable=True)
