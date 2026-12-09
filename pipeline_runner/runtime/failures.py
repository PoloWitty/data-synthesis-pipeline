"""Provider failure classification and safe, run-scoped diagnostics."""

import re
from contextlib import contextmanager
from contextvars import ContextVar


_sink = ContextVar("x5_diagnostic_sink", default=None)
_id = re.compile(r"[A-Za-z0-9][A-Za-z0-9_.:-]{0,127}")
_http_prefix = re.compile(r"^(?P<status>[1-5][0-9]{2}):")
_HARBOR_PROVIDER_ERRORS = {
    "ApiRateLimitError", "ApiUsageLimitError", "ApiInternalServerError",
    "ApiOverloadedError", "ApiConnectionClosedError", "ApiResponseStalledError",
    "ApiProviderResourceNotFoundError", "UnknownApiError", "AgentAuthenticationError",
    "NetworkConnectionError",
}
_HARBOR_TRANSIENT_ERRORS = {
    "ApiInternalServerError", "ApiOverloadedError", "ApiConnectionClosedError",
    "ApiResponseStalledError", "NetworkConnectionError",
    # Harbor uses UnknownApiError for an unclassified provider response, including
    # a gateway 403 that only some upstream channels return. Harbor's own error
    # policy marks it retryable, so a bounded stage retry must not be skipped.
    "UnknownApiError",
}


class InfrastructureFailure(RuntimeError):
    """An operation failed outside the pipeline's artifact/verdict contract."""

    def __init__(self, operation, *, component, cause_type, retryable, sandbox=None,
                 http_status=None, request_id=None):
        super().__init__(f"{component}:{operation}:{cause_type}")
        self.operation = operation
        self.component = component
        self.cause_type = cause_type
        self.retryable = retryable
        self.sandbox = sandbox
        self.http_status = http_status
        self.request_id = request_id

    @classmethod
    def wrap(cls, operation, exc, sandbox=None):
        if isinstance(exc, cls):
            return exc
        name = type(exc).__name__
        module = type(exc).__module__.split(".")[0]
        response = getattr(exc, "response", None)
        status = getattr(response, "status_code", getattr(exc, "status_code", None))
        if type(status) is not int or not 100 <= status <= 599:
            # E2B's SandboxException drops the HTTP status into its message,
            # for example "413: <html>...Request Entity Too Large...</html>".
            # Recover it so a deterministic payload limit is not misfiled as
            # an unknown sandbox failure.
            match = _http_prefix.match(str(exc))
            status = int(match.group("status")) if match else None
        headers = getattr(response, "headers", {})
        request = None
        if hasattr(headers, "get"):
            request = headers.get("x-request-id") or headers.get("request-id")
        if not isinstance(request, str) or not _id.fullmatch(request):
            request = None
        component = ("model_gateway" if operation.startswith("model.") else
                     "agent" if operation.startswith("agent.") else "e2b")
        if module == "harbor" and name in _HARBOR_PROVIDER_ERRORS:
            # Harbor infers these classes from agent output, not from the
            # E2B command RPC. It cannot tell us which remote host failed.
            component = "agent" if name == "NetworkConnectionError" else "model_gateway"
        cause_type = "PayloadTooLarge" if status == 413 else name
        retryable = (
            status in (408, 429, 500, 502, 503, 504)
            or isinstance(exc, (ConnectionError, TimeoutError))
            or (module in ("httpx", "httpcore") and name in (
                "ConnectError", "ConnectTimeout", "ReadError", "ReadTimeout", "RemoteProtocolError",
                "WriteError", "WriteTimeout", "PoolTimeout",
            ))
            or (module == "e2b" and name in (
                "TimeoutException", "SandboxNotFoundException", "RateLimitException",
                "SandboxUnreachableException", "SandboxNotRunningException",
            ))
            or (module == "harbor" and name in _HARBOR_TRANSIENT_ERRORS)
        )
        return cls(operation, component=component, cause_type=cause_type, retryable=retryable,
                   sandbox=sandbox, http_status=status, request_id=request)

    def fields(self):
        return {
            **{key: value for key, value in vars(self).items() if value is not None},
            "error_type": self.cause_type,
        }


def is_provider_error(exc):
    module = type(exc).__module__.split(".")[0]
    return (isinstance(exc, (ConnectionError, TimeoutError)) or
            module in ("e2b", "httpx", "httpcore", "anthropic") or
            (module == "harbor" and type(exc).__name__ in _HARBOR_PROVIDER_ERRORS))


async def rpc(operation, invoke, *, sandbox=None):
    """Attribute the exception at the actual call boundary without logging its payload."""
    try:
        return await invoke()
    except Exception as exc:
        if not is_provider_error(exc):
            raise
        failure = InfrastructureFailure.wrap(operation, exc, sandbox)
        report_issue("rpc_failed", failure)
        raise failure from exc


@contextmanager
def diagnostics(sink):
    token = _sink.set(sink)
    try:
        yield
    finally:
        _sink.reset(token)


def report_issue(kind, failure, **safe_fields):
    if sink := _sink.get():
        sink(kind, {**failure.fields(), **safe_fields})
