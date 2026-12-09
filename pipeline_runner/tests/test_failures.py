"""Provider failure classification regressions."""

import unittest

from pipeline_runner.runtime.failures import InfrastructureFailure


def harbor_error(name, message="fixture"):
    """Build a class that looks like a Harbor API exception without needing one."""
    cls = type(name, (RuntimeError,), {"__module__": "harbor.agents.installed.base"})
    return cls(message)


class E2BSandboxException(Exception):
    """Shape of e2b.exceptions.SandboxException without importing e2b."""

    __module__ = "e2b.exceptions"

    def __init__(self, message):
        super().__init__(message)


def e2b_error(name, message="fixture"):
    """Build a class that looks like an E2B transport exception without importing e2b."""
    cls = type(name, (RuntimeError,), {"__module__": "e2b.exceptions"})
    return cls(message)


class FailureClassificationTest(unittest.TestCase):
    def test_e2b_413_is_a_non_retryable_payload_limit(self):
        failure = InfrastructureFailure.wrap(
            "e2b_files_write",
            E2BSandboxException("413: <html>Request Entity Too Large</html>"),
        )

        self.assertEqual(failure.component, "e2b")
        self.assertEqual(failure.cause_type, "PayloadTooLarge")
        self.assertEqual(failure.http_status, 413)
        self.assertIs(failure.retryable, False)

    def test_e2b_unreachable_sandbox_is_retryable(self):
        failure = InfrastructureFailure.wrap(
            "e2b_reconnect", e2b_error("SandboxUnreachableException")
        )

        self.assertEqual(failure.component, "e2b")
        self.assertEqual(failure.cause_type, "SandboxUnreachableException")
        self.assertIs(failure.retryable, True)

    def test_e2b_stopped_sandbox_is_retryable(self):
        failure = InfrastructureFailure.wrap(
            "e2b_reconnect", e2b_error("SandboxNotRunningException")
        )

        self.assertEqual(failure.component, "e2b")
        self.assertEqual(failure.cause_type, "SandboxNotRunningException")
        self.assertIs(failure.retryable, True)

    def test_harbor_unknown_api_error_is_a_retryable_gateway_failure(self):
        failure = InfrastructureFailure.wrap("agent.run", harbor_error("UnknownApiError"))

        self.assertEqual(failure.component, "model_gateway")
        self.assertEqual(failure.cause_type, "UnknownApiError")
        self.assertIs(failure.retryable, True)

    def test_agent_authentication_error_stays_non_retryable(self):
        failure = InfrastructureFailure.wrap("agent.run", harbor_error("AgentAuthenticationError"))

        self.assertEqual(failure.component, "model_gateway")
        self.assertIs(failure.retryable, False)


if __name__ == "__main__":
    unittest.main()
