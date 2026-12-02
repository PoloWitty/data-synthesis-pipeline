"""Provider failure classification regressions."""

import unittest

from pipeline_runner.runtime.failures import InfrastructureFailure


def harbor_error(name, message="fixture"):
    """Build a class that looks like a Harbor API exception without needing one."""
    cls = type(name, (RuntimeError,), {"__module__": "harbor.agents.installed.base"})
    return cls(message)


class FailureClassificationTest(unittest.TestCase):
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
