"""Reuse a healthy sandbox and retry only the interrupted stage."""

import asyncio
from contextlib import AsyncExitStack

from .failures import InfrastructureFailure, report_issue

STAGE_RETRY_DELAY = 15

# E2B metadata and lifecycle names for the two execution VMs. Business stage
# IDs such as ``reward-hack-audit`` remain separate so existing checkpoints,
# journals and trace archives keep their meaning.
BUILD_SANDBOX = "build"
HACK_CHECK_SANDBOX = "hackCheck"


class SandboxSlot:
    def __init__(self, factory):
        self.factory = factory
        self.stack = AsyncExitStack()
        self.value = None

    async def __aenter__(self):
        return self

    async def __aexit__(self, *error):
        await self.stack.__aexit__(*error)

    async def _open(self):
        if self.value is not None and not getattr(self.value, "healthy", True):
            await self._discard()
        if self.value is None:
            self.value = await self.stack.enter_async_context(self.factory())
        return self.value

    async def _discard(self):
        self.value = None
        await self.stack.aclose()

    async def run(self, role, target, execute, *, shared=False):
        for attempt in (1, 2):
            try:
                session = await self._open()
                stage = session.stage(role) if shared else session
                dest = target if attempt == 1 else target.with_name(f"{target.name}-infra-retry")
                return await execute(stage, dest), stage.id
            except InfrastructureFailure as exc:
                if not exc.retryable or attempt == 2:
                    raise
                report_issue("stage_retry_scheduled", exc, stage=role, attempt=attempt + 1)
                # Never rerun an agent in a sandbox where its earlier command may still be alive.
                await self._discard()
                await asyncio.sleep(STAGE_RETRY_DELAY)
