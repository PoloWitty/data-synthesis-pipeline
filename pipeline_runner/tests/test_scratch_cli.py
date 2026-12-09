"""Offline checks for the operator entry points."""

import asyncio
import io
import signal
import unittest
from contextlib import redirect_stdout
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

from pipeline_runner.__main__ import checkpoint_clean, run_until_interrupted, scratch_clean


class ScratchCleanCLITest(unittest.TestCase):
    def test_checkpoint_clean_uses_the_checkpoint_entry_point(self):
        with patch.dict("os.environ", {"E2B_API_KEY": "test"}), patch(
            "pipeline_runner.__main__.require_nfs_config",
        ):
            with patch("pipeline_runner.__main__.ScratchNFS") as store, redirect_stdout(io.StringIO()):
                store.return_value.clean = AsyncMock(return_value=[])
                self.assertEqual(
                    checkpoint_clean(["--batch", "retired-batch", "--template", "fixture"]), 0,
                )
                store.assert_called_once_with("fixture", "pilot", "retired-batch")
                store.return_value.clean.assert_awaited_once_with(apply=False)

    def test_cleanup_is_preview_unless_apply_is_explicit(self):
        for flags, apply in (([], False), (["--apply"], True)):
            with self.subTest(apply=apply), patch.dict("os.environ", {"E2B_API_KEY": "test"}), patch(
                "pipeline_runner.__main__.require_nfs_config",
            ):
                with patch("pipeline_runner.__main__.ScratchNFS") as store, redirect_stdout(io.StringIO()):
                    store.return_value.clean = AsyncMock(return_value=[])
                    self.assertEqual(scratch_clean(["--batch", "old-batch", "--template", "fixture", *flags]), 0)
                    store.assert_called_once_with("fixture", "pilot", "old-batch")
                    store.return_value.clean.assert_awaited_once_with(apply=apply)

    def test_mounted_cleanup_uses_no_storage_sandbox(self):
        root = Path("/mnt/x5-nfs")
        with (patch.dict("os.environ", {}, clear=True),
              patch("pipeline_runner.__main__.mounted_root", return_value=root) as mount,
              patch("pipeline_runner.__main__.MountedScratchNFS") as store,
              patch("pipeline_runner.__main__.ScratchNFS") as remote,
              redirect_stdout(io.StringIO())):
            store.return_value.clean = AsyncMock(return_value=[])
            self.assertEqual(checkpoint_clean(["--batch", "old-batch", "--handoff-nfs-root", str(root)]), 0)
        mount.assert_called_once_with(root)
        store.assert_called_once_with(root, "old-batch")
        store.return_value.clean.assert_awaited_once_with(apply=False)
        remote.assert_not_called()


class GracefulStopTest(unittest.IsolatedAsyncioTestCase):
    async def test_sigterm_unwinds_active_run(self):
        loop = asyncio.get_running_loop()
        unwound = False

        async def active_run(**_):
            nonlocal unwound
            try:
                await asyncio.Future()
            finally:
                unwound = True

        def install(sig, callback):
            self.assertEqual(sig, signal.SIGTERM)
            loop.call_soon(callback)

        with patch.object(loop, "add_signal_handler", side_effect=install):
            with patch.object(loop, "remove_signal_handler") as remove:
                with self.assertRaises(SystemExit) as stopped:
                    await run_until_interrupted(SimpleNamespace(run=active_run))
        self.assertEqual(stopped.exception.code, 143)
        self.assertTrue(unwound)
        remove.assert_called_once_with(signal.SIGTERM)
