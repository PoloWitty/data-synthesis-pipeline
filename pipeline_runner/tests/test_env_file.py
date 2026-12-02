import os
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from pipeline_runner.runtime.env_file import load_env_file, parse_env_text


class EnvFileTest(unittest.TestCase):
    def test_parses_comments_exports_and_quotes(self):
        values = parse_env_text(
            "# comment\n"
            "ANTHROPIC_BASE_URL=https://token.example.test\n"
            "export ANTHROPIC_AUTH_TOKEN='sk-test'\n"
            'X5_CLAUDE_MODEL="deepseek-v4.1-flash"\n'
            "IGNORED LINE\n"
            "BAD-NAME=value\n"
        )
        self.assertEqual(values, {
            "ANTHROPIC_BASE_URL": "https://token.example.test",
            "ANTHROPIC_AUTH_TOKEN": "sk-test",
            "X5_CLAUDE_MODEL": "deepseek-v4.1-flash",
        })

    def test_missing_file_is_not_an_error(self):
        with tempfile.TemporaryDirectory() as td:
            self.assertEqual(load_env_file(Path(td) / ".env"), {})

    def test_override_controls_existing_environment(self):
        with tempfile.TemporaryDirectory() as td:
            path = Path(td) / ".env"
            path.write_text("TOKEN=new\n", encoding="utf-8")
            with patch.dict(os.environ, {"TOKEN": "old"}, clear=False):
                load_env_file(path, override=False)
                self.assertEqual(os.environ["TOKEN"], "old")
                load_env_file(path, override=True)
                self.assertEqual(os.environ["TOKEN"], "new")


if __name__ == "__main__":
    unittest.main()
