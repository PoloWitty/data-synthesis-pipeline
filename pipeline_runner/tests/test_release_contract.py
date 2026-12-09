"""Offline release-contract checks: strict manifest schema, safe lint diagnostics."""

import importlib.metadata
import importlib.util
import json
import shutil
import sys
import tempfile
import tomllib
import unittest
from pathlib import Path

from pipeline_runner.packaging.artifacts import (
    ArtifactError, CORE_FILES, REQUIRED_RELEASE, clean_release, read_json, write_json,
)
from pipeline_runner.packaging.build_templates import (
    render_dockerfile, validate_build_context, validate_extra_packages,
)
from pipeline_runner.packaging.lint import _diagnostics, harbor_lint

PACKAGING = Path(__file__).resolve().parents[1] / "packaging"
TEMPLATE = PACKAGING / "harbor-task.toml"

DOCKERFILE = (PACKAGING / "harbor-Dockerfile").read_text(encoding="utf-8").replace(
    "COPY data/ /app/data/\n", "",
)
TEST_SH = (
    "#!/bin/sh\n"
    "set -eu\n"
    "mkdir -p /logs/verifier\n"
    "printf '0\\n' > /logs/verifier/reward.txt\n"
)


def build_package(outbox):
    """Create a harmless single-stage task from the shipped template."""
    task = outbox / "task"
    for folder in ("environment", "tests"):
        (task / folder).mkdir(parents=True)
    shutil.copyfile(TEMPLATE, task / "task.toml")
    (task / "instruction.md").write_text(
        "Read the harmless fixture and write /app/answer.json.\n", encoding="utf-8",
    )
    (task / "environment/Dockerfile").write_text(DOCKERFILE, encoding="utf-8")
    (task / "tests/test.sh").write_text(TEST_SH, encoding="utf-8")
    return ["task.toml", "instruction.md", "environment/Dockerfile", "tests/test.sh"]


def release(outbox, files):
    write_json(outbox / "release-files.json", {"files": files})


def harbor_available():
    if importlib.util.find_spec("harbor") is None:
        return False
    try:
        return importlib.metadata.version("harbor") == "0.26.0"
    except importlib.metadata.PackageNotFoundError:
        return False


class TemplateContractTest(unittest.TestCase):
    def test_template_is_harbor_0_26_single_stage(self):
        config = tomllib.loads(TEMPLATE.read_text(encoding="utf-8"))
        self.assertEqual(config["schema_version"], "1.4")
        self.assertNotIn("steps", config)
        self.assertNotIn("solution", config)

        verifier = config["verifier"]
        self.assertEqual(verifier["environment_mode"], "separate")
        self.assertNotIn("collect", verifier)
        self.assertNotIn("env", verifier)

        package = config["task"]
        self.assertRegex(
            package["name"],
            r"[A-Za-z0-9][A-Za-z0-9._-]*/[A-Za-z0-9][A-Za-z0-9._-]*\Z",
        )
        self.assertIsInstance(package.get("authors", []), list)

        user = config["agent"]["user"]
        self.assertIsInstance(user, str)
        self.assertRegex(user, r"(?!root$)[a-z_][a-z0-9_-]*\Z")

        environment = config["environment"]
        self.assertNotIn("mcp_servers", environment)
        self.assertNotIn("env", environment)
        self.assertIn(environment["network_mode"], ("no-network", "public", "allowlist"))

        self.assertIsInstance(config["artifacts"], list)
        self.assertTrue(config["artifacts"])
        for source in config["artifacts"]:
            self.assertIsInstance(source, str)
            self.assertTrue(source.startswith("/"))
            self.assertNotIn("..", source.split("/"))

    def test_manifest_required_files_match_template_package(self):
        self.assertEqual(REQUIRED_RELEASE, CORE_FILES | {"environment/Dockerfile", "tests/test.sh"})


class ReleaseManifestContractTest(unittest.TestCase):
    def setUp(self):
        self.stack = tempfile.TemporaryDirectory()
        self.addCleanup(self.stack.cleanup)
        self.outbox = Path(self.stack.name)
        self.files = build_package(self.outbox)

    def assert_rejected(self, files, pattern):
        release(self.outbox, files)
        with self.assertRaises(ArtifactError) as caught:
            clean_release(self.outbox, self.outbox / "candidate")
        self.assertRegex(str(caught.exception), pattern)
        return str(caught.exception)

    def test_files_must_be_an_array(self):
        self.assert_rejected(
            {"path": "instruction.md"}, r"release-files\.json\.files must be an array",
        )

    def test_object_entry_reports_its_index(self):
        text = self.assert_rejected(
            self.files + [{"path": "instruction.md"}],
            r"release-files\.json\.files\[4\] must be a relative path string, not object",
        )
        self.assertNotIn("instruction.md", text)

    def test_non_string_entry_types_report_their_index(self):
        for value, kind in ((None, "null"), ([], "array"), (True, "bool")):
            with self.subTest(kind=kind):
                text = self.assert_rejected(
                    self.files + [value],
                    rf"release-files\.json\.files\[4\] must be a relative path string, not {kind}",
                )
                self.assertNotIn("Traceback", text)

    def test_invalid_relative_strings_report_their_index(self):
        for value in (
            "/instruction.md", "tests\\test.sh", "tests/../task.toml", "tests/", "",
        ):
            with self.subTest(value=value):
                self.assert_rejected(
                    self.files + [value],
                    r"release-files\.json\.files\[4\] must be a relative path string without",
                )

    def test_duplicate_reports_both_indices(self):
        self.assert_rejected(
            self.files + ["instruction.md"],
            r"release-files\.json\.files\[4\] duplicates release-files\.json\.files\[1\]",
        )

    def test_absent_file_reports_its_index(self):
        self.assert_rejected(
            self.files + ["tests/absent.sh"],
            r"release-files\.json\.files\[4\] names a file that is absent from task/",
        )

    def test_directory_is_not_a_releasable_file(self):
        (self.outbox / "task/environment/materials").mkdir()
        self.assert_rejected(
            self.files + ["environment/materials"],
            r"release-files\.json\.files\[4\] names a file that is absent from task/",
        )

    def test_disallowed_top_level_reports_its_index(self):
        (self.outbox / "task/notes.md").write_text("harmless\n", encoding="utf-8")
        self.assert_rejected(
            self.files + ["notes.md"],
            r"release-files\.json\.files\[4\] must be under environment/ or tests/",
        )

    def test_residue_reports_its_index_path_and_reason(self):
        (self.outbox / "task/tests/scratch.log").write_text("harmless\n", encoding="utf-8")
        text = self.assert_rejected(
            self.files + ["tests/scratch.log"],
            r"release-files\.json\.files\[4\] selects development or production residue",
        )
        self.assertIn("tests/scratch.log", text)
        self.assertIn("scratch", text)

    def test_scientific_session_data_and_verifier_oracle_are_allowed(self):
        (self.outbox / "task/environment/data").mkdir(parents=True)
        (self.outbox / "task/environment/data/session_attendance.csv").write_text("p,s1\na,1\n", encoding="utf-8")
        (self.outbox / "task/environment/data/sample_log.csv").write_text("t,v\n0,1.2\n", encoding="utf-8")
        (self.outbox / "task/environment/data/rga_log.csv").write_text("m,i\n18,0.4\n", encoding="utf-8")
        (self.outbox / "task/tests/reference").mkdir(parents=True)
        (self.outbox / "task/tests/reference/oracle.json").write_text('{"x": 1}\n', encoding="utf-8")
        files = self.files + [
            "environment/data/session_attendance.csv",
            "environment/data/sample_log.csv",
            "environment/data/rga_log.csv",
            "tests/reference/oracle.json",
        ]
        release(self.outbox, files)
        candidate = self.outbox / "candidate"
        clean_release(self.outbox, candidate)
        self.assertTrue((candidate / "environment/data/session_attendance.csv").is_file())
        self.assertTrue((candidate / "environment/data/sample_log.csv").is_file())
        self.assertTrue((candidate / "environment/data/rga_log.csv").is_file())
        self.assertTrue((candidate / "tests/reference/oracle.json").is_file())

    def test_dot_log_suffix_and_non_data_log_files_stay_rejected(self):
        (self.outbox / "task/environment/data").mkdir(parents=True)
        (self.outbox / "task/environment/data/run.log").write_text("line\n", encoding="utf-8")
        self.assert_rejected(
            self.files + ["environment/data/run.log"],
            r"release-files\.json\.files\[4\] selects development or production residue",
        )
        (self.outbox / "task/tests/run_log.txt").write_text("line\n", encoding="utf-8")
        self.assert_rejected(
            self.files + ["tests/run_log.txt"],
            r"release-files\.json\.files\[4\] selects development or production residue",
        )

    def test_read_json_missing_file_preserves_missing_regular_file_error(self):
        with self.assertRaisesRegex(ArtifactError, "Missing regular file: missing.json"):
            read_json(self.outbox / "missing.json")

    def test_solver_side_oracle_and_exact_session_residue_stay_rejected(self):
        (self.outbox / "task/environment/oracle.json").write_text('{"x": 1}\n', encoding="utf-8")
        text = self.assert_rejected(
            self.files + ["environment/oracle.json"],
            r"release-files\.json\.files\[4\] selects development or production residue",
        )
        self.assertIn("environment/oracle.json", text)
        (self.outbox / "task/tests/sessions").mkdir(parents=True)
        (self.outbox / "task/tests/sessions/run.json").write_text("{}\n", encoding="utf-8")
        text = self.assert_rejected(
            self.files + ["tests/sessions/run.json"],
            r"release-files\.json\.files\[4\] selects development or production residue",
        )
        self.assertIn("tests/sessions/run.json", text)

    def test_renamed_native_transcript_is_rejected_without_echoing_content(self):
        (self.outbox / "task/environment/data.jsonl").write_text(json.dumps({
            "uuid": "fixture-message", "parentUuid": None, "type": "assistant",
            "sessionId": "fixture-session", "version": "2.1.200",
            "message": {"role": "assistant", "content": "private fixture text"},
        }) + "\n")
        error = self.assert_rejected(self.files + ["environment/data.jsonl"], "agent execution transcript")
        self.assertNotIn("private fixture text", error)
        self.assertFalse((self.outbox / "candidate").exists())

    def test_renamed_atif_trajectory_is_rejected(self):
        (self.outbox / "task/tests/reference.txt").write_text(
            'metadata:\n{"schema_version": "ATIF-v1.7", "steps": []}\n',
        )
        self.assert_rejected(self.files + ["tests/reference.txt"], "agent execution transcript")

    def test_ordinary_jsonl_is_allowed(self):
        data = '{"sessionId":"synthetic-sales", "type":"summary", "value":12}\n'
        (self.outbox / "task/environment/data.jsonl").write_text(data)
        release(self.outbox, self.files + ["environment/data.jsonl"])
        candidate = self.outbox / "candidate"
        clean_release(self.outbox, candidate)
        self.assertEqual((candidate / "environment/data.jsonl").read_text(), data)

    def test_missing_required_files_are_named(self):
        text = self.assert_rejected(
            ["task.toml", "instruction.md"], r"Release is missing",
        )
        self.assertIn("environment/Dockerfile", text)
        self.assertIn("tests/test.sh", text)

    def test_valid_manifest_copies_only_selected_files(self):
        (self.outbox / "task/tests/unlisted.py").write_text("harmless\n", encoding="utf-8")
        (self.outbox / "task/environment/materials").mkdir()
        (self.outbox / "task/environment/materials/data.txt").write_text(
            "harmless\n", encoding="utf-8",
        )
        files = self.files + [
            "tests/unlisted.py", "environment/materials/data.txt",
        ]
        release(self.outbox, files)
        candidate = self.outbox / "candidate"
        clean_release(self.outbox, candidate)
        self.assertEqual(
            sorted(path.relative_to(candidate).as_posix() for path in candidate.rglob("*") if path.is_file()),
            sorted(files),
        )
        self.assertFalse((candidate / "release-files.json").exists())

    def test_error_count_is_bounded(self):
        text = self.assert_rejected(
            [{"bad": i} for i in range(20)], r"additional invalid entries",
        )
        self.assertLessEqual(text.count("release-files.json.files["), 9)


class LintDiagnosticsTest(unittest.TestCase):
    def test_safe_field_level_diagnostics(self):
        text = _diagnostics([
            {
                "rule": "invalid-task-config", "path": "/tmp/candidate/task.toml",
                "message": "agent.user: Invalid configuration (string_type); correct the field.",
                "line": None, "column": None,
            },
            {
                "rule": "unknown-config-field", "path": "/tmp/candidate/task.toml",
                "message": "Unknown field 'environment.network'; remove it. Did you mean 'network_mode'?",
            },
            {
                "rule": "invalid-task-files", "path": "/tmp/candidate/tests/test.sh",
                "message": "Missing verifier script.", "line": 4, "column": 2,
            },
            {
                "rule": "agent-image-test-leak", "path": "/tmp/candidate/environment/Dockerfile",
                "message": "COPY references grading material.", "line": 7,
            },
        ])
        self.assertEqual(
            text,
            "invalid-task-config agent.user (string_type); "
            "unknown-config-field environment.network; "
            "invalid-task-files; agent-image-test-leak",
        )

    def test_untrusted_content_and_unknown_rules_are_not_relayed(self):
        secret = "sk-live-example\nTRACE-AND-CANDIDATE-TEXT"
        text = _diagnostics([
            {
                "rule": "unknown-config-field", "path": "/tmp/candidate/task.toml",
                "message": f"Unknown field '{secret}'; remove it.",
            },
            {
                "rule": "invalid-task-config", "path": "/tmp/candidate/task.toml",
                "message": f"{secret}: Invalid configuration (value_error); {secret}",
            },
            {
                "rule": "invalid-task-files", "path": "/tmp/outside/private.txt",
                "message": secret,
            },
            {"rule": secret, "path": "/tmp/candidate/task.toml", "message": secret},
            {"rule": "some-other-rule", "path": "/tmp/candidate/task.toml", "message": secret},
        ])
        self.assertNotIn("sk-live-example", text)
        self.assertNotIn("TRACE", text)
        self.assertNotIn("CANDIDATE", text)
        self.assertNotIn("/tmp/outside", text)
        self.assertNotIn("some-other-rule", text)
        self.assertEqual(
            text,
            "unknown-config-field; invalid-task-config; invalid-task-files",
        )

    def test_diagnostic_count_and_length_are_bounded(self):
        text = _diagnostics([
            {
                "rule": "unknown-config-field", "path": "/tmp/candidate/task.toml",
                "message": f"Unknown field 'f{index}'",
            }
            for index in range(30)
        ])
        self.assertEqual(text.count(";"), 7)
        self.assertLessEqual(len(text), 800)


class LiveHarborLintTest(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        if not harbor_available():
            self.skipTest("Harbor 0.26.0 is not installed in this interpreter")

    async def test_template_fixture_passes_real_offline_lint(self):
        with tempfile.TemporaryDirectory() as td:
            outbox = Path(td)
            files = build_package(outbox)
            release(outbox, files)
            candidate = outbox / "candidate"
            clean_release(outbox, candidate)
            self.assertTrue((candidate / "task.toml").is_file())
            await harbor_lint(candidate)

    async def test_lint_reports_safe_fields_without_raw_values(self):
        with tempfile.TemporaryDirectory() as td:
            outbox = Path(td)
            build_package(outbox)
            task_toml = outbox / "task/task.toml"
            secret = "candidate-value-must-not-echo"
            text = task_toml.read_text(encoding="utf-8")
            task_toml.write_text(
                text.replace("cpus = 2\n", f'cpus = 2\nnetwork = "{secret}"\n')
                .replace('name = "x5/example-task"', f'name = "{secret}"'),
                encoding="utf-8",
            )
            with self.assertRaises(ArtifactError) as caught:
                await harbor_lint(outbox / "task")
            message = str(caught.exception)
            self.assertIn("unknown-config-field", message)
            self.assertIn("environment.network", message)
            self.assertIn("invalid-task-config", message)
            self.assertIn("task.name (value_error)", message)
            self.assertNotIn(secret, message)
            self.assertNotIn("Traceback", message)
            self.assertNotIn(sys.executable, message)


class DeterministicDockerfileAndCleanReleaseTest(unittest.TestCase):
    def test_render_dockerfile_passes_static_gate_with_and_without_data_and_packages(self):
        for has_data in (False, True):
            with self.subTest(has_data=has_data), tempfile.TemporaryDirectory() as td:
                task = Path(td) / "task"
                (task / "environment").mkdir(parents=True)
                if has_data:
                    (task / "environment/data").mkdir()
                    (task / "environment/data/sample.csv").write_text("x\n1\n", encoding="utf-8")
                rendered = render_dockerfile(
                    has_data=has_data,
                    extra_pip_packages=["numpy", "biopython==1.84", "pyyaml>=6.0"],
                    extra_apt_packages=["gfortran"],
                )
                self.assertEqual("COPY data/ /app/data/" in rendered, has_data)
                self.assertIn("gfortran", rendered)
                self.assertIn("biopython==1.84", rendered)
                self.assertIn("pyyaml>=6.0", rendered)
                # Bare "numpy" is deduplicated since it is already in the base stack layer.
                self.assertNotIn("biopython==1.84 numpy", rendered)
                (task / "environment/Dockerfile").write_text(rendered, encoding="utf-8")
                validate_build_context(task)

    def test_validate_extra_packages_rejects_shell_injection_and_urls(self):
        for bad in ("pkg; rm -rf /", "https://evil.example/pkg.whl", "-e .", "pkg\nRUN id"):
            with self.subTest(bad=bad), self.assertRaises(ArtifactError):
                validate_extra_packages([bad], "pip")
        with self.assertRaises(ArtifactError):
            validate_extra_packages(["Bad_Upper_Apt"], "apt")

    def test_clean_release_injects_dockerfile_and_guards_reconciled_statement_and_data(self):
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            outbox = root / "outbox"
            task = outbox / "task"
            (task / "tests").mkdir(parents=True)
            shutil.copyfile(TEMPLATE, task / "task.toml")
            (task / "tests/test.sh").write_text(TEST_SH, encoding="utf-8")
            # Agent omits instruction.md, environment/data/, and environment/Dockerfile.
            release(outbox, ["task.toml", "tests/test.sh"])

            reconciled = root / "reconciled"
            (reconciled / "data").mkdir(parents=True)
            (reconciled / "instruction.md").write_text("Finalized statement.\n", encoding="utf-8")
            (reconciled / "data/input.csv").write_text("a\n1\n", encoding="utf-8")
            rendered_df = render_dockerfile(has_data=True).encode("utf-8")

            candidate = root / "candidate"
            clean_release(outbox, candidate, dockerfile_bytes=rendered_df, reconciled_dir=reconciled)
            self.assertEqual((candidate / "instruction.md").read_text(encoding="utf-8"), "Finalized statement.\n")
            self.assertEqual((candidate / "environment/data/input.csv").read_text(encoding="utf-8"), "a\n1\n")
            self.assertEqual((candidate / "environment/Dockerfile").read_bytes(), rendered_df)

            # Modifying finalized instruction.md in V3 is rejected.
            (task / "instruction.md").write_text("Tampered statement.\n", encoding="utf-8")
            with self.assertRaisesRegex(ArtifactError, "Do not modify V2's finalized instruction.md"):
                clean_release(outbox, root / "candidate-bad", dockerfile_bytes=rendered_df, reconciled_dir=reconciled)
