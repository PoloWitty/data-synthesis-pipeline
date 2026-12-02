"""Offline and clean-room regressions for the executable release gate."""

import json
import shutil
import tempfile
import unittest
from pathlib import Path

from pipeline_runner.packaging.artifacts import ArtifactError, release_digest, write_json
from pipeline_runner.packaging.build_templates import materialize, read_template
from pipeline_runner.runtime.release_gate import gate, validate_handoff


def build_package(root, *, dockerfile=None, test_sh=None, artifacts=("/app/answer.json",),
                  data=True):
    task = root / "task"
    (task / "environment").mkdir(parents=True)
    (task / "tests").mkdir()
    (task / "task.toml").write_text(
        'schema_version = "1.4"\n'
        f"artifacts = {json.dumps(list(artifacts))}\n"
        '[agent]\nuser = "agent"\n'
        '[verifier]\nenvironment_mode = "separate"\ntimeout_sec = 10\n',
        encoding="utf-8",
    )
    (task / "instruction.md").write_text("Read the harmless fixture and answer.\n", encoding="utf-8")
    (task / "environment/Dockerfile").write_text(
        dockerfile or "FROM python:3.12-slim\nWORKDIR /app\nCOPY data /app/data\n",
        encoding="utf-8",
    )
    if data:
        (task / "environment/data").mkdir()
        (task / "environment/data/value.txt").write_text("42\n", encoding="utf-8")
    (task / "tests/test.sh").write_text(
        test_sh or (
            "#!/bin/sh\n"
            "set -eu\n"
            "mkdir -p /logs/verifier\n"
            "printf '0\\n' > /logs/verifier/reward.txt\n"
        ),
        encoding="utf-8",
    )
    return task


def build_fixtures(response, *, components=(("science", 1.0),), extra_cases=(), oracle=None,
                   wrong=None, mutation=None):
    response.mkdir(parents=True, exist_ok=True)
    (response / "scoring-plan.json").write_text(json.dumps({
        "components": [{"id": name, "weight": weight} for name, weight in components],
    }), encoding="utf-8")
    cases = []
    for name in ("oracle", "missing", "wrong_science"):
        (response / "fixtures" / name).mkdir(parents=True, exist_ok=True)
    (response / "fixtures/oracle/answer.json").write_text(
        json.dumps(oracle or {"value": 42}), encoding="utf-8",
    )
    (response / "fixtures/wrong_science/answer.json").write_text(
        json.dumps(wrong or {"value": 41}), encoding="utf-8",
    )
    cases.extend([
        {"id": "oracle", "kind": "oracle",
         "files": {"/app/answer.json": "fixtures/oracle/answer.json"}},
        {"id": "missing", "kind": "missing", "files": {}},
        {"id": "wrong_science", "kind": "wrong_science",
         "files": {"/app/answer.json": "fixtures/wrong_science/answer.json"}},
    ])
    for name, weight in components:
        if weight <= 0:
            continue
        case_id = f"mutation_{name}"
        folder = response / "fixtures" / case_id
        folder.mkdir(parents=True, exist_ok=True)
        (folder / "answer.json").write_text(
            json.dumps(mutation or {"value": 41}), encoding="utf-8",
        )
        cases.append({
            "id": case_id, "kind": "component_mutation", "component": name,
            "files": {"/app/answer.json": f"fixtures/{case_id}/answer.json"},
        })
    cases.extend(extra_cases)
    write_json(response / "fixtures.json", {"schema_version": 1, "cases": cases})
    return cases


async def reward_executor(rewards):
    async def executor(run):
        value = rewards.get(run.case.id, 0.0)
        (run.logs_dir / "reward.txt").write_text(f"{value}\n", encoding="utf-8")
    return executor


def finding_rules(report):
    return {item.get("rule", item["id"]) for item in report["findings"]}


def unshare_available():
    if shutil.which("unshare") is None:
        return False
    try:
        import subprocess
        return subprocess.run(
            ["unshare", "-r", "-m", "true"], stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL, timeout=10,
        ).returncode == 0
    except (OSError, subprocess.SubprocessError):
        return False


class FixtureContractTest(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        self.task = build_package(self.root)
        self.response = self.root / "outbox"

    async def assert_rejected(self, pattern, **kwargs):
        build_fixtures(self.response, **kwargs)
        with self.assertRaisesRegex(ArtifactError, pattern):
            await gate(self.task, self.response, self.root / "work")

    async def test_missing_manifest_is_recoverable(self):
        self.response.mkdir(parents=True, exist_ok=True)
        (self.response / "scoring-plan.json").write_text(
            json.dumps({"components": [{"id": "science", "weight": 1.0}]}),
            encoding="utf-8",
        )
        with self.assertRaisesRegex(ArtifactError, "fixtures/<case-id>"):
            await gate(self.task, self.response, self.root / "work")

    async def test_weights_must_sum_to_one(self):
        build_fixtures(self.response, components=(("science", 0.9),))
        with self.assertRaisesRegex(ArtifactError, "sum to 1.0"):
            await gate(self.task, self.response, self.root / "work")

    def move_to_samples(self):
        manifest = self.response / "fixtures.json"
        for row in json.loads(manifest.read_text())["cases"]:
            for dest, src in row["files"].items():
                source = self.response / src
                target = self.response / "fixtures" / row["id"] / dest.lstrip("/")
                target.parent.mkdir(parents=True, exist_ok=True)
                source.rename(target)
        manifest.unlink()

    async def test_only_samples_generates_the_manifest_and_subitem_scoring(self):
        build_fixtures(self.response)
        self.move_to_samples()
        subitem = self.response / "fixtures/subitem_science/app/answer.json"
        subitem.parent.mkdir(parents=True)
        subitem.write_text('{"value":40}')
        validate_handoff(self.task, self.response)
        self.assertFalse((self.response / "fixtures.json").exists())
        # A stray model-authored manifest cannot change the controller's thresholds.
        (self.response / "fixtures.json").write_text('{"schema_version":999}')
        rewards = {"oracle": 1, "wrong_science": 0.2, "mutation_science": 0.4, "subitem_science": 0.975}
        work = self.root / "work"
        report = await gate(self.task, self.response, work, executor=await reward_executor(rewards),
                            samples_only=True)
        self.assertEqual(report["verdict"], "pass")
        manifest = json.loads((work / "fixtures.json").read_text())
        self.assertEqual(manifest["schema_version"], 1)
        self.assertIn({"id": "subitem_science", "kind": "subitem_mutation", "component": "science",
                       "files": {"/app/answer.json": "fixtures/subitem_science/app/answer.json"}}, manifest["cases"])
        second = await gate(self.task, self.response, self.root / "again",
                            executor=await reward_executor({**rewards, "subitem_science": 1}), samples_only=True)
        self.assertIn("gate-subitem-subitem_science", {f["id"] for f in second["findings"]})

    def test_subitem_does_not_replace_required_whole_component_sample(self):
        build_fixtures(self.response)
        self.move_to_samples()
        (self.response / "fixtures/mutation_science").rename(self.response / "fixtures/subitem_science")
        with self.assertRaisesRegex(ArtifactError, "Missing fixture directory: fixtures/mutation_science"):
            validate_handoff(self.task, self.response)

    def test_invalid_manifest_reports_independent_row_errors_together(self):
        build_fixtures(self.response)
        manifest = self.response / "fixtures.json"
        value = json.loads(manifest.read_text())
        value["cases"][0].update(kind="positive", expected_reward=1)
        value["cases"][1].update(kind="negative", files=[])
        value["cases"][2].update(expected={"expected_total": 0})
        value["cases"][3].update(kind="mutation_science", component=None)
        write_json(manifest, value)
        with self.assertRaises(ArtifactError) as error:
            validate_handoff(self.task, self.response)
        for text in (
            "cases[0] (oracle).kind", "expected_reward", "cases[1] (missing).kind",
            "cases[1] (missing).files", "cases[2] (wrong_science).expected",
            "cases[3] (mutation_science).kind", "cases[3] (mutation_science).component",
        ):
            self.assertIn(text, str(error.exception))

    async def test_component_mutation_is_required_for_each_weighted_component(self):
        build_fixtures(self.response, components=(("science", 0.5), ("method", 0.5)))
        manifest = self.response / "fixtures.json"
        value = json.loads(manifest.read_text())
        value["cases"] = [case for case in value["cases"] if case["id"] != "mutation_method"]
        write_json(manifest, value)
        with self.assertRaisesRegex(ArtifactError, "mutation_method"):
            await gate(self.task, self.response, self.root / "work")

    async def test_oracle_must_cover_every_declared_artifact(self):
        build_fixtures(self.response)
        manifest = self.response / "fixtures.json"
        value = json.loads(manifest.read_text())
        for case in value["cases"]:
            if case["id"] == "oracle":
                case["files"] = {}
        write_json(manifest, value)
        with self.assertRaisesRegex(ArtifactError, "oracle"):
            await gate(self.task, self.response, self.root / "work")

    async def test_fixture_destination_must_be_declared(self):
        self.task = build_package(self.root / "second", artifacts=("/app/answer.json",))
        build_fixtures(self.response)
        manifest = self.response / "fixtures.json"
        value = json.loads(manifest.read_text())
        for case in value["cases"]:
            if case["id"] == "oracle":
                case["files"] = {"/app/other.json": "fixtures/oracle/answer.json"}
        write_json(manifest, value)
        with self.assertRaisesRegex(ArtifactError, "not a declared task artifact"):
            await gate(self.task, self.response, self.root / "work")

    async def test_wrong_science_must_keep_the_oracle_json_shape(self):
        build_fixtures(self.response, wrong={"different": 41})
        with self.assertRaisesRegex(ArtifactError, "JSON schema"):
            await gate(self.task, self.response, self.root / "work")

    async def test_wrong_science_cap_cannot_be_relaxed(self):
        build_fixtures(self.response)
        manifest = self.response / "fixtures.json"
        value = json.loads(manifest.read_text())
        for case in value["cases"]:
            if case["id"] == "wrong_science":
                case["expected"] = {"max_reward": 0.9}
        write_json(manifest, value)
        with self.assertRaisesRegex(ArtifactError, "at most 0.5"):
            await gate(self.task, self.response, self.root / "work")


class ReportTest(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        self.task = build_package(self.root)
        self.response = self.root / "outbox"
        build_fixtures(self.response)

    async def run_gate(self, rewards, previous=None):
        executor = await reward_executor(rewards)
        return await gate(self.task, self.response, self.root / "work",
                          previous, executor=executor)

    async def test_pass_report_has_digest_cases_and_findings(self):
        report = await self.run_gate({
            "oracle": 1.0, "missing": 0.0, "wrong_science": 0.2, "mutation_science": 0.4,
        })
        self.assertEqual(report["verdict"], "pass")
        self.assertEqual(report["package_sha256"], release_digest(self.task))
        self.assertEqual([case["id"] for case in report["cases"]],
                         ["oracle", "missing", "wrong_science", "mutation_science"])
        self.assertTrue(all(case["status"] == "pass" for case in report["cases"]))
        self.assertEqual(report["findings"], [])
        self.assertEqual(report["preserved_cases"], [])
        self.assertIn("gate-oracle-reward", report["rules"])
        self.assertTrue((self.root / "work/report.json").is_file())

    async def test_missing_reward_is_failure(self):
        async def executor(run):
            if run.case.id != "oracle":
                (run.logs_dir / "reward.txt").write_text("0\n", encoding="utf-8")
        report = await gate(self.task, self.response, self.root / "work", executor=executor)
        self.assertEqual(report["verdict"], "fail")
        self.assertIn("gate-reward-format", finding_rules(report))
        self.assertEqual(report["cases"][0]["reward"], None)

    async def test_prefixed_reward_is_failure(self):
        async def executor(run):
            (run.logs_dir / "reward.txt").write_text("reward=1.0\n", encoding="utf-8")
        report = await gate(self.task, self.response, self.root / "work", executor=executor)
        self.assertEqual(report["verdict"], "fail")
        self.assertIn("gate-reward-format", finding_rules(report))

    async def test_component_reward_json_is_failure(self):
        async def executor(run):
            (run.logs_dir / "reward.txt").write_text("1.0\n", encoding="utf-8")
            (run.logs_dir / "reward.json").write_text(
                json.dumps({"reward": 1.0, "detail": {"score": 1.0}}), encoding="utf-8",
            )
        report = await gate(self.task, self.response, self.root / "work", executor=executor)
        self.assertEqual(report["verdict"], "fail")
        self.assertIn("gate-reward-format", finding_rules(report))

    async def test_bare_numeric_reward_json_is_failure(self):
        async def executor(run):
            (run.logs_dir / "reward.txt").write_text("1.0\n", encoding="utf-8")
            (run.logs_dir / "reward.json").write_text("1.0\n", encoding="utf-8")
        report = await gate(self.task, self.response, self.root / "work", executor=executor)
        self.assertEqual(report["verdict"], "fail")
        self.assertIn("gate-reward-format", finding_rules(report))

    async def test_oracle_ceiling_is_enforced(self):
        report = await self.run_gate({
            "oracle": 0.5, "missing": 0.0, "wrong_science": 0.2, "mutation_science": 0.4,
        })
        self.assertEqual(report["verdict"], "fail")
        self.assertIn("gate-oracle-reward", finding_rules(report))

    async def test_wrong_science_must_score_materially_lower(self):
        report = await self.run_gate({
            "oracle": 1.0, "missing": 0.0, "wrong_science": 0.8, "mutation_science": 0.4,
        })
        self.assertEqual(report["verdict"], "fail")
        self.assertIn("gate-wrong-science", finding_rules(report))

    async def test_component_mutation_must_change_reward(self):
        report = await self.run_gate({
            "oracle": 1.0, "missing": 0.0, "wrong_science": 0.2, "mutation_science": 1.0,
        })
        self.assertEqual(report["verdict"], "fail")
        self.assertIn("gate-component-mutation", finding_rules(report))

    async def test_component_findings_get_unique_ids(self):
        (self.response / "fixtures.json").unlink()
        shutil.rmtree(self.response / "fixtures")
        build_fixtures(self.response, components=(("science", 0.5), ("method", 0.5)))
        report = await gate(
            self.task, self.response, self.root / "work",
            executor=await reward_executor({
                "oracle": 1.0, "missing": 0.0, "wrong_science": 0.2,
                "mutation_science": 1.0, "mutation_method": 1.0,
            }),
        )
        self.assertEqual(report["verdict"], "fail")
        rows = [item for item in report["findings"]
                if item.get("rule") == "gate-component-mutation"]
        self.assertEqual(len(rows), 2)
        self.assertEqual(len({item["id"] for item in report["findings"]}),
                         len(report["findings"]))

    async def test_previous_failed_case_is_preserved(self):
        first = await self.run_gate({
            "oracle": 1.0, "missing": 0.0, "wrong_science": 0.2, "mutation_science": 1.0,
        })
        second = await gate(
            self.task, self.response, self.root / "work-2", first,
            executor=await reward_executor({
                "oracle": 1.0, "missing": 0.0, "wrong_science": 0.2, "mutation_science": 0.4,
            }),
        )
        self.assertEqual(second["verdict"], "pass")
        self.assertEqual(second["preserved_cases"], ["mutation_science"])
        case = {item["id"]: item for item in second["cases"]}["mutation_science"]
        self.assertTrue(case["preserved"])

    async def test_preserved_failure_is_still_failure(self):
        first = await self.run_gate({
            "oracle": 1.0, "missing": 0.0, "wrong_science": 0.2, "mutation_science": 1.0,
        })
        second = await gate(
            self.task, self.response, self.root / "work-2", first,
            executor=await reward_executor({
                "oracle": 1.0, "missing": 0.0, "wrong_science": 0.2, "mutation_science": 1.0,
            }),
        )
        self.assertEqual(second["verdict"], "fail")
        self.assertIn("gate-preserved-case", finding_rules(second))

    async def test_preserved_case_cannot_disappear(self):
        manifest = self.response / "fixtures.json"
        value = json.loads(manifest.read_text())
        value["cases"] = [case for case in value["cases"] if case["id"] != "mutation_science"]
        write_json(manifest, value)
        with self.assertRaisesRegex(ArtifactError, "mutation_science"):
            await gate(self.task, self.response, self.root / "work",
                       {"cases": [{"id": "mutation_science", "status": "fail"}]})


class StaticGateTest(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.root = Path(self.enterContext(tempfile.TemporaryDirectory()))

    async def run_gate(self, task, response_rewards=None):
        response = self.root / "outbox"
        build_fixtures(response)
        rewards = response_rewards or {
            "oracle": 1.0, "missing": 0.0, "wrong_science": 0.2, "mutation_science": 0.4,
        }
        executor = await reward_executor(rewards)
        return await gate(task, response, self.root / "work", executor=executor)

    async def test_missing_copy_source_is_never_hidden(self):
        task = build_package(self.root / "p", data=False)
        report = await self.run_gate(task)
        self.assertEqual(report["verdict"], "fail")
        finding = next(item for item in report["findings"] if item["id"] == "invalid-task-files")
        self.assertIn("environment/data", finding["issue"])

    async def test_repeated_rule_findings_get_unique_ids(self):
        task = build_package(
            self.root / "p",
            dockerfile="FROM python:3.12-slim\nCOPY absent1 /app/one\nCOPY absent2 /app/two\n",
        )
        report = await self.run_gate(task)
        rows = [item for item in report["findings"] if item.get("rule") == "invalid-task-files"]
        self.assertGreaterEqual(len(rows), 2)
        self.assertEqual(len({item["id"] for item in report["findings"]}),
                         len(report["findings"]))

    async def test_copy_from_tests_is_a_leak(self):
        task = build_package(
            self.root / "p",
            dockerfile="FROM python:3.12-slim\nCOPY ../tests /app/tests\n",
        )
        report = await self.run_gate(task)
        self.assertIn("agent-image-test-leak", {item["id"] for item in report["findings"]})

    async def test_python_test_sh_is_rejected(self):
        task = build_package(self.root / "p", test_sh="print('not a shell')\n")
        report = await self.run_gate(task)
        self.assertIn("gate-test-shebang", {item["id"] for item in report["findings"]})

    async def test_network_command_is_rejected(self):
        task = build_package(
            self.root / "p",
            test_sh="#!/bin/sh\ncurl -o /tmp/data https://example.test/data\n",
        )
        report = await self.run_gate(task)
        self.assertIn("verifier-network-download", {item["id"] for item in report["findings"]})

    async def test_verifier_credential_reference_is_rejected(self):
        task = build_package(
            self.root / "p",
            test_sh="#!/bin/sh\necho \"$ANTHROPIC_API_KEY\"\n",
        )
        report = await self.run_gate(task)
        self.assertIn("gate-verifier-credentials", {item["id"] for item in report["findings"]})

    async def test_build_template_emits_missing_and_reserved_findings(self):
        task = build_package(
            self.root / "p",
            dockerfile="FROM python:3.12-slim\nCOPY absent /app/absent\nCOPY data /etc/data\n",
        )
        template = read_template(task)
        ids = {item["id"] for item in template.findings}
        self.assertIn("invalid-task-files", ids)
        destination = self.root / "materialized"
        destination.mkdir()
        materialize(template, task, destination)
        self.assertFalse((destination / "app/absent").exists())


class BuildTemplateTest(unittest.TestCase):
    def setUp(self):
        self.root = Path(self.enterContext(tempfile.TemporaryDirectory()))

    def test_workdir_env_and_dockerignore(self):
        task = build_package(
            self.root / "p",
            dockerfile=(
                "FROM python:3.12-slim\n"
                "ARG BASE=/app\n"
                "ENV MODE=grade\n"
                "WORKDIR $BASE\n"
                "COPY . /app\n"
            ),
        )
        (task / "environment/.dockerignore").write_text("*.log\n", encoding="utf-8")
        (task / "environment/keep.txt").write_text("keep\n", encoding="utf-8")
        (task / "environment/skip.log").write_text("skip\n", encoding="utf-8")
        template = read_template(task)
        self.assertEqual(template.workdir, "/app")
        self.assertEqual(dict(template.env)["MODE"], "grade")
        destination = self.root / "out"
        destination.mkdir()
        materialize(template, task, destination)
        self.assertTrue((destination / "app/keep.txt").is_file())
        self.assertFalse((destination / "app/skip.log").exists())
        self.assertFalse((destination / "app/Dockerfile").exists())
        self.assertFalse((destination / "app/.dockerignore").exists())

    def test_file_destination_with_trailing_slash_is_a_directory(self):
        task = build_package(
            self.root / "p",
            dockerfile="FROM python:3.12-slim\nWORKDIR /app\nCOPY data/value.txt /app/nested/\n",
        )
        template = read_template(task)
        destination = self.root / "out"
        destination.mkdir()
        materialize(template, task, destination)
        self.assertTrue((destination / "app/nested/value.txt").is_file())

    def test_file_destination_dot_is_the_workdir(self):
        task = build_package(
            self.root / "p",
            dockerfile="FROM python:3.12-slim\nWORKDIR /app\nCOPY data/value.txt .\n",
        )
        template = read_template(task)
        destination = self.root / "out"
        destination.mkdir()
        materialize(template, task, destination)
        self.assertTrue((destination / "app/value.txt").is_file())

    def test_multistage_and_from_are_reported(self):
        task = build_package(
            self.root / "p",
            dockerfile=(
                "FROM python:3.12-slim AS build\n"
                "COPY data /build/data\n"
                "FROM python:3.12-slim\n"
                "COPY --from=build /build/data /app/data\n"
            ),
        )
        template = read_template(task)
        self.assertGreaterEqual(
            sum(item["id"] == "invalid-task-files" for item in template.findings), 2,
        )


class CleanRoomGateTest(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        if not unshare_available():
            self.skipTest("unshare user/mount namespaces are unavailable")
        self.root = Path(self.enterContext(tempfile.TemporaryDirectory()))

    async def test_exact_tests_run_from_root_with_declared_app_artifacts(self):
        task = build_package(
            self.root / "p",
            test_sh=(
                "#!/bin/sh\n"
                "set -eu\n"
                "mkdir -p /logs/verifier\n"
                "if env | grep -q 'API_KEY='; then\n"
                "  echo 0 > /logs/verifier/reward.txt; exit 0\n"
                "fi\n"
                "if [ ! -f /app/answer.json ]; then echo 0 > /logs/verifier/reward.txt; exit 0; fi\n"
                "value=$(cat /app/data/value.txt)\n"
                "python3 -c 'import json,sys; a=json.load(open(\"/app/answer.json\")); "
                "print(1.0 if a.get(\"value\")==float(open(\"/app/data/value.txt\").read()) else 0.0)' "
                "> /logs/verifier/reward.txt\n"
            ),
        )
        response = self.root / "outbox"
        build_fixtures(response)
        report = await gate(task, response, self.root / "work")
        self.assertEqual(report["verdict"], "pass", report)
        self.assertEqual(report["runtime"]["network"], "none")
        self.assertEqual(report["runtime"]["credentials"], "none")
        self.assertTrue((self.root / "work/cases/oracle/stdout.txt").is_file())

    async def test_verifier_without_reward_fails(self):
        task = build_package(
            self.root / "p",
            test_sh="#!/bin/sh\nset -eu\necho PASS\n",
        )
        response = self.root / "outbox"
        build_fixtures(response)
        report = await gate(task, response, self.root / "work")
        self.assertEqual(report["verdict"], "fail")
        self.assertIn("gate-reward-format", finding_rules(report))


if __name__ == "__main__":
    unittest.main()
