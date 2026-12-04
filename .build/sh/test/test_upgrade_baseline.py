#
# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

import csv
import importlib.util
import json
from pathlib import Path
import tempfile
import unittest

SCRIPT = Path(__file__).resolve().parents[2] / "run-upgrade-baseline.py"
spec = importlib.util.spec_from_file_location("upgrade_baseline", SCRIPT)
baseline = importlib.util.module_from_spec(spec)
spec.loader.exec_module(baseline)


class UpgradeBaselineTest(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.path = Path(directory.name)
        self.case = {
            "id": "u1-repair", "class": "example.RepairTest", "method": "runRepair",
            "coordinator": 1, "roles": ["target"], "compatibility": "CASSANDRA_5",
            "metadata": "gossip", "num_tokens": 1, "dc": "dc0", "expected_result": "explicit_rejection",
            "operation": "full-repair", "required_observations": ["command", "coverage"],
        }
        jar = self.path / "source fixture" / "dtest-7.0.jar"
        self.context = {"case_id": self.case["id"], "attempt": "1", "target_release": "7.0-SNAPSHOT",
                        "target_artifact": str(jar)}
        self.observation = {
            "context": self.context.copy(),
            "operation_result": "explicit_rejection",
            "nodes": [{"id": 1, "release": "7.0-SNAPSHOT", "artifact": jar.as_uri(), "coordinator": True,
                       "storage_mode": "CASSANDRA_5", "metadata": "gossip", "num_tokens": 1, "dc": "dc0",
                       "messaging": 14}],
            "command": {"exit": 1},
            "coverage": {"required_range": "(0,1]"},
        }

    def observe(self):
        path = self.path / "observation.json"
        baseline.write_json(path, self.observation)
        return baseline.observe(path, self.case, self.context)[0]

    def write_junit(self, test_cases):
        (self.path / "TEST-repair.xml").write_text(
            '<testsuite name="example.RepairTest-_jdk17_run">'
            + test_cases + '</testsuite>', encoding="utf-8")

    def junit(self):
        return baseline.junit_status(self.path, self.case["class"], self.case["method"], "_run")

    def test_exact_junit_method_and_attempt(self):
        test = '<testcase classname="example.RepairTest" name="runRepair-_jdk17_run"/>'
        self.assertEqual("missing", self.junit())
        self.write_junit(test)
        self.assertEqual("passed", self.junit())
        self.assertEqual("unexpected_test",
                         baseline.junit_status(self.path, self.case["class"], self.case["method"], "_other"))
        self.write_junit(test * 2)
        self.assertEqual("duplicate", self.junit())
        self.write_junit(test.replace("runRepair-", "runRepairUnexpected-"))
        self.assertEqual("unexpected_test", self.junit())

    def test_nonpassing_junit(self):
        for markup, status in [("<failure/>", "failed"), ("<error/>", "failed"), ("<skipped/>", "skipped")]:
            self.write_junit(f'<testcase classname="example.RepairTest" name="runRepair-_jdk17_run">{markup}</testcase>')
            self.assertEqual(status, self.junit())
        (self.path / "TEST-repair.xml").write_text("<invalid", encoding="utf-8")
        self.assertEqual("invalid_report", self.junit())

    def test_rejection_is_independent_of_junit_pass(self):
        outcome = self.observe()
        self.assertEqual("explicit_rejection", outcome)
        result = baseline.summarize(self.case, [self.attempt(outcome)], None, self.context)
        self.assertEqual("baseline_observed", result["disposition"])

    def test_wrong_identity_and_missing_evidence(self):
        self.observation["context"]["attempt"] = "2"
        self.assertEqual("unverified", self.observe())
        self.observation["context"]["attempt"] = "1"
        self.observation["nodes"][0]["artifact"] = "file:/different/dtest-7.0.jar"
        self.assertEqual("unverified", self.observe())
        self.observation["nodes"][0]["artifact"] = Path(self.context["target_artifact"]).as_uri()
        self.observation["nodes"][0]["metadata"] = "cms"
        self.assertEqual("unverified", self.observe())
        self.observation["nodes"][0]["metadata"] = "gossip"
        del self.observation["coverage"]
        self.assertEqual("unverified", self.observe())

    def test_timeout_requires_domain_evidence(self):
        self.observation["operation_result"] = "timeout"
        self.assertEqual("unverified", self.observe())
        self.observation["command"] = {"timeout_seconds": 90}
        self.assertEqual("timeout", self.observe())

    def test_changed_placement_disproves_a_safe_rejection(self):
        self.observation.update(operation_result="unverified", surviving_placement_preserved=False)
        path = self.path / "observation.json"
        baseline.write_json(path, self.observation)
        diagnostics = {}
        outcome, reason = baseline.observe(path, self.case, self.context, diagnostics)
        changed = dict(self.attempt(outcome), reason=reason, **diagnostics)
        row = baseline.summarize(self.case, [self.attempt("explicit_rejection"), changed], None, self.context)
        self.assertEqual("unsafe_failure", row["disposition"])
        self.assertEqual("unverified", row["operation_result"])

    def test_disagreement_and_divergence_remain_visible(self):
        attempts = [self.attempt("explicit_rejection"), self.attempt("timeout")]
        row = baseline.summarize(self.case, attempts, None, self.context)
        self.assertEqual("inconsistent", row["disposition"])
        self.assertEqual(attempts, row["attempts"])
        incomplete = baseline.summarize(self.case, [self.attempt("explicit_rejection"), self.attempt("unverified")],
                                        None, self.context)
        self.assertEqual("unverified", incomplete["disposition"])
        self.assertEqual("explicit_rejection", incomplete["operation_result"])

        case = {**self.case, "expected_result": None}
        self.observation["operation_result"] = "apparent_success_with_divergence"
        self.observation["command"] = {"exit": 0}
        row = baseline.summarize(case, [self.attempt(self.observe())], None, self.context)
        self.assertEqual("baseline_failure", row["disposition"])
        baseline.write_matrix(self.path, [row])
        with (self.path / "matrix.csv").open(encoding="utf-8", newline="") as report:
            output, = csv.DictReader(report)
        self.assertEqual(row["attempts"], json.loads(output["attempts"]))
        self.assertEqual(row["operation_result"], output["operation_result"])

    def test_copy_checks_actual_fixture_hash(self):
        source = self.path / "source.jar"
        pinned = self.path / "pinned.jar"
        source.write_bytes(b"fixture identity test")
        checksum = baseline.pin(source, pinned)
        self.assertEqual(source.read_bytes(), pinned.read_bytes())
        source.write_bytes(b"changed fixture")
        with self.assertRaisesRegex(ValueError, "Checksum mismatch"):
            baseline.pin(source, pinned, checksum)
        self.assertFalse(pinned.exists())

    def test_compare_reviewed_baseline_matches_or_flags_regression(self):
        case = dict(self.case, required=True, expected_result=None)
        fixture = {"source_release": "5.0.9", "source_revision": "source", "source_sha256": "a" * 64,
                   "target_release": "7.0-SNAPSHOT", "target_revision": "old-target"}
        baseline_row = baseline.summarize(case, [self.attempt("explicit_rejection")], None, fixture)
        later = dict(fixture, target_revision="new-target")
        current = baseline.summarize(case, [self.attempt("explicit_rejection")], None, later)
        baseline.compare_baseline([current], [baseline_row])
        self.assertEqual("matched", current["baseline_comparison"])
        current["operation_result"] = "verified_success"
        baseline.compare_baseline([current], [baseline_row])
        self.assertEqual("changed", current["baseline_comparison"])
        self.assertEqual(1, baseline.qualification_status([current]))
        with self.assertRaisesRegex(ValueError, "different case inputs"):
            baseline.compare_baseline([dict(current, num_tokens=16)], [baseline_row])

    def test_refresh_uses_archived_attempt_identity(self):
        case = dict(self.case, phase="mixed", seed=1701, required=True)
        attempt = self.path / case["id"] / "1"
        junit = attempt / "junit"
        junit.mkdir(parents=True)
        suffix = "_u1_" + "a" * 32
        report = junit / "TEST-repair.xml"
        report.write_text(
            f'<testsuite name="example.RepairTest-_jdk17{suffix}">'
            f'<testcase classname="example.RepairTest" name="runRepair-_jdk17{suffix}"/></testsuite>',
            encoding="utf-8")
        baseline.write_json(attempt / "command.json", ["ant", f"-Dtesttag.extra={suffix}"])
        baseline.write_json(attempt / "status.json", {"exit": 0, "error": None})
        self.observation["context"] = baseline.case_context(case, 1, self.context)
        baseline.write_json(attempt / "observation.json", self.observation)
        baseline.write_json(self.path / baseline.MANIFEST.name, {"cases": [case]})
        baseline.write_json(self.path / "fixture-identity.json", self.context)
        baseline.write_json(self.path / "matrix.json", [{"id": case["id"], "attempts": [{"attempt": 1}]}])
        self.assertEqual(0, baseline.refresh_matrix(self.path))
        row, = json.loads((self.path / "matrix.json").read_text(encoding="utf-8"))
        self.assertEqual("explicit_rejection", row["operation_result"])

    def test_combine_preserves_unselected_cases_and_original_evidence(self):
        case = dict(self.case, required=True)
        other = dict(case, id="u1-other")
        fixture = {"source_sha256": "a" * 64, "target_sha256": "b" * 64}
        archives = [self.path / name for name in ("one", "two")]
        for root, outcome in zip(archives, ("explicit_rejection", "timeout")):
            root.mkdir()
            baseline.write_json(root / baseline.MANIFEST.name,
                                {"cases": [case] if root == archives[0] else [case, other]})
            baseline.write_json(root / "fixture-identity.json", fixture)
            baseline.write_json(root / "matrix.json", [
                {"id": case["id"], "attempts": [dict(self.attempt(outcome), attempt=1, evidence="u1-repair/1")]}
            ])
        output = self.path / "combined"
        self.assertEqual(1, baseline.combine_runs(output, archives, []))
        actual, unselected = json.loads((output / "matrix.json").read_text(encoding="utf-8"))
        self.assertEqual("inconsistent", actual["disposition"])
        self.assertEqual(["../one/u1-repair/1", "../two/u1-repair/1"], [a["evidence"] for a in actual["attempts"]])
        self.assertEqual("unverified", unselected["operation_result"])
        baseline.write_json(archives[1] / "fixture-identity.json", dict(fixture, source_sha256="c" * 64))
        with self.assertRaisesRegex(ValueError, "different fixture pair"):
            baseline.combine_runs(self.path / "mismatch", archives, [])

    def test_process_report_must_match_release_and_selector(self):
        case = {"id": "u1-process-cms", "operation": "process-cms",
                "pytest": "upgrade_baseline_process_test.py::TestProcess::test_initialize"}
        evidence = self.path / "incoming" / case["id"]
        evidence.mkdir(parents=True)
        (evidence / "node-logs").mkdir()
        (evidence / "node-logs/system.log").touch()
        baseline.write_json(evidence / "commands.json", [{"argv": ["nodetool", "cms", "initialize"], "exit": 0}])
        (evidence / "pytest.exit").write_text("0", encoding="utf-8")
        (evidence / "pytest.xml").write_text(
            '<testsuite><testcase classname="upgrade_baseline_process_test.TestProcess" name="test_initialize"/></testsuite>',
            encoding="utf-8")
        identity = {"source_revision": "source", "target_revision": "target",
                    "source_release": "5.0.9", "target_release": "7.0-SNAPSHOT"}
        distributions = {role: {"revision": identity[role + "_revision"], "release": identity[role + "_release"],
                                "binary_sha256": "a" * 64} for role in ("source", "target")}
        baseline.write_json(evidence / "observation.json", {"case_id": case["id"], "operation_result": "verified_success",
                                                           "distributions": distributions})
        results = self.path / "results"
        passed = baseline.collect_process_case(case, 1, results, evidence.parent, identity)
        self.assertEqual("verified_success", passed["operation_result"])
        bad_identity = dict(identity, target_release="8.0-SNAPSHOT")
        failed = baseline.collect_process_case(case, 2, results, evidence.parent, bad_identity)
        self.assertEqual("passed", failed["test_status"])
        self.assertEqual("unverified", failed["operation_result"])

        replacement = dict(case, operation="process-replace")
        observation = {"case_id": case["id"], "operation_result": "timeout", "distributions": distributions,
                       "startup": {"timeout_seconds": 60}}
        baseline.write_json(evidence / "observation.json", observation)
        incomplete = baseline.collect_process_case(replacement, 3, results, evidence.parent, identity)
        self.assertEqual("unverified", incomplete["operation_result"])
        baseline.write_json(evidence / "observation.json", dict(observation, survived_local_quorum=True))
        timeout = baseline.collect_process_case(replacement, 4, results, evidence.parent, identity)
        self.assertEqual("timeout", timeout["operation_result"])

    @staticmethod
    def attempt(outcome):
        return {"tool": {"exit": 0, "error": None}, "test_status": "passed", "operation_result": outcome,
                "reason": None}


if __name__ == "__main__":
    unittest.main()
