#!/usr/bin/env python3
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

"""Run and collect the direct 5.0 -> 7.0 rolling upgrade baseline."""

import argparse
import csv
import fcntl
import hashlib
import json
import os
import re
import shutil
import signal
import subprocess
from pathlib import Path
from urllib.parse import unquote, urlsplit
from uuid import uuid4
from xml.etree import ElementTree

ROOT = Path(__file__).resolve().parents[1]
MANIFEST = Path(__file__).with_name("upgrade-baseline.json")
RESULTS = {"verified_success", "explicit_rejection", "timeout", "apparent_success_with_divergence", "unverified"}


def write_json(path, data):
    path.write_text(json.dumps(data, indent=2) + "\n", encoding="utf-8")


def capture(argv, directory, timeout):
    directory.mkdir()
    write_json(directory / "command.json", argv)
    result = {"exit": None, "error": None}
    with (directory / "stdout.log").open("wb") as stdout, (directory / "stderr.log").open("wb") as stderr:
        try:
            with subprocess.Popen(argv, cwd=ROOT, stdout=stdout, stderr=stderr, start_new_session=True) as process:
                try:
                    result["exit"] = process.wait(timeout=timeout)
                except subprocess.TimeoutExpired as error:
                    try:
                        os.killpg(process.pid, signal.SIGKILL)
                    except ProcessLookupError:
                        pass
                    process.wait()
                    result["error"] = str(error)
        except OSError as error:
            result["error"] = str(error)
    write_json(directory / "status.json", result)
    return result


def pin(jar, destination, checksum=None):
    shutil.copyfile(jar, destination)
    digest = hashlib.sha256()
    with destination.open("rb") as source:
        for block in iter(lambda: source.read(1024 * 1024), b""):
            digest.update(block)
    actual = digest.hexdigest()
    if checksum is not None and actual != checksum:
        destination.unlink()
        raise ValueError(f"Checksum mismatch for {jar}: expected {checksum}, got {actual}")
    return actual


def junit_status(directory, test_class, method, suffix):
    tests = []
    try:
        for report in sorted(directory.rglob("TEST-*.xml")):
            suite = ElementTree.parse(report).getroot()
            suite_name = suite.get("name", "")
            if not suite_name.startswith(test_class + "-"):
                return "unexpected_test"
            # Cassandra's formatter appends the test tag to the suite and testcase names.
            # Ant's report properties are optional and need not include forked JVM settings.
            tag = suite_name[len(test_class) + 1:]
            if not tag.endswith(suffix):
                return "unexpected_test"
            tests.extend((test, method + "-" + tag) for test in suite.iter("testcase"))
    except (ElementTree.ParseError, OSError):
        return "invalid_report"
    exact = [test for test, name in tests if test.get("classname") == test_class and test.get("name") == name]
    if not exact:
        return "unexpected_test" if tests else "missing"
    if len(exact) != 1:
        return "duplicate"
    if len(tests) != 1:
        return "unexpected_test"
    test = exact[0]
    if any(test.find(tag) is not None for tag in ("failure", "error")):
        return "failed"
    # Cassandra's formatter can encode a JUnit assumption as a skipped testcase.
    if test.find("skipped") is not None:
        return "skipped"
    return "passed"


def observe(path, case, context, diagnostics=None):
    try:
        observation = json.loads(path.read_text(encoding="utf-8"))
    except (ValueError, OSError) as error:
        return "unverified", f"Observation unavailable: {error}"
    if not isinstance(observation, dict) or observation.get("context") != context:
        return "unverified", "Observation identity does not match this case and attempt"
    nodes = observation.get("nodes")
    if not isinstance(nodes, list) or len(nodes) != len(case["roles"]):
        return "unverified", "Runtime node count does not match the manifest"
    for index, (node, role) in enumerate(zip(nodes, case["roles"]), start=1):
        if (not isinstance(node, dict) or node.get("id") != index
                or node.get("release") != context[role + "_release"]
                or not matches_artifact(node.get("artifact"), context[role + "_artifact"])
                or node.get("coordinator") != (index == case["coordinator"])
                or not isinstance(node.get("messaging"), int)
                or not isinstance(node.get("storage_mode"), str)
                or node.get("num_tokens") != case["num_tokens"]
                or node.get("dc") != case["dc"]
                or node.get("metadata") != ("legacy_gossip" if role == "source" else case["metadata"])):
            return "unverified", f"Runtime identity or settings differ for node {index}"
        if role == "target" and case["compatibility"] != "default" and node["storage_mode"] != case["compatibility"]:
            return "unverified", f"Node {index} did not apply {case['compatibility']}"
    missing = [key for key in case["required_observations"] if observation.get(key) is None]
    if missing:
        return "unverified", "Missing observations: " + ", ".join(missing)
    if diagnostics is not None and observation.get("surviving_placement_preserved") is False:
        diagnostics["surviving_placement_changed"] = True
    outcome = observation.get("operation_result")
    if outcome not in RESULTS:
        return "unverified", "Unknown or incomplete operation result"
    if outcome == "unverified":
        return outcome, observation.get("reason", "Operation outcome could not be established")
    command = observation.get("command", {})
    if not isinstance(command, dict):
        return "unverified", "Malformed command observation"
    if outcome in ("verified_success", "apparent_success_with_divergence") and command.get("exit") != 0:
        return "unverified", "Success or divergence after success requires exit code zero"
    if outcome == "explicit_rejection" and command.get("exit") in (None, 0):
        return "unverified", "Explicit rejection requires a command failure"
    if outcome == "timeout" and not command.get("timeout_seconds"):
        return "unverified", "Domain timeout requires a recorded operation deadline"
    if outcome == "verified_success" and case["operation"] in ("bootstrap", "replace"):
        joining = observation.get("joining_node")
        role = "source" if case["phase"] == "source" else "target"
        if (not isinstance(joining, dict) or joining.get("release") != context[role + "_release"]
                or not matches_artifact(joining.get("artifact"), context[role + "_artifact"])
                or (case["compatibility"] != "default" and joining.get("storage_mode") != case["compatibility"])):
            return "unverified", "Joining node did not match its pinned artifact or storage setting"
    return outcome, None


def matches_artifact(url, expected):
    if not isinstance(url, str):
        return False
    parts = urlsplit(url)
    return parts.scheme == "file" and not parts.netloc and unquote(parts.path) == expected


def quoted_property(name, value):
    # Ant uses Commandline.translateCommandline, which does not interpret shell backslash escapes.
    value = str(value)
    for quote in ('"', "'"):
        if quote not in value:
            return f"-D{name}={quote}{value}{quote}"
    raise ValueError(f"Ant cannot quote the path containing both quote characters: {value}")


def case_context(case, attempt, fixture_identity):
    return dict(fixture_identity, case_id=case["id"], attempt=str(attempt),
                phase=case["phase"], coordinator=str(case["coordinator"]),
                subject=str(case.get("subject", 4)),
                compatibility=case["compatibility"], seed=str(case["seed"]),
                operation=case["operation"])


def run_case(case, attempt, results, fixtures, fixture_identity, timeout):
    directory = results / case["id"] / str(attempt)
    suffix = "_u1_" + uuid4().hex
    context = case_context(case, attempt, fixture_identity)
    properties = {
        "cassandra.test.dtest_jar_path": fixtures,
        "cassandra.dtest.num_tokens": case["num_tokens"],
        "cassandra.test.u1.observation": directory / "observation.json",
        **{"cassandra.test.u1." + key: value for key, value in context.items()},
    }
    argv = ["ant", "test-jvm-dtest-some", "-Dno-build-test=true",
            "-Dtest.name=" + case["class"], "-Dtest.methods=" + case["method"],
            "-Dbuild.test.output.dir=" + str(directory / "junit"), "-Dtesttag.extra=" + suffix,
            "-Dtest.jvm.args=" + " ".join(quoted_property(key, value) for key, value in properties.items())]
    capture(argv, directory, timeout)
    for node_logs in (ROOT / "build/test/logs").glob("*" + suffix):
        shutil.copytree(node_logs, directory / "node-logs" / node_logs.name)
    return collect_jvm_case(case, attempt, results, fixture_identity)


def collect_jvm_case(case, attempt, results, fixture_identity):
    directory = results / case["id"] / str(attempt)
    status = json.loads((directory / "status.json").read_text(encoding="utf-8"))
    argv = json.loads((directory / "command.json").read_text(encoding="utf-8"))
    suffixes = [arg.split("=", 1)[1] for arg in argv if arg.startswith("-Dtesttag.extra=")]
    if len(suffixes) != 1 or not re.fullmatch(r"_u1_[a-f0-9]{32}", suffixes[0]):
        return {"attempt": attempt, "tool": status, "test_status": "unexpected_test",
                "operation_result": "unverified", "reason": "Missing or invalid Ant attempt tag",
                "evidence": str(directory.relative_to(results))}
    suffix = suffixes[0]
    test = junit_status(directory / "junit", case["class"], case["method"], suffix)
    diagnostics = {}
    outcome, reason = observe(directory / "observation.json", case, case_context(case, attempt, fixture_identity),
                              diagnostics)
    if test not in ("passed", "failed"):
        outcome, reason = "unverified", f"JUnit case status is {test}"
        diagnostics.clear()
    return {"attempt": attempt, "tool": status, "test_status": test, "operation_result": outcome, "reason": reason,
            "evidence": str(directory.relative_to(results)), **diagnostics}


def collect_process_case(case, attempt, results, evidence, fixture_identity):
    source = evidence / case["id"]
    directory = results / case["id"] / str(attempt)
    test_status = "missing"
    operation_result = "unverified"
    status = {"exit": None, "error": None}
    reason = None
    try:
        shutil.copytree(source, directory)
        status["exit"] = int((directory / "pytest.exit").read_text(encoding="utf-8"))
        _, test_class, method = case["pytest"].split("::")
        report = ElementTree.parse(directory / "pytest.xml")
        tests = list(report.getroot().iter("testcase"))
        if (len(tests) != 1 or tests[0].get("classname") != "upgrade_baseline_process_test." + test_class
                or tests[0].get("name") != method):
            test_status = "unexpected_test"
            raise ValueError("Process report does not contain the selected pytest case")
        test = tests[0]
        test_status = "passed"
        for tag, failure in (("failure", "failed"), ("error", "failed"), ("skipped", "skipped")):
            if test.find(tag) is not None:
                test_status = failure
                break
        if status["exit"] != 0 or test_status != "passed":
            raise ValueError("Process selector did not pass")
        observation = json.loads((directory / "observation.json").read_text(encoding="utf-8"))
        outcome = observation["operation_result"]
        if observation["case_id"] != case["id"] or outcome not in ("verified_success", "timeout"):
            raise ValueError("Process observation does not match the case")
        if outcome == "timeout" and (case["operation"] != "process-replace"
                                     or not observation.get("startup", {}).get("timeout_seconds")
                                     or observation.get("survived_local_quorum") is not True):
            raise ValueError("Process timeout lacks a startup deadline or surviving data check")
        for role in ("source", "target"):
            distribution = observation["distributions"][role]
            if (distribution["revision"] != fixture_identity[role + "_revision"]
                    or distribution["release"] != fixture_identity[role + "_release"]
                    or not re.fullmatch(r"[a-f0-9]{64}", distribution["binary_sha256"])):
                raise ValueError(f"Process {role} distribution identity differs from the fixture pair")
        commands = json.loads((directory / "commands.json").read_text(encoding="utf-8"))
        if not commands or not any((directory / "node-logs").rglob("*.log")):
            raise ValueError("Missing process command or node log evidence")
        operation_result = outcome
    except (ValueError, KeyError, TypeError, OSError, ElementTree.ParseError) as error:
        reason = str(error)
    return {"attempt": attempt, "tool": status, "test_status": test_status,
            "operation_result": operation_result, "reason": reason,
            "evidence": str(directory.relative_to(results)) if directory.exists() else None}


def summarize(case, attempts, reason, fixture_identity):
    outcomes = {attempt["operation_result"] for attempt in attempts} - {"unverified"}
    inconsistent = len(outcomes) > 1
    outcome = next(iter(outcomes)) if len(outcomes) == 1 else "unverified"
    if inconsistent:
        reason = "Attempts disagree"
    elif attempts:
        reason = "; ".join(sorted({attempt["reason"] for attempt in attempts if attempt["reason"]})) or None
    passed = bool(attempts) and all(attempt["tool"] == {"exit": 0, "error": None}
                                    and attempt["test_status"] == "passed"
                                    and attempt["operation_result"] != "unverified" for attempt in attempts)
    expected = case.get("expected_result")
    if any(attempt.get("surviving_placement_changed") for attempt in attempts):
        outcome = "unverified"
        disposition = "unsafe_failure"
    elif inconsistent:
        disposition = "inconsistent"
    elif expected and outcome != "unverified" and outcome != expected:
        disposition = "regressed"
    elif outcome == "apparent_success_with_divergence":
        disposition = "baseline_failure"
    elif outcome == "unverified" or not passed:
        disposition = "unverified"
        reason = reason or "An Ant invocation or JUnit case failed; see attempt evidence"
    else:
        disposition = "baseline_observed" if expected else "review"
    return {**case, "fixture": fixture_identity, "operation_result": outcome, "disposition": disposition,
            "reason": reason, "attempts": attempts, "manifest": MANIFEST.name,
            "fixture_evidence": "fixture-identity.json"}


def write_matrix(results, rows):
    matrix = results / "matrix.json"
    write_json(matrix, rows)
    records = json.loads(matrix.read_text(encoding="utf-8"))
    fields = list(dict.fromkeys(key for record in records for key in record))
    with (results / "matrix.csv").open("w", encoding="utf-8", newline="") as output:
        writer = csv.DictWriter(output, fieldnames=fields)
        writer.writeheader()
        for record in records:
            writer.writerow({key: json.dumps(value, sort_keys=True) if isinstance(value, (dict, list)) else value
                             for key, value in record.items()})


def archive_harness(results, cases):
    paths = {Path(".build/run-upgrade-baseline.py"), Path(".build/upgrade_baseline_process_test.py")}
    package = Path("test/distributed/org/apache/cassandra/distributed/upgrade")
    paths.add(package / "UpgradeBaselineObservation.java")
    paths.update(Path("test/distributed", case["class"].replace(".", "/") + ".java")
                 for case in cases if "class" in case)
    for path in sorted(paths):
        archived = results / "harness" / path
        archived.parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(ROOT / path, archived)


def refresh_matrix(results):
    with (results / ".upgrade-baseline.lock").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        fixture = json.loads((results / "fixture-identity.json").read_text(encoding="utf-8"))
        cases = json.loads((results / MANIFEST.name).read_text(encoding="utf-8"))["cases"]
        old = {row["id"]: row for row in json.loads((results / "matrix.json").read_text(encoding="utf-8"))}
        rows = []
        for case in cases:
            previous = old.get(case["id"])
            if previous is None:
                continue
            attempts = previous["attempts"]
            if "class" in case:
                attempts = [collect_jvm_case(case, attempt["attempt"], results, fixture) for attempt in attempts]
            rows.append(summarize(case, attempts, previous.get("reason"), fixture))
        write_matrix(results, rows)
        return qualification_status(rows)


def compare_baseline(rows, baseline_rows):
    baseline = {row["id"]: row for row in baseline_rows}
    case_fields = ("operation", "phase", "coordinator", "roles", "metadata", "compatibility", "num_tokens",
                   "dc", "rf", "seed", "subject", "required_observations", "class", "method", "pytest")
    for row in rows:
        previous = baseline.get(row["id"])
        if previous is None or previous["disposition"] in ("unverified", "inconsistent", "regressed"):
            continue
        for field in ("source_release", "source_revision", "source_sha256", "target_release"):
            if row["fixture"].get(field) != previous["fixture"].get(field):
                raise ValueError(f"Reviewed baseline has a different {field} for {row['id']}")
        if any(row.get(field) != previous.get(field) for field in case_fields):
            raise ValueError(f"Reviewed baseline uses different case inputs for {row['id']}")
        expected = comparison_result(previous)
        actual = comparison_result(row)
        row["baseline_result"] = expected
        if row["disposition"] in ("unverified", "inconsistent"):
            row["baseline_comparison"] = "unverified"
        else:
            row["baseline_comparison"] = "matched" if actual == expected else "changed"


def comparison_result(row):
    if row["disposition"] == "unsafe_failure":
        return "unsafe_failure"
    return row["operation_result"]


def combine_runs(results, archives, process_results, baseline_path=None):
    runs = []
    cases = {}
    fixture = None
    for archive in archives:
        recorded_manifest = json.loads((archive / MANIFEST.name).read_text(encoding="utf-8"))
        recorded_fixture = json.loads((archive / "fixture-identity.json").read_text(encoding="utf-8"))
        if not all(recorded_fixture.get(role + "_sha256") for role in ("source", "target")):
            raise ValueError(f"Archive has no complete pinned fixture pair: {archive}")
        if fixture is None:
            fixture = recorded_fixture
        elif any(recorded_fixture.get(key) != value for key, value in fixture.items() if not key.endswith("_artifact")):
            raise ValueError(f"Archive has a different fixture pair: {archive}")
        for case in recorded_manifest["cases"]:
            previous = cases.setdefault(case["id"], case)
            if case != previous:
                raise ValueError(f"Archive redefines case {case['id']}: {archive}")
        runs.append((archive, {row["id"]: row for row in json.loads((archive / "matrix.json").read_text(encoding="utf-8"))}))

    results.mkdir(parents=True)
    write_json(results / MANIFEST.name, {**recorded_manifest, "cases": list(cases.values())})
    write_json(results / "fixture-identity.json", fixture)
    rows = []
    for case in cases.values():
        attempts = []
        for archive, run in runs:
            for attempt in run.get(case["id"], {}).get("attempts", []):
                evidence = attempt.get("evidence")
                attempts.append({**attempt, "archive": os.path.relpath(archive, results),
                                 "evidence": os.path.relpath(archive / evidence, results) if evidence else None})
        if "pytest" in case:
            attempts.extend(collect_process_case(case, number, results, source, fixture)
                            for number, source in enumerate(process_results, start=len(attempts) + 1))
        reason = case.get("unverified_reason", "No attempt in the selected archives for this fixture pair")
        rows.append(summarize(case, attempts, reason, fixture))
    if baseline_path is not None:
        compare_baseline(rows, json.loads(baseline_path.read_text(encoding="utf-8")))
        shutil.copyfile(baseline_path, results / "reviewed-baseline.json")
    write_matrix(results, rows)
    return qualification_status(rows)


def qualification_status(rows):
    return int(any(row["required"] and (row["disposition"] not in ("baseline_observed", "review")
                                       or row.get("baseline_comparison") in ("changed", "unverified"))
                   for row in rows))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--collect", type=Path, help="refresh JSON and CSV from a completed run's archived evidence")
    parser.add_argument("--combine", type=Path, action="append", help="combine completed run archives with the same fixture pair")
    parser.add_argument("--baseline", type=Path, help="compare a combined report with a reviewed matrix.json")
    parser.add_argument("--source", type=Path, help="pinned dtest-5.0.<patch>.jar")
    parser.add_argument("--source-sha256", help="required for execution")
    parser.add_argument("--source-revision", help="full Git commit ID of the source release")
    parser.add_argument("--target", type=Path, help="reuse a pinned dtest-7.0.jar after compiling the current harness")
    parser.add_argument("--target-sha256", help="required with --target, optional for a fresh target build")
    parser.add_argument("--inventory", action="store_true", help="record the unverified matrix when fixtures are unavailable")
    parser.add_argument("--process-results", action="append", type=Path, default=[],
                        help="archive one directory of independent process evidence (repeat for clean reruns)")
    parser.add_argument("--target-release", default="7.0-SNAPSHOT")
    parser.add_argument("--out", type=Path, help="new results directory")
    parser.add_argument("--case", action="append", help="select case IDs (repeatable)")
    parser.add_argument("--attempts", type=int, default=2)
    parser.add_argument("--timeout", type=int, default=1200, help="Ant process timeout in seconds")
    args = parser.parse_args()
    args.process_results = [path.resolve() for path in args.process_results]
    if len(set(args.process_results)) != len(args.process_results):
        parser.error("Process attempts must use distinct evidence directories")
    if args.collect:
        return refresh_matrix(args.collect.resolve())
    if args.combine:
        archives = [path.resolve() for path in args.combine]
        if args.out is None or len(set(archives)) != len(archives):
            parser.error("--combine requires --out and distinct run archives")
        try:
            return combine_runs(args.out.resolve(), archives, args.process_results, args.baseline)
        except ValueError as error:
            parser.error(str(error))
    if args.baseline:
        parser.error("--baseline requires --combine")
    if not args.source or not args.source_revision or not args.out:
        parser.error("A new run requires --source, --source-revision and --out")
    source_release = re.fullmatch(r"dtest-(5\.0\.\d+)\.jar", args.source.name)
    if (not source_release or not re.fullmatch(r"[a-f0-9]{40}", args.source_revision)
            or (not args.inventory and not re.fullmatch(r"[a-f0-9]{64}", args.source_sha256 or ""))
            or (args.target is not None and args.target_sha256 is None)
            or (args.target_sha256 is not None and not re.fullmatch(r"[a-f0-9]{64}", args.target_sha256))
            or min(args.attempts, args.timeout) < 1):
        parser.error("Supply a 5.0 patch jar name, full source commit, SHA-256 hashes and positive durations/counts")

    all_cases = json.loads(MANIFEST.read_text(encoding="utf-8"))["cases"]
    case_ids = {case["id"] for case in all_cases}
    if len(case_ids) != len(all_cases) or set(args.case or ()) - case_ids:
        parser.error("Duplicate manifest case ID or unknown selected case ID")
    cases = [case for case in all_cases if args.case is None or case["id"] in args.case]
    results = args.out.resolve()
    results.mkdir(parents=True)
    shutil.copyfile(MANIFEST, results / MANIFEST.name)
    archive_harness(results, cases)
    fixtures = results / "fixtures"
    fixtures.mkdir()
    build = ROOT / "build"
    build.mkdir(exist_ok=True)
    with (build / ".upgrade-baseline.lock").open("a") as checkout_lock, \
         (results / ".upgrade-baseline.lock").open("a") as results_lock:
        fcntl.flock(checkout_lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        fcntl.flock(results_lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        for label, argv in (("java", ["java", "-version"]), ("ant", ["ant", "-version"]),
                            ("git", ["git", "rev-parse", "HEAD"]), ("git-status", ["git", "status", "--porcelain"]),
                            ("git-diff", ["git", "diff", "--binary", "HEAD"]),
                            ("submodules", ["git", "submodule", "status", "--recursive"])):
            capture(argv, results / label, 60)
        fixture_identity = {"source_release": source_release[1], "source_revision": args.source_revision,
                            "source_sha256": args.source_sha256, "target_release": args.target_release,
                            "target_revision": (results / "git/stdout.log").read_text().strip(),
                            "target_sha256": "", "source_artifact": str(fixtures / args.source.name),
                            "target_artifact": str(fixtures / "dtest-7.0.jar")}
        reason = "Inventory only. No fixture was executed" if args.inventory else None
        try:
            tag = subprocess.check_output(["git", "rev-parse", "cassandra-" + source_release[1] + "^{commit}"],
                                          cwd=ROOT, text=True).strip()
            if args.source_revision != tag:
                raise ValueError("Source revision does not match the local release tag")
            if not args.inventory:
                pin(args.source, fixtures / args.source.name, args.source_sha256)
                target_task = "dtest-jar" if args.target is None else "build-test"
                status = capture(["ant", target_task], results / "build", args.timeout)
                if status != {"exit": 0, "error": None}:
                    raise ValueError(f"Ant {target_task} failed; see build/command.json, status.json and logs")
                fixture_identity["target_sha256"] = pin(args.target or build / "dtest-7.0.jar", fixtures / "dtest-7.0.jar",
                                                         args.target_sha256)
        except (OSError, ValueError, subprocess.CalledProcessError) as error:
            reason = str(error)
        write_json(results / "fixture-identity.json", fixture_identity)
        hashes = [(args.source_sha256, args.source.name), (fixture_identity["target_sha256"], "dtest-7.0.jar")]
        (results / "fixtures.sha256").write_text("".join(f"{digest}  fixtures/{name}\n" for digest, name in hashes
                                                         if (fixtures / name).exists()), encoding="utf-8")
        rows = []
        for case in cases:
            print(case["id"], flush=True)
            attempts = []
            if "pytest" in case:
                attempts = [collect_process_case(case, attempt, results, evidence, fixture_identity)
                            for attempt, evidence in enumerate(args.process_results, start=1)]
            elif not reason and "class" in case:
                case_directory = results / case["id"]
                case_directory.mkdir()
                for attempt in range(1, args.attempts + 1):
                    attempts.append(run_case(case, attempt, results, fixtures, fixture_identity, args.timeout))
            rows.append(summarize(case, attempts, case.get("unverified_reason", reason), fixture_identity))
            write_matrix(results, rows)
    print(f"Matrix written to {results}")
    return qualification_status(rows)


if __name__ == "__main__":
    raise SystemExit(main())
