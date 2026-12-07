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

"""Standalone pytest selectors for the upgrade baseline process probes.

Run this file from a pinned cassandra-dtest checkout with its CCM environment.
Set U2_1_BYTEMAN_AGENT to the existing Byteman agent jar for U2.1 fault injection.
"""

import hashlib
import json
import os
import re
import shutil
from datetime import datetime, timezone
from pathlib import Path
from subprocess import TimeoutExpired
from time import monotonic, sleep

from cassandra import ConsistencyLevel
from cassandra.query import SimpleStatement
from ccmlib.node import Node, TimeoutError as CCMTimeoutError
from dtest import Tester
from flaky import flaky
import pytest

TARGET_RELEASE = "7.0-SNAPSHOT"
REPLACEMENT_START_TIMEOUT = 60


@flaky(max_runs=1)
class TestUpgradeBaselineProcess(Tester):
    def setup_fixture(self, case, source_options=None):
        self.source = str(Path(os.environ["U1_SOURCE_DIST"]).resolve(strict=True))
        self.source_release = os.environ.get("U1_SOURCE_RELEASE", "5.0.9")
        self.target = str(Path(os.environ["U1_TARGET_DIST"]).resolve(strict=True))
        self.output = Path(os.environ["U1_PROCESS_RESULTS"]).resolve() / case
        self.output.mkdir(parents=True, exist_ok=True)
        self.distributions = self.distribution_identity()
        (self.output / "distributions.json").write_text(json.dumps(self.distributions, indent=2) + "\n", encoding="utf-8")
        self.commands = []
        self.cluster.set_install_dir(install_dir=self.source)
        self.cluster.set_configuration_options({"hinted_handoff_enabled": False, **(source_options or {})})
        self.cluster.populate([4]).start(wait_for_binary_proto=True)
        nodes = self.cluster.nodelist()
        for node in nodes:
            self.release(node, self.source_release)
        return nodes

    def distribution_identity(self):
        distributions = {}
        for role, install, release in (("source", self.source, self.source_release), ("target", self.target, TARGET_RELEASE)):
            jar_name = f"apache-cassandra-{release}.jar"
            jars = [Path(install) / directory / jar_name for directory in ("lib", "build")]
            jar = next(jar for jar in jars if jar.is_file())
            digest = hashlib.sha256()
            with jar.open("rb") as contents:
                for block in iter(lambda: contents.read(1024 * 1024), b""):
                    digest.update(block)
            distributions[role] = {"install_dir": install, "release": release, "binary_sha256": digest.hexdigest(),
                                   "revision": os.environ[f"U1_{role.upper()}_REVISION"]}
        return distributions

    def finish(self, result="verified_success", **evidence):
        (self.output / "observation.json").write_text(
            json.dumps({"case_id": self.output.name, "operation_result": result,
                        "distributions": self.distributions, **evidence}, indent=2) + "\n", encoding="utf-8")

    def evidence(self):
        for node in self.cluster.nodelist():
            node_logs = Path(node.get_path()) / "logs"
            if node_logs.is_dir():
                shutil.copytree(node_logs, self.output / "node-logs" / node.name, dirs_exist_ok=True)

    def command(self, node, args):
        process = node.nodetool_process(args)
        timed_out = False
        try:
            stdout, stderr = process.communicate(timeout=120)
        except TimeoutExpired:
            timed_out = True
            process.kill()
            stdout, stderr = process.communicate()
        self.commands.append({"node": node.name, "install_dir": node.get_install_dir(),
                              "argv": process.args, "exit": process.returncode,
                              "stdout": stdout, "stderr": stderr, "timed_out": timed_out})
        (self.output / "commands.json").write_text(json.dumps(self.commands, indent=2) + "\n",
                                                  encoding="utf-8")
        assert not timed_out, f"{args} exceeded its deadline on {node.name}"
        return process.returncode, stdout

    def release(self, node, expected):
        status, output = self.command(node, "version")
        assert status == 0 and expected in output.split(), output

    def upgrade(self, node):
        node.stop(wait_other_notice=True)
        node.set_install_dir(install_dir=self.target)
        node.start(wait_for_binary_proto=True, wait_other_notice=True)
        self.release(node, TARGET_RELEASE)

    def test_replacement_after_abrupt_loss(self):
        try:
            first, second, source, lost = self.setup_fixture("u1-process-replace")
            session = self.patient_cql_connection(first)
            self.cluster.seeds.remove(lost)
            session.execute("CREATE KEYSPACE baseline WITH replication = "
                            "{'class': 'NetworkTopologyStrategy', 'dc1': 3}")
            session.execute("CREATE TABLE baseline.data (k int PRIMARY KEY, v int)")
            assert self.command(first, "status")[0] == 0
            insert = SimpleStatement("INSERT INTO baseline.data (k, v) VALUES (%s, %s)",
                                     consistency_level=ConsistencyLevel.ALL)
            for key in range(12):
                session.execute(insert, (key, key))
            self.cluster.flush()
            self.upgrade(first)
            self.upgrade(second)
            address = lost.address()
            lost.stop(gently=False, wait_other_notice=True)
            assert not lost.is_running()
            self.evidence()
            lost_path = Path(lost.get_path())
            self.cluster.remove(lost)
            assert not lost_path.exists(), f"Original disk directory still exists: {lost_path}"

            replacement = Node("replacement", cluster=self.cluster, auto_bootstrap=True, thrift_interface=None,
                               storage_interface=(address, 7000), jmx_port="7500", remote_debug_port="0",
                               initial_token=None, binary_interface=(address, 9042))
            self.cluster.add(replacement, False, data_center="dc1")
            replacement.set_install_dir(install_dir=self.target)
            replacement.set_configuration_options({"storage_compatibility_mode": "CASSANDRA_5"})
            try:
                replacement.start(jvm_args=[f"-Dcassandra.replace_address_first_boot={address}"],
                                  wait_for_binary_proto=REPLACEMENT_START_TIMEOUT, wait_other_notice=False)
            except CCMTimeoutError as error:
                self.evidence()
                replacement.stop(gently=False)
                legacy_discovery_error = bool(source.grep_log("Unknown verb id 813", filename="system.log"))
                if legacy_discovery_error:
                    # The old peer's error is part of the observed failed discovery, so retain it in the evidence.
                    self.fixture_dtest_setup.ignore_log_patterns = (r"Unknown verb id 813\b",)
                surviving = (first, second, source)
                for node in surviving:
                    status, output = self.command(node, "status")
                    assert status == 0
                    assert self.normal_owners(output, address) == 0, output
                session = self.patient_cql_connection(source)
                select = SimpleStatement("SELECT * FROM baseline.data", consistency_level=ConsistencyLevel.LOCAL_QUORUM)
                assert sorted(tuple(row) for row in session.execute(select)) == [(k, k) for k in range(12)]
                self.finish("timeout", startup={"timeout_seconds": REPLACEMENT_START_TIMEOUT, "error": str(error)},
                            replacement_address=address, survived_local_quorum=True,
                            legacy_discovery_error=legacy_discovery_error)
                return
            self.release(replacement, TARGET_RELEASE)
            self.release(source, self.source_release)
            for node in self.cluster.nodelist():
                status, output = self.command(node, "status")
                assert status == 0
                assert self.normal_owners(output, address) == 1, output
            session = self.patient_cql_connection(replacement)
            select = SimpleStatement("SELECT * FROM baseline.data", consistency_level=ConsistencyLevel.ALL)
            assert sorted(tuple(row) for row in session.execute(select)) == [(k, k) for k in range(12)]
            self.finish()
        finally:
            if hasattr(self, "output"):
                self.evidence()

    @staticmethod
    def normal_owners(status, address):
        return sum(fields[:2] == ["UN", address] for fields in (line.split() for line in status.splitlines()))

    def test_u21_first_upgrade_and_restart(self):
        try:
            first, source, *_ = self.setup_fixture("u21-process-first-upgrade")
            self._u21_ignore_probe_disconnect(first)
            self._u21_seed_data(source)
            first.set_configuration_options({"storage_compatibility_mode": "NONE"})
            self.upgrade(first)
            baseline, = Path(first.get_path()).glob("data*/upgrade-baseline")
            original = baseline.read_bytes()
            self._u21_assert_legacy_writers(first)
            session = self.patient_cql_connection(first)
            update = SimpleStatement("UPDATE baseline.data SET v=19 WHERE k=1",
                                     consistency_level=ConsistencyLevel.ALL)
            session.execute(update)
            first.stop(wait_other_notice=True)
            first.start(wait_for_binary_proto=True, wait_other_notice=True)
            self.release(first, TARGET_RELEASE)
            assert baseline.read_bytes() == original
            self._u21_assert_legacy_writers(first)
            session = self.patient_cql_connection(source)
            select = SimpleStatement("SELECT v FROM baseline.data WHERE k=1", consistency_level=ConsistencyLevel.ALL)
            assert session.execute(select).one().v == 19
            assert first.grep_log("Installed startup compatibility baseline CASSANDRA_5_0_LEGACY", filename="system.log")
            self.finish(baseline_sha256=hashlib.sha256(original).hexdigest(), retained_on_restart=True)
        finally:
            if hasattr(self, "output"):
                self.evidence()

    @pytest.mark.parametrize("case,source_mode,target_options,reason", [
        ("protocol-13", "NONE", {}, "advertises protocol 13"),
        ("auto-repair", "CASSANDRA_4", {"auto_repair": {"enabled": True}}, "auto_repair.enabled writes schema"),
    ])
    def test_u21_reject_incompatible_startup_before_writing(self, case, source_mode, target_options, reason):
        try:
            first, source, *_ = self.setup_fixture(f"u21-process-{case}", {"storage_compatibility_mode": source_mode})
            self._u21_seed_data(source)
            first.stop(wait_other_notice=True)
            before = self._u21_storage_digests(first)
            membership_before = self._u21_gossip_membership(source)
            first.set_install_dir(install_dir=self.target)
            first.set_configuration_options({"storage_compatibility_mode": "NONE", **target_options})
            startup_exit = self._u21_foreground_exit(first)
            assert startup_exit != 0
            assert first.grep_log(reason, filename="system.log")
            self.fixture_dtest_setup.ignore_log_patterns = (rf"Cannot establish startup compatibility baseline.*{re.escape(reason)}",)
            assert self._u21_storage_digests(first) == before
            assert not list(Path(first.get_path()).glob("data*/upgrade-baseline"))
            session = self.patient_cql_connection(source)
            select = SimpleStatement("SELECT v FROM baseline.data WHERE k=1", consistency_level=ConsistencyLevel.LOCAL_QUORUM)
            assert session.execute(select).one().v == 17
            assert self._u21_gossip_membership(source) == membership_before
            self.finish("explicit_rejection", startup_exit=startup_exit, preserved_files=len(before),
                        survivor_membership=membership_before)
        finally:
            if hasattr(self, "output"):
                self.evidence()

    def test_u21_reject_uncorroborated_discovery(self):
        try:
            agent = Path(os.environ["U2_1_BYTEMAN_AGENT"]).resolve(strict=True)
            first, source, *_ = self.setup_fixture("u21-process-shadow-ack")
            self._u21_seed_data(source)
            first.stop(wait_other_notice=True)
            before = self._u21_storage_digests(first)
            first.set_install_dir(install_dir=self.target)
            first.set_configuration_options({"storage_compatibility_mode": "NONE"})
            reason = "missing validated source profile evidence"
            self.fixture_dtest_setup.ignore_log_patterns = (rf"Cannot establish startup compatibility baseline.*{reason}",)
            logs = Path(first.get_path()) / "logs"
            exits = {}
            for name, target_class, method, location, action, observation in (
                ("stale", "net.StartupGossipProbe", "receive", "AFTER WRITE $timestamp",
                 "$timestamp = $timestamp - 60000", "before this probe"),
                ("late", "net.StartupGossipProbe", "receive", "AT INVOKE org.apache.cassandra.net.StartupGossipProbe.acceptReply",
                 "delay(5000)", "Shadow reply reached validation after the round closed"),
                ("mismatched", "net.StartupGossipProbe", "accepts", "AT ENTRY",
                 '$2 = $2 + 1; traceln("Injected mismatched responder maximum")', "Injected mismatched responder maximum"),
                ("uncorroborated", "gms.GossipDigestAck", "deserializeShadow", "AT EXIT",
                 "$!.getEndpointStateMap().clear()", "without the responder's shadow state"),
            ):
                rule = self.output / f"{name}.btm"
                rule.write_text(f"""RULE U2.1 {name} shadow reply
CLASS org.apache.cassandra.{target_class}
METHOD {method}
{location}
IF true
DO {action}
ENDRULE
RULE U2.1 reply arrives after discovery closes
CLASS org.apache.cassandra.net.StartupGossipProbe
METHOD acceptReply
AT ENTRY
IF $0.finished
DO traceln("Shadow reply reached validation after the round closed")
ENDRULE
RULE U2.1 early commit log allocation
CLASS org.apache.cassandra.db.commitlog.CommitLogSegment
METHOD <init>
AT ENTRY
IF true
DO traceln("Unexpected commit-log segment allocation")
ENDRULE
RULE U2.1 early system schema write
CLASS org.apache.cassandra.schema.SchemaKeyspace
METHOD saveSystemKeyspacesSchema
AT ENTRY
IF true
DO traceln("Unexpected system schema write")
ENDRULE
""", encoding="utf-8")
                previous_logs = set(logs.glob("startup-*-stdout.log"))
                exits[name] = self._u21_foreground_exit(first, [f"-javaagent:{agent}=script:{rule}",
                                                              "-Dcassandra.shadow_round_timeout_millis=4000"])
                assert exits[name] == 3
                assert first.grep_log(reason, filename="system.log")
                startup_log, = set(logs.glob("startup-*-stdout.log")) - previous_logs
                contents = startup_log.read_text(encoding="utf-8")
                if name in ("mismatched", "late"):
                    assert observation in contents
                else:
                    assert first.grep_log(observation, filename="debug.log")
                assert "Unexpected commit-log segment allocation" not in contents
                assert "Unexpected system schema write" not in contents
                assert "Starting listening for CQL clients" not in contents
                assert self._u21_storage_digests(first) == before
                assert not list(Path(first.get_path()).glob("data*/upgrade-baseline"))
            self.finish("explicit_rejection", startup_exits=exits, preserved_files=len(before))
        finally:
            if hasattr(self, "output"):
                self.evidence()

    @pytest.mark.parametrize("phase,location,record_exists,exit_code", [
        ("before-rename", "AT INVOKE java.nio.file.Files.move", False, 87),
        ("after-rename", "AFTER INVOKE java.nio.file.Files.move", True, 87),
        ("after-sync", "AT EXIT", True, 87),
        ("sync-error", "AT INVOKE java.nio.channels.FileChannel.force 3", True, 3),
    ])
    def test_u21_crash_and_retry(self, phase, location, record_exists, exit_code):
        try:
            agent = Path(os.environ["U2_1_BYTEMAN_AGENT"]).resolve(strict=True)
            first, source, *_ = self.setup_fixture(f"u21-process-{phase}")
            self._u21_seed_data(source)
            first.stop(wait_other_notice=True)
            before = self._u21_storage_digests(first)
            first.set_install_dir(install_dir=self.target)
            first.set_configuration_options({"storage_compatibility_mode": "NONE"})

            action = ('THROW new java.io.IOException("injected directory sync failure")' if phase == "sync-error"
                      else "java.lang.Runtime.getRuntime().halt(87)")
            rule = self.output / "fault.btm"
            rule.write_text(f"""RULE U2.1 {phase}
CLASS org.apache.cassandra.service.upgrade.BaselineStore
METHOD publish
{location}
IF true
DO {action}
ENDRULE
""", encoding="utf-8")
            startup_exit = self._u21_foreground_exit(first, [f"-javaagent:{agent}=script:{rule}"])
            assert startup_exit == exit_code
            if phase == "sync-error":
                assert first.grep_log("injected directory sync failure", filename="system.log")
                self.fixture_dtest_setup.ignore_log_patterns = (r"injected directory sync failure",)
            assert self._u21_storage_digests(first) == before

            records = list(Path(first.get_path()).glob("data*/upgrade-baseline"))
            assert bool(records) == record_exists
            original = records[0].read_bytes() if records else None
            first.start(wait_for_binary_proto=True, wait_other_notice=True)
            baseline, = Path(first.get_path()).glob("data*/upgrade-baseline")
            retried = baseline.read_bytes()
            if original is not None:
                assert retried == original
            self._u21_assert_legacy_writers(first)
            self.finish(startup_exit=startup_exit, preserved_files=len(before),
                        record_before_retry=record_exists, baseline_sha256=hashlib.sha256(retried).hexdigest())
        finally:
            if hasattr(self, "output"):
                self.evidence()

    @pytest.mark.parametrize("failed_binary", ["source", "target"])
    def test_u21_validate_empty_disk_replacement(self, failed_binary):
        try:
            agent = Path(os.environ["U2_1_BYTEMAN_AGENT"]).resolve(strict=True)
            nodes = self.setup_fixture(f"u21-process-replace-{failed_binary}",
                                       {"storage_compatibility_mode": "CASSANDRA_4"})
            observer, *_, failed = nodes
            self._u21_seed_data(observer)
            inventory = self._u21_inventory(nodes)
            if failed_binary == "target":
                self._u21_ignore_probe_disconnect(failed)
                failed.set_configuration_options({"storage_compatibility_mode": "NONE"})
                self.upgrade(failed)

            address = failed.address()
            endpoint = f"{address}:7000"
            failed.stop(gently=False, wait_other_notice=True)
            assert not failed.is_running()
            self.evidence()
            original = Path(failed.get_path())
            if failed in self.cluster.seeds:
                self.cluster.seeds.remove(failed)
            self.cluster.remove(failed)
            assert not original.exists()

            replacement = Node("replacement", cluster=self.cluster, auto_bootstrap=True, thrift_interface=None,
                               storage_interface=(address, 7000), jmx_port="7500", remote_debug_port="0",
                               initial_token=None, binary_interface=(address, 9042))
            self.cluster.add(replacement, False, data_center="dc1")
            replacement.set_install_dir(install_dir=self.target)
            inventory["replacement_fence"] = {
                "endpoint": endpoint, "host_id": inventory["members"][endpoint]["host_id"],
                "established_at": datetime.now(timezone.utc).isoformat(),
                "reference": "The fixture stopped the original process and removed its data directory",
            }
            evidence = self.output / "inventory.json"
            evidence.write_text(json.dumps(inventory, indent=2), encoding="utf-8")
            replacement.set_configuration_options({"storage_compatibility_mode": "NONE",
                                                    "upgrade_bootstrap_profile": "CASSANDRA_5_0_LEGACY",
                                                    "upgrade_bootstrap_evidence_file": str(evidence)})
            rule = self.output / "verified-owner.btm"
            rule.write_text("""RULE U2.1 replacement owner verified
CLASS org.apache.cassandra.service.upgrade.StartupUpgrade
METHOD verifyReplacementOwner
AT EXIT
IF true
DO traceln("U2.1 replacement owner verified"); java.lang.Runtime.getRuntime().halt(88)
ENDRULE
""", encoding="utf-8")
            code = self._u21_foreground_exit(replacement, [f"-javaagent:{agent}=script:{rule}",
                                                           f"-Dcassandra.replace_address_first_boot={endpoint}"])
            assert code == 88
            logs = Path(replacement.get_path()).glob("logs/startup-*-stdout.log")
            assert any("U2.1 replacement owner verified" in log.read_text(encoding="utf-8") for log in logs)
            baseline, = Path(replacement.get_path()).glob("data*/upgrade-baseline")
            self.finish(startup_exit=code, verified_previous_owner=inventory["members"][endpoint],
                        baseline_sha256=hashlib.sha256(baseline.read_bytes()).hexdigest())
        finally:
            if hasattr(self, "output"):
                self.evidence()

    def _u21_inventory(self, nodes):
        members = {}
        for node in nodes:
            local = self.patient_exclusive_cql_connection(node).execute(
                "SELECT host_id, tokens, release_version, cluster_name, partitioner FROM system.local").one()
            members[f"{node.address()}:7000"] = {"host_id": str(local.host_id), "tokens": sorted(local.tokens),
                                                  "release": local.release_version, "advertised_maximum": 12}
        assert len({member["host_id"] for member in members.values()}) == len(nodes), members
        return {"version": 1, "captured_at": datetime.now(timezone.utc).isoformat(),
                "cluster": local.cluster_name, "partitioner": local.partitioner,
                "profile": "CASSANDRA_5_0_LEGACY", "members": members}

    def _u21_gossip_membership(self, node):
        status, gossip = self.command(node, "gossipinfo")
        assert status == 0
        members = {}
        for line in gossip.splitlines():
            if line.startswith("/"):
                states = members.setdefault(line, [])
            elif line.strip().startswith(("generation:", "HOST_ID:")):
                states.append(line.strip())
        assert len(members) == 4 and all(len(states) == 2 for states in members.values()), gossip
        session = self.patient_exclusive_cql_connection(node)
        local = session.execute("SELECT host_id, tokens FROM system.local").one()
        peers = session.execute("SELECT host_id, tokens FROM system.peers_v2")
        tokens = {str(row.host_id): sorted(row.tokens) for row in [local, *peers]}
        assert len(tokens) == 4
        return {"gossip": members, "tokens": tokens}

    def _u21_ignore_probe_disconnect(self, node):
        # A surviving peer can attempt ordinary traffic while the target's temporary listener is active.
        address = re.escape(node.address())
        self.fixture_dtest_setup.ignore_log_patterns = (
            rf"/127\.0\.0\.\d+:7000->/{address}:7000-URGENT_MESSAGES-\[no-channel\] failed to connect"
            r".*java\.nio\.channels\.ClosedChannelException",
        )

    def _u21_foreground_exit(self, node, jvm_args=None):
        self._u21_ignore_probe_disconnect(node)
        configure_launcher = node.add_custom_launch_arguments

        def foreground(args):
            configure_launcher(args)
            args.append("-f")

        node.add_custom_launch_arguments = foreground
        try:
            process = node.start(no_wait=True, update_pid=False, wait_for_binary_proto=False, wait_other_notice=False,
                                 jvm_args=jvm_args)
            try:
                return process.wait(timeout=60)
            finally:
                if process.poll() is None:
                    process.kill()
                    process.wait()
        finally:
            node.add_custom_launch_arguments = configure_launcher

    def _u21_seed_data(self, source):
        session = self.patient_cql_connection(source)
        session.execute("CREATE KEYSPACE baseline WITH replication = {'class': 'NetworkTopologyStrategy', 'dc1': 3}")
        session.execute("CREATE TABLE baseline.data (k int PRIMARY KEY, v int)")
        statement = SimpleStatement("INSERT INTO baseline.data (k,v) VALUES (1,17)", consistency_level=ConsistencyLevel.ALL)
        session.execute(statement)
        self.cluster.flush()

    @staticmethod
    def _u21_storage_digests(node):
        root = Path(node.get_path())
        return {str(path.relative_to(root)): hashlib.sha256(path.read_bytes()).hexdigest()
                for pattern in ("data*/system*/**/*", "commitlogs/*.log")
                for path in root.glob(pattern) if path.is_file()}

    @staticmethod
    def _u21_assert_legacy_writers(node):
        logs = sorted(Path(node.get_path()).glob("commitlogs/CommitLog-7-*.log"))
        assert logs
        with logs[0].open("rb") as contents:
            assert int.from_bytes(contents.read(4), byteorder="big") == 7

    def test_cms_from_nodetool(self):
        try:
            nodes = self.setup_fixture("u1-process-cms")
            self.upgrade(nodes[0])
            self.upgrade(nodes[1])
            status, output = self.command(nodes[0], "cms initialize")
            assert status != 0 and "All nodes are not yet upgraded" in output
            # This error is the documented admission check exercised by the mixed-version command.
            self.fixture_dtest_setup.ignore_log_patterns = (r"All nodes are not yet upgraded .*serializationVersion=-1",)
            for node in nodes[2:]:
                self.upgrade(node)
            assert self.command(nodes[0], "cms initialize")[0] == 0
            for node in nodes:
                deadline = monotonic() + 30
                while True:
                    status, output = self.command(node, "cms describe")
                    if status == 0 and ("Service State: LOCAL" in output or "Service State: REMOTE" in output):
                        break
                    assert monotonic() < deadline, output
                    sleep(1)
            self.finish()
        finally:
            if hasattr(self, "output"):
                self.evidence()
