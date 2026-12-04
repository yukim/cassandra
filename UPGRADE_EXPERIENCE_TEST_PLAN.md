<!--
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
#
-->

# Cassandra rolling upgrade test plan

**Draft for review.** Qualify the direct rolling upgrade from Cassandra 5.0 to the current trunk (`7.0-SNAPSHOT`) using the [rolling upgrade roadmap](UPGRADE_EXPERIENCE_PLAN.md). The required recovery scenario pauses the rollout with both binaries live, permanently loses one node, replaces it from surviving replicas, completes full repair before the affected grace deadlines, and resumes and finalizes under client traffic. The normal workflow uses one rolling binary deployment and online finalization.

## Version and environment matrix

| Dimension | Required coverage |
| --- | --- |
| Binaries | Run the minimum supported and latest 5.0 patches directly against the exact `7.0-SNAPSHOT` artifact built from `upgrade-experience`. Pin source and target checksums and a JDK supported by both binaries. If the shipping target moves to a later major release, rerun the direct 5.0 matrix against its actual artifacts. |
| Rollout phase | Homogeneous 5.0 control, first target node, a prolonged 50/50 pause, last 5.0 node live or down, all target with the compatibility floor retained, and finalized target. Exercise replacement and restart before cutover and downgrade within the declared rollback window. Cover before, during and after the gossip-to-CMS handoff. After initialization, test CMS quorum loss. |
| Roles | Old and new coordinators and replicas wherever a request can reach them, including the repair coordinator and stream sender and receiver. Replace an old node and a new node. Start topology tests with a target-version joining node. Exercise supported admission and rejection from every exposed command path. |
| Placement | Single DC with RF 3 and two DCs with RF 3 per DC using `NetworkTopologyStrategy`. Include vnodes, single-token nodes, rack-aware placement and a down replica. Use `LOCAL_QUORUM` and, where applicable, `QUORUM` and `EACH_QUORUM` for writes. Use stronger consistency checks when every replica required by the check is available. |
| Data and load | Reads and writes, updates, partition and range deletes, TTL expiry, prepared statements and LWT where supported. Include wide partitions, cold historical data and new writes. Start with production-representative 5.0 BIG and BTI data where supported and include flush, compaction, hints, commit log replay and streaming under foreground load. |
| Faults | Kill or partition coordinators and replicas before prepare, during streaming and before completion. Include stale membership or schema views, a recovered old disk, compatible and incompatible stream sources, overlapping operations, and restart during finalization. Exercise both sides of each durable transition. |

Run small representative combinations on each change. Run the full supported pair, role and phase matrix in scheduled qualification. Retain the concrete cases and any skip reason for review.

## Reproducing the U1 baseline

The [U1 compatibility matrix](UPGRADE_EXPERIENCE_U1_MATRIX.md) records the observed outcomes and includes commands for the versioned runner and the two process probes.

1. **Pin the inputs.** Use an immutable `dtest-5.0.<patch>.jar` fixture built from the exact 5.0 release source and build `dtest-7.0.jar` from the recorded `upgrade-experience` commit. Record both source revisions, jar checksums, the exact common JDK, Ant version and settings. Keep one source patch and one target artifact per fixture directory so an unrelated jar cannot change version selection. Start with one released 5.0 patch, then validate the oldest eligible and latest 5.0 patches before drawing version-wide conclusions.
2. **Run the existing smoke cases.** Start with `ClusterMetadataUpgradeReplaceTest` for same-address startup and `ClusterMetadataUpgradeAbortMigrationTest` for an interrupted CMS handoff. They each select the direct 5.0 upgrade path. From the current branch, set `U1_FIXTURES` to the absolute path of the directory containing the pinned 5.0 dtest jar and `U1_RESULTS` to the absolute path for a new results directory. Run the Bash example below with the matching JDK. The filtered Ant target uses the provided jars and avoids the upgrade helper’s branch preparation. The example writes a smoke matrix in JSON and CSV. Verify both selected versions in the per-case test output before relying on a row. [Upgrade harness](test/distributed/org/apache/cassandra/distributed/upgrade/UpgradeTestBase.java) · [Ant targets](build.xml)

   ```bash
   set -e
   : "${U1_FIXTURES:?Set this to the fixture directory for one 5.0 patch}"
   : "${U1_RESULTS:?Set this to a new results directory}"
   mkdir "$U1_RESULTS"
   {
     git rev-parse HEAD
     java -version
     ant -version
   } > "$U1_RESULTS/environment.log" 2>&1
   .build/build-jars.sh -s > "$U1_RESULTS/build.log" 2>&1
   ant dtest-jar > "$U1_RESULTS/dtest-jar.log" 2>&1
   cp build/dtest-7.0.jar "$U1_FIXTURES/"
   sha256sum "$U1_FIXTURES"/dtest-*.jar > "$U1_RESULTS/fixtures.sha256"
   run_status=0
   for test_class in ClusterMetadataUpgradeReplaceTest ClusterMetadataUpgradeAbortMigrationTest; do
     case_dir="$U1_RESULTS/$test_class"
     mkdir "$case_dir"
     ant_status=0
     ant test-jvm-dtest-some \
       "-Dtest.name=org.apache.cassandra.distributed.upgrade.$test_class" \
       "-Dbuild.test.output.dir=$case_dir/junit" \
       "-Dtest.jvm.args=-Dcassandra.test.dtest_jar_path=\"$U1_FIXTURES\" -Dcassandra.dtest.num_tokens=16" \
       > "$case_dir/ant.log" 2>&1 || ant_status=$?
     printf '%s\n' "$ant_status" > "$case_dir/ant.exit"
     if [ "$ant_status" -ne 0 ]; then
       run_status=1
     fi
   done
   python3 - "$U1_RESULTS" <<'PY' || run_status=1
   import csv
   import json
   import sys
   from pathlib import Path
   from xml.etree import ElementTree

   results = Path(sys.argv[1])
   cases = {
       "ClusterMetadataUpgradeReplaceTest": "upgradeReplaceFirstBootTest",
       "ClusterMetadataUpgradeAbortMigrationTest": "upgradeLostNotifyTest",
   }
   rows = []
   for test_class, method in cases.items():
       case_dir = results / test_class
       reports = sorted((case_dir / "junit").rglob("TEST-*.xml"))
       tests = []
       try:
           for report in reports:
               for test in ElementTree.parse(report).getroot().iter("testcase"):
                   name = test.get("name", "")
                   if (test.get("classname", "").rsplit(".", 1)[-1] == test_class
                           and (name == method or name.startswith(method + "-"))):
                       tests.append(test)
       except ElementTree.ParseError:
           status = "invalid_report"
       else:
           if len(tests) != 1:
               status = "missing" if not tests else "duplicate"
           elif any(tests[0].find(tag) is not None for tag in ("failure", "error")):
               status = "failed"
           elif tests[0].find("skipped") is not None:
               status = "skipped"
           else:
               status = "passed"
       rows.append({
           "case_id": test_class,
           "method": method,
           "test_status": status,
           "operation_result": "unverified",
           "ant_exit": int((case_dir / "ant.exit").read_text()),
           "ant_log": f"{test_class}/ant.log",
           "junit_dir": f"{test_class}/junit",
           "fixture_hashes": "fixtures.sha256",
       })
   (results / "matrix.json").write_text(json.dumps(rows, indent=2) + "\n")
   with (results / "matrix.csv").open("w", newline="") as output:
       writer = csv.DictWriter(output, fieldnames=list(rows[0]))
       writer.writeheader()
       writer.writerows(rows)
   sys.exit(any(row["test_status"] != "passed" or row["ant_exit"] for row in rows))
   PY
   exit "$run_status"
   ```

3. **Add one independently rerunnable case per operation and risk.** Use `UpgradeTestBase` with only the direct 5.0 → target path, network and gossip enabled, explicit topology and bounded waits. Start with a four-node single-DC cluster at RF 3 so removing one node can still leave three replicas. Run the same operation on all-5.0 and all-target controls and at a two-old, two-new pause. For the all-target control on the gossip-to-CMS path, capture behavior before and after initialization where it matters. Try both coordinator binaries in mixed mode, and start each mutating case from fresh fixture data. Record the effective settings per node, including defaults and a separate arm with `CASSANDRA_5` on the target where accepted. Keep an explicit test for permanent disk loss and check data and ownership after replacement. The existing same-address smoke case checks startup and CMS initialization. Use the seeded divergence in `MixedModeRepairTest` as a template for the 5.0-specific repair case, with each repair mode and coordinator tested separately. [Replacement smoke case](test/distributed/org/apache/cassandra/distributed/upgrade/ClusterMetadataUpgradeReplaceTest.java) · [Repair test template](test/distributed/org/apache/cassandra/distributed/upgrade/MixedModeRepairTest.java)
4. **Record the outcome and its cause.** Give each matrix row a case ID, exact test selector, artifact revisions, phase, coordinator, participants, effective settings, topology and seed. Classify the observed result as verified success, explicit rejection, timeout, apparent success with divergence, or unverified with a reason. Attach the command result, logs and before/after evidence for replica data, schema, membership or repair state as applicable. Identify the code path, related Jira issue and whether fixing the gap needs a 5.0 change. Two clean runs from the same inputs should yield the same classification. Investigate unstable or skipped results before using them as evidence.
5. **Confirm process-level behavior where it matters.** Replay representative cases such as replacement after abrupt process loss and the CMS handoff through a real `nodetool` invocation with Python `cassandra-dtest` and CCM. Use pinned dtest and CCM revisions, local Cassandra distributions for the same source and target builds, and a targeted pytest selector. Record the install directory and running release of each node, the process exit status, command output and logs. The in-JVM result supplies the matrix evidence for protocol and replica behavior. The process test confirms the operator can reproduce the outcome through the shipped commands. [Python dtest usage](https://github.com/apache/cassandra-dtest#usage) · [Python upgrade manifest](https://github.com/apache/cassandra-dtest/blob/trunk/upgrade_tests/upgrade_manifest.py)

### Automating the U1 matrix

Use a small Python standard-library runner around the existing Ant target. Version the case manifest with the tests and run the same command locally and in CI. The runner schedules cases and collects evidence. JUnit and pytest remain responsible for test execution.

| Component | Implementation |
| --- | --- |
| Case manifest | Assign a stable ID to each operation, phase, coordinator role, topology and compatibility setting. Record its exact class and method, fixture pair, seed, required observations and expected outcome when established. Begin with two smoke cases, then add explicit rows for the all-5.0 and all-target controls and both coordinator roles in mixed mode. Expand only the combinations that need evidence. |
| Runner | Verify the fixture checksums and build the target test jar once. Run each selected JUnit method with `-Dtest.name` and `-Dtest.methods` in a fresh cluster. Give each run and attempt its own report directory via `-Dbuild.test.output.dir`, pass the case ID and observation path as JVM properties, and save the exact invocation, stdout, stderr and process status. Continue collecting results when an individual test fails. Run serially per checkout because Ant shares test data paths. |
| Test observations | Have each new test write an observation JSON record before its assertions or teardown can discard evidence. Capture the operation’s outcome, actual node versions and roles, effective configuration, command exit code or bounded operation timeout, and the before/after checks required for that case. Save larger data comparisons and per-node logs as separate artifacts. For repair, capture the required participant and range coverage and replica-local state before and after. |
| Collector | Join each manifest case and attempt to the exact JUnit test result and observation JSON. Validate that the expected method ran and that the case ID and artifact and runtime identities match. Record the test status and operation result separately. An assertion that an operation was rejected can pass. An Ant or JVM timeout before a domain observation leaves the operation unverified. An exit code of zero with divergent replicas is an operation failure. Preserve evidence from failed assertions and keep skipped, missing or contradictory results visible. |
| Outputs | Write `matrix.json` as the structured record and generate `matrix.csv` from it. Include one summary row per case and fixture pair, with links to every attempt and its raw evidence. Archive both files, the case manifest, fixture hashes, Ant logs, JUnit XML, observations and node logs even when the job fails. |

The Bash example captures the two smoke tests using Ant logs and JUnit XML. It leaves operation-level results unverified until targeted tests provide the required observations, such as replica integrity after replacement and full-repair coverage.

During baseline discovery, retain new observations for review before recording expected outcomes. For regression runs, compare the new operation result and required evidence with the reviewed baseline. Keep tool exit status, test status and operation result as distinct fields. If independent reruns disagree, flag the row as inconsistent and retain both attempts. The collector should fail qualification when a required case is missing, skipped or regresses, while still writing the matrix.

## Test data and oracles

- Maintain a deterministic, timestamped workload record with expected values, deletes and TTL expiry. Require acknowledged mutations to remain visible according to the promised consistency and timestamp semantics. Resolve requests with ambiguous outcomes at explicit checkpoints before comparing final state.
- Seed deliberate replica divergence before repair. At each checkpoint, stop workload mutations for the checked keys and verify the expected state directly on each owning replica. Include a test with hints and read repair unable to heal the seeded divergence. Compare live, deleted and expired rows at fixed times. Recheck after compaction and a restart. A successful client read or nodetool exit code alone cannot establish convergence or repair coverage.
- Compare membership, identity, token ownership, read/write placements and schema definitions on all reachable nodes. Compare CMS epoch and agreed transformations where applicable. During placement changes, assert the supported read/write quorums intersect and that there is a single final owner for each identity and token assignment.
- Record repair coverage by table and replica range, using a conservative coverage timestamp that accounts for the validation and streaming window. Record the required participants and placement for each success. Track uncovered ranges across splits, retries and replacements. A failed, skipped or partial session cannot advance the coverage timestamp for an uncovered replica range.

## Scenarios and pass conditions

| Scenario | Procedure | Required result |
| --- | --- | --- |
| Baseline restrictions and unaffected traffic (U1) | Run existing mixed-mode replacement, repair and availability tests. Reproduce unsupported 5.0-and-target operations on both coordinator versions. Keep homogeneous cluster controls. | Record exact binary pair, rejection or success, and current metadata phase. New tests reproduce the intended behavior gap before the fix. Existing supported traffic and operations retain their baseline behavior. |
| Storage and rollback (U2, U3) | Under the proposed compatibility setting, create, flush and compact data, exercise both streaming directions, and write hints and commit log entries. Restart and, where promised, downgrade the node on the same disks. Check format and component versions and replay the stored writes. Attempt a gated format or feature before and after finalization. | Both binaries decode artifacts covered by the contract and the expected data survives replay. Incompatible whole-file streaming uses the supported fallback or exits before any incompatible write. New features activate only at their declared boundary. |
| Baseline before CMS initialization (U2, U3) | Start the first target node on 5.0 disks. Check automatic baseline selection, then exercise an explicit bootstrap value and conflicting evidence separately. Restart an upgraded node and replace a lost node during the mixed-version phase. Attempt finalization while still gossip-backed. Once the ring is eligible, initialize CMS and recover the baseline from a metadata snapshot and log replay. | The source baseline applies before early local writes and survives restart, replacement and the CMS handoff. Conflicting evidence blocks unsafe startup. CMS initialization alone enables no target-only formats or features. |
| Pause and finalize (U2, U9) | Hold the cluster at the mixed-version phase across retries and restarts. Attempt finalization with a down or unknown member, stale readiness after a restart, an unverified join, active incompatible work, or no CMS quorum. On the success path verify that every node stays up through finalization without YAML changes. In separate fault runs kill the coordinator before and after commit, delay epoch application on a peer, then retry. Verify supported rollback before the boundary and attempt a return to an older binary after it. | The source baseline survives process failures until finalization. Blocked attempts leave the baseline intact. Finalization commits once and converges on retry. Lagging or incompatible peers are fenced before operations require the new capability. The normal path needs only the rolling binary deployment. |
| Live format cutover (U2, U3) | Keep flush, compaction, commit log writes, hint delivery and streaming active during finalization. Inspect old and new artifact descriptors, then crash and replay around segment and file boundaries. Reconnect peers and restart a node with a stale local baseline after the activation epoch is committed. | Each artifact or session uses its selected codec consistently. New encodings are used only after the applicable activation gate. Replay recovers writes spanning both formats, and restart catches up to committed policy before participating in operations that need it. |
| Emergency replacement (U4, U5) | Seed missed writes and deletes. In a long mixed-version pause, lose the original disks of an old replica, then repeat for a new replica. Replace at the same address. Use different-address replacement as a separate qualified case. Kill the replacement or its stream source at each durable step and retry. After join, return the old process in isolation and check fencing. | All required ranges rebuild, both binary populations converge on one owner, and the old identity or stale incarnation cannot rejoin. Foreground reads and writes stay within the declared consistency and availability envelope. Follow-up full repair covers affected placements in time and all replica-local oracles pass. |
| Full repair and recovery budget (U5, U6, U9) | Introduce divergence, including a delete missed by a replica. Repair across both binaries in both streaming directions and from every supported coordinator type. Kill a participant after prepare and mid-stream. Resume and cover every range, then compact after grace. Run a separate case with the replica returning after the grace budget has elapsed. | All required coverage completes before the table’s grace deadline minus the agreed margin. No acknowledged data is lost and no old value returns after delete or TTL expiry. Unfinished ranges remain visible with an actionable deadline alert. Unsafe stale replicas stay fenced until the documented recovery path completes. |
| Scheduled and incremental repair (U6) | Run interrupted scheduled full repairs through coordinator restart and replacement. Where incremental repair is claimed, fail prepare, validation, anticompaction and finalize in separate runs. Inspect pending and repaired SSTable metadata. | The schedule meets the same coverage and correctness criteria as manual full repair. Supported incremental repair converges without stranded pending sessions or inconsistent repaired status. An unsupported request fails before it starts mutating repair state. |
| Bootstrap, decommission and removal (U7) | Run bootstrap, live decommission and dead-node removal independently under workload. Inject conflicting operations on overlapping ranges, insufficient surviving replicas, lost CMS quorum and a concurrent CMS handoff. Exercise interruption and retry at stream and commit boundaries. | Supported paths converge to the intended placement and preserve quorum intersection. An unsupported or unsafe request leaves the original placement and ownership intact. Interrupted requests resume or abort to an agreed placement with all required coverage visible. |
| Compatible and incompatible DDL (U8) | Apply each allowlisted operation from every supported coordinator, with prepared statements and live workload. Replay it under schema disagreement and retry. Submit a target-only option, unsupported destructive DDL and an RF change through every reachable coordinator path. Race the allowed change with repair and CMS handoff. | Every node agrees on the allowed schema and dependent operations see consistent semantics. A disallowed statement leaves schema and placement untouched. Verify both prepared-statement recovery and the documented retry behavior from stale coordinators. |
| Combined paused rollout (U4–U10) | Exercise replacement and a complete repair cycle during a prolonged pause. Add the qualified topology and schema cases while repeated upgrade batches, repair scheduling and ordinary maintenance run. Finish the upgrade using the runbook. | The cluster remains within predeclared SLO and resource budgets. Every applicable grace window is covered, the data and metadata oracles pass, and operators can recover and finalize using the documented commands and status. |

## Execution and release evidence

1. **Baseline and CI.** Start with the [U1 baseline procedure](#reproducing-the-u1-baseline). After the build, use targeted unit tests for encoding, configuration and phase guards, such as `.build/run-tests.sh -s -a test -t '/StorageCompatibilityModeTest\.java$'`. Add explicit 5.0-and-target availability and TTL cases using `MixedModeAvailabilityTestBase` and `MixedModeTTLOverflowUpgradeTestBase` as references. Repeat placement scenarios with `-Dcassandra.dtest.num_tokens=1` in `test.jvm.args`. Check the executed test count, skips and artifacts in the test reports.

2. **Deterministic faults.** Use JVM test message filters and deterministic scheduling where available. Model placements and test their quorum intersection separately from large-load simulation. Exercise shortened positive grace windows for boundary tests while preserving the ordering of deletions, outages, repair and compaction. Use full production windows in the soak. Qualify tables with zero or atypical grace only under a separately documented recovery policy.

3. **Soak.** Run a same-topology homogeneous baseline and a mixed-version workload on a multi-DC cluster sized toward the 1,000-node use case, with representative data per node, rack layout, parallel upgrade budget and repair throughput. Retain the mixed-version pause for at least two measured complete repair cycles and long enough to span one full grace window for the designated test tables. Force a permanent loss partway through and complete replacement, repair and a further cycle before finalization. Record the actual node count, bytes per node, time at each mixed-version ratio, achieved coverage and all resource budgets. A smaller run qualifies only the tested scale unless a separate capacity study establishes the larger envelope.

4. **Go or no-go.** Before the soak, record numeric limits for replacement recovery time, remaining grace margin, write/read availability at the chosen consistency levels, p99 latency versus the baseline, throughput, disk headroom and network use. For every supported table and replica range, the observed time since confirmed coverage must stay below `gc_grace_seconds` minus the agreed margin. Budget the tail of replacement time, repair backlog and retry time against the same deadline. For example, a table with 10 days of grace and an agreed 2-day margin must remain under 8 days since confirmed coverage throughout the run. Release requires zero acknowledged-write losses, delete or TTL resurrections, unresolved replica or metadata mismatches, or incompatible operations accepted outside their gate. A failed or skipped mandatory case keeps that version pair and capability out of the support matrix.

5. **Evidence.** Attach the version pair, patch level, artifact checksums, JDK, branch SHA, settings, workload and fault seeds, feature gates, test reports, per-range coverage, timing data, and diagnostic output for any regression. Record pass, fail or unsupported per operation and phase, plus the first irreversible action and the last tested rollback point. Tie the evidence to U1–U10 so support claims can be reviewed independently.
