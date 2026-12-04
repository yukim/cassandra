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

# Cassandra rolling upgrade roadmap

**Draft for review.** Enable a direct rolling upgrade from Cassandra 5.0 to the target major release, starting with the current trunk (`7.0-SNAPSHOT`). The upgrade should require one rolling binary deployment and an online finalization step. Keep the cluster serviceable through weeks or months of mixed versions. The first release gate is to replace a permanently failed node, complete full repair before `gc_grace_seconds` expires on unrepaired data, and resume the rollout. Subsequent milestones cover adding and removing nodes and running a defined subset of DDL. Qualify each operation against the [test plan](UPGRADE_EXPERIENCE_TEST_PLAN.md).

## Scope and current behavior

- Use direct 5.0 → `7.0-SNAPSHOT` as the primary development and qualification path, with an eligible 5.0 patch as the starting point. The harness declares the direct 5.0 → 7.0 edge at commit `59b0fcf78c`. Develop on `upgrade-experience` and use `yukim/upgrade-experience` for review and integration. Pin release artifacts as fixtures and record the minimum 5.0 patch for each operation. If this work ships in a later major release, run the direct upgrade matrix against that release’s actual target artifacts. [Build version](build.xml) · [Upgrade harness](test/distributed/org/apache/cassandra/distributed/upgrade/UpgradeTestBase.java)
- Use `storage_compatibility_mode` as a candidate for controlling local write formats and feature gates. On this branch, `CASSANDRA_5` selects BIG `oa`, while `UPGRADING` permits current storage formats. Internode messaging still selects `MessagingService.VERSION_60` for `CASSANDRA_5`, and repair prepare requires an exact match with the current protocol. Determine the compatibility of each operation and encoding separately, including what an older binary can open after downgrade and what it can accept over the wire. [Compatibility modes](src/java/org/apache/cassandra/utils/StorageCompatibilityMode.java) · [BIG SSTable versions](src/java/org/apache/cassandra/io/sstable/format/big/BigFormat.java) · [Messaging versions](src/java/org/apache/cassandra/net/MessagingService.java) · [Repair prepare](src/java/org/apache/cassandra/repair/messages/PrepareMessage.java)
- Treat the gossip-to-Cluster Metadata Service (CMS) handoff as a separate compatibility problem. The gossip processor rejects metadata commits and decommission has an explicit migration guard. The existing replacement test exercises first boot at the failed node’s address before CMS initialization. Extend it to cover replica data and interrupted streaming, and establish independently which paths work with an initialized CMS and a mixed metadata-version cluster. [Gossip processor](src/java/org/apache/cassandra/tcm/migration/GossipProcessor.java) · [Topology sequences](src/java/org/apache/cassandra/tcm/sequences/SingleNodeSequences.java) · [Replacement test](test/distributed/org/apache/cassandra/distributed/upgrade/ClusterMetadataUpgradeReplaceTest.java) · [CEP-21 migration plan](https://cwiki.apache.org/confluence/spaces/CASSANDRA/pages/217391203/CEP-21%2BTransactional%2BCluster%2BMetadata)
- Define the availability envelope per datacenter, replica set and requested consistency level. A replacement requires surviving replicas that can supply the range. An initialized CMS requires its own quorum for metadata mutations. A node that missed deletes beyond the safe recovery window must be fenced and rebuilt from verified replicas or handled through documented recovery. Repair coverage is measured per table and replica range across topology changes. [Cassandra repair guide](https://cassandra.apache.org/doc/stable/cassandra/managing/operating/repair.html)

## Milestone 1 — Define the mixed-version contract

**Exit criteria.** Agree on supported version pairs and operations, identify which paths need source-side support, and demonstrate that transitions fail safely when membership, capability or repair evidence is incomplete.

### U1. Reproduce the restrictions and publish a compatibility matrix

For each source and target pair, record behavior by metadata state, coordinator binary, participant binary, replication layout and compatibility setting. Cover client reads and writes, replacement, bootstrap, decommission, dead-node removal, full and incremental repair, and DDL. Inventory the exact blocks and existing exceptions in gossip, CMS transformations, schema propagation, repair, messaging and streaming. Capture baseline regressions before changing behavior. First check whether a supported coordinator or replacement procedure already covers each use case. Reserve protocol and metadata changes for gaps that require them.

Use the [U1 baseline procedure](UPGRADE_EXPERIENCE_TEST_PLAN.md#reproducing-the-u1-baseline) to build the matrix from Cassandra’s in-JVM upgrade tests. Add focused cases to the existing harness. Use Python `cassandra-dtest` with CCM for a small set of operator workflows that need separate Cassandra processes, real launch scripts, or external `nodetool` and JMX. [Python dtest](https://github.com/apache/cassandra-dtest)

Automate the baseline with a case manifest, targeted Ant invocations, and a collector that joins each case’s explicit observations to its JUnit result. Have the collector generate JSON and CSV from the same records, with evidence paths and unverified rows visible. Use the [matrix capture design](UPGRADE_EXPERIENCE_TEST_PLAN.md#automating-the-u1-matrix) as the implementation checklist.

**Done when** a second developer can rerun the selected cases from the pinned artifacts and reproduce the recorded outcomes. Give every matrix row a case ID, evidence and disposition. For any untested combination, record the code path and reason it remains unverified. Record the required 5.0 patch if older coordinators need a fence or a protocol fix, and identify the paths that can be supported with target-side changes alone. Any prerequisite absent from the released source fixture stays a proposal until a compatible source artifact exists. Review the [related Jira issues](#related-apache-cassandra-jira-issues) against the matrix before creating implementation tickets.

### U2. Define upgrade state, compatibility gates and finalization

Use a single rolling binary deployment as the operator workflow for supported upgrades. Target nodes start with the source release’s compatibility baseline and retain it throughout the mixed-version period. After upgrade, a proposed `nodetool upgrade finalize` command commits the target baseline through CMS. Advancing the baseline and enabling qualified target capabilities should require no additional node restarts or YAML changes.

#### Compatibility baseline and finalization

1. **Start conservatively.** In the direct upgrade from 5.0, select the 5.0 baseline from validated startup and cluster state where possible. Preserve it across a restart or replacement while the cluster is gossip-backed. Use an explicit bootstrap value where inference is unavailable, validate it against cluster state, and reject an ambiguous or incompatible startup before incompatible writes or participation. Initializing CMS carries the source baseline into the metadata log and snapshots and leaves feature activation as an explicit later step. [Gossip processor](src/java/org/apache/cassandra/tcm/migration/GossipProcessor.java) · [CMS initialization](src/java/org/apache/cassandra/tcm/ClusterMetadataService.java) · [Metadata admission precedent](https://issues.apache.org/jira/browse/CASSANDRA-21174)
2. **Prepare current members.** The baseline authorizes a set of write formats and features independently of the metadata serialization version. A finalization preflight reports each member’s supported capabilities, readiness and applied metadata epoch. Require all remaining members to prove readiness, including planned replacements. A down or unknown member blocks finalization until it can prove readiness or is safely removed and fenced. Tie readiness to the current node incarnation and membership, and invalidate it on relevant changes. Quiesce incompatible in-flight work before committing. The CMS quorum commits the change after these checks.
3. **Advance once.** Record an explicit target baseline and activation epoch in CMS. Repeated finalization requests report the existing result. Nodes apply the new policy after receiving the committed epoch, and feature use waits for the required peers to be ready to read or receive the new formats. A stale cache or YAML value cannot undo finalization. Catch up before admitting a restarting or replacement node to work that depends on the new policy. Where an old binary cannot honor that fence, require a proven admission or deployment fence for the pair.

**Done when** preflight and finalization work as one fenced, auditable transition under concurrent topology changes, restart and CMS failover. An operator can hold the source baseline for a rollback window and finalize without another rolling restart. Document rollback by boundary, including CMS initialization, metadata the old binary cannot replay, and the first incompatible data write. Depends on U1 and is qualified jointly with U3. [Prior proposal to reduce rolling restarts](https://issues.apache.org/jira/browse/CASSANDRA-20895)

### U3. Verify compatible encodings and streaming

Audit SSTable formats and components, compression, TTL and deletion time encodings, commit log and hints replay, internode and repair verbs, metadata and schema serialization, and whole-SSTable streaming. Check existing on-disk data as well as new writes and compaction output. Negotiate encodings per peer and operation where supported. Use a proven compatible row-streaming path when whole-SSTable streaming cannot preserve the contract.

Replace startup-bound write-version choices for the qualified release pair with runtime decisions at format boundaries. Pin the chosen codec to a new SSTable writer, commit log segment, hints file, or connection or stream session. Keep active artifacts readable and use their own descriptors for decoding. Roll or renegotiate where a change requires it. Commit log mutation encoding and sizing must agree with the segment that receives the mutation. Separate binary read support from the current write policy. [BIG SSTable version](src/java/org/apache/cassandra/io/sstable/format/big/BigFormat.java) · [Commit log descriptors](src/java/org/apache/cassandra/db/commitlog/CommitLogDescriptor.java) · [Commit log write path](src/java/org/apache/cassandra/db/commitlog/CommitLog.java) · [Hints descriptors](src/java/org/apache/cassandra/hints/HintsDescriptor.java) · [Messaging versions](src/java/org/apache/cassandra/net/MessagingService.java)

**Done when** fixture tests show which artifacts actually change at finalization, verify bidirectional decode wherever promised, and exercise replay and downgrade on the same disks inside the rollback window. Configuration conflicts fail before incompatible data is written. Qualify zero extra restarts only for pairs where the target capabilities can all switch safely at runtime. Depends on U1 and U2.

## Milestone 2 — Recover failed nodes and keep repair within grace

**Exit criteria.** With old and new replicas serving traffic, an operator can replace one permanently failed replica within the documented fault envelope, resume a paused rollout, and complete full repair across the affected placements with time left before the grace deadline.

### U4. Replace a permanently failed node during an upgrade

Validate same-address replacement first using a target-version replacement in the source compatibility mode. Recover all owned ranges from eligible replicas, preserve token ownership and host identity according to the metadata protocol, and prevent the old process or a stale disk image from rejoining as an owner. Cover a failed node running either binary. Evaluate different-address replacement separately and enable it only where source peers agree on the ownership transition.

**Done when** both binary populations converge on one active owner, interrupted streaming can resume safely, and acknowledged writes, deletes and TTLs survive replacement, follow-up repair and compaction. Live or ambiguous identities and insufficient replica coverage fail before ownership changes. Depends on U2 and U3.

### U5. Support full repair across mixed-version replicas

Build a supported full-repair path across repair prepare, validation, Merkle tree exchange, streaming, completion and retry. Start with coordination on the target binary. Verify coverage at every rollout ratio, including ranges whose replicas are all on the source binary. Use a supported source coordinator for source-only ranges if needed. Support mixed-participant repair initiated by a source binary only for pairs that can run it safely, and specify how schedulers select a supported coordinator. Count coverage only after all required replicas and ranges complete for the applicable placement. Re-evaluate coverage after replacement or range movement, and fence stale replicas when the safe recovery window has expired.

**Done when** supported repair runs converge deliberately divergent replicas, failed or partial sessions leave uncovered ranges visible, and table/range repair age stays within the grace budget under the supported workload. Unsupported participants fail promptly with an actionable reason. Depends on U2 and U3. Test with U4 before closing the milestone.

### U6. Integrate repair scheduling and qualify incremental repair

Allow the supported full-repair path to run through the eligible scheduler. Preserve retry, backlog and range coverage accounting through restarts and topology changes. Qualify incremental repair separately by proving consistency of session state, anticompaction and pending/repaired SSTable metadata across versions. When incremental repair is unavailable, document how operators maintain full-repair coverage. The existing mixed-major auto-repair switch changes scheduling eligibility and requires separate protocol validation. [Auto Repair documentation](https://cassandra.apache.org/doc/latest/cassandra/managing/operating/auto_repair.html)

**Done when** an automated run meets the same coverage deadline as a manual run, and each supported incremental path is crash-safe or explicitly rejected with a supported full-repair path. Depends on U5.

## Milestone 3 — Expand topology and schema operations

**Exit criteria.** The support matrix identifies the safe subset of topology and schema operations for each upgrade phase, and the tests prove convergence through retries and faults within that subset.

### U7. Add nodes, decommission live nodes and remove dead nodes

Develop and qualify three distinct paths. Enroll target-version joining nodes at the compatibility floor, stream safely, and preserve pending range routing. Verify that decommission keeps enough live replicas and that dead-node removal can reconstruct all affected ranges. Prove read/write placement intersection subject to the operation’s consistency-level contract. Serialize operations on overlapping ranges and guard the CMS handoff against outstanding changes.

**Done when** each supported operation converges on one membership and replica placement and maintains the declared availability under foreground traffic. A retry, abort, insufficient coverage or stale view cannot leave ownership partially committed. Validate gossip-backed and CMS-backed paths separately. Depends on U2–U5.

### U8. Allow schema changes understood by both versions

Define a statement-and-option allowlist, starting with common table creation and non-placement-changing additive changes. Prove that all coordinators and replicas apply the same schema semantics and that prepared statements recover after schema changes. Fence incompatible schema features on every entry point, including old coordinators. Evaluate destructive DDL, replication changes, indexes and materialized views as separate extensions, with replication changes subject to the topology and repair protections.

**Done when** allowed changes converge before dependent operations proceed, and disallowed changes fail before any schema mutation. Race schema propagation against network partitions, repairs and CMS initialization. Depends on U2 and U3, plus U7 for placement-changing DDL.

## Milestone 4 — Qualify the operator workflow

**Exit criteria.** Operators can preflight, pause, recover, resume and finalize a rolling upgrade from a tested runbook. Release claims match the published support matrix and the evidence in the test plan.

### U9. Expose upgrade status, repair risk and recovery steps

Expose versions, the current and requested compatibility baselines, the committed activation epoch, each member’s readiness and applied epoch, blockers, replacement and streaming progress, and the oldest repair coverage per table and range. Alert before the remaining grace budget falls below the time needed to recover and finish repair. Document preflight, node failure, return of a stale node, pause and resume, rollback boundaries, and finalization. Describe the required response when a replica or CMS quorum is lost.

**Done when** an operator can identify an impending repair deadline and the blocking or failed participant, recover a test cluster using the runbook, and verify when it is safe to finalize. Start with U2. Finish the recovery workflow with U4–U6 and add the U7–U8 paths as they qualify.

### U10. Run release qualification and a production-shaped soak

Automate the [test plan](UPGRADE_EXPERIENCE_TEST_PLAN.md) using targeted unit tests, version-aware distributed tests, deterministic fault coverage and a multi-DC soak with representative data and load. Capture outcomes by source/target pair, phase, operation and scenario. Use the smallest supported scope that meets the recovery gate and qualify broader operations individually.

**Done when** correctness, repair deadlines, availability and rollout recovery meet the agreed release thresholds, and the evidence can be reproduced from pinned artifacts, configuration and seeds. Start harness work with U1. Qualify emergency recovery after U4–U6 and U9. Close the full milestone after the claimed U7–U8 operations pass.

## Related Apache Cassandra Jira issues

Jira states were checked on 2026-12-03 in the [Apache Cassandra project](https://issues.apache.org/jira/browse/CASSANDRA). The proposed disposition applies to the version pairs and operations this roadmap qualifies. Before treating an issue as superseded upstream, link the implementation and test results, check whether the original use cases are covered, and ask the Cassandra maintainers to review any remaining scope.

### Open requests that overlap the roadmap

| Jira state | Request | Proposed disposition | Issue |
| --- | --- | --- | --- |
| Open | Run repair across mixed major versions | **Implement under U5 and U6.** This is the existing upstream request for repairing a large cluster during a paused rollout. Track full and incremental repair support explicitly because they can qualify at different times. | [CASSANDRA-7530](https://issues.apache.org/jira/browse/CASSANDRA-7530) |
| Open | Stream between different protocol versions | **Implement the supported subset under U3, U4, U5 and U7.** Verify both directions for replacement, repair and topology changes. General streaming compatibility remains broader if a use case or version pair falls outside those tests. | [CASSANDRA-8110](https://issues.apache.org/jira/browse/CASSANDRA-8110) |
| Open | Allow schema changes during mixed-version operation | **Implement the supported subset under U8.** Start with common creates and additive changes. Keep other statement types and version pairs visible as remaining work. | [CASSANDRA-6038](https://issues.apache.org/jira/browse/CASSANDRA-6038) |
| Open | Fail repair whenever the cluster has mixed versions | **Supersession candidate for qualified repairs.** U2, U5 and U6 would admit proven repair combinations and reject unsupported ones before starting repair. The rejection behavior still protects participants with incompatible protocols. | [CASSANDRA-9078](https://issues.apache.org/jira/browse/CASSANDRA-9078) |
| Open | Ignore mixed-mode repair requests on older releases | **Historical context for U5.** The request targets 3.11.x. The new path still needs a clear rejection for unsupported requests on the version pairs in this roadmap. | [CASSANDRA-16863](https://issues.apache.org/jira/browse/CASSANDRA-16863) |
| Open | Give operators a way to disable schema changes, repairs and topology operations during upgrades | **Partial supersession candidate.** U2, U5, U7 and U8 could replace the blanket freeze for qualified paths. Review the separate need for an operator-controlled freeze, including on older coordinators. | [CASSANDRA-11801](https://issues.apache.org/jira/browse/CASSANDRA-11801) |
| Needs Committer | Add an operator guardrail for DDL and DCL | **Evaluate for U2 and U8.** Reuse a source-side DDL fence if it ships in a supported 5.0 patch and covers the required command paths. General administrative freezes and DCL remain separate use cases. | [CASSANDRA-19556](https://issues.apache.org/jira/browse/CASSANDRA-19556) |
| Open | Implement transactional table truncation | **Keep separate from the initial U8 allowlist.** Use it as a case for fencing unsupported destructive operations and coordinate any later work to allow truncation during an upgrade. | [CASSANDRA-19130](https://issues.apache.org/jira/browse/CASSANDRA-19130) |
| Open | Forward writes during same-address replacement | **Qualify under U4.** Verify how writes arriving during streaming reach the replacement and when it becomes eligible to serve reads. Consider the issue covered only if its write-forwarding contract is met in the applicable replacement paths. | [CASSANDRA-12344](https://issues.apache.org/jira/browse/CASSANDRA-12344) |
| Triage Needed | Read otherwise supported SSTable versions under a lower write compatibility setting | **Evaluate under U3.** Test read support separately from the configured write format, including existing files, downgrade, and incoming streams. The original report concerns the 5.0 compatibility setting for 4.x. | [CASSANDRA-19012](https://issues.apache.org/jira/browse/CASSANDRA-19012) |
| Triage Needed | Avoid schema divergence or broken startup after mixed-version DDL | **Use the failure patterns in U1 and U8.** Test that each allowlisted change reaches both versions and each unsupported change is rejected before any local write. The 4.1 → 5.0 startup report remains outside this roadmap’s source-version scope. | [CASSANDRA-21445](https://issues.apache.org/jira/browse/CASSANDRA-21445), [CASSANDRA-21446](https://issues.apache.org/jira/browse/CASSANDRA-21446) |
| In Progress | Preserve unqualified prepared statements through upgrades | **Track under U8 and U10 as a separate client regression.** Exercise prepared statements with the current keyspace set across coordinator restarts and schema changes. | [CASSANDRA-20350](https://issues.apache.org/jira/browse/CASSANDRA-20350) |
| Triage Needed | Reduce the number of restarts in the 4.x → 5.x procedure | **Use as prior art for U2 and U9.** A durable finalization step could reduce extra restarts in the proposed workflow. The original 4.x → 5.x procedure requires its own change and verification. | [CASSANDRA-20895](https://issues.apache.org/jira/browse/CASSANDRA-20895) |
| Triage Needed | Support mixed patch levels and downgrade in JVM upgrade tests | **Reuse or extend under U10.** Pin the minimum and latest source patches and test same-disk rollback where supported. The general test harness request has use cases beyond this roadmap. | [CASSANDRA-17045](https://issues.apache.org/jira/browse/CASSANDRA-17045) |

### Fixed issues and historical reports

| Jira resolution | Prior work or report | Roadmap use | Issue |
| --- | --- | --- | --- |
| Fixed | Deliver transactional cluster metadata, check transformations by metadata version, and reject joining nodes that cannot read the metadata log | U2, U4 and U7 reuse the existing CMS compatibility and admission controls. Exercise them with old binaries during bootstrap, replacement and finalization. | [CASSANDRA-18330](https://issues.apache.org/jira/browse/CASSANDRA-18330), [CASSANDRA-21043](https://issues.apache.org/jira/browse/CASSANDRA-21043), [CASSANDRA-21174](https://issues.apache.org/jira/browse/CASSANDRA-21174) |
| Fixed | Handle stale or duplicate gossip identities and defer CMS keyspace creation until initialization | U2 and U4 exercise stale membership and validate the gossip state used at the handoff before admitting new metadata mutations. | [CASSANDRA-20483](https://issues.apache.org/jira/browse/CASSANDRA-20483), [CASSANDRA-21477](https://issues.apache.org/jira/browse/CASSANDRA-21477) |
| Fixed | Block incompatible streaming during upgrades and fix streaming across compatibility settings | U3 preserves rejection for incompatible streams and adds positive coverage for newly qualified paths. Reuse the compatibility mode introduced for extended TTLs when testing on-disk and wire encodings. | [CASSANDRA-10619](https://issues.apache.org/jira/browse/CASSANDRA-10619), [CASSANDRA-19126](https://issues.apache.org/jira/browse/CASSANDRA-19126), [CASSANDRA-14227](https://issues.apache.org/jira/browse/CASSANDRA-14227) |
| Fixed | Report mixed-version repair failures, test the rejection, and pause Auto Repair when mixed major versions are detected | U5 and U6 keep the unsupported-participant checks and add success cases for qualified pairs. Use the existing scheduler and repair metrics in U6 and U9 to report coverage and the grace budget. | [CASSANDRA-13944](https://issues.apache.org/jira/browse/CASSANDRA-13944), [CASSANDRA-16244](https://issues.apache.org/jira/browse/CASSANDRA-16244), [CASSANDRA-20048](https://issues.apache.org/jira/browse/CASSANDRA-20048), [CASSANDRA-19918](https://issues.apache.org/jira/browse/CASSANDRA-19918), [CASSANDRA-20581](https://issues.apache.org/jira/browse/CASSANDRA-20581) |
| Fixed | Avoid re-bootstrapping an already bootstrapped node with replacement arguments and check liveness when admitting a replacement | U4 tests restart with retained replacement configuration and verifies admission against live and definitively failed nodes. | [CASSANDRA-21634](https://issues.apache.org/jira/browse/CASSANDRA-21634), [CASSANDRA-17805](https://issues.apache.org/jira/browse/CASSANDRA-17805) |
| Fixed | Preserve data on resumed bootstrap or decommission, clean up incremental repair state after range movement, and block decommission of nodes in an active CMS reconfiguration | U6 and U7 reproduce these failure paths. Check whether the fixes set a minimum patch requirement for any supported source-version operation. | [CASSANDRA-16290](https://issues.apache.org/jira/browse/CASSANDRA-16290), [CASSANDRA-20877](https://issues.apache.org/jira/browse/CASSANDRA-20877), [CASSANDRA-21591](https://issues.apache.org/jira/browse/CASSANDRA-21591) |
| Won’t Fix | Older releases failed to bootstrap or replace nodes during an upgrade, or resurrected deletes when streaming outlasted grace | U4 and U7 use these as failure scenarios for 5.0 and later. Include a replacement blocked by schema disagreement and a deletion during interrupted range streaming that approaches the grace deadline. | [CASSANDRA-6560](https://issues.apache.org/jira/browse/CASSANDRA-6560), [CASSANDRA-16732](https://issues.apache.org/jira/browse/CASSANDRA-16732), [CASSANDRA-15327](https://issues.apache.org/jira/browse/CASSANDRA-15327) |
| Fixed | Correct the CMS upgrade tests for the 6.0 → 7.0 edge | U10 can reuse the CMS assertions after initialization in the direct 5.0 → trunk tests. | [CASSANDRA-21326](https://issues.apache.org/jira/browse/CASSANDRA-21326) |
