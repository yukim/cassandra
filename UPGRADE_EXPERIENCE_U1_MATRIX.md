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

# U1 mixed-version compatibility matrix

This baseline targets the direct Cassandra 5.0 to 7.0-SNAPSHOT rolling upgrade. Use 5.0.9 as the latest released patch and 5.0.0 as the earliest release to probe. The tags resolve to `b5f2a54210d541339c2e7c17a794195cac0e67c2` and `186272edca920c757b91bf95c2392bafa1a38d72`, respectively. The target production code is `c2f29c3c018b0367233ddb7fe9cfdf049e8b9c95` with Accord at `fc4a76988033efefa9f05fe4e06a6cd10fa83ce6`. Temurin 17.0.21.1 and Ant 1.10.15 built both released fixtures and the target. [Apache Cassandra releases](https://cassandra.apache.org/_/download.html)

The [92-case manifest](.build/upgrade-baseline.json) gives each case its selector, phase, binary roles, compatibility setting, topology, seed, code path and evidence requirements. The first targeted run established that the CMS abort-and-retry smoke case succeeded on 5.0.9. The replacement smoke case failed in the observation hook and the vnode probes skipped because their token supplier selected one token. The corrected runs use a token supplier that honors the requested layout and inspect release classes directly in each node's classloader. The manifest now includes four protocol-12 probes prompted by the observed default settings.

## Runtime observations

The corrected runs share target fixture SHA-256 `3f3a33fdbdecc86b2843086ecfd6985b6f3205b3e6428ca7026d346201ee2712`. Each version pair exercised all 83 runnable cases, including the two process probes. Each report includes the same nine deferred combinations and records the status of incomplete attempts. [5.0.0 matrix JSON](test/upgrade-baseline-results/5.0.0/matrix.json) · [5.0.0 matrix CSV](test/upgrade-baseline-results/5.0.0/matrix.csv) · [5.0.9 matrix JSON](test/upgrade-baseline-results/5.0.9/matrix.json) · [5.0.9 matrix CSV](test/upgrade-baseline-results/5.0.9/matrix.csv)

The matrices and fixture identities are stored in `test/upgrade-baseline-results/`. Each attempt's `evidence` path is relative to its matrix directory and points into the original run archives under `build/upgrade-baseline/`. Those local archives hold the fixture jars, commands, observations, test reports and node logs. A fresh checkout can use the committed matrices with `--baseline` and regenerate raw evidence with the rerun procedure below.

| Released fixture | SHA-256 |
| --- | --- |
| `dtest-5.0.0.jar` | `f24eac276c5bc99f0ed581a77c96c64710554e15e53186542ce39f6e254277ac` |
| `dtest-5.0.9.jar` | `af6ef5d1017034535157b18cce1b873d67035d3508102b155a2a24d9125054c9` |

| Disposition | 5.0.0 | 5.0.9 |
| --- | ---: | ---: |
| Observed, including verified successes, explicit rejections and recorded timeouts | 73 | 70 |
| Apparent success with divergent schema | 4 | 4 |
| Unsafe failure with changed ring state | 4 | 4 |
| Unverified qualification, including nine deferred combinations | 11 | 13 |
| Inconsistent across attempts | 0 | 1 |

| Operation | Observed behavior |
| --- | --- |
| Reads and writes | Both 5.0.0 and 5.0.9 passed the all-source control and the 50/50 sample through both coordinator binaries. The all-target traffic controls passed before and after CMS initialization. The cases check the sampled writes on every owning replica. Dedicated cases compare ordinary TTL expiry and partition deletes on the owning replicas. |
| Replacement startup smoke | The older and latest source patches both passed same-address startup followed by CMS initialization. This case retains the fixture disk. The separate disk-loss tests exercise fresh startup and replica recovery. |
| Same-address replacement after disk loss | The 5.0.0 mixed cluster hit the JVM startup deadline after loss of a source or target node, including the mixed `CASSANDRA_4` and single-token probes. The 5.0.9 mixed cluster reproduced the disk-loss timeout in both compatibility modes tested. The 5.0.0 source control and initialized CMS controls passed their replica and ownership checks. The 5.0.9 source control had both a verified success and a rejection at the seed check. [5.0.0 matrix](test/upgrade-baseline-results/5.0.0/matrix.json) |
| Create table from a source coordinator | Both released source patches returned success. The source replicas showed the table and the target replicas did not. The all-source 5.0.9 control converged. Any mandatory source-side fence needs an additional change beyond these two release fixtures. |
| Add a column | The mixed source coordinator on both released patches returned success and left the new column visible only on the source nodes. The target coordinator rejected the request in gossip mode. The homogeneous source and initialized target controls converged on 5.0.9. |
| Create table from a target coordinator in gossip mode | The 5.0.9 mixed case and the all-target gossip control rejected the schema transformation and every node's schema check stayed unchanged. |
| Bootstrap | The target timed out during discovery when joining a mixed gossip cluster on either source patch. The surviving views stayed unchanged. Bootstrap also timed out in the all-target gossip control for both pairs. It passed in the all-source and initialized CMS controls. [5.0.0 matrix](test/upgrade-baseline-results/5.0.0/matrix.json) · [5.0.9 matrix](test/upgrade-baseline-results/5.0.9/matrix.json) |
| Decommission and dead-node removal on a target coordinator | The mixed gossip cluster rejected decommission at the migration guard and rejected removal at the gossip commit guard. The observed surviving placement views stayed unchanged. |
| Decommission on a source coordinator | The source controls completed. In mixed mode on both patches the legacy streaming factory cast the incompatible handshake result to a success result and the command failed. The immediate post-failure checks showed the subject as `Leaving` on both source nodes while both target nodes still showed it as `Normal`. This is an unsafe failure in the sampled layout. [5.0.9 streaming factory](https://github.com/apache/cassandra/blob/cassandra-5.0.9/src/java/org/apache/cassandra/streaming/async/NettyStreamingConnectionFactory.java) |
| Dead-node removal on a source coordinator | The homogeneous source and initialized target controls completed. In the mixed cluster on both patches, removal exceeded its 90-second command deadline. The source coordinator showed the dead node as `Leaving` while the target nodes showed it as `Normal`. The matrix records the changed placement view as an unsafe failure. |
| Repair across mixed replicas with protocol 12 and 14 | The default 5.0 fixtures report `CASSANDRA_4` and protocol 12. The target reports protocol 14 under both `NONE` and `CASSANDRA_5`. Full repair rejected from both coordinator roles in the default mixed configuration. Target incremental repair also rejected with `CASSANDRA_5`. The sampled replica comparisons retained their seeded divergence. |
| Repair across mixed replicas with both binaries on protocol 12 | Full repair converged from both coordinator roles on 5.0.0 and 5.0.9 when the target ran `CASSANDRA_4`. Target incremental repair converged and the sampled sessions finalized on both patches. Each 5.0.0 repair case passed twice. Every success includes the requested range, observed participants, and direct comparison of the seeded rows. The earliest 5.0 release supports this sampled path. Complete cluster repair coverage and compatibility with data outside the `CASSANDRA_4` envelope still need qualification. |
| Process replacement after disk loss | With either source patch, the fresh same-address target process in `CASSANDRA_5` reached the discovery loop but missed the native startup deadline. The remaining 5.0 peer logged unknown verb 813, which is `TCM_DISCOVER_REQ` on the target. After stopping the failed replacement, the healthy peers still reported no normal owner at that address and returned all sampled data at `LOCAL_QUORUM`. |
| Process CMS handoff | External `nodetool cms initialize` rejected the 50/50 cluster because it still included 5.0 nodes. After upgrading the remaining nodes, the command succeeded and all four targets reported an initialized service state. Both process probes reproduced their outcomes twice per pinned pair. |

The last tested handoff recovery point was an interrupted election before CMS initialization. The in-JVM smoke case dropped election replies and abort messages, then cleared the interrupted election from a node that still held it and successfully retried initialization. The process probe reached the next boundary when the rollout finished and `nodetool cms initialize` succeeded. Binary rollback on the same disks, including the first incompatible metadata or data write, remains to be qualified in U2 and U3.

Three early 5.0.9 runs ended with an abnormal forked JVM exit before an operation result could be classified. The later runs with a startup deadline recorded matching operation timeouts for bootstrap and for replacement in `CASSANDRA_4` and `CASSANDRA_5`. The matrix preserves the original attempts and their unverified qualification status alongside the bounded results.

Four attempts of `u1-full-repair-mixed-target-c5-single-token`, two per released patch, reported command rejection. The target's repair callback also attempted to fail an already completed promise, so JUnit failed all four attempts. The matrix preserves the operation rejection and the failed qualification separately. [Repair callback](src/java/org/apache/cassandra/service/ActiveRepairService.java)

One 5.0.0 attempt of `u1-replace-mixed-source` stopped when a surviving node failed to see the lost replica as `Down` by the readiness deadline. Three other attempts reached replacement startup and recorded a timeout. The matrix retains the pre-start failure and its missing postconditions.

In the 5.0.9 source-only replacement control `u1-replace-source`, the rejected startup received a seed response during the gossip shadow round and later failed `seenAnySeed()` in legacy `StorageService.bootstrap`. Two fresh retries passed the startup, ownership and data checks. The matrix flags the control as inconsistent.

## Behavior to reproduce

The common layout is four nodes in one DC at RF 3. The source and target controls run independently. In the 50/50 phase, nodes 1 and 2 run target and nodes 3 and 4 run source. Each coordinator role has a separate run with default settings and with `CASSANDRA_5` applied to the target nodes. Target bootstrap and replacement are startup operations. In those rows the coordinator column identifies the live observer and the Java test records the joining binary separately. Three single-token probes supplement the vnode layout.

The mixed startup cases exercise a joining target binary, including one that replaces a lost source replica. A 5.0 binary joining an already mixed ring through `StorageService` has separate admission and propagation behavior and remains unverified here. The 5.0 homogeneous controls exercise the legacy startup path. [5.0.9 StorageService](https://github.com/apache/cassandra/blob/cassandra-5.0.9/src/java/org/apache/cassandra/service/StorageService.java)

| Cases | Code evidence and disposition |
| --- | --- |
| `u1-traffic-*`, `u1-ttl-delete-*` | The normal request path uses internode messaging negotiation. Exercise writes at ALL, reads at LOCAL_QUORUM and direct replica checks. Ordinary TTL and deletes have dedicated checks. Neither client operations nor storage format compatibility are qualified by the inspected code. [StorageProxy](src/java/org/apache/cassandra/service/StorageProxy.java) · [MessagingService](src/java/org/apache/cassandra/net/MessagingService.java) |
| `u1-replace-smoke`, `u1-replace-*` | A target node already known at the same address can bypass registration after gossip discovery. `Startup` has a same-address replacement branch for an existing joined identity and `ReplaceSameAddress` streams from surviving replicas. That path also warns about writes during replacement. The existing smoke test exercises startup and CMS initialization. The new disk-loss cases check sampled replica data, tokens and host IDs with an old or target failed node. A compatible target-side startup or streaming change is a candidate if source peers need no new behavior. [Register](src/java/org/apache/cassandra/tcm/transformations/Register.java) · [Startup](src/java/org/apache/cassandra/tcm/Startup.java) · [ReplaceSameAddress](src/java/org/apache/cassandra/tcm/sequences/ReplaceSameAddress.java) |
| `u1-bootstrap-*` | A fresh target join uses registration and `PrepareJoin`. Gossip mode cannot commit transformations. The initialized CMS also applies registration's serialization version floor. The preexisting join-ring smoke case shows a separate nonjoining startup followed by an explicit join after CMS initialization. Source bootstrap uses the 5.0 startup procedure, which remains a candidate pending tests. [GossipProcessor](src/java/org/apache/cassandra/tcm/migration/GossipProcessor.java) · [Register](src/java/org/apache/cassandra/tcm/transformations/Register.java) · [Join-ring smoke](test/distributed/org/apache/cassandra/distributed/upgrade/ClusterMetadataUpgradeJoinRingTest.java) |
| `u1-decommission-*`, `u1-remove-dead-*` | Target decommission rejects a migrating or gossip-backed cluster at the entry point. Target removal checks that the endpoint is dead, then uses `PrepareLeave` and reaches the gossip commit guard. Both legacy 5.0 entry points work through the old topology machinery. Test their mixed-version outcomes before assuming they can be supported using the source coordinator. Source-side work is required for a cluster-wide fence if a source command can mutate before rejecting. [SingleNodeSequences](src/java/org/apache/cassandra/tcm/sequences/SingleNodeSequences.java) · [5.0.9 StorageService](https://github.com/apache/cassandra/blob/cassandra-5.0.9/src/java/org/apache/cassandra/service/StorageService.java) |
| `u1-full-repair-*`, `u1-incremental-repair-*`, `u1-source-protocol13` | Repair prepare requires the exact current protocol on both released source and target binaries. Normal internode messaging can negotiate across versions. The source chooses protocol 12 below the 5.0 storage floor and 13 otherwise. The target chooses 12 below that floor and 14 otherwise. The tested protocol-12 path covers the legacy source default. A source already using protocol 13 needs a separately qualified path compatible with its data. Changes executed only by an older coordinator need a compatible source release if target-side negotiation cannot preserve its existing codec. An all-source replica range may have a legacy coordinator route and needs its own coverage case. [Target PrepareMessage](src/java/org/apache/cassandra/repair/messages/PrepareMessage.java) · [5.0.9 PrepareMessage](https://github.com/apache/cassandra/blob/cassandra-5.0.9/src/java/org/apache/cassandra/repair/messages/PrepareMessage.java) |
| `u1-create-table-*`, `u1-add-column-*` | `Schema.submit` commits `AlterSchema` via CMS and hits the gossip guard on a target coordinator. The target schema push handler logs and drops legacy pushes. A 5.0 coordinator applies local schema and pushes only to peers with a known matching protocol. A command can therefore appear successful while schema differs. A target-side propagation bridge needs to preserve the old wire contract. Requiring the released source to reject a local operation before mutation would need a source-side fence. [Schema](src/java/org/apache/cassandra/schema/Schema.java) · [SchemaPushVerbHandler](src/java/org/apache/cassandra/schema/SchemaPushVerbHandler.java) · [5.0.9 MigrationCoordinator](https://github.com/apache/cassandra/blob/cassandra-5.0.9/src/java/org/apache/cassandra/schema/MigrationCoordinator.java) |
| `u1-abort-cms-smoke`, `u1-process-cms`, `u1-mixed-initialized-cms` | The election checks participating responses and metadata agreement. Omitting endpoints can change the election's participants and warrants a separate admission test. The in-JVM smoke drops migration replies and abort messages, clears the interrupted election and retries. The process probe exercises the shipped `cms initialize` command with legacy peers present and after upgrading all replicas. [Election](src/java/org/apache/cassandra/tcm/migration/Election.java) |
| `u1-format-streaming` | Production server streaming accepts only its active stream protocol. The receiver separately interprets the entire-file or section stream header and the associated SSTable format. A target compatibility mode that selects a 5.x SSTable version does not select the 5.x wire protocol. Bidirectional formats and fallbacks remain U3 work. [MessagingService](src/java/org/apache/cassandra/net/MessagingService.java) · [CassandraOutgoingFile](src/java/org/apache/cassandra/db/streaming/CassandraOutgoingFile.java) · [CassandraIncomingFile](src/java/org/apache/cassandra/db/streaming/CassandraIncomingFile.java) |

The sampled protocol-12 repair path works beginning with 5.0.0. A minimum 5.0 patch for the full operating contract depends on the eventual fault, placement and format qualifications. Both source fixtures permit the tested legacy DDL to commit locally during the mixed phase, so a fence that rejects it before local mutation remains a source-side proposal. The mixed source topology failures give a second reason to investigate source-side fencing. Matching the repair protocol can be done with the existing target setting for protocol-12 sources. Protocol-13 sources, two-DC placement, different-address and interrupted replacement, mixed initialized CMS admission, repair faults and additional DDL have separate unverified rows with their code paths.

The repair results identify a shared-protocol path for the requests to support mixed repair and to reject unsafe scheduled repair. Operators still need evidence for every required range before relying on the procedure. The source decommission stream failure is evidence for cross-version streaming work. The earlier compatibility-setting fix is relevant prior work within the 5.0 release line. [CASSANDRA-7530](https://issues.apache.org/jira/browse/CASSANDRA-7530) · [CASSANDRA-9078](https://issues.apache.org/jira/browse/CASSANDRA-9078) · [CASSANDRA-8110](https://issues.apache.org/jira/browse/CASSANDRA-8110) · [CASSANDRA-19126](https://issues.apache.org/jira/browse/CASSANDRA-19126)

The source DDL split is evidence for schema propagation and pre-mutation fencing. The CMS handoff provides an admission baseline alongside prior metadata-log compatibility work. The disk-loss timeout occurs during discovery, before the case can exercise forwarding writes during replacement. [CASSANDRA-6038](https://issues.apache.org/jira/browse/CASSANDRA-6038) · [CASSANDRA-19556](https://issues.apache.org/jira/browse/CASSANDRA-19556) · [CASSANDRA-21174](https://issues.apache.org/jira/browse/CASSANDRA-21174) · [CASSANDRA-12344](https://issues.apache.org/jira/browse/CASSANDRA-12344) · [Roadmap Jira review](UPGRADE_EXPERIENCE_PLAN.md#related-apache-cassandra-jira-issues)

## Rerun

Use a common 11 or 17 JDK with `javac`, Ant and the approved build dependencies. Build the 5.0 fixture with `ant -Drelease=true dtest-jar` at its release tag so the binary reports a release version. Check the source fixture's SHA-256 against the exact file to be used. Start with the two smoke cases, then omit `--case` to execute every selected matrix combination. The runner defaults to two fresh attempts per case. It builds the target snapshot once with `ant dtest-jar` when `--target` is omitted and archives the fixture pair for replay.

```bash
.build/run-upgrade-baseline.py \
  --source /absolute/fixtures/dtest-5.0.9.jar \
  --source-sha256 "$U1_SOURCE_SHA256" \
  --source-revision b5f2a54210d541339c2e7c17a794195cac0e67c2 \
  --out build/upgrade-baseline/5.0.9-smoke \
  --case u1-replace-smoke --case u1-abort-cms-smoke
```

For replay from the same target checkout, supply `--target` pointing to the archived `dtest-7.0.jar` and `--target-sha256` from the original run. Each archive includes fixture checksums, build logs, selectors, command arguments, JUnit XML, operation observations and node logs. Keep outcomes from the two attempts together when they disagree. Add an expected result to the manifest after reviewing the observations. The fixture identity stores the checkout commit and the archive captures tracked changes to it.

To regenerate the reports from a finished archive after changing the collector, run `.build/run-upgrade-baseline.py --collect /absolute/results`.

Combine completed selections for the same pinned fixture pair with `--combine /absolute/run-1 --combine /absolute/run-2 --out /absolute/matrix`. The combined reports include the full manifest, point to the original evidence, and keep any unattempted rows visible. Keep each source patch and target artifact pair in its own report.

Add `--baseline /absolute/reviewed/matrix.json` to the combine command to compare new observations with reviewed ones. The comparison requires the same pinned source and case inputs. It preserves the target identity from each matrix so the same checks can be applied to a later target revision.

Discovery and comparison write both matrix formats before returning the qualification status. Expect exit code 1 when a required operation fails, lacks valid evidence or differs from the reviewed baseline.

For process cases, use cassandra-dtest commit `7d8aaaace3115d06f1de263b6d038c1bacf8b721` and CCM commit `18b4dcffdced4b3183dd99a22c78e4b4d567c697`. The Podman runs used `docker.io/apache/cassandra-testing-ubuntu2004-java11-w-dependencies` at amd64 digest `sha256:ca92c0f47ac89f65d3a00c1eeb9bbd688e699afeeb3a26afb14dcbab94871649` with the same Temurin JDK as the JVM tests. The image's Python at `/home/cassandra/env3.11/bin/python` provided pytest 7.0.1 and Cassandra driver 3.24.0.

| Process distribution | SHA-256 of its Cassandra server jar |
| --- | --- |
| 5.0.0 | `c6f692379f5ef52538de91539a4570e66dfa4e3d3aa2b3fe35a3ed0e266f2e96` |
| 5.0.9 | `0c9d074bbde4dd9d73ebf6c9b165813d72fc1f10037fc81decb91f9e0c112790` |
| 7.0-SNAPSHOT | `785a404263e12eee8fd62ad085242a9ab0d32ff6c6e8509b1095ebee5aeb1f0d` |

Copy `.build/upgrade_baseline_process_test.py` into the cassandra-dtest checkout root. From that directory, put the pinned CCM checkout on `PYTHONPATH` and set `U1_PYTHON` to the test interpreter if needed. Export `U1_SOURCE_DIST` and `U1_TARGET_DIST` with the paths to the local executable distributions and `U1_SOURCE_REVISION` and `U1_TARGET_REVISION` with their commit IDs. Export `U1_SOURCE_RELEASE` for a patch other than 5.0.9. Run both selectors into the same new directory named by `U1_PROCESS_RESULTS` for each attempt.

```bash
: "${U1_PROCESS_RESULTS:?Set this to a new process results directory}"
export U1_PROCESS_RESULTS
export CASS_DRIVER_NO_EXTENSIONS=true CASS_DRIVER_NO_CYTHON=true
export CCM_MAX_HEAP_SIZE=512M CCM_HEAP_NEWSIZE=128M
for selector in \
  'u1-process-replace:test_replacement_after_abrupt_loss' \
  'u1-process-cms:test_cms_from_nodetool'
do
  case_dir="$U1_PROCESS_RESULTS/${selector%%:*}"
  mkdir -p "$case_dir"
  pytest_status=0
  "${U1_PYTHON:-python3}" -m pytest "upgrade_baseline_process_test.py::TestUpgradeBaselineProcess::${selector#*:}" \
    --cassandra-dir="$U1_SOURCE_DIST" --junitxml="$case_dir/pytest.xml" \
    >"$case_dir/pytest.stdout" 2>"$case_dir/pytest.stderr" || pytest_status=$?
  printf '%s\n' "$pytest_status" >"$case_dir/pytest.exit"
done
```

The process tests create their own evidence directories beneath `U1_PROCESS_RESULTS`. Pass each attempt directory to the matrix runner with `--process-results`. It checks the exact pytest selector and correlates the recorded release and distribution revision with the JVM fixture pair. [cassandra-dtest revision](https://github.com/apache/cassandra-dtest/commit/7d8aaaace3115d06f1de263b6d038c1bacf8b721) · [CCM revision](https://github.com/apache/cassandra-ccm/tree/18b4dcffdced4b3183dd99a22c78e4b4d567c697)
