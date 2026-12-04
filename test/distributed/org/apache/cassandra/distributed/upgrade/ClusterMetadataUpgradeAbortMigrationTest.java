/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.cassandra.distributed.upgrade;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import org.junit.Test;

import org.apache.cassandra.distributed.Constants;
import org.apache.cassandra.distributed.api.Feature;
import org.apache.cassandra.distributed.api.NodeToolResult;
import org.apache.cassandra.distributed.shared.NetworkTopology;
import org.apache.cassandra.net.Verb;

public class ClusterMetadataUpgradeAbortMigrationTest extends UpgradeTestBase
{
    @Test
    public void upgradeLostNotifyTest() throws Throwable
    {
        new UpgradeTestBase.TestCase()
        .nodes(3)
        .withNodeIdTopology(NetworkTopology.singleDcNetworkTopology(3, "dc0", "rack0"))
        .nodesToUpgrade(1, 2, 3)
        .withConfig((cfg) -> cfg.with(Feature.NETWORK, Feature.GOSSIP)
                                .set(Constants.KEY_DTEST_FULL_STARTUP, true))
        .singleUpgradeToCurrentFrom(v50)
        .setup((cluster) -> {
            cluster.schemaChange(withKeyspace("ALTER KEYSPACE %s WITH replication = {'class': 'SimpleStrategy', 'replication_factor':2}"));
            cluster.schemaChange("CREATE TABLE " + KEYSPACE + ".tbl (pk int, ck int, v int, PRIMARY KEY (pk, ck))");
        })
        .runAfterClusterUpgrade((cluster) -> {
            try (UpgradeBaselineObservation observation = new UpgradeBaselineObservation(cluster))
            {
                List<Map<String, Object>> interrupted = new ArrayList<>();
                observation.put("interrupted_handoff", interrupted);
                cluster.filters().verbs(Verb.TCM_INIT_MIG_RSP.id,
                                        Verb.TCM_ABORT_MIG.id).drop();
                NodeToolResult first = cluster.get(1).nodetoolResult("cms", "initialize");
                interrupted.add(UpgradeBaselineObservation.describe(first));
                first.asserts().failure();
                cluster.filters().reset();
                // It was already cleared on node 1.
                NodeToolResult firstAbort = cluster.get(1).nodetoolResult("cms", "abortinitialization", "--initiator", "127.0.0.1");
                interrupted.add(UpgradeBaselineObservation.describe(firstAbort));
                firstAbort.asserts().failure();
                // Node 2 still needs to abort the original initialization.
                NodeToolResult secondAbort = cluster.get(2).nodetoolResult("cms", "abortinitialization", "--initiator", "127.0.0.1");
                interrupted.add(UpgradeBaselineObservation.describe(secondAbort));
                secondAbort.asserts().success();

                NodeToolResult retry = cluster.get(1).nodetoolResult("cms", "initialize");
                observation.command(retry);
                retry.asserts().success();
                observation.result("verified_success", "CMS initialized after clearing the interrupted handoff");
            }
        }).run();
    }
}
