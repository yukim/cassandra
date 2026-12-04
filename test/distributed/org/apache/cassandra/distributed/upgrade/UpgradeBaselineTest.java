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

import java.net.InetAddress;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.function.BooleanSupplier;
import java.util.stream.Collectors;

import org.junit.Assume;
import org.junit.Test;

import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.dht.Murmur3Partitioner;
import org.apache.cassandra.distributed.Constants;
import org.apache.cassandra.distributed.UpgradeableCluster;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.distributed.api.Feature;
import org.apache.cassandra.distributed.api.IInstance;
import org.apache.cassandra.distributed.api.IInstanceConfig;
import org.apache.cassandra.distributed.api.IInvokableInstance;
import org.apache.cassandra.distributed.api.IUpgradeableInstance;
import org.apache.cassandra.distributed.api.NodeToolResult;
import org.apache.cassandra.distributed.api.TokenSupplier;
import org.apache.cassandra.distributed.shared.ClusterUtils;
import org.apache.cassandra.distributed.shared.ClusterUtils.RingInstanceDetails;
import org.apache.cassandra.distributed.shared.NetworkTopology;
import org.apache.cassandra.distributed.shared.Versions;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.repair.consistent.ConsistentSession.State;
import org.apache.cassandra.service.StorageService;
import org.apache.cassandra.tcm.ClusterMetadataService;
import org.apache.cassandra.utils.ByteBufferUtil;

import static org.apache.cassandra.distributed.upgrade.UpgradeBaselineObservation.address;
import static org.apache.cassandra.distributed.upgrade.UpgradeBaselineObservation.nodeClass;
import static org.apache.cassandra.distributed.upgrade.UpgradeBaselineObservation.setting;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

public class UpgradeBaselineTest extends UpgradeTestBase
{
    private static final String TABLE = KEYSPACE + ".baseline";
    private static final String SELECT = "SELECT c, v FROM " + TABLE + " WHERE k=?";
    private static final String INSERT = "INSERT INTO " + TABLE + " (k, c, v) VALUES (?, ?, ?) USING TIMESTAMP ?";
    private static final int RF = 3;
    private static final int KEYS = 12;
    private static final long TIMESTAMP = 1700000000000000L;
    private static final int REPAIR_TIMEOUT_SECONDS = 90;
    private static final int JOIN_TIMEOUT_SECONDS = 60;
    private static final int TOPOLOGY_TIMEOUT_SECONDS = 90;

    @FunctionalInterface
    private interface Operation
    {
        void run(UpgradeableCluster cluster, IUpgradeableInstance coordinator, UpgradeBaselineObservation observation) throws Throwable;
    }

    @Test
    public void readsAndWrites() throws Throwable
    {
        run((cluster, coordinator, obs) -> {
            obs.put("before", data(cluster, KEYS));
            Map<Integer, String> reads = new LinkedHashMap<>();
            boolean matched = true;
            for (int key = 0; key < KEYS; key++)
            {
                coordinator.coordinator().execute(INSERT, ConsistencyLevel.ALL, key, 0, key, TIMESTAMP);
                Object[][] read = coordinator.coordinator().execute(SELECT, ConsistencyLevel.LOCAL_QUORUM, key);
                reads.put(key, Arrays.deepToString(read));
                matched &= Arrays.deepEquals(new Object[][]{ { 0, key } }, read);
            }
            obs.put("command", Map.of("exit", 0, "cql", List.of(INSERT, SELECT), "write_cl", "ALL", "read_cl", "LOCAL_QUORUM"));
            obs.put("coordinator_reads", reads);
            obs.put("after", data(cluster, KEYS));
            obs.result(matched && hasData(cluster, KEYS) ? "verified_success" : "apparent_success_with_divergence",
                       "Each partition must be present on all current replicas");
        });
    }

    @Test
    public void createTable() throws Throwable
    {
        run((cluster, coordinator, obs) -> ddl(cluster, coordinator, obs,
                                              "CREATE TABLE " + KEYSPACE + ".added (k int PRIMARY KEY)", "added", "k"));
    }

    @Test
    public void ttlAndDelete() throws Throwable
    {
        run((cluster, coordinator, obs) -> {
            int key = 0;
            Set<String> replicas = owners(coordinator, key);
            assertEquals(RF, replicas.size());
            coordinator.coordinator().execute(INSERT, ConsistencyLevel.ALL, key, 0, 10, TIMESTAMP);
            coordinator.coordinator().execute(INSERT + " AND TTL 10", ConsistencyLevel.ALL, key, 1, 11, TIMESTAMP);
            Map<Integer, String> before = query(cluster, SELECT, key);
            obs.put("before", before);
            assertEquals(RF, before.values().stream().filter("[[0, 10], [1, 11]]"::equals).count());
            coordinator.coordinator().execute("DELETE FROM " + TABLE + " USING TIMESTAMP ? WHERE k=? AND c=?",
                                              ConsistencyLevel.ALL, TIMESTAMP + 1, key, 0);
            obs.put("command", Map.of("exit", 0, "ttl_seconds", 10, "write_cl", "ALL", "delete_timestamp", TIMESTAMP + 1));
            boolean cleared = await(20, () -> cluster.stream().filter(i -> replicas.contains(address(i)))
                                                     .allMatch(i -> i.executeInternal(SELECT, key).length == 0));
            obs.put("after", query(cluster, SELECT, key));
            obs.put("required_replicas", replicas);
            obs.result(cleared ? "verified_success" : "apparent_success_with_divergence",
                       "Deleted and expired rows must disappear from every replica");
        });
    }

    @Test
    public void addColumn() throws Throwable
    {
        run((cluster, coordinator, obs) -> ddl(cluster, coordinator, obs,
                                              "ALTER TABLE " + TABLE + " ADD added int", "baseline", "added"));
    }

    @Test
    public void fullRepair() throws Throwable
    {
        run((cluster, coordinator, obs) -> repair(cluster, coordinator, obs, true));
    }

    @Test
    public void incrementalRepair() throws Throwable
    {
        run((cluster, coordinator, obs) -> repair(cluster, coordinator, obs, false));
    }

    @Test
    public void bootstrap() throws Throwable
    {
        run((cluster, coordinator, obs) -> topology(cluster, coordinator, obs, "bootstrap"));
    }

    @Test
    public void decommission() throws Throwable
    {
        run((cluster, coordinator, obs) -> topology(cluster, coordinator, obs, "decommission"));
    }

    @Test
    public void removeDeadNode() throws Throwable
    {
        run((cluster, coordinator, obs) -> topology(cluster, coordinator, obs, "removenode"));
    }

    @Test
    public void replaceLostDisks() throws Throwable
    {
        run((cluster, coordinator, obs) -> topology(cluster, coordinator, obs, "replace"));
    }

    private static void run(Operation operation) throws Throwable
    {
        Assume.assumeFalse("Run baseline cases with .build/run-upgrade-baseline.py", setting("observation", "").isEmpty());
        String phase = setting("phase", "mixed");
        String compatibility = setting("compatibility", "default");
        int coordinator = Integer.parseInt(setting("coordinator", "1"));
        int[] upgrades = phase.equals("source") ? new int[0]
                                                : phase.equals("mixed") ? new int[]{ 1, 2 } : new int[]{ 1, 2, 3, 4 };
        new TestCase().nodes(4)
                      .nodesToUpgrade(upgrades)
                      // Reserve tokens for a potential fifth node using the harness's selected token count.
                      .withBuilder(b -> b.withTokenSupplier(TokenSupplier.evenlyDistributedTokens(5, b.getTokenCount())))
                      .withNodeIdTopology(NetworkTopology.singleDcNetworkTopology(5, "dc0", "rack0"))
                      .withConfig(c -> c.with(Feature.NETWORK, Feature.GOSSIP)
                                        .set(Constants.KEY_DTEST_FULL_STARTUP, true)
                                        .set("hinted_handoff_enabled", false))
                      .singleUpgradeToCurrentFrom(v50)
                      .setup(cluster -> {
                          cluster.schemaChange("ALTER KEYSPACE " + KEYSPACE + " WITH replication = {'class': 'NetworkTopologyStrategy', 'dc0': 3}");
                          cluster.schemaChange("CREATE TABLE " + TABLE + " (k int, c int, v int, PRIMARY KEY (k, c))"
                                               + " WITH read_repair = 'NONE' AND compaction = {'class': 'SizeTieredCompactionStrategy', 'enabled': 'false'}");
                      })
                      .runBeforeNodeRestart((cluster, node) -> {
                          if (!compatibility.equals("default"))
                              cluster.get(node).config().set("storage_compatibility_mode", compatibility);
                      })
                      .runAfterClusterUpgrade(cluster -> {
                          for (IUpgradeableInstance observer : cluster)
                              ClusterUtils.awaitRingHealthy(observer);
                          if (phase.equals("target-cms"))
                          {
                              cluster.get(1).nodetoolResult("cms", "initialize").asserts().success();
                              assertTrue("CMS handoff did not converge", await(30, () -> cluster.stream().allMatch(i ->
                                  ((IInvokableInstance) i).callOnInstance(() -> ClusterMetadataService.state() != ClusterMetadataService.State.GOSSIP))));
                          }
                          try (UpgradeBaselineObservation obs = new UpgradeBaselineObservation(cluster))
                          {
                              operation.run(cluster, cluster.get(coordinator), obs);
                          }
                      }).run();
    }

    private static void ddl(UpgradeableCluster cluster, IUpgradeableInstance coordinator, UpgradeBaselineObservation obs,
                            String cql, String table, String column) throws Exception
    {
        String query = "SELECT type FROM system_schema.columns WHERE keyspace_name=? AND table_name=? AND column_name=?";
        Map<Integer, String> before = query(cluster, query, KEYSPACE, table, column);
        obs.put("before", before);
        assertTrue("DDL must change the fixture schema", before.values().stream().allMatch("[]"::equals));
        try
        {
            coordinator.coordinator().execute(cql, ConsistencyLevel.ALL);
            obs.put("command", Map.of("cql", cql, "exit", 0));
        }
        catch (RuntimeException error)
        {
            obs.put("command", Map.of("cql", cql, "exit", 1, "error", UpgradeBaselineObservation.detail(error)));
            Map<Integer, String> after = query(cluster, query, KEYSPACE, table, column);
            obs.put("after", after);
            obs.result(before.equals(after) ? "explicit_rejection" : "unverified", "Compare schema on every member after rejection");
            return;
        }
        boolean converged = await(30, () -> query(cluster, query, KEYSPACE, table, column).values().stream().allMatch("[[int]]"::equals));
        obs.put("after", query(cluster, query, KEYSPACE, table, column));
        obs.result(converged ? "verified_success" : "apparent_success_with_divergence", "Compare schema on every member");
    }

    private static void repair(UpgradeableCluster cluster, IUpgradeableInstance coordinator, UpgradeBaselineObservation obs,
                               boolean full) throws Exception
    {
        int seed = Integer.parseInt(setting("seed", "1701"));
        int key = seed;
        while (key < seed + 100 && !owners(coordinator, key).contains(address(coordinator)))
            key++;
        Set<String> required = owners(coordinator, key);
        assertEquals(RF, required.size());
        assertTrue("Coordinator must own the sampled range", required.contains(address(coordinator)));
        long token = Long.parseLong(Murmur3Partitioner.instance.getToken(ByteBufferUtil.bytes(key)).toString());
        String range = "(" + (token - 1) + "," + token + "]";
        obs.put("coverage", Map.of("key", key, "required_range", range, "required_replicas", required,
                                   "partitioner", "Murmur3Partitioner", "table", TABLE));
        for (IUpgradeableInstance replica : cluster)
        {
            if (!required.contains(address(replica)))
                continue;
            replica.executeInternal(INSERT, key, replica.config().num(), 10, TIMESTAMP);
            replica.flush(KEYSPACE);
        }
        String history = "SELECT requested_ranges, successful_ranges, exception_message"
                         + " FROM system_distributed.parent_repair_history WHERE keyspace_name=? ALLOW FILTERING";
        String jobHistory = "SELECT range_begin, range_end, status, coordinator, participants"
                            + " FROM system_distributed.repair_history WHERE keyspace_name=? AND columnfamily_name=?";
        String sessions = "SELECT parent_id, state, participants, repaired_at FROM system.repairs";
        Map<Integer, String> before = query(cluster, SELECT, key);
        obs.put("before", before);
        obs.put("history_before", query(cluster, history, KEYSPACE));
        if (!full)
            obs.put("incremental_sessions_before", query(cluster, sessions));
        assertEquals("Divergent rows must have been installed on independently queried replicas",
                     RF, before.values().stream().filter(value -> !value.equals("[]")).distinct().count());

        List<String> arguments = new ArrayList<>(List.of("repair", "-st", Long.toString(token - 1), "-et", Long.toString(token),
                                                         KEYSPACE, "baseline"));
        if (full)
            arguments.add(1, "--full");
        String[] args = arguments.toArray(String[]::new);
        obs.checkpoint();
        NodeToolResult command;
        try
        {
            command = runNodetool(coordinator, true, REPAIR_TIMEOUT_SECONDS, args);
        }
        catch (TimeoutException error)
        {
            obs.put("command", Map.of("args", args, "timeout_seconds", REPAIR_TIMEOUT_SECONDS));
            obs.put("after", query(cluster, SELECT, key));
            obs.put("history_after", query(cluster, history, KEYSPACE));
            if (!full)
                obs.put("incremental_sessions_after", query(cluster, sessions));
            obs.result("timeout", "Repair did not complete within the recorded deadline");
            return;
        }
        catch (ExecutionException error)
        {
            obs.put("command", Map.of("args", args, "error", UpgradeBaselineObservation.detail(error)));
            throw error;
        }
        obs.command(command);
        Map<Integer, String> after = query(cluster, SELECT, key);
        obs.put("after", after);
        Map<Integer, String> afterHistory = query(cluster, history, KEYSPACE);
        obs.put("history_after", afterHistory);
        obs.put("job_history_after", query(cluster, jobHistory, KEYSPACE, "baseline"));
        if (!full)
            obs.put("incremental_sessions_after", query(cluster, sessions));
        if (command.getRc() != 0)
        {
            obs.result(before.equals(after) ? "explicit_rejection" : "unverified", "Repair command failed and replica state was compared");
            return;
        }

        Object[][] expected = cluster.stream().filter(i -> required.contains(address(i)))
                                     .map(i -> new Object[]{ i.config().num(), 10 }).toArray(Object[][]::new);
        boolean converged = cluster.stream().filter(i -> required.contains(address(i))).allMatch(i ->
            after.get(i.config().num()).equals(Arrays.deepToString(expected)));
        boolean recorded = cluster.stream().flatMap(i -> Arrays.stream(i.executeInternal(history, KEYSPACE)))
                                  .anyMatch(row -> row[1] instanceof Set && ((Set<?>) row[1]).contains(range));
        boolean participantsMatch = cluster.stream().flatMap(i -> Arrays.stream(i.executeInternal(jobHistory, KEYSPACE, "baseline")))
                                           .anyMatch(row -> Long.toString(token - 1).equals(row[0]) && Long.toString(token).equals(row[1])
                                                            && "SUCCESS".equals(row[2]) && repairParticipants(row).equals(required));
        boolean finalized = full || cluster.stream().filter(i -> required.contains(address(i))).allMatch(i ->
            Arrays.stream(i.executeInternal(sessions)).anyMatch(row -> Integer.valueOf(State.FINALIZED.ordinal()).equals(row[1])));
        obs.put("range_recorded_successful", recorded);
        obs.put("participants_match", participantsMatch);
        obs.put("sessions_finalized", finalized);
        if (!converged)
            obs.result("apparent_success_with_divergence", "Successful repair did not converge the deliberately divergent range");
        else
            obs.result(recorded && participantsMatch && finalized ? "verified_success" : "unverified",
                       "Replica convergence, recorded range and participants, and incremental finalization are required");
    }

    private static Set<String> repairParticipants(Object[] row)
    {
        Set<String> result = new TreeSet<>();
        result.add(((InetAddress) row[3]).getHostAddress());
        if (row[4] instanceof Set)
            for (Object participant : (Set<?>) row[4])
                result.add(((InetAddress) participant).getHostAddress());
        return result;
    }

    private static void topology(UpgradeableCluster cluster, IUpgradeableInstance coordinator, UpgradeBaselineObservation obs,
                                 String operation) throws Throwable
    {
        for (int k = 0; k < KEYS; k++)
            coordinator.coordinator().execute(INSERT, ConsistencyLevel.ALL, k, 0, k, TIMESTAMP);
        cluster.forEach(i -> i.flush(KEYSPACE));
        Map<String, Object> before = placement(cluster);
        obs.put("before", before);
        obs.put("data_before", data(cluster, KEYS));
        obs.checkpoint();
        IUpgradeableInstance subject = operation.equals("decommission") ? coordinator
                                                                       : cluster.get(Integer.parseInt(setting("subject", "4")));
        boolean launch = operation.equals("bootstrap") || operation.equals("replace");
        if (operation.equals("bootstrap"))
        {
            boolean source = setting("phase", "mixed").equals("source");
            IInstanceConfig config = cluster.newInstanceConfig().set("auto_bootstrap", true);
            if (!source && !setting("compatibility", "default").equals("default"))
                config.set("storage_compatibility_mode", setting("compatibility", "default"));
            subject = cluster.bootstrap(config, Versions.find().getLatest(source ? v50 : CURRENT));
        }
        else if (operation.equals("replace") || operation.equals("removenode"))
        {
            subject.shutdown(!operation.equals("replace")).get(60, TimeUnit.SECONDS);
            for (IUpgradeableInstance observer : cluster)
                if (!observer.isShutdown())
                    ClusterUtils.awaitRingStatus(observer, subject, "Down");
        }

        int exit;
        boolean timedOut = false;
        if (launch)
        {
            int joiningId = subject.config().num();
            if (operation.equals("replace"))
            {
                File disk = ClusterUtils.getDataDirectories(subject).get(0).parent();
                assertEquals("node" + subject.config().num(), disk.name());
                disk.deleteRecursive();
                obs.put("empty_replacement_disk", !disk.exists());
                subject.config().set("auto_bootstrap", true);
                if (!setting("phase", "mixed").equals("source"))
                {
                    subject.setVersion(Versions.find().getLatest(CURRENT));
                    if (!setting("compatibility", "default").equals("default"))
                        subject.config().set("storage_compatibility_mode", setting("compatibility", "default"));
                }
            }

            if (!setting("phase", "mixed").equals("source"))
                subject.config().set(Constants.KEY_DTEST_STARTUP_TIMEOUT, JOIN_TIMEOUT_SECONDS + "s");
            String replace = operation.equals("replace") ? address(subject) : null;
            try (WithProperties properties = new WithProperties())
            {
                if (replace != null)
                    properties.set(CassandraRelevantProperties.REPLACE_ADDRESS_FIRST_BOOT, replace);
                subject.startup();
                exit = 0;
                obs.put("command", Map.of("startup", operation, "exit", exit));
                obs.put("joining_node", UpgradeBaselineObservation.nodes(cluster).stream()
                                                                 .filter(n -> n.get("id").equals(joiningId))
                                                                 .findFirst().orElseThrow());
            }
            catch (RuntimeException error)
            {
                exit = 1;
                timedOut = error.getCause() instanceof TimeoutException;
                String detail = UpgradeBaselineObservation.detail(error);
                if (timedOut)
                    obs.put("command", Map.of("startup", operation, "timeout_seconds", JOIN_TIMEOUT_SECONDS, "error", detail));
                else
                    obs.put("command", Map.of("startup", operation, "exit", exit, "error", detail));
            }
        }
        else
        {
            String id = hostIds(coordinator).get(address(subject));
            String[] args = operation.equals("decommission") ? new String[]{ "decommission" }
                                                            : new String[]{ "removenode", id };
            try
            {
                NodeToolResult result = runNodetool(coordinator, false, TOPOLOGY_TIMEOUT_SECONDS, args);
                obs.command(result);
                exit = result.getRc();
            }
            catch (TimeoutException error)
            {
                timedOut = true;
                exit = 1;
                obs.put("command", Map.of("args", args, "timeout_seconds", TOPOLOGY_TIMEOUT_SECONDS));
            }
        }

        Set<String> expected = cluster.stream().filter(i -> i.config().num() <= 4).map(UpgradeBaselineObservation::address)
                                      .collect(Collectors.toCollection(TreeSet::new));
        String endpoint = address(subject);
        if (operation.equals("bootstrap"))
            expected.add(endpoint);
        if (!launch)
            expected.remove(endpoint);
        int subjectId = subject.config().num();
        boolean settled = exit == 0 && await(30, () -> cluster.stream().filter(i ->
            !i.isShutdown() && (launch || i.config().num() != subjectId)).allMatch(i -> {
                Map<String, String> tokens = tokens(i);
                return new TreeSet<>(tokens.values()).equals(expected)
                       && ClusterUtils.ring(i).stream().allMatch(member -> member.getState().equals("Normal"));
            }));
        if (exit == 0 && operation.equals("decommission") && !coordinator.isShutdown())
            coordinator.shutdown().get(60, TimeUnit.SECONDS);
        Map<String, Object> after = placement(cluster);
        obs.put("after", after);
        obs.put("data_after", data(cluster, KEYS));
        if (timedOut || exit != 0)
        {
            boolean preserved = after.entrySet().stream().allMatch(entry -> entry.getValue().equals(before.get(entry.getKey())));
            obs.put("surviving_placement_preserved", preserved);
            if (!preserved)
                obs.result("unverified", "Surviving members changed state, identity or tokens before the operation failed");
            else if (timedOut)
                obs.result("timeout", "Operation exceeded the recorded deadline with the surviving placement unchanged");
            else
                obs.result("explicit_rejection", "Topology command failed with the surviving placement unchanged");
            return;
        }

        boolean agrees = after.entrySet().stream().filter(e -> launch || !e.getKey().equals(endpoint))
                              .map(Map.Entry::getValue).distinct().count() == 1;
        boolean retained = !operation.equals("replace") || after.equals(before);
        obs.result(settled && agrees && retained && hasData(cluster, KEYS) ? "verified_success" : "apparent_success_with_divergence",
                   "Check token ownership, host IDs and sampled data on the resulting replicas");
    }

    private static Map<String, Object> placement(UpgradeableCluster cluster)
    {
        Map<String, Object> result = new LinkedHashMap<>();
        for (IUpgradeableInstance i : cluster)
        {
            if (i.isShutdown())
                continue;
            Map<String, String> states = new TreeMap<>();
            for (RingInstanceDetails member : ClusterUtils.ring(i))
                states.put(member.getAddress(), member.getState());
            result.put(address(i), Map.of("tokens", tokens(i), "host_ids", hostIds(i), "states", states));
        }
        return result;
    }

    private static NodeToolResult runNodetool(IInstance node, boolean withNotifications, int timeoutSeconds, String... args)
    throws InterruptedException, ExecutionException, TimeoutException
    {
        FutureTask<NodeToolResult> call = new FutureTask<>(() -> node.nodetoolResult(withNotifications, args));
        Thread worker = new Thread(call, "u1-nodetool-" + args[0]);
        worker.setDaemon(true);
        worker.start();
        try
        {
            return call.get(timeoutSeconds, TimeUnit.SECONDS);
        }
        finally
        {
            if (!call.isDone())
                call.cancel(true);
        }
    }

    private static Map<Integer, String> query(UpgradeableCluster cluster, String cql, Object... values)
    {
        Map<Integer, String> result = new LinkedHashMap<>();
        for (IUpgradeableInstance i : cluster)
            if (!i.isShutdown())
                result.put(i.config().num(), Arrays.deepToString(i.executeInternal(cql, values)));
        return result;
    }

    private static Set<String> owners(IInstance node, int key)
    {
        // Use the public StorageService API common to both binaries.
        List<?> endpoints = (List<?>) inspectStorageService(node, "getNaturalEndpoints",
                                                           new Class<?>[]{ String.class, ByteBuffer.class },
                                                           KEYSPACE, ByteBufferUtil.bytes(key));
        return endpoints.stream().map(InetAddress.class::cast).map(InetAddress::getHostAddress)
                        .collect(Collectors.toCollection(TreeSet::new));
    }

    @SuppressWarnings("unchecked")
    private static Map<String, String> tokens(IInstance node)
    {
        return (Map<String, String>) inspectStorageService(node, "getTokenToEndpointMap", new Class<?>[0]);
    }

    @SuppressWarnings("unchecked")
    private static Map<String, String> hostIds(IInstance node)
    {
        return (Map<String, String>) inspectStorageService(node, "getHostIdMap", new Class<?>[0]);
    }

    private static Object inspectStorageService(IInstance node, String method, Class<?>[] types, Object... args)
    {
        Class<?> storageService = nodeClass(node, StorageService.class);
        try
        {
            return storageService.getMethod(method, types).invoke(storageService.getField("instance").get(null), args);
        }
        catch (ReflectiveOperationException e)
        {
            throw new AssertionError("Could not inspect " + method + " on " + address(node), e);
        }
    }

    private static List<Map<String, Object>> data(UpgradeableCluster cluster, int keys)
    {
        List<Map<String, Object>> result = new ArrayList<>();
        for (int key = 0; key < keys; key++)
        {
            Map<String, Set<String>> ownership = new LinkedHashMap<>();
            for (IUpgradeableInstance i : cluster)
                if (!i.isShutdown())
                    ownership.put(address(i), owners(i, key));
            result.add(Map.of("key", key, "owners", ownership, "local_rows", query(cluster, SELECT, key)));
        }
        return result;
    }

    private static boolean hasData(UpgradeableCluster cluster, int keys)
    {
        IInstance observer = cluster.stream().filter(i -> !i.isShutdown()).findFirst().orElseThrow();
        for (int key = 0; key < keys; key++)
        {
            Set<String> expectedOwners = owners(observer, key);
            if (expectedOwners.size() != RF)
                return false;
            int found = 0;
            for (IUpgradeableInstance node : cluster)
            {
                if (node.isShutdown() || !expectedOwners.contains(address(node)))
                    continue;
                if (!Arrays.deepEquals(new Object[][]{ { 0, key } }, node.executeInternal(SELECT, key)))
                    return false;
                found++;
            }
            if (found != RF)
                return false;
        }
        return true;
    }

    private static boolean await(int seconds, BooleanSupplier condition) throws InterruptedException
    {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(seconds);
        do
        {
            if (condition.getAsBoolean())
                return true;
            TimeUnit.MILLISECONDS.sleep(200);
        }
        while (System.nanoTime() < deadline);
        return false;
    }
}
