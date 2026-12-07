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

import java.io.DataInputStream;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import com.google.common.hash.Hashing;

import org.awaitility.Awaitility;
import org.junit.Test;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.Mutation;
import org.apache.cassandra.db.commitlog.CommitLog;
import org.apache.cassandra.db.commitlog.CommitLogDescriptor;
import org.apache.cassandra.db.commitlog.CommitLogReadHandler;
import org.apache.cassandra.db.commitlog.CommitLogReader;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.Constants;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.distributed.api.Feature;
import org.apache.cassandra.distributed.api.IInvokableInstance;
import org.apache.cassandra.distributed.api.IUpgradeableInstance;
import org.apache.cassandra.distributed.shared.NetworkTopology;
import org.apache.cassandra.distributed.shared.Versions;
import org.apache.cassandra.gms.ApplicationState;
import org.apache.cassandra.gms.EndpointState;
import org.apache.cassandra.gms.Gossiper;
import org.apache.cassandra.hints.Hint;
import org.apache.cassandra.hints.HintsService;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.security.EncryptionContext;
import org.apache.cassandra.service.StorageService;
import org.apache.cassandra.service.upgrade.StartupUpgrade;
import org.apache.cassandra.service.upgrade.UpgradeProfile;
import org.apache.cassandra.tcm.ClusterMetadataService;
import org.apache.cassandra.utils.StorageCompatibilityMode;

import static org.apache.cassandra.distributed.upgrade.UpgradeBaselineObservation.nodeClass;
import static org.apache.cassandra.utils.Clock.Global.currentTimeMillis;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

public class ClusterMetadataUpgradeBaselineTest extends UpgradeTestBase
{
    private static final String TABLE = KEYSPACE + ".baseline";
    private static final String SELECT = "SELECT v FROM " + TABLE + " WHERE k = 1";

    @Test
    public void rejectsOrphanedArtifactsWithoutLocalIdentity() throws Throwable
    {
        Map<String, String> artifacts = Map.of("hints_directory", "8b6b84a3-e4eb-4250-a5a1-7c51ad440fc7-1-2.hints",
                                              "cdc_raw_directory", "CommitLog-7-1.log");
        for (Map.Entry<String, String> entry : artifacts.entrySet())
        {
            try (Cluster cluster = Cluster.build(1).withConfig(config -> config.with(Feature.NETWORK, Feature.GOSSIP)).createWithoutStarting())
            {
                IInvokableInstance node = cluster.get(1);
                Path directory = Path.of(node.config().getString(entry.getKey()));
                Files.createDirectories(directory);
                Path artifact = directory.resolve(entry.getValue());
                byte[] contents = { 0, 0, 0, 2 };
                Files.write(artifact, contents);
                assertThatThrownBy(node::startup).hasStackTraceContaining("system.local does not establish this node's host ID");
                assertArrayEquals(contents, Files.readAllBytes(artifact));
                Path commitlog = Path.of(node.config().getString("commitlog_directory"));
                assertTrue(fileDigests(commitlog).isEmpty());
            }
        }
    }

    @Test
    public void adoptsBeforeWritingAndReusesOnRestart() throws Throwable
    {
        new TestCase()
        .nodes(4)
        .nodesToUpgrade(1)
        .withNodeIdTopology(NetworkTopology.singleDcNetworkTopology(4, "dc0", "rack0"))
        .withConfig(config -> config.with(Feature.NETWORK, Feature.GOSSIP)
                                    .set(Constants.KEY_DTEST_FULL_STARTUP, true)
                                    .set("storage_compatibility_mode", "CASSANDRA_4"))
        .singleUpgradeToCurrentFrom(v50)
        .setup(cluster -> {
            cluster.schemaChange(withKeyspace("ALTER KEYSPACE %s WITH replication = {'class': 'SimpleStrategy', 'replication_factor':3}"));
            cluster.schemaChange("CREATE TABLE " + TABLE + " (k int PRIMARY KEY, v int)");
            cluster.get(1).coordinator().execute("INSERT INTO " + TABLE + " (k, v) VALUES (1, 1)", ConsistencyLevel.ALL);
            for (IUpgradeableInstance node : cluster)
            {
                node.flush(KEYSPACE);
                node.flush("system");
            }
        })
        .runBeforeNodeRestart((cluster, node) -> cluster.get(node).config().set("storage_compatibility_mode", "NONE"))
        .runAfterClusterUpgrade(cluster -> {
            IUpgradeableInstance node = cluster.get(1);
            IInvokableInstance target = (IInvokableInstance) node;
            List<String> policy = target.callOnInstance(() -> List.of(StartupUpgrade.decision().profile.name(),
                                                                     DatabaseDescriptor.getStorageCompatibilityMode().name(),
                                                                     Integer.toString(MessagingService.current_version),
                                                                     DatabaseDescriptor.getSelectedSSTableFormat().getLatestVersion().toString(),
                                                                     ClusterMetadataService.state().name()));
            assertEquals(List.of("CASSANDRA_5_0_LEGACY", StorageCompatibilityMode.CASSANDRA_4.name(), "12", "nb", "GOSSIP"), policy);
            assertLegacyGossipPadding(cluster.get(2), target.callOnInstance(() -> StartupUpgrade.decision().localEndpoint.getHostAddressAndPort()));

            Path baseline = Path.of(target.callOnInstance(() ->
                DatabaseDescriptor.getLocalSystemKeyspacesDataFileLocations()[0]), "upgrade-baseline");
            byte[] original = Files.readAllBytes(baseline);
            assertTrue(original.length > 0);

            assertEquals(1, cluster.get(2).coordinator().execute(SELECT, ConsistencyLevel.ALL)[0][0]);
            node.coordinator().execute("UPDATE " + TABLE + " SET v = 2 WHERE k = 1", ConsistencyLevel.ALL);
            node.flush(KEYSPACE);
            assertEquals(2, cluster.get(2).coordinator().execute(SELECT, ConsistencyLevel.ALL)[0][0]);

            Path commitlog = Path.of(node.config().getString("commitlog_directory"));
            node.executeInternal("UPDATE " + TABLE + " SET v = 19 WHERE k = 100");
            List<String> segments = target.callOnInstance(() -> {
                try
                {
                    CommitLog.instance.sync(true);
                    return CommitLog.instance.getActiveSegmentNames();
                }
                catch (IOException e)
                {
                    throw new UncheckedIOException(e);
                }
            });
            assertFalse(segments.toString(), segments.isEmpty());
            boolean decodedMutation = false;
            for (String segment : segments)
            {
                Path path = commitlog.resolve(segment);
                assertEquals(7, readCommitLogVersion(cluster.get(2), path));
                decodedMutation |= readCommitLogMutation(cluster.get(2), path);
            }
            assertTrue("The released reader did not decode a target-written user mutation", decodedMutation);
            assertLegacyHint(target, cluster.get(2));
            assertLegacyDeletesAndExpiry(node, cluster.get(2));

            node.shutdown().get();
            node.startup();
            assertArrayEquals(original, Files.readAllBytes(baseline));
            assertEquals(2, node.coordinator().execute(SELECT, ConsistencyLevel.ALL)[0][0]);

            for (int number : List.of(2, 3, 4))
            {
                IUpgradeableInstance peer = cluster.get(number);
                peer.shutdown().get();
                peer.setVersion(Versions.find().getLatest(CURRENT));
                peer.config().set("storage_compatibility_mode", "NONE");
                peer.startup();
            }
            node.shutdown().get();
            node.startup();
            assertArrayEquals(original, Files.readAllBytes(baseline));
            assertEquals("GOSSIP", target.callOnInstance(() -> ClusterMetadataService.state().name()));

            node.shutdown().get();
            Files.delete(baseline);
            node.startup();
            assertTrue(Files.isRegularFile(baseline));
            assertEquals("CASSANDRA_5_0_LEGACY", target.callOnInstance(() -> StartupUpgrade.decision().profile.name()));
            assertEquals(2, node.coordinator().execute(SELECT, ConsistencyLevel.ALL)[0][0]);

            node.shutdown().get();
            Files.delete(baseline);
            Path system = baseline.getParent().resolve("system");
            Map<Path, String> before = fileDigests(system, commitlog);
            ((IInvokableInstance) cluster.get(2)).runOnInstance(() -> Gossiper.instance.addLocalApplicationState(
                ApplicationState.UPGRADE_BASELINE, StorageService.instance.valueFactory.upgradeBaseline("different-policy")));
            node.config().set(Constants.KEY_DTEST_FULL_STARTUP, false);
            assertThatThrownBy(node::startup).hasStackTraceContaining("live target baseline differs");
            assertEquals(before, fileDigests(system, commitlog));
            assertFalse(Files.exists(baseline));
        }).run();
    }

    @Test
    public void rejectsAdvertisedProtocol13WithNoStorageChanges() throws Throwable
    {
        new TestCase()
        .nodes(4)
        .nodesToUpgrade()
        .withNodeIdTopology(NetworkTopology.singleDcNetworkTopology(4, "dc0", "rack0"))
        .withConfig(config -> config.with(Feature.NETWORK, Feature.GOSSIP)
                                    .set(Constants.KEY_DTEST_FULL_STARTUP, true)
                                    .set("storage_compatibility_mode", "NONE"))
        .singleUpgradeToCurrentFrom(v50)
        .setup(cluster -> {
            cluster.schemaChange(withKeyspace("ALTER KEYSPACE %s WITH replication = {'class': 'SimpleStrategy', 'replication_factor':3}"));
            cluster.schemaChange("CREATE TABLE " + TABLE + " (k int PRIMARY KEY, v int)");
            cluster.get(1).coordinator().execute("INSERT INTO " + TABLE + " (k, v) VALUES (1, 1)", ConsistencyLevel.ALL);
            for (IUpgradeableInstance node : cluster)
            {
                node.flush(KEYSPACE);
                node.flush("system");
            }
        })
        .runAfterClusterUpgrade(cluster -> {
            IUpgradeableInstance node = cluster.get(1);
            Path dataLocation = Path.of(((String[]) node.config().get("data_file_directories"))[0]);
            Path commitlog = Path.of(node.config().getString("commitlog_directory"));
            node.shutdown().get();
            Map<Path, String> before = fileDigests(dataLocation.resolve("system"), commitlog);

            node.setVersion(Versions.find().getLatest(CURRENT));
            node.config().set(Constants.KEY_DTEST_FULL_STARTUP, false);
            assertThatThrownBy(node::startup).hasStackTraceContaining("advertises protocol 13");
            assertEquals(before, fileDigests(dataLocation.resolve("system"), commitlog));
            assertFalse(Files.exists(dataLocation.resolve("upgrade-baseline")));
            assertEquals(1, cluster.get(2).coordinator().execute(SELECT, ConsistencyLevel.LOCAL_QUORUM)[0][0]);
        }).run();
    }

    private static int readCommitLogVersion(IUpgradeableInstance source, Path path) throws ReflectiveOperationException
    {
        Class<?> descriptor = nodeClass(source, CommitLogDescriptor.class);
        Class<?> file = nodeClass(source, File.class);
        Class<?> encryption = nodeClass(source, EncryptionContext.class);
        Object sourceFile = file.getConstructor(String.class).newInstance(path.toString());
        Object context = nodeClass(source, DatabaseDescriptor.class).getMethod("getEncryptionContext").invoke(null);
        Object header = descriptor.getMethod("fromHeader", file, encryption).invoke(null, sourceFile, context);
        String filename = (String) descriptor.getMethod("fileName").invoke(header);
        return Integer.parseInt(filename.split("-")[1]);
    }

    private static void assertLegacyGossipPadding(IUpgradeableInstance source, String targetEndpoint) throws ReflectiveOperationException
    {
        Class<?> gossiper = nodeClass(source, Gossiper.class);
        Class<?> endpoint = nodeClass(source, InetAddressAndPort.class);
        Class<?> applicationState = nodeClass(source, ApplicationState.class);
        Object padding = applicationState.getField("X1").get(null);
        assertEquals(ApplicationState.UPGRADE_BASELINE.ordinal(), ((Enum<?>) padding).ordinal());

        Object localGossiper = gossiper.getField("instance").get(null);
        Object target = endpoint.getMethod("getByName", String.class).invoke(null, targetEndpoint);
        Method getState = gossiper.getMethod("getEndpointStateForEndpoint", endpoint);
        Method getValue = nodeClass(source, EndpointState.class).getMethod("getApplicationState", applicationState);
        Awaitility.await().atMost(Duration.ofSeconds(30)).until(() -> {
            Object state = getState.invoke(localGossiper, target);
            Object value = state == null ? null : getValue.invoke(state, padding);
            return value != null && UpgradeProfile.CASSANDRA_5_0_LEGACY.announcement().equals(value.getClass().getField("value").get(value));
        });
    }

    private static void assertLegacyDeletesAndExpiry(IUpgradeableInstance target, IUpgradeableInstance source)
    {
        target.coordinator().execute("INSERT INTO " + TABLE + " (k, v) VALUES (3, 33)", ConsistencyLevel.ALL);
        assertEquals(33, source.coordinator().execute("SELECT v FROM " + TABLE + " WHERE k = 3", ConsistencyLevel.ALL)[0][0]);
        target.coordinator().execute("DELETE FROM " + TABLE + " WHERE k = 3", ConsistencyLevel.ALL);
        assertEquals(0, source.coordinator().execute("SELECT v FROM " + TABLE + " WHERE k = 3", ConsistencyLevel.ALL).length);

        target.coordinator().execute("INSERT INTO " + TABLE + " (k, v) VALUES (2, 22) USING TTL 10", ConsistencyLevel.ALL);
        String ttl = "SELECT v, TTL(v) FROM " + TABLE + " WHERE k = 2";
        Object[] row = source.coordinator().execute(ttl, ConsistencyLevel.ALL)[0];
        assertEquals(22, row[0]);
        assertTrue((Integer) row[1] > 0);
        Awaitility.await().atMost(Duration.ofSeconds(30)).until(() -> source.coordinator().execute(ttl, ConsistencyLevel.ALL).length == 0);
    }

    private static boolean readCommitLogMutation(IUpgradeableInstance source, Path path) throws ReflectiveOperationException
    {
        Class<?> file = nodeClass(source, File.class);
        Class<?> reader = nodeClass(source, CommitLogReader.class);
        Class<?> handler = nodeClass(source, CommitLogReadHandler.class);
        Method keyspace = nodeClass(source, Mutation.class).getMethod("getKeyspaceName");
        AtomicBoolean decoded = new AtomicBoolean();
        Object readHandler = Proxy.newProxyInstance(handler.getClassLoader(), new Class<?>[]{ handler }, (proxy, method, args) -> {
            if ("handleMutation".equals(method.getName()))
            {
                if (KEYSPACE.equals(keyspace.invoke(args[0])))
                    decoded.set(true);
                return null;
            }
            throw (Throwable) args[0];
        });
        Object sourceFile = file.getConstructor(String.class).newInstance(path.toString());
        reader.getMethod("readCommitLogSegment", handler, file, boolean.class)
              .invoke(reader.getConstructor().newInstance(), readHandler, sourceFile, true);
        return decoded.get();
    }

    private static void assertLegacyHint(IInvokableInstance target, IUpgradeableInstance source) throws Exception
    {
        UUID host = (UUID) source.executeInternal("SELECT host_id FROM system.local")[0][0];
        String directory = target.callOnInstance(() -> {
            HintsService.instance.pauseDispatch();
            Mutation.SimpleBuilder mutation = Mutation.simpleBuilder(KEYSPACE,
                                                                     DatabaseDescriptor.getPartitioner().decorateKey(Int32Type.instance.decompose(100)));
            mutation.update("baseline").row().add("v", 19);
            HintsService.instance.write(host, Hint.create(mutation.build(), currentTimeMillis()));
            HintsService.instance.flushAndFsyncBlockingly();
            return DatabaseDescriptor.getHintsDirectory().absolutePath();
        });

        Path hint;
        try (Stream<Path> files = Files.list(Path.of(directory)))
        {
            hint = files.filter(path -> path.getFileName().toString().endsWith("-2.hints")).findFirst().orElseThrow();
        }
        try (DataInputStream in = new DataInputStream(Files.newInputStream(hint)))
        {
            assertEquals(2, in.readInt());
        }

        Class<?> file = nodeClass(source, File.class);
        Class<?> reader = file.getClassLoader().loadClass("org.apache.cassandra.hints.HintsReader");
        Method open = reader.getDeclaredMethod("open", file);
        open.setAccessible(true);
        Object sourceFile = file.getConstructor(String.class).newInstance(hint.toString());
        try (AutoCloseable sourceReader = (AutoCloseable) open.invoke(null, sourceFile))
        {
            Object page = ((Iterable<?>) sourceReader).iterator().next();
            Method hints = page.getClass().getDeclaredMethod("hintsIterator");
            hints.setAccessible(true);
            assertTrue("The released reader did not decode a target-written hint", ((Iterator<?>) hints.invoke(page)).next() != null);
        }
    }

    private static Map<Path, String> fileDigests(Path... directories) throws IOException
    {
        Map<Path, String> result = new HashMap<>();
        for (Path directory : directories)
        {
            try (Stream<Path> files = Files.walk(directory))
            {
                for (Path path : files.filter(Files::isRegularFile).collect(Collectors.toList()))
                    result.put(path, com.google.common.io.Files.asByteSource(path.toFile()).hash(Hashing.sha256()).toString());
            }
        }
        return result;
    }

}
