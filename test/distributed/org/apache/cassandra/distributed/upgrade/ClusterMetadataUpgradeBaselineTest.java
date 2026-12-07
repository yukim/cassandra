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

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.Map;
import java.util.List;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import com.google.common.hash.Hashing;

import org.junit.Test;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.commitlog.CommitLog;
import org.apache.cassandra.db.commitlog.CommitLogDescriptor;
import org.apache.cassandra.distributed.Constants;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.distributed.api.Feature;
import org.apache.cassandra.distributed.api.IInvokableInstance;
import org.apache.cassandra.distributed.api.IUpgradeableInstance;
import org.apache.cassandra.distributed.shared.NetworkTopology;
import org.apache.cassandra.distributed.shared.Versions;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.security.EncryptionContext;
import org.apache.cassandra.service.upgrade.StartupUpgrade;
import org.apache.cassandra.tcm.ClusterMetadataService;
import org.apache.cassandra.utils.StorageCompatibilityMode;

import static org.apache.cassandra.distributed.upgrade.UpgradeBaselineObservation.nodeClass;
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

            Path baseline = Path.of(target.callOnInstance(() ->
                DatabaseDescriptor.getLocalSystemKeyspacesDataFileLocations()[0]), "upgrade-baseline");
            byte[] original = Files.readAllBytes(baseline);
            assertTrue(original.length > 0);

            assertEquals(1, cluster.get(2).coordinator().execute(SELECT, ConsistencyLevel.ALL)[0][0]);
            node.coordinator().execute("UPDATE " + TABLE + " SET v = 2 WHERE k = 1", ConsistencyLevel.ALL);
            node.flush(KEYSPACE);
            assertEquals(2, cluster.get(2).coordinator().execute(SELECT, ConsistencyLevel.ALL)[0][0]);

            Path commitlog = Path.of(node.config().getString("commitlog_directory"));
            List<String> segments = target.callOnInstance(() -> CommitLog.instance.getActiveSegmentNames());
            assertFalse(segments.toString(), segments.isEmpty());
            for (String segment : segments)
            {
                assertEquals(7, readCommitLogVersion(cluster.get(2), commitlog.resolve(segment)));
            }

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
