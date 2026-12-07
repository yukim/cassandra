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
package org.apache.cassandra.service.upgrade;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Map;
import java.util.Set;
import java.util.UUID;

import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import org.apache.cassandra.exceptions.ConfigurationException;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.service.upgrade.StartupCompatibilityBaseline.Decision;
import org.apache.cassandra.service.upgrade.StartupCompatibilityBaseline.Inventory;
import org.apache.cassandra.service.upgrade.StartupCompatibilityBaseline.Member;
import org.apache.cassandra.service.upgrade.StartupCompatibilityBaseline.Observation;
import org.apache.cassandra.service.upgrade.StartupCompatibilityBaseline.Selection;
import org.apache.cassandra.utils.CassandraVersion;

import static org.apache.cassandra.service.upgrade.UpgradeProfile.CASSANDRA_5_0_LEGACY;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertSame;

public class StartupCompatibilityBaselineTest
{
    private final InetAddressAndPort local = InetAddressAndPort.getByNameUnchecked("127.0.0.1:7000");
    private final InetAddressAndPort peer = InetAddressAndPort.getByNameUnchecked("127.0.0.2:7000");
    private final InetAddressAndPort other = InetAddressAndPort.getByNameUnchecked("127.0.0.3:7000");
    private final Member localMember = new Member(UUID.randomUUID(), Set.of("0"));
    private final Member peerMember = new Member(UUID.randomUUID(), Set.of("1"));
    private final Member otherMember = new Member(UUID.randomUUID(), Set.of("2"));
    private final CassandraVersion source = new CassandraVersion("5.0.9");
    private final CassandraVersion target = new CassandraVersion("7.0.0");
    private final Map<InetAddressAndPort, Member> membership = Map.of(local, localMember, peer, peerMember);
    private final Map<InetAddressAndPort, Observation> compatible = Map.of(peer, new Observation(peerMember, source, 12));

    @Rule
    public TemporaryFolder temporary = new TemporaryFolder();

    @Test
    public void resolvesAndReusesTheExactBaseline()
    {
        Decision first = resolve(source, membership, compatible, null, null, null);
        assertEquals(CASSANDRA_5_0_LEGACY, first.profile);
        assertEquals(Selection.LIVE, first.selection);
        assertEquals(Set.of(peer), first.liveEvidence);

        Map<InetAddressAndPort, Observation> allTarget = Map.of(peer, new Observation(peerMember, target, 12));
        assertSame(first, resolve(target, membership, allTarget, null, null, first));
        rejects("missing validated source profile evidence", () -> resolve(target, membership, allTarget, null, null, null));
        rejects("requires corroboration", () -> resolve(target, membership, Map.of(), null, null, first));
    }

    @Test
    public void recoversFromDirectTargetBaselineEvidence()
    {
        Map<InetAddressAndPort, Observation> allTarget =
            Map.of(peer, new Observation(peerMember, target, 12, CASSANDRA_5_0_LEGACY.announcement()));
        assertEquals(CASSANDRA_5_0_LEGACY, resolve(target, membership, allTarget, null, null, null).profile);

        Map<InetAddressAndPort, Observation> wrongPolicy =
            Map.of(peer, new Observation(peerMember, target, 12, "1:CASSANDRA_5_0_LEGACY:2:other"));
        rejects("live target baseline differs", () -> resolve(target, membership, wrongPolicy, null, null, null));
    }

    @Test
    public void rejectsContradictoryLiveEvidence()
    {
        Map<InetAddressAndPort, Observation> protocol13 = Map.of(peer, new Observation(peerMember, source, 13));
        rejects("advertises protocol 13", () -> resolve(source, membership, protocol13, null, CASSANDRA_5_0_LEGACY, null));

        Map<InetAddressAndPort, Observation> wrongHost = Map.of(peer, new Observation(otherMember, source, 12));
        rejects("identity is unknown or conflicts", () -> resolve(source, membership, wrongHost, null, null, null));

        Map<InetAddressAndPort, Observation> unknown = Map.of(other, new Observation(otherMember, source, 12));
        rejects("identity is unknown or conflicts", () -> resolve(source, membership, unknown, null, null, null));
    }

    @Test
    public void inventoryCoversMissingMemberOnlyForTheSameDeployment()
    {
        Map<InetAddressAndPort, Member> threeMembers = Map.of(local, localMember, peer, peerMember, other, otherMember);
        rejects("missing validated source profile evidence", () -> resolve(source, threeMembers, compatible, null, null, null));

        Map<InetAddressAndPort, Observation> entries = Map.of(local, new Observation(localMember, source, 12),
                                                            peer, new Observation(peerMember, source, 12),
                                                            other, new Observation(otherMember, source, 12));
        Inventory valid = inventory("cluster", entries);
        Decision decision = resolve(source, threeMembers, compatible, valid, null, null);
        assertEquals(Selection.INVENTORY, decision.selection);
        assertEquals(valid.digest, decision.inventoryDigest);
        rejects("no live member", () -> resolve(source, threeMembers, Map.of(), valid, null, null));
        rejects("endpoints differ", () -> resolve(source, membership, compatible, valid, null, null));
        rejects("deployment or profile differs",
                () -> resolve(source, threeMembers, compatible, inventory("other", entries), null, null));
    }

    @Test
    public void explicitSingletonAndReplacement()
    {
        Map<InetAddressAndPort, Member> singleton = Map.of(local, localMember);
        Inventory singletonInventory = inventory("cluster", Map.of(local, new Observation(localMember, source, 12)));
        rejects("singleton requires", () -> resolve(source, singleton, Map.of(), singletonInventory, null, null));
        Decision explicit = resolve(source, singleton, Map.of(), singletonInventory, CASSANDRA_5_0_LEGACY, null);
        assertEquals(Selection.EXPLICIT, explicit.selection);
        assertSame(explicit, resolve(target, singleton, Map.of(), null, null, explicit));

        Inventory replacementInventory = inventory("cluster", Map.of(local, new Observation(localMember, source, 12),
                                                                    peer, new Observation(peerMember, source, 12)));
        rejects("requires surviving membership and a fence", () ->
        StartupCompatibilityBaseline.resolve("cluster", "partitioner", local, null, target, membership, compatible,
                                             replacementInventory, CASSANDRA_5_0_LEGACY, null, true, false));
        Decision original = resolve(source, membership, compatible, null, null, null);
        rejects("belongs to the original member", () ->
        StartupCompatibilityBaseline.resolve("cluster", "partitioner", local, null, target, membership, compatible,
                                             replacementInventory, CASSANDRA_5_0_LEGACY, original, true, true));
        Decision replacement = StartupCompatibilityBaseline.resolve("cluster", "partitioner", local, null, target,
                                                                    membership, compatible, replacementInventory,
                                                                    CASSANDRA_5_0_LEGACY, null, true, true);
        assertEquals(localMember, replacement.membership.get(replacement.localEndpoint));
    }

    @Test
    public void durablePublicationIgnoresTemporaryFilesAndDetectsCorruption() throws IOException
    {
        Path directory = temporary.getRoot().toPath();
        BaselineStore store = new BaselineStore(directory);
        Files.write(directory.resolve("upgrade-baseline-abandoned.tmp"), new byte[]{ 1, 2, 3 });
        assertNull(store.read());

        Decision first = resolve(source, membership, compatible, null, null, null);
        Decision saved = store.publish(first);
        assertEquals(first.membership, saved.membership);
        assertEquals(first.liveEvidence, saved.liveEvidence);
        assertEquals(first.revision, saved.revision);
        Path file = directory.resolve(BaselineStore.FILE_NAME);
        byte[] original = Files.readAllBytes(file);
        assertEquals(first.selection, store.publish(saved).selection);
        assertArrayEquals(original, Files.readAllBytes(file));

        original[10] ^= 1;
        Files.write(file, original);
        assertThatThrownBy(store::read).isInstanceOf(IOException.class).hasMessageContaining("checksum");
        assertThatThrownBy(() -> store.publish(first)).isInstanceOf(IOException.class).hasMessageContaining("checksum");
        assertArrayEquals(original, Files.readAllBytes(file));
    }

    private Decision resolve(CassandraVersion release, Map<InetAddressAndPort, Member> members,
                             Map<InetAddressAndPort, Observation> live, Inventory inventory,
                             UpgradeProfile explicit, Decision retained)
    {
        return StartupCompatibilityBaseline.resolve("cluster", "partitioner", local, release, target, members, live,
                                                    inventory, explicit, retained, false, false);
    }

    private static Inventory inventory(String cluster, Map<InetAddressAndPort, Observation> members)
    {
        return new Inventory(CASSANDRA_5_0_LEGACY, cluster, "partitioner", "inventory-checksum", members);
    }

    private static void rejects(String reason, Runnable startup)
    {
        assertThatThrownBy(startup::run).isInstanceOf(ConfigurationException.class).hasMessageContaining(reason);
    }
}
