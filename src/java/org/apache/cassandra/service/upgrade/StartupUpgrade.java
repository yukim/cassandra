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

import java.io.ByteArrayInputStream;
import java.io.DataInputStream;
import java.io.IOException;
import java.net.ConnectException;
import java.net.NoRouteToHostException;
import java.net.Socket;
import java.net.SocketTimeoutException;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.stream.Collectors;

import org.apache.commons.lang3.StringUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.config.Config;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.gms.ApplicationState;
import org.apache.cassandra.gms.EndpointState;
import org.apache.cassandra.gms.TokenSerializer;
import org.apache.cassandra.gms.VersionedValue;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.net.StartupGossipProbe;
import org.apache.cassandra.net.StartupGossipProbe.Reply;
import org.apache.cassandra.service.upgrade.StartupCompatibilityBaseline.Decision;
import org.apache.cassandra.service.upgrade.StartupCompatibilityBaseline.Member;
import org.apache.cassandra.service.upgrade.StartupCompatibilityBaseline.Observation;
import org.apache.cassandra.tcm.ClusterMetadata;
import org.apache.cassandra.tcm.Epoch;
import org.apache.cassandra.tcm.membership.NodeId;
import org.apache.cassandra.tcm.membership.NodeState;
import org.apache.cassandra.utils.CassandraVersion;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.StorageCompatibilityMode;

import static org.apache.cassandra.service.upgrade.StartupCompatibilityBaseline.reject;

/** Collect and validate startup evidence before enabling any daemon writers. */
public final class StartupUpgrade
{
    private static final Logger logger = LoggerFactory.getLogger(StartupUpgrade.class);

    private static volatile Decision decision;
    private static Map<InetAddressAndPort, Reply> liveDiscovery = Map.of();
    private static volatile boolean freshStandalone;
    private static volatile boolean cmsOnDisk;

    private StartupUpgrade()
    {
    }

    public static Decision decision()
    {
        return decision;
    }

    public static boolean freshStandalone()
    {
        return freshStandalone;
    }

    public static boolean cmsOnDisk()
    {
        return cmsOnDisk;
    }

    public static synchronized void prepare(boolean network, boolean testBootstrap) throws IOException, InterruptedException
    {
        if (DatabaseDescriptor.isStartupPolicyInstalled())
            return;

        decision = resolve(network, testBootstrap);
        DatabaseDescriptor.completeDaemonStartupConfiguration(decision == null ? null : decision.profile);
        if (decision != null)
        {
            UpgradeProfile profile = decision.profile;
            logger.info("Installed startup compatibility baseline {} revision {} selected by {} for {}, with live evidence {} and inventory {}",
                        profile, decision.revision, decision.selection, decision.localEndpoint, decision.liveEvidence, decision.inventoryDigest);
            logger.info("Startup upgrade policy uses {}, SSTables {} {}, commit log {}, hints {}, internode protocols {} to {}",
                        profile.storageMode, profile.sstableFormat, profile.sstableVersion, profile.commitLogVersion, profile.hintsVersion,
                        profile.minProtocol, profile.maxProtocol);
        }
    }

    private static Decision resolve(boolean network, boolean testBootstrap) throws IOException, InterruptedException
    {
        Config config = DatabaseDescriptor.getRawConfig();
        InetAddressAndPort localEndpoint = FBUtilities.getBroadcastAddressAndPort();
        Set<InetAddressAndPort> seeds = DatabaseDescriptor.getSeeds();
        Set<InetAddressAndPort> endpoints = new HashSet<>(seeds);
        endpoints.remove(localEndpoint);
        String cluster = DatabaseDescriptor.getClusterName();
        String partitioner = DatabaseDescriptor.getPartitionerName();
        boolean configured = config.upgrade_bootstrap_profile != null || config.upgrade_bootstrap_evidence_file != null;

        StartupDiskEvidence disks = StartupDiskEvidence.inspect();
        if (disks.hasCms || CassandraRelevantProperties.TCM_UNSAFE_BOOT_WITH_CLUSTERMETADATA.isPresent())
        {
            if (configured)
                throw reject("upgrade bootstrap settings cannot select policy for CMS startup");
            cmsOnDisk = disks.hasCms;
            return null;
        }

        InetAddressAndPort replacement = DatabaseDescriptor.getReplaceAddress();
        // replace_address_first_boot remains in the configuration after a node has bootstrapped.
        if (disks.bootstrapped && CassandraRelevantProperties.REPLACE_ADDRESS_FIRST_BOOT.isPresent()
            && !CassandraRelevantProperties.REPLACE_ADDRESS.isPresent() && DatabaseDescriptor.getReplaceNode() == null)
            replacement = null;
        boolean replacing = replacement != null || DatabaseDescriptor.getReplaceNode() != null
                            || !DatabaseDescriptor.getReplaceTokens().isEmpty();
        if (network && replacing && localEndpoint.equals(replacement))
            verifyReplacementAddressIsFree(replacement);

        BaselineStore store = new BaselineStore(File.getPath(DatabaseDescriptor.getLocalSystemKeyspacesDataFileLocations()[0]));
        Decision retained = store.read();
        if (!disks.hasDiskState && retained == null && !replacing && !configured)
        {
            if (seeds.equals(Set.of(localEndpoint)))
            {
                freshStandalone = true;
                return null;
            }
            if (testBootstrap)
                return null;
        }

        BootstrapInventory bootstrap = config.upgrade_bootstrap_evidence_file == null ? null
                                       : BootstrapInventory.read(File.getPath(config.upgrade_bootstrap_evidence_file));
        endpoints.addAll(disks.peers.keySet());
        if (retained != null)
            endpoints.addAll(retained.membership.keySet());
        if (bootstrap != null)
            endpoints.addAll(bootstrap.inventory.members.keySet());
        endpoints.remove(localEndpoint);

        if (!network && !endpoints.isEmpty())
            throw reject("read-only upgrade discovery requires real internode connections");

        // A CMS reply carries its epoch at 14. For managed disks probe at the legacy wire version and
        // still validate the responder's independently advertised maximum.
        int probeMaximum = disks.hasDiskState || retained != null ? MessagingService.VERSION_40 : MessagingService.VERSION_60;
        Map<InetAddressAndPort, Reply> replies = StartupGossipProbe.collect(endpoints, MessagingService.VERSION_40,
                                                                           probeMaximum,
                                                                           CassandraRelevantProperties.TCM_SHADOW_ROUND_TIMEOUT.getLong());
        if (!disks.hasDiskState && retained == null && replies.values().stream().anyMatch(StartupUpgrade::isCmsReply))
        {
            if (configured)
                throw reject("live CMS membership conflicts with gossip upgrade bootstrap settings");
            return null;
        }
        if (replies.values().stream().anyMatch(StartupUpgrade::isCmsReply))
            throw reject("live CMS membership conflicts with gossip-backed startup evidence");

        if (!disks.hasDiskState && !replacing && retained == null)
            throw reject("empty disks and seed addresses do not identify a fresh target or a source member");
        if (replacing && !localEndpoint.equals(replacement))
            throw reject("gossip upgrade supports same-address replacement only");

        Map<InetAddressAndPort, Member> expected = new HashMap<>(disks.peers);
        if (retained != null)
            retained.membership.forEach(expected::putIfAbsent);
        if (disks.local != null)
        {
            InetAddressAndPort recordedAddress = disks.localAddress;
            if (!localEndpoint.equals(recordedAddress) || !cluster.equals(disks.cluster) || !partitioner.equals(disks.partitioner))
                throw reject("system.local address, cluster name or partitioner does not match this deployment");
            expected.put(localEndpoint, disks.local);
        }
        else if (!replacing)
        {
            throw reject("system.local does not establish this node's host ID, tokens and release");
        }

        Map<InetAddressAndPort, Observation> live = new HashMap<>();
        for (Map.Entry<InetAddressAndPort, Reply> entry : replies.entrySet())
        {
            InetAddressAndPort peer = entry.getKey();
            Reply reply = entry.getValue();
            EndpointState state = reply.states.get(peer);
            Member observed = member(state);
            if (observed == null || state.getHeartBeatState().getGeneration() <= 0)
                throw reject("incomplete live member identity from " + peer);
            VersionedValue advertised = state.getApplicationState(ApplicationState.NET_VERSION);
            if (advertised == null || !Integer.toString(reply.advertisedMaximum).equals(advertised.value)
                || state.getReleaseVersion() == null)
                throw reject("gossip release or NET_VERSION disagrees with handshake maximum "
                             + reply.advertisedMaximum + " at " + peer);
            if (!VersionedValue.STATUS_NORMAL.equals(state.getStatus()))
                throw reject("live member " + peer + " is in unsupported phase " + state.getStatus());

            VersionedValue baseline = state.getApplicationState(ApplicationState.UPGRADE_BASELINE);
            live.put(peer, new Observation(observed, state.getReleaseVersion(), reply.advertisedMaximum,
                                           baseline == null ? null : baseline.value));
            if (bootstrap != null && bootstrap.inventory.members.containsKey(peer))
                expected.putIfAbsent(peer, bootstrap.inventory.members.get(peer).member);
        }

        for (Reply reply : replies.values())
        {
            for (Map.Entry<InetAddressAndPort, EndpointState> entry : reply.states.entrySet())
            {
                InetAddressAndPort endpoint = entry.getKey();
                EndpointState state = entry.getValue();
                String status = state.getStatus();
                if (VersionedValue.STATUS_LEFT.equals(status) || VersionedValue.REMOVED_TOKEN.equals(status))
                    continue;
                Member observed = member(state);
                Observation inventoried = bootstrap == null ? null : bootstrap.inventory.members.get(endpoint);
                if (inventoried != null && inventoried.member.equals(observed))
                    expected.putIfAbsent(endpoint, inventoried.member);
                if (observed == null || !observed.equals(expected.get(endpoint)))
                    throw reject("shadow membership is unknown or conflicts at " + endpoint);
            }
        }

        if (expected.size() == 1 && !endpoints.isEmpty())
            throw reject("cannot establish singleton membership while configured peers remain unaccounted for");
        if (replacing)
            verifyReplacementView(localEndpoint, expected.get(localEndpoint), replies);

        UpgradeProfile profile = UpgradeProfile.CASSANDRA_5_0_LEGACY;
        validateConfiguration(config, profile);
        boolean fenced = replacing && bootstrap != null && bootstrap.fenced(localEndpoint, expected.get(localEndpoint));
        Decision resolved = StartupCompatibilityBaseline.resolve(cluster, partitioner, localEndpoint, disks.release,
                                                                  new CassandraVersion(FBUtilities.getReleaseVersionString()),
                                                                  expected, live, bootstrap == null ? null : bootstrap.inventory,
                                                                  config.upgrade_bootstrap_profile, retained, replacing, fenced);
        disks.validateArtifacts(resolved.profile);
        Decision durable = store.publish(resolved);
        liveDiscovery = replies;
        return durable;
    }

    private static boolean isCmsReply(Reply reply)
    {
        return reply.advertisedMaximum >= MessagingService.VERSION_60 && reply.epoch.isAfter(Epoch.FIRST);
    }

    private static void validateConfiguration(Config config, UpgradeProfile profile)
    {
        if (config.accord.enabled)
            throw reject("Accord transactions are outside the " + profile + " envelope");
        if (config.auto_repair != null && Boolean.TRUE.equals(config.auto_repair.enabled))
            throw reject("auto_repair.enabled writes schema outside the " + profile + " envelope");
        if (config.storage_compatibility_mode != null && config.storage_compatibility_mode != StorageCompatibilityMode.NONE
            && config.storage_compatibility_mode != profile.storageMode)
            throw reject("storage_compatibility_mode " + config.storage_compatibility_mode + " conflicts with " + profile);
        if (!StringUtils.isBlank(config.sstable.selected_format) && !profile.sstableFormat.equals(config.sstable.selected_format))
            throw reject("SSTable format " + config.sstable.selected_format + " conflicts with " + profile);
    }

    private static void verifyReplacementAddressIsFree(InetAddressAndPort endpoint) throws IOException
    {
        try (Socket socket = new Socket())
        {
            socket.connect(endpoint, DatabaseDescriptor.getInternodeTcpConnectTimeoutInMS());
        }
        catch (ConnectException | NoRouteToHostException | SocketTimeoutException e)
        {
            // An unreachable socket provides no fence. The caller still verifies the external fence
            // and the prior owner in surviving membership.
            return;
        }
        throw reject("the replacement address " + endpoint + " is still accepting internode connections");
    }

    private static void verifyReplacementView(InetAddressAndPort endpoint, Member expected, Map<InetAddressAndPort, Reply> replies)
        throws IOException
    {
        if (expected == null || replies.isEmpty())
            throw reject("missing live membership and previous owner identity for replacement at " + endpoint);
        for (Reply reply : replies.values())
        {
            EndpointState old = reply.states.get(endpoint);
            if (old == null || !expected.equals(member(old)))
                throw reject("surviving membership does not confirm the previous replacement owner at " + endpoint);
        }
    }

    public static void verifyAdmission(Map<InetAddressAndPort, EndpointState> states)
    {
        Decision selected = decision;
        if (selected == null)
            return;
        try
        {
            for (Map.Entry<InetAddressAndPort, Member> entry : selected.membership.entrySet())
            {
                EndpointState state = states.get(entry.getKey());
                if (state == null || !entry.getValue().equals(member(state))
                    || (!VersionedValue.STATUS_NORMAL.equals(state.getStatus())
                        && !VersionedValue.SHUTDOWN.equals(state.getStatus())))
                    throw reject("membership changed before admission at " + entry.getKey());
                Reply prior = liveDiscovery.get(entry.getKey());
                if (prior != null)
                {
                    EndpointState original = prior.states.get(entry.getKey());
                    VersionedValue netVersion = state.getApplicationState(ApplicationState.NET_VERSION);
                    if (state.getHeartBeatState().getGeneration() != original.getHeartBeatState().getGeneration()
                        || !original.getReleaseVersion().equals(state.getReleaseVersion())
                        || netVersion == null || !Integer.toString(prior.advertisedMaximum).equals(netVersion.value))
                        throw reject("responder changed incarnation or compatibility mode before admission at " + entry.getKey());
                }
            }
            for (InetAddressAndPort endpoint : states.keySet())
                if (!selected.membership.containsKey(endpoint)
                    && !VersionedValue.STATUS_LEFT.equals(states.get(endpoint).getStatus())
                    && !VersionedValue.REMOVED_TOKEN.equals(states.get(endpoint).getStatus()))
                    throw reject("unexpected member before admission at " + endpoint);
        }
        catch (IOException e)
        {
            throw reject("cannot decode membership before admission: " + e.getMessage());
        }
        finally
        {
            liveDiscovery = Map.of();
        }
    }

    public static void verifyReplacementOwner(ClusterMetadata metadata)
    {
        Decision selected = decision;
        if (selected == null || !selected.replacement)
            return;
        NodeId owner = metadata.directory.peerId(selected.localEndpoint);
        Member expected = selected.membership.get(selected.localEndpoint);
        if (owner == null || metadata.directory.peerState(owner) != NodeState.JOINED
            || !expected.hostId.equals(metadata.directory.hostId(owner)))
            throw reject("replacement owner changed before admission at " + selected.localEndpoint);
        Token.TokenFactory factory = DatabaseDescriptor.getPartitioner().getTokenFactory();
        Set<String> actual = metadata.tokenMap.tokens(owner).stream().map(factory::toString).collect(Collectors.toSet());
        if (!expected.tokens.equals(actual))
            throw reject("replacement tokens changed before admission at " + selected.localEndpoint);
    }

    private static Member member(EndpointState state) throws IOException
    {
        VersionedValue host = state.getApplicationState(ApplicationState.HOST_ID);
        VersionedValue tokens = state.getApplicationState(ApplicationState.TOKENS);
        if (host == null || tokens == null)
            return null;
        try (DataInputStream in = new DataInputStream(new ByteArrayInputStream(tokens.toBytes())))
        {
            Token.TokenFactory factory = DatabaseDescriptor.getPartitioner().getTokenFactory();
            Set<String> decoded = TokenSerializer.deserialize(DatabaseDescriptor.getPartitioner(), in).stream()
                                     .map(factory::toString)
                                     .collect(Collectors.toSet());
            return decoded.isEmpty() ? null : new Member(UUID.fromString(host.value), decoded);
        }
        catch (IllegalArgumentException e)
        {
            throw new IOException("Invalid gossip host ID or tokens", e);
        }
    }
}
