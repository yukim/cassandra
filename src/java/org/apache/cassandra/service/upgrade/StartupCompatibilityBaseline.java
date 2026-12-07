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

import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;

import org.apache.cassandra.exceptions.ConfigurationException;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.utils.CassandraVersion;

/** Resolves a gossip upgrade baseline from observations collected before opening storage. */
public final class StartupCompatibilityBaseline
{
    private StartupCompatibilityBaseline()
    {
    }

    public enum Selection
    {
        LIVE, INVENTORY, EXPLICIT
    }

    public static final class Member
    {
        public final UUID hostId;
        public final Set<String> tokens;

        public Member(UUID hostId, Collection<String> tokens)
        {
            this.hostId = Objects.requireNonNull(hostId, "host ID");
            this.tokens = Set.copyOf(tokens);
            if (this.tokens.isEmpty())
                throw new IllegalArgumentException("A member must own tokens");
        }

        @Override
        public boolean equals(Object other)
        {
            if (!(other instanceof Member))
                return false;
            Member member = (Member) other;
            return hostId.equals(member.hostId) && tokens.equals(member.tokens);
        }

        @Override
        public int hashCode()
        {
            return Objects.hash(hostId, tokens);
        }
    }

    public static final class Observation
    {
        public final Member member;
        public final CassandraVersion release;
        public final int advertisedMaximum;
        public final String baseline;

        public Observation(Member member, CassandraVersion release, int advertisedMaximum)
        {
            this(member, release, advertisedMaximum, null);
        }

        /** A live observation must describe the responding endpoint itself. */
        public Observation(Member member, CassandraVersion release, int advertisedMaximum, String baseline)
        {
            this.member = Objects.requireNonNull(member);
            this.release = Objects.requireNonNull(release);
            this.advertisedMaximum = advertisedMaximum;
            this.baseline = baseline;
        }
    }

    public static final class Inventory
    {
        public final UpgradeProfile profile;
        public final String cluster;
        public final String partitioner;
        public final String digest;
        public final Map<InetAddressAndPort, Observation> members;

        public Inventory(UpgradeProfile profile, String cluster, String partitioner, String digest,
                         Map<InetAddressAndPort, Observation> members)
        {
            this.profile = Objects.requireNonNull(profile);
            this.cluster = Objects.requireNonNull(cluster);
            this.partitioner = Objects.requireNonNull(partitioner);
            this.digest = Objects.requireNonNull(digest);
            this.members = Map.copyOf(members);
        }
    }

    public static final class Decision
    {
        public final UpgradeProfile profile;
        public final int revision;
        public final Selection selection;
        public final String cluster;
        public final String partitioner;
        public final InetAddressAndPort localEndpoint;
        public final Map<InetAddressAndPort, Member> membership;
        public final String inventoryDigest;
        public final Set<InetAddressAndPort> liveEvidence;
        public final boolean replacement;

        Decision(UpgradeProfile profile, int revision, Selection selection, String cluster, String partitioner,
                 InetAddressAndPort localEndpoint, Map<InetAddressAndPort, Member> membership, String inventoryDigest,
                 Set<InetAddressAndPort> liveEvidence, boolean replacement)
        {
            this.profile = Objects.requireNonNull(profile);
            if (revision != profile.revision)
                throw reject("unsupported policy revision " + revision + " for " + profile);
            this.revision = revision;
            this.selection = Objects.requireNonNull(selection);
            this.cluster = Objects.requireNonNull(cluster);
            this.partitioner = Objects.requireNonNull(partitioner);
            this.localEndpoint = Objects.requireNonNull(localEndpoint);
            this.membership = Map.copyOf(membership);
            if (!this.membership.containsKey(localEndpoint))
                throw reject("decision lacks a local member identity");
            this.inventoryDigest = inventoryDigest;
            this.liveEvidence = Set.copyOf(liveEvidence);
            this.replacement = replacement;
        }
    }

    public static boolean isSource(CassandraVersion release)
    {
        return release.major == 5 && release.minor == 0;
    }

    /**
     * Callers supply independently identified membership and only directly corroborated live observations.
     * On replacement the local endpoint identifies the previous owner and the caller must establish a fence.
     */
    public static Decision resolve(String cluster, String partitioner, InetAddressAndPort localEndpoint,
                                   CassandraVersion localRelease, CassandraVersion targetRelease,
                                   Map<InetAddressAndPort, Member> expected, Map<InetAddressAndPort, Observation> live,
                                   Inventory inventory, UpgradeProfile explicit, Decision retained,
                                   boolean replacing, boolean fenced)
    {
        UpgradeProfile profile = UpgradeProfile.CASSANDRA_5_0_LEGACY;
        if (explicit != null && explicit != profile)
            throw reject("unsupported bootstrap profile " + explicit);
        if (!expected.containsKey(localEndpoint))
            throw reject("missing identity for " + localEndpoint);
        Set<UUID> hostIds = new HashSet<>();
        Set<String> tokens = new HashSet<>();
        expected.forEach((endpoint, member) -> {
            if (!hostIds.add(member.hostId) || !Collections.disjoint(tokens, member.tokens))
                throw reject("duplicate host ID or tokens at " + endpoint);
            tokens.addAll(member.tokens);
        });
        Set<InetAddressAndPort> liveEndpoints = live.keySet();
        if (replacing && (!fenced || liveEndpoints.contains(localEndpoint) || liveEndpoints.isEmpty()))
            throw reject("replacement requires surviving membership and a fence for the previous owner of " + localEndpoint);
        if (!replacing && (localRelease == null || (!isSource(localRelease) && !targetRelease.equals(localRelease))))
            throw reject("unsupported or unknown local release " + localRelease);

        for (Map.Entry<InetAddressAndPort, Observation> entry : live.entrySet())
        {
            InetAddressAndPort endpoint = entry.getKey();
            Observation observation = entry.getValue();
            requireMember(endpoint, expected.get(endpoint), observation.member, "live");
            if (isSource(observation.release))
                requireLegacyMaximum(endpoint, observation, profile, "live");
            else if (!targetRelease.equals(observation.release) || observation.advertisedMaximum != profile.maxProtocol)
                throw reject("unexpected live release or advertised protocol at " + endpoint
                             + " (" + observation.release + ", " + observation.advertisedMaximum + ')');
            else if (observation.baseline != null && !profile.announcement().equals(observation.baseline))
                throw reject("live target baseline differs from " + profile + " revision " + profile.revision + " at " + endpoint);
        }

        if (inventory != null)
        {
            if (!cluster.equals(inventory.cluster) || !partitioner.equals(inventory.partitioner) || inventory.profile != profile)
                throw reject("inventory deployment or profile differs from the startup configuration");
            if (!expected.keySet().equals(inventory.members.keySet()))
                throw reject("inventory endpoints differ from the expected deployment membership");
            inventory.members.forEach((endpoint, observation) -> {
                requireMember(endpoint, expected.get(endpoint), observation.member, "inventory");
                if (!isSource(observation.release))
                    throw reject("unsupported inventory release at " + endpoint + ": " + observation.release);
                requireLegacyMaximum(endpoint, observation, profile, "inventory");
            });
            live.forEach((endpoint, observation) -> {
                if (isSource(observation.release) && !observation.release.equals(inventory.members.get(endpoint).release))
                    throw reject("live source release differs from inventory at " + endpoint);
            });
            if (!replacing && isSource(localRelease) && !localRelease.equals(inventory.members.get(localEndpoint).release))
                throw reject("local source release differs from inventory at " + localEndpoint);
        }

        if (retained != null)
        {
            if (retained.profile != profile || (explicit != null && retained.profile != explicit)
                || !cluster.equals(retained.cluster) || !partitioner.equals(retained.partitioner)
                || !localEndpoint.equals(retained.localEndpoint) || !expected.equals(retained.membership))
                throw reject("retained baseline differs from the observed deployment or local owner");
            if (replacing && !retained.replacement)
                throw reject("retained baseline belongs to the original member at " + localEndpoint);
            if (expected.size() > 1 && liveEndpoints.isEmpty())
                throw reject("retained baseline requires corroboration from a surviving member");
            return retained;
        }

        Map<InetAddressAndPort, Member> remote = new HashMap<>(expected);
        remote.remove(localEndpoint);
        boolean liveBaseline = false;
        boolean usedInventory = false;
        for (InetAddressAndPort endpoint : remote.keySet())
        {
            Observation observation = live.get(endpoint);
            if (observation != null && (isSource(observation.release) || profile.announcement().equals(observation.baseline)))
            {
                liveBaseline = true;
                continue;
            }
            if (inventory == null)
                throw reject("missing validated source profile evidence for " + endpoint);
            usedInventory = true;
        }

        if (remote.isEmpty() && (explicit == null || inventory == null))
            throw reject("a source singleton requires an explicit profile and deployment inventory");
        if (replacing && (explicit == null || inventory == null))
            throw reject("empty-disk replacement requires an explicit profile and deployment inventory");
        if (!remote.isEmpty() && !liveBaseline && liveEndpoints.isEmpty())
            throw reject("no live member corroborates the deployment inventory");

        Selection selection = explicit != null ? Selection.EXPLICIT : usedInventory ? Selection.INVENTORY : Selection.LIVE;
        return new Decision(profile, profile.revision, selection, cluster, partitioner, localEndpoint, expected,
                            inventory == null ? null : inventory.digest, liveEndpoints, replacing);
    }

    private static void requireMember(InetAddressAndPort endpoint, Member expected, Member observed, String evidence)
    {
        if (!observed.equals(expected))
            throw reject(evidence + " identity is unknown or conflicts at " + endpoint);
    }

    private static void requireLegacyMaximum(InetAddressAndPort endpoint, Observation observation, UpgradeProfile profile, String evidence)
    {
        if (observation.advertisedMaximum != profile.maxProtocol)
            throw reject(evidence + " source " + observation.release + " at " + endpoint + " advertises protocol "
                         + observation.advertisedMaximum + "; " + profile + " requires " + profile.maxProtocol);
    }

    static ConfigurationException reject(String reason)
    {
        return new ConfigurationException("Cannot establish startup compatibility baseline: " + reason, false);
    }
}
