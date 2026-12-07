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
import java.io.InputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.HashMap;
import java.util.Map;
import java.util.Set;
import java.util.UUID;

import com.fasterxml.jackson.annotation.JsonProperty;
import com.fasterxml.jackson.core.JsonParser;
import com.google.common.hash.Hashing;

import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.service.upgrade.StartupCompatibilityBaseline.Inventory;
import org.apache.cassandra.service.upgrade.StartupCompatibilityBaseline.Member;
import org.apache.cassandra.service.upgrade.StartupCompatibilityBaseline.Observation;
import org.apache.cassandra.utils.CassandraVersion;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.JsonUtils;

/** Versioned operator-supplied evidence, trusted at the same level as cassandra.yaml. */
final class BootstrapInventory
{
    private static final int MAX_BYTES = 16 * 1024 * 1024;

    @JsonProperty(required = true)
    public int version;

    @JsonProperty(value = "captured_at", required = true)
    public Instant capturedAt;

    @JsonProperty(required = true)
    public String cluster;

    @JsonProperty(required = true)
    public String partitioner;

    @JsonProperty(required = true)
    public UpgradeProfile profile;

    @JsonProperty(required = true)
    public Map<String, Entry> members;

    @JsonProperty("replacement_fence")
    public Fence fence;

    public static final class Entry
    {
        @JsonProperty(value = "host_id", required = true)
        public UUID hostId;

        @JsonProperty(required = true)
        public String release;

        @JsonProperty(required = true)
        public Set<String> tokens;

        @JsonProperty(value = "advertised_maximum", required = true)
        public int advertisedMaximum;
    }

    public static final class Fence
    {
        @JsonProperty(required = true)
        public String endpoint;

        @JsonProperty(value = "host_id", required = true)
        public UUID hostId;

        @JsonProperty(value = "established_at", required = true)
        public Instant establishedAt;

        @JsonProperty(required = true)
        public String reference;
    }

    Inventory inventory;

    static BootstrapInventory read(Path path) throws IOException
    {
        try
        {
            byte[] bytes;
            try (InputStream in = Files.newInputStream(path))
            {
                bytes = in.readNBytes(MAX_BYTES + 1);
            }
            if (bytes.length > MAX_BYTES)
                throw new IOException("Inventory is too large");

            BootstrapInventory file = JsonUtils.JSON_OBJECT_MAPPER.readerFor(BootstrapInventory.class)
                                               .with(JsonParser.Feature.STRICT_DUPLICATE_DETECTION).readValue(bytes);
            if (file.version != 1 || file.capturedAt == null || file.capturedAt.isAfter(FBUtilities.now())
                || file.members == null || file.members.isEmpty())
                throw new IOException("Invalid inventory version, capture time or member list");

            Map<InetAddressAndPort, Observation> observations = new HashMap<>();
            for (Map.Entry<String, Entry> member : file.members.entrySet())
            {
                InetAddressAndPort endpoint = InetAddressAndPort.getByName(member.getKey());
                Entry entry = member.getValue();
                Observation observation = new Observation(new Member(entry.hostId, entry.tokens),
                                                          new CassandraVersion(entry.release), entry.advertisedMaximum);
                if (observations.put(endpoint, observation) != null)
                    throw new IOException("Duplicate inventory endpoint " + endpoint);
            }
            file.inventory = new Inventory(file.profile, file.cluster, file.partitioner,
                                           Hashing.sha256().hashBytes(bytes).toString(), observations);
            return file;
        }
        catch (IOException | RuntimeException e)
        {
            throw new IOException("Cannot validate startup inventory " + path + ": " + e.getMessage(), e);
        }
    }

    boolean fenced(InetAddressAndPort endpoint, Member member) throws IOException
    {
        return fence != null && fence.endpoint != null && member.hostId.equals(fence.hostId)
               && endpoint.equals(InetAddressAndPort.getByName(fence.endpoint))
               && fence.establishedAt != null && !fence.establishedAt.isBefore(capturedAt)
               && !fence.establishedAt.isAfter(FBUtilities.now())
               && fence.reference != null && !fence.reference.isBlank();
    }
}
