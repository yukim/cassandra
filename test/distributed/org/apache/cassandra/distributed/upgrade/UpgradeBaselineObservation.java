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
import java.nio.file.StandardCopyOption;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.distributed.UpgradeableCluster;
import org.apache.cassandra.distributed.api.IInstance;
import org.apache.cassandra.distributed.api.IInvokableInstance;
import org.apache.cassandra.distributed.api.NodeToolResult;
import org.apache.cassandra.distributed.impl.DelegatingInvokableInstance;
import org.apache.cassandra.tcm.ClusterMetadataService;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.JsonUtils;

/** Captures a case before the upgrade harness discards the cluster and its local data. */
final class UpgradeBaselineObservation implements AutoCloseable
{
    private static final String PREFIX = "cassandra.test.u1.";
    private final Map<String, Object> evidence = new LinkedHashMap<>();

    UpgradeBaselineObservation(UpgradeableCluster cluster)
    {
        if (setting("observation", "").isEmpty())
            return;

        Map<String, String> context = new LinkedHashMap<>();
        for (String key : List.of("case_id", "attempt", "operation", "phase", "coordinator", "subject", "compatibility", "seed",
                                  "source_release", "source_revision", "source_sha256", "source_artifact",
                                  "target_release", "target_revision", "target_sha256", "target_artifact"))
            context.put(key, setting(key, ""));
        put("context", context);
        put("nodes", nodes(cluster));
        put("operation_result", "unverified");
        put("reason", "Operation or postcondition did not complete");
    }

    static String setting(String key, String fallback)
    {
        // The standalone baseline runner owns this test-only property namespace.
        return System.getProperty(PREFIX + key, fallback); // checkstyle: suppress nearby 'blockSystemPropertyUsage'
    }

    static List<Map<String, Object>> nodes(UpgradeableCluster cluster)
    {
        if (setting("observation", "").isEmpty())
            return List.of();

        int coordinator = Integer.parseInt(setting("coordinator", "1"));
        return cluster.stream().filter(i -> !i.isShutdown()).map(i -> {
            IInvokableInstance node = (IInvokableInstance) i;
            String release = node.getReleaseVersionString();
            String state = release.startsWith("5.0.")
                           ? "legacy_gossip"
                           : node.callOnInstance(() -> ClusterMetadataService.state().name());
            String metadata = state.equals("GOSSIP") ? "gossip" : state;
            if (state.equals("LOCAL") || state.equals("REMOTE"))
                metadata = "cms";
            return Map.<String, Object>of("id", node.config().num(), "coordinator", node.config().num() == coordinator,
                                          "address", address(node), "release", release, "messaging", node.getMessagingVersion(),
                                          "storage_mode", storageMode(node),
                                          "num_tokens", node.config().getInt("num_tokens"), "dc", node.config().localDatacenter(),
                                          "metadata", metadata,
                                          "artifact", nodeClass(node, FBUtilities.class).getProtectionDomain().getCodeSource().getLocation().toExternalForm());
        }).collect(Collectors.toList());
    }

    static Class<?> nodeClass(IInstance node, Class<?> type)
    {
        try
        {
            return ((DelegatingInvokableInstance) node).instanceClassLoader().loadClass(type.getName());
        }
        catch (ClassNotFoundException e)
        {
            throw new AssertionError("No " + type.getName() + " in the fixture for " + address(node), e);
        }
    }

    private static String storageMode(IInstance node)
    {
        try
        {
            return ((Enum<?>) nodeClass(node, DatabaseDescriptor.class).getMethod("getStorageCompatibilityMode").invoke(null)).name();
        }
        catch (ReflectiveOperationException e)
        {
            throw new AssertionError("Could not read the storage compatibility mode for " + address(node), e);
        }
    }

    static String address(IInstance node)
    {
        return node.broadcastAddress().getAddress().getHostAddress();
    }

    void put(String key, Object value)
    {
        evidence.put(key, value);
    }

    void command(NodeToolResult result) throws IOException
    {
        put("command", describe(result));
        checkpoint();
    }

    static Map<String, Object> describe(NodeToolResult result)
    {
        return Map.of("args", result.getCommandAndArgs(), "exit", result.getRc(), "stdout", result.getStdout(),
                      "stderr", result.getStderr(), "error", detail(result.getError()));
    }

    static String detail(Throwable error)
    {
        StringBuilder result = new StringBuilder();
        for (Throwable cause = error; cause != null; cause = cause.getCause())
            result.append(cause).append('\n');
        return result.toString();
    }

    void result(String outcome, String reason) throws IOException
    {
        put("operation_result", outcome);
        put("reason", reason);
        checkpoint();
    }

    void checkpoint() throws IOException
    {
        String path = setting("observation", "");
        if (path.isEmpty())
            return;

        Path destination = Path.of(path);
        Path temporary = Files.createTempFile(destination.getParent(), "observation-", ".json");
        try
        {
            JsonUtils.JSON_OBJECT_PRETTY_WRITER.writeValue(temporary.toFile(), evidence);
            Files.move(temporary, destination, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
        }
        finally
        {
            Files.deleteIfExists(temporary);
        }
    }

    @Override
    public void close() throws IOException
    {
        checkpoint();
    }
}
