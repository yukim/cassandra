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
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.channels.FileLock;
import java.nio.file.Files;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.HashMap;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.UUID;

import com.google.common.hash.Hashing;

import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.service.upgrade.StartupCompatibilityBaseline.Decision;
import org.apache.cassandra.service.upgrade.StartupCompatibilityBaseline.Member;
import org.apache.cassandra.service.upgrade.StartupCompatibilityBaseline.Selection;

import static java.nio.file.StandardCopyOption.ATOMIC_MOVE;
import static java.nio.file.StandardOpenOption.CREATE;
import static java.nio.file.StandardOpenOption.READ;
import static java.nio.file.StandardOpenOption.WRITE;

/** Durable startup authority stored outside the system table directories. */
final class BaselineStore
{
    static final String FILE_NAME = "upgrade-baseline";
    private static final int MAGIC = 0x43554231;
    private static final int VERSION = 1;
    private static final int MAX_BYTES = 16 * 1024 * 1024;
    private static final int CHECKSUM_BYTES = 32;

    private final Path directory;
    private final Path file;

    BaselineStore(Path directory)
    {
        this.directory = directory;
        this.file = directory.resolve(FILE_NAME);
    }

    Decision read() throws IOException
    {
        byte[] bytes;
        try (FileChannel channel = FileChannel.open(file, READ))
        {
            long size = channel.size();
            if (size <= CHECKSUM_BYTES || size > MAX_BYTES)
                throw new IOException("Invalid baseline size in " + file);
            bytes = new byte[(int) size];
            ByteBuffer buffer = ByteBuffer.wrap(bytes);
            while (buffer.hasRemaining())
                if (channel.read(buffer) < 0)
                    throw new IOException("Truncated baseline " + file);
        }
        catch (NoSuchFileException e)
        {
            return null;
        }

        int payloadSize = bytes.length - CHECKSUM_BYTES;
        byte[] checksum = Hashing.sha256().hashBytes(bytes, 0, payloadSize).asBytes();
        if (!Arrays.equals(checksum, Arrays.copyOfRange(bytes, payloadSize, bytes.length)))
            throw new IOException("Baseline checksum mismatch in " + file);
        try (DataInputStream in = new DataInputStream(new ByteArrayInputStream(bytes, 0, payloadSize)))
        {
            if (in.readInt() != MAGIC || in.readInt() != VERSION)
                throw new IOException("Unsupported baseline schema in " + file);
            UpgradeProfile profile = UpgradeProfile.valueOf(in.readUTF());
            int revision = in.readInt();
            Selection selection = Selection.valueOf(in.readUTF());
            String cluster = in.readUTF();
            String partitioner = in.readUTF();
            InetAddressAndPort local = InetAddressAndPort.getByName(in.readUTF());
            String inventoryDigest = in.readBoolean() ? in.readUTF() : null;
            boolean replacement = in.readBoolean();
            int size = readCount(in);
            Map<InetAddressAndPort, Member> members = new HashMap<>();
            Set<InetAddressAndPort> live = new TreeSet<>();
            for (int i = 0; i < size; i++)
            {
                InetAddressAndPort endpoint = InetAddressAndPort.getByName(in.readUTF());
                UUID hostId = new UUID(in.readLong(), in.readLong());
                if (in.readBoolean())
                    live.add(endpoint);
                int tokenCount = readCount(in);
                Set<String> tokens = new TreeSet<>();
                for (int j = 0; j < tokenCount; j++)
                    if (!tokens.add(in.readUTF()))
                        throw new IOException("Duplicate token at " + endpoint + " in " + file);
                if (members.put(endpoint, new Member(hostId, tokens)) != null)
                    throw new IOException("Duplicate endpoint " + endpoint + " in " + file);
            }
            if (in.read() != -1)
                throw new IOException("Trailing fields in baseline " + file);
            return new Decision(profile, revision, selection, cluster, partitioner, local, members, inventoryDigest, live, replacement);
        }
        catch (IllegalArgumentException e)
        {
            throw new IOException("Invalid baseline fields in " + file, e);
        }
    }

    Decision publish(Decision decision) throws IOException
    {
        byte[] bytes = encode(decision);
        Files.createDirectories(directory);
        try (FileChannel lockChannel = FileChannel.open(directory.resolve(FILE_NAME + ".lock"), CREATE, WRITE);
             FileLock lock = lockChannel.lock())
        {
            Decision original = read();
            if (original == null)
            {
                Path temporary = Files.createTempFile(directory, FILE_NAME, ".tmp");
                try
                {
                    try (FileChannel channel = FileChannel.open(temporary, WRITE))
                    {
                        ByteBuffer buffer = ByteBuffer.wrap(bytes);
                        while (buffer.hasRemaining())
                            channel.write(buffer);
                        channel.force(true);
                    }
                    Files.move(temporary, file, ATOMIC_MOVE);
                }
                finally
                {
                    Files.deleteIfExists(temporary);
                }
            }
            else if (!Arrays.equals(bytes, encode(original)))
            {
                throw new IOException("Baseline changed during startup: " + file);
            }

            try (FileChannel channel = FileChannel.open(file, WRITE);
                 FileChannel parent = FileChannel.open(directory, READ))
            {
                channel.force(true);
                parent.force(true);
            }

            Decision verified = read();
            if (verified == null || !Arrays.equals(bytes, encode(verified)))
                throw new IOException("Could not verify the published baseline " + file);
            return verified;
        }
    }

    private static int readCount(DataInputStream in) throws IOException
    {
        int count = in.readInt();
        if (count < 0 || count > in.available())
            throw new IOException("Invalid baseline collection size " + count);
        return count;
    }

    private static byte[] encode(Decision decision) throws IOException
    {
        ByteArrayOutputStream buffer = new ByteArrayOutputStream();
        try (DataOutputStream out = new DataOutputStream(buffer))
        {
            out.writeInt(MAGIC);
            out.writeInt(VERSION);
            out.writeUTF(decision.profile.name());
            out.writeInt(decision.revision);
            out.writeUTF(decision.selection.name());
            out.writeUTF(decision.cluster);
            out.writeUTF(decision.partitioner);
            out.writeUTF(decision.localEndpoint.getHostAddressAndPort());
            out.writeBoolean(decision.inventoryDigest != null);
            if (decision.inventoryDigest != null)
                out.writeUTF(decision.inventoryDigest);
            out.writeBoolean(decision.replacement);
            out.writeInt(decision.membership.size());
            for (Map.Entry<InetAddressAndPort, Member> entry : new TreeMap<>(decision.membership).entrySet())
            {
                Member member = entry.getValue();
                out.writeUTF(entry.getKey().getHostAddressAndPort());
                out.writeLong(member.hostId.getMostSignificantBits());
                out.writeLong(member.hostId.getLeastSignificantBits());
                out.writeBoolean(decision.liveEvidence.contains(entry.getKey()));
                out.writeInt(member.tokens.size());
                for (String token : new TreeSet<>(member.tokens))
                    out.writeUTF(token);
            }
            out.write(Hashing.sha256().hashBytes(buffer.toByteArray()).asBytes());
        }
        if (buffer.size() > MAX_BYTES)
            throw new IOException("Baseline is too large");
        return buffer.toByteArray();
    }
}
