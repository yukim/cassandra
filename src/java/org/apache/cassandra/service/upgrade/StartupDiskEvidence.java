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

import java.io.IOError;
import java.io.IOException;
import java.net.InetAddress;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.nio.file.attribute.BasicFileAttributes;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.function.BiConsumer;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.Directories;
import org.apache.cassandra.db.SystemKeyspace;
import org.apache.cassandra.db.commitlog.CommitLogDescriptor;
import org.apache.cassandra.db.lifecycle.LifecycleTransaction;
import org.apache.cassandra.db.marshal.AbstractType;
import org.apache.cassandra.db.marshal.InetAddressType;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.db.marshal.UTF8Type;
import org.apache.cassandra.db.marshal.UUIDType;
import org.apache.cassandra.db.partitions.UnfilteredPartitionIterators;
import org.apache.cassandra.db.rows.Cell;
import org.apache.cassandra.db.rows.ComplexColumnData;
import org.apache.cassandra.db.rows.Row;
import org.apache.cassandra.db.rows.RowIterator;
import org.apache.cassandra.db.rows.UnfilteredRowIterator;
import org.apache.cassandra.db.rows.UnfilteredRowIterators;
import org.apache.cassandra.hints.HintsDescriptor;
import org.apache.cassandra.io.sstable.Descriptor;
import org.apache.cassandra.io.sstable.ISSTableScanner;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.io.util.FileInputStreamPlus;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.schema.TableMetadataRef;
import org.apache.cassandra.service.upgrade.StartupCompatibilityBaseline.Member;
import org.apache.cassandra.tcm.Transformation;
import org.apache.cassandra.utils.CassandraVersion;
import org.apache.cassandra.utils.CloseableIterator;

import static org.apache.cassandra.utils.Clock.Global.nowInSeconds;

/** Reads live table files without opening a Keyspace or replaying a commit log. */
final class StartupDiskEvidence
{
    private final List<Path> dataFiles = new ArrayList<>();
    boolean hasCms;
    boolean hasDiskState;
    boolean bootstrapped;
    CassandraVersion release;
    Member local;
    InetAddressAndPort localAddress;
    String cluster;
    String partitioner;
    final Map<InetAddressAndPort, Member> peers = new HashMap<>();

    static StartupDiskEvidence inspect() throws IOException
    {
        StartupDiskEvidence evidence = new StartupDiskEvidence();
        Set<Path> locations = new HashSet<>();
        for (String location : DatabaseDescriptor.getAllDataFileLocations())
            locations.add(File.getPath(location).toAbsolutePath().normalize());

        for (Path location : locations)
        {
            for (Path keyspace : children(location))
            {
                if (!Files.isDirectory(keyspace))
                    continue;
                for (Path table : children(keyspace))
                {
                    if (!Files.isDirectory(table))
                        continue;
                    try
                    {
                        LifecycleTransaction.getFiles(table, (file, type) -> type == Directories.FileType.FINAL
                                                                            && file.name().endsWith("-Data.db"),
                                                      Directories.OnTxnErr.THROW)
                                            .forEach(file -> evidence.dataFiles.add(file.toPath()));
                    }
                    catch (RuntimeException e)
                    {
                        throw new IOException("Cannot identify live SSTables in " + table, e);
                    }
                }
            }
        }
        evidence.hasDiskState = !evidence.dataFiles.isEmpty() ||
                                children(File.getPath(DatabaseDescriptor.getCommitLogLocation())).stream()
                                        .anyMatch(path -> CommitLogDescriptor.isValid(path.getFileName().toString()));
        evidence.readSystemIdentity();
        return evidence;
    }

    private void readSystemIdentity() throws IOException
    {
        TableMetadata log = SystemKeyspace.LocalMetadataLog;
        readRows(log, (partition, row) -> {
            Integer kind = value(row, log, "kind", Int32Type.instance);
            if (kind != null && kind != Transformation.Kind.PRE_INITIALIZE_CMS.id)
                hasCms = true;
        });
        if (!hasCms)
            readRows(SystemKeyspace.Snapshots, (partition, row) -> hasCms = true);
        if (hasCms)
            return;

        TableMetadata table = SystemKeyspace.metadata().tables.getNullable(SystemKeyspace.LOCAL);
        readRows(table, (partition, row) -> {
            if (!"local".equals(UTF8Type.instance.compose(partition.partitionKey().getKey())))
                return;
            cluster = value(row, table, "cluster_name", UTF8Type.instance);
            partitioner = value(row, table, "partitioner", UTF8Type.instance);
            local = member(table, row);
            bootstrapped = SystemKeyspace.BootstrapState.COMPLETED.name().equals(value(row, table, "bootstrapped", UTF8Type.instance));
            String version = value(row, table, "release_version", UTF8Type.instance);
            if (version != null)
                release = new CassandraVersion(version);
            InetAddress address = value(row, table, "broadcast_address", InetAddressType.instance);
            Integer port = value(row, table, "broadcast_port", Int32Type.instance);
            if (address != null && port != null)
                localAddress = InetAddressAndPort.getByAddressOverrideDefaults(address, port);
        });

        TableMetadata peerTable = SystemKeyspace.metadata().tables.getNullable(SystemKeyspace.PEERS_V2);
        readRows(peerTable, (partition, row) -> {
            InetAddress address = InetAddressType.instance.compose(partition.partitionKey().getKey());
            int port = Int32Type.instance.compose(row.clustering().bufferAt(0));
            Member member = member(peerTable, row);
            if (member != null)
                peers.put(InetAddressAndPort.getByAddressOverrideDefaults(address, port), member);
        });
    }

    private static <T> T value(Row row, TableMetadata table, String name, AbstractType<T> type)
    {
        Cell<?> cell = row.getCell(table.getColumn(UTF8Type.instance.decompose(name)));
        return cell == null ? null : type.compose(cell.buffer());
    }

    private static Member member(TableMetadata table, Row row)
    {
        UUID host = value(row, table, "host_id", UUIDType.instance);
        ComplexColumnData tokenCells = row.getComplexColumnData(table.getColumn(UTF8Type.instance.decompose("tokens")));
        if (host == null || tokenCells == null)
            return null;
        Set<String> tokens = new HashSet<>();
        for (Cell<?> token : tokenCells)
            tokens.add(UTF8Type.instance.compose(token.path().get(0)));
        return tokens.isEmpty() ? null : new Member(host, tokens);
    }

    private static boolean belongsTo(Path path, TableMetadata table)
    {
        Path directory = path.getParent();
        return table.keyspace.equals(directory.getParent().getFileName().toString())
               && (table.name + '-' + table.id.toHexString()).equals(directory.getFileName().toString());
    }

    private void readRows(TableMetadata table, BiConsumer<UnfilteredRowIterator, Row> consumer) throws IOException
    {
        List<SSTableReader> readers = new ArrayList<>();
        List<ISSTableScanner> scanners = new ArrayList<>();
        boolean merged = false;
        try
        {
            for (Path path : dataFiles)
            {
                if (!belongsTo(path, table))
                    continue;

                Descriptor descriptor = Descriptor.fromFile(new File(path));
                SSTableReader reader = SSTableReader.openNoValidation(null, descriptor, TableMetadataRef.forOfflineTools(table));
                readers.add(reader);
                scanners.add(reader.getScanner());
            }
            if (scanners.isEmpty())
                return;
            try (CloseableIterator<UnfilteredRowIterator> partitions = UnfilteredPartitionIterators.merge(scanners, null))
            {
                merged = true;
                while (partitions.hasNext())
                {
                    UnfilteredRowIterator partition = partitions.next();
                    try (RowIterator rows = UnfilteredRowIterators.filter(partition, nowInSeconds()))
                    {
                        while (rows.hasNext())
                            consumer.accept(partition, rows.next());
                    }
                }
            }
        }
        catch (RuntimeException | IOError e)
        {
            throw new IOException("Cannot read identity evidence for " + table, e);
        }
        finally
        {
            try
            {
                if (!merged)
                    ISSTableScanner.closeAllAndPropagate(scanners, null);
            }
            finally
            {
                readers.forEach(reader -> reader.selfRef().release());
            }
        }
    }

    void validateArtifacts(UpgradeProfile profile) throws IOException
    {
        for (Path path : dataFiles)
        {
            Descriptor descriptor = Descriptor.fromFile(new File(path));
            if (!descriptor.getFormat().name().equals(profile.sstableFormat)
                || descriptor.version.toString().compareTo(profile.sstableVersion) > 0)
                throw new IOException("SSTable " + path + " is outside the " + profile + " envelope");
        }

        Set<Path> commitLogDirectories = Set.of(File.getPath(DatabaseDescriptor.getCommitLogLocation()));
        if (DatabaseDescriptor.isCDCEnabled())
        {
            commitLogDirectories = new HashSet<>(commitLogDirectories);
            commitLogDirectories.add(File.getPath(DatabaseDescriptor.getCDCLogLocation()));
        }
        for (Path directory : commitLogDirectories)
        {
            for (Path path : children(directory))
            {
                String name = path.getFileName().toString();
                if (!CommitLogDescriptor.isValid(name))
                    continue;
                try (FileInputStreamPlus in = new FileInputStreamPlus(path))
                {
                    CommitLogDescriptor header = CommitLogDescriptor.readHeader(in, DatabaseDescriptor.getEncryptionContext());
                    CommitLogDescriptor fileName = CommitLogDescriptor.fromFileName(name);
                    if (header == null || header.version != fileName.version || header.id != fileName.id
                        || header.version > profile.commitLogVersion)
                        throw new IOException("Commit log " + path + " has an invalid or unsupported header for " + profile);
                }
            }
        }
        for (Path path : children(DatabaseDescriptor.getHintsDirectory().toPath()))
        {
            if (!path.getFileName().toString().endsWith(".hints"))
                continue;
            int version = HintsDescriptor.readStartupVersion(path);
            if (version > profile.hintsVersion)
                throw new IOException("Hints file " + path + " uses descriptor " + version + "; " + profile
                                      + " requires descriptor " + profile.hintsVersion + " or earlier");
        }
    }

    private static List<Path> children(Path directory) throws IOException
    {
        try
        {
            if (!Files.readAttributes(directory, BasicFileAttributes.class, LinkOption.NOFOLLOW_LINKS).isDirectory()
                && !Files.isDirectory(directory))
                return List.of();
            try (Stream<Path> paths = Files.list(directory))
            {
                return paths.collect(Collectors.toList());
            }
        }
        catch (NoSuchFileException e)
        {
            return List.of();
        }
    }
}
