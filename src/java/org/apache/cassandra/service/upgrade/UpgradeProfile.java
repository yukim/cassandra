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

import java.nio.charset.StandardCharsets;

import com.google.common.hash.Hashing;

import org.apache.cassandra.utils.StorageCompatibilityMode;

/** The write policy for a qualified source deployment. Revisions have immutable semantics. */
public enum UpgradeProfile
{
    CASSANDRA_5_0_LEGACY(1, StorageCompatibilityMode.CASSANDRA_4, "big", "nb", 7, 2, 12, 12);

    public final int revision;
    public final StorageCompatibilityMode storageMode;
    public final String sstableFormat;
    public final String sstableVersion;
    public final int commitLogVersion;
    public final int hintsVersion;
    public final int minProtocol;
    public final int maxProtocol;
    private final String announcement;

    UpgradeProfile(int revision, StorageCompatibilityMode storageMode, String sstableFormat, String sstableVersion,
                   int commitLogVersion, int hintsVersion, int minProtocol, int maxProtocol)
    {
        this.revision = revision;
        this.storageMode = storageMode;
        this.sstableFormat = sstableFormat;
        this.sstableVersion = sstableVersion;
        this.commitLogVersion = commitLogVersion;
        this.hintsVersion = hintsVersion;
        this.minProtocol = minProtocol;
        this.maxProtocol = maxProtocol;

        String definition = String.join(":", name(), Integer.toString(revision), storageMode.name(), sstableFormat, sstableVersion,
                                        Integer.toString(commitLogVersion), Integer.toString(hintsVersion),
                                        Integer.toString(minProtocol), Integer.toString(maxProtocol));
        announcement = "1:" + name() + ':' + revision + ':' + Hashing.sha256().hashString(definition, StandardCharsets.UTF_8);
    }

    public String announcement()
    {
        return announcement;
    }

}
