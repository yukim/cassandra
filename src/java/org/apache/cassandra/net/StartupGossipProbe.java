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
package org.apache.cassandra.net;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.HashMap;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeoutException;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.gms.EndpointState;
import org.apache.cassandra.gms.GossipDigestAck;
import org.apache.cassandra.gms.GossipDigestSyn;
import org.apache.cassandra.gms.NewGossiper;
import org.apache.cassandra.io.util.DataInputBuffer;
import org.apache.cassandra.io.util.DataOutputBufferFixed;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.net.OutboundConnectionInitiator.Result;
import org.apache.cassandra.net.OutboundConnectionInitiator.Result.MessagingSuccess;
import org.apache.cassandra.tcm.ClusterMetadata;
import org.apache.cassandra.tcm.Epoch;
import org.apache.cassandra.utils.concurrent.CountDownLatch;

import io.netty.channel.Channel;
import io.netty.channel.EventLoop;
import io.netty.channel.group.ChannelGroup;
import io.netty.channel.group.DefaultChannelGroup;
import io.netty.util.concurrent.Future; // checkstyle: permit this import
import io.netty.util.concurrent.GlobalEventExecutor;

import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.apache.cassandra.utils.Clock.Global.currentTimeMillis;
import static org.apache.cassandra.utils.Clock.Global.nanoTime;

/** A one-round transport for authenticated shadow replies before production messaging is available. */
public final class StartupGossipProbe implements AutoCloseable
{
    private static final Logger logger = LoggerFactory.getLogger(StartupGossipProbe.class);
    private static final int MAX_REPLY_BYTES = 16 * 1024 * 1024;
    private static final int TIMESTAMP_RESOLUTION_MILLIS = 5;

    public static final class Reply
    {
        public final int advertisedMaximum;
        public final Epoch epoch;
        public final long receivedAtNanos;
        public final Map<InetAddressAndPort, EndpointState> states;

        private Reply(int advertisedMaximum, Epoch epoch, long receivedAtNanos, Map<InetAddressAndPort, EndpointState> states)
        {
            this.advertisedMaximum = advertisedMaximum;
            this.epoch = epoch;
            this.receivedAtNanos = receivedAtNanos;
            this.states = Map.copyOf(states);
        }
    }

    private static final class Request
    {
        final int advertisedMaximum;
        final long sentAtMillis;

        Request(int advertisedMaximum, long sentAtMillis)
        {
            this.advertisedMaximum = advertisedMaximum;
            this.sentAtMillis = sentAtMillis;
        }
    }

    private final SocketFactory sockets = new SocketFactory();
    private final ChannelGroup outbound = new DefaultChannelGroup(GlobalEventExecutor.INSTANCE, true);
    private final Map<InetAddressAndPort, Request> requests = new ConcurrentHashMap<>();
    private final Map<InetAddressAndPort, Reply> replies = new HashMap<>();
    private final CountDownLatch remaining;
    private final AcceptVersions versions;
    private final InboundSockets listener;
    private volatile boolean finished;

    private StartupGossipProbe(AcceptVersions versions, int peers)
    {
        this.versions = versions;
        this.remaining = CountDownLatch.newCountDownLatch(peers);
        this.listener = new InboundSockets(new InboundConnectionSettings()
                                           .withAcceptMessaging(versions)
                                           .withAcceptStreaming(versions)
                                           .withSocketFactory(sockets)
                                           .withHandlers(from -> { throw new IllegalStateException("Discovery cannot route messages"); }));
    }

    public static Map<InetAddressAndPort, Reply> collect(Set<InetAddressAndPort> peers, int minProtocol,
                                                        int maxProtocol, long timeoutMillis) throws IOException, InterruptedException
    {
        if (peers.isEmpty())
            return Map.of();

        try (StartupGossipProbe probe = new StartupGossipProbe(new AcceptVersions(minProtocol, maxProtocol), peers.size()))
        {
            probe.listener.open(probe).sync();
            for (InetAddressAndPort peer : peers)
                probe.send(peer);
            probe.remaining.await(timeoutMillis, MILLISECONDS);
            probe.finish();
            return Map.copyOf(probe.replies);
        }
    }

    private void send(InetAddressAndPort peer)
    {
        EventLoop loop = sockets.defaultGroup().next();
        OutboundConnectionSettings settings = new OutboundConnectionSettings(peer).forStartupDiscovery(sockets, versions);
        // The existing handshake future owns both the result and pending channel connection.
        Future<Result<MessagingSuccess>> connection = OutboundConnectionInitiator.initiateDiscovery(loop, settings);
        connection.addListener(future -> {
            if (!connection.isSuccess())
            {
                logger.debug("Startup shadow handshake failed for {}", peer, connection.cause());
                remaining.decrement();
                return;
            }

            Result<MessagingSuccess> result = connection.getNow();
            if (!result.isSuccess())
            {
                logger.debug("Startup shadow protocol range is incompatible with {}", peer);
                remaining.decrement();
                return;
            }

            MessagingSuccess channel = result.success();
            outbound.add(channel.channel);
            if (finished)
                return;

            Message<GossipDigestSyn> syn = Message.builder(Verb.GOSSIP_DIGEST_SYN,
                                                           NewGossiper.shadowSyn(ClusterMetadata.EMPTY_METADATA_IDENTIFIER))
                                                     .withEpoch(Epoch.EMPTY)
                                                     .withCreatedAt(nanoTime())
                                                     .build();
            int version = channel.messagingVersion;
            FrameEncoder.Payload payload = channel.allocator.allocate(true, syn.serializedSize(version));
            try (DataOutputBufferFixed out = new DataOutputBufferFixed(payload.buffer))
            {
                Message.serializer.serialize(syn, out, version);
                payload.finish();
            }
            catch (IOException | RuntimeException e)
            {
                payload.release();
                logger.debug("Cannot serialize startup shadow probe for {}", peer, e);
                remaining.decrement();
                return;
            }
            requests.put(peer, new Request(channel.advertisedMaximum, currentTimeMillis()));
            channel.channel.writeAndFlush(payload).addListener(sent -> {
                if (!sent.isSuccess() && requests.remove(peer) != null)
                    remaining.decrement();
            });
        });
    }

    boolean accepts(InetAddressAndPort peer, int maximum)
    {
        Request request = requests.get(peer);
        return !finished && request != null && request.advertisedMaximum == maximum;
    }

    void readReplies(InetAddressAndPort peer, int version, FrameDecoder decoder, Channel channel)
    {
        Request request = requests.get(peer);
        decoder.activate(new FrameDecoder.FrameProcessor()
        {
            private ByteBuffer partial;

            @Override
            public boolean process(FrameDecoder.Frame frame) throws IOException
            {
                if (finished || request == null || !(frame instanceof FrameDecoder.IntactFrame))
                {
                    channel.close();
                    return false;
                }

                ByteBuffer bytes = ((FrameDecoder.IntactFrame) frame).contents.get();
                while (bytes.hasRemaining())
                {
                    if (partial == null)
                    {
                        int size = Message.serializer.inferMessageSize(bytes, bytes.position(), bytes.limit(), version);
                        if (size <= 0 || size > MAX_REPLY_BYTES || (frame.isSelfContained && size > bytes.remaining()))
                        {
                            channel.close();
                            return false;
                        }
                        if (size <= bytes.remaining())
                        {
                            ByteBuffer message = bytes.slice();
                            message.limit(size);
                            bytes.position(bytes.position() + size);
                            if (receive(peer, version, request, message))
                            {
                                channel.close();
                                return false;
                            }
                            continue;
                        }
                        partial = ByteBuffer.allocate(size);
                    }

                    if (bytes.remaining() > partial.remaining())
                    {
                        channel.close();
                        return false;
                    }
                    partial.put(bytes);
                    if (!partial.hasRemaining())
                    {
                        partial.flip();
                        boolean received = receive(peer, version, request, partial);
                        partial = null;
                        if (received)
                        {
                            channel.close();
                            return false;
                        }
                    }
                }
                return true;
            }
        });
    }

    private boolean receive(InetAddressAndPort peer, int version, Request request, ByteBuffer bytes) throws IOException
    {
        try (DataInputBuffer in = new DataInputBuffer(bytes, false))
        {
            in.readUnsignedVInt();
            if (version >= MessagingService.VERSION_60)
                in.readUnsignedVInt();
            int timestamp = in.readInt();
            bytes.position(0);
            Message.Header header = Message.serializer.deserializeHeader(in, peer, version);
            if (header.verb != Verb.GOSSIP_DIGEST_ACK || requests.get(peer) != request)
                return false;
            // Legacy ACKs do not echo the SYN id. Require a fresh timestamp on the reverse
            // handshake for this request, even when cross-node request expiry is disabled.
            int ageAtSend = (int) request.sentAtMillis - timestamp;
            if (ageAtSend > TIMESTAMP_RESOLUTION_MILLIS)
            {
                logger.debug("Ignoring startup shadow ACK from {} created {}ms before this probe", peer, ageAtSend);
                return false;
            }
            if (in.readUnsignedVInt32() != in.available())
            {
                logger.debug("Ignoring startup shadow ACK with incorrect payload length from {}", peer);
                return false;
            }
            GossipDigestAck ack = GossipDigestAck.deserializeShadow(in, version);
            if (ack == null || in.available() != 0 || !ack.getEndpointStateMap().containsKey(peer))
            {
                logger.debug("Ignoring startup ACK without the responder's shadow state from {}", peer);
                return false;
            }
            Reply reply = new Reply(request.advertisedMaximum, header.epoch, nanoTime(), ack.getEndpointStateMap());
            acceptReply(peer, request, reply);
            return true;
        }
    }

    private synchronized void acceptReply(InetAddressAndPort peer, Request request, Reply reply)
    {
        if (!finished && requests.remove(peer, request))
        {
            replies.put(peer, reply);
            remaining.decrement();
        }
    }

    private synchronized void finish()
    {
        finished = true;
    }

    @Override
    public void close() throws IOException
    {
        finish();
        try
        {
            listener.close().syncUninterruptibly();
        }
        finally
        {
            outbound.close().awaitUninterruptibly();
            sockets.shutdownNow();
            try
            {
                sockets.awaitTerminationUntil(nanoTime() + SECONDS.toNanos(5));
            }
            catch (InterruptedException e)
            {
                Thread.currentThread().interrupt();
                throw new IOException("Interrupted while closing startup discovery", e);
            }
            catch (TimeoutException e)
            {
                throw new IOException("Timed out closing startup discovery", e);
            }
        }
    }
}
